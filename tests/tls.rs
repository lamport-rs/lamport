//! TLS: the gRPC and HTTP listeners speak it with the node's certificate, gRPC clients
//! can be required to present certificates of their own (mutual TLS), and the calls a
//! node sends on to the leader speak it with the node's certificate. The node's connections
//! to PostgreSQL speak it if the database does, and verify the database if its URL says so.

use std::time::Duration;

use lamport_tests as common;

use common::pki::Pki;
use common::{Fixture, event};
use lamport_frontend::proto::compat::CONTEXT_METADATA_KEY;
use lamport_frontend::proto::grpc::event::GetLastTokenRequest;
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend_native::proto::AppendRequest;
use lamport_frontend_native::proto::append_reply::Outcome;
use lamport_persistence::Store;
use lamport_server::Access;
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, ClientTlsConfig};
use tonic::{Request, Status};

/// Starts PostgreSQL and `servers` servers that speak TLS with `pki`'s certificates.
async fn secured(pki: &Pki, prefix: &str, require_client_auth: bool, servers: usize) -> Fixture {
    let mut fixture = Fixture::without_servers(prefix, Access::open()).await;
    fixture.speak_tls(
        pki.server(require_client_auth),
        pki.grpc_client(true),
        pki.http_client(),
    );
    for _ in 0..servers {
        fixture.add_server().await;
    }
    fixture
}

/// Asks server `server` of `fixture` for the last token of `orders` over a channel that
/// speaks TLS with `tls`, or none.
async fn last_token(fixture: &Fixture, server: usize, tls: Option<ClientTlsConfig>) -> Result<i64, Status> {
    let mut endpoint = Channel::from_shared(fixture.grpc(server)).unwrap();
    if let Some(tls) = tls {
        endpoint = endpoint.tls_config(tls).unwrap();
    }
    let channel = endpoint
        .connect_timeout(Duration::from_secs(2))
        .connect()
        .await
        .map_err(|error| Status::unavailable(error.to_string()))?;
    let mut client = EventStoreClient::with_interceptor(channel, |mut request: Request<()>| {
        request
            .metadata_mut()
            .insert(CONTEXT_METADATA_KEY, MetadataValue::from_static("orders"));
        Ok(request)
    });
    Ok(client.get_last_token(GetLastTokenRequest {}).await?.into_inner().token)
}

#[tokio::test]
async fn the_listeners_speak_tls_with_the_nodes_certificate() {
    let pki = Pki::new();
    let fixture = secured(&pki, "tls", false, 1).await;
    fixture.context("orders").await;
    assert!(fixture.grpc(0).starts_with("https://"));

    assert_eq!(last_token(&fixture, 0, Some(pki.grpc_client(false))).await.unwrap(), -1);
    // A client that does not speak TLS gets no answer.
    let plain = fixture.grpc(0).replacen("https://", "http://", 1);
    let refused = async {
        let channel = Channel::from_shared(plain).unwrap().connect().await?;
        let mut client = EventStoreClient::new(channel);
        client.get_last_token(GetLastTokenRequest {}).await.map_err(Into::into)
    };
    let refused: Result<_, Box<dyn std::error::Error>> = refused.await;
    refused.expect_err("a call without TLS fails");
    // Nor does one that does not trust the nodes' authority.
    last_token(&fixture, 0, Some(ClientTlsConfig::new()))
        .await
        .expect_err("the node's certificate is not from a public authority");

    let health = pki
        .http_client()
        .get(format!("{}/health", fixture.http(0)))
        .send()
        .await;
    assert_eq!(health.unwrap().status(), 200);
    let untrusting = reqwest::Client::new()
        .get(format!("{}/health", fixture.http(0)))
        .send()
        .await;
    untrusting.expect_err("the node's certificate is not from a public authority");
}

#[tokio::test]
async fn a_node_that_requires_client_certificates_turns_away_clients_without_one() {
    let pki = Pki::new();
    let fixture = secured(&pki, "mtls", true, 1).await;
    fixture.context("orders").await;

    assert_eq!(last_token(&fixture, 0, Some(pki.grpc_client(true))).await.unwrap(), -1);
    last_token(&fixture, 0, Some(pki.grpc_client(false)))
        .await
        .expect_err("a client without a certificate is turned away");
    // The HTTP listener serves browsers, and does not ask for one.
    let health = pki
        .http_client()
        .get(format!("{}/health", fixture.http(0)))
        .send()
        .await;
    assert_eq!(health.unwrap().status(), 200);
}

/// A connection that is opened and left alone costs the node a socket and a task, and no
/// keep-alive ends it before the handshake.
#[tokio::test]
async fn a_client_that_never_begins_the_handshake_is_hung_up_on() {
    let pki = Pki::new();
    let fixture = secured(&pki, "handshake", false, 1).await;
    let address = fixture.grpc(0).replacen("https://", "", 1);
    let mut silent = tokio::net::TcpStream::connect(address).await.unwrap();

    let mut nothing = [0];
    let read = tokio::io::AsyncReadExt::read(&mut silent, &mut nothing);
    let ended = tokio::time::timeout(Duration::from_secs(20), read).await;

    assert!(ended.is_ok(), "the connection stays open");
}

#[tokio::test]
async fn a_node_that_speaks_tls_reports_its_health_without_it_on_the_metrics_port() {
    let pki = Pki::new();
    let fixture = secured(&pki, "plain-health", true, 1).await;

    let health = fixture.metrics(0).replacen("/metrics", "/health", 1);
    assert!(health.starts_with("http://"));
    let answer = reqwest::get(health).await.expect("the metrics listener answers");
    assert_eq!(answer.status(), 200);
    let report: serde_json::Value = answer.json().await.expect("the health is JSON");
    assert_eq!(report["status"], "SERVING", "{report}");
}

#[tokio::test]
async fn an_append_is_sent_on_to_the_leader_over_tls_with_the_nodes_certificate() {
    let pki = Pki::new();
    let fixture = secured(&pki, "internode", true, 2).await;
    fixture.context("orders").await;
    let leader = loop {
        let contexts: serde_json::Value = pki
            .http_client()
            .get(format!("{}/api/v1/contexts", fixture.http(0)))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let leader = contexts
            .as_array()
            .unwrap()
            .iter()
            .find(|context| context["name"] == "orders")
            .and_then(|context| context["leader"].as_str().map(str::to_owned));
        if let Some(leader) = leader {
            assert!(
                contexts.to_string().contains("https://"),
                "the leader is registered at an https endpoint: {contexts}"
            );
            break leader;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let follower = 1 - fixture.server_named(&leader);

    let mut client = EventStoreClient::new(fixture.channel_to(follower, "orders").await);
    client
        .append_event(tokio_stream::iter(vec![event("through the follower", 1)]))
        .await
        .expect("the follower sends the append on to the leader");

    assert_eq!(
        last_token(&fixture, fixture.server_named(&leader), Some(pki.grpc_client(true)))
            .await
            .unwrap(),
        0
    );

    // Lamport's own protocol has connections between the nodes of its own.
    let mut client = common::native::client(&fixture, follower, "orders").await;
    let append = AppendRequest {
        events: vec![common::native::order_event("Placed", "1")],
        ..AppendRequest::default()
    };
    let reply = client.append(append).await.expect("the follower sends it on");
    let Some(Outcome::Appended(appended)) = reply.into_inner().outcome else {
        panic!("the append has no condition");
    };
    assert_eq!((appended.first, appended.next), (1, 2));
}

#[tokio::test]
async fn a_server_reaches_a_database_that_accepts_only_tls() {
    let pki = Pki::new();
    let mut fixture = Fixture::without_servers("database-tls", Access::open()).await;
    fixture.encrypt_database(&pki).await;

    // As with libpq, a URL that says nothing about TLS takes it where the database offers it.
    Store::connect(fixture.database_url())
        .await
        .expect("the store opens over TLS");

    fixture.add_server().await;
    fixture.context("orders").await;
    let mut client = EventStoreClient::new(fixture.channel_to(0, "orders").await);
    client
        .append_event(tokio_stream::iter(vec![event("encrypted", 1)]))
        .await
        .expect("the append is stored");
    assert_eq!(
        client
            .get_last_token(GetLastTokenRequest {})
            .await
            .unwrap()
            .into_inner()
            .token,
        0
    );
}

#[tokio::test]
async fn the_database_is_verified_as_its_url_says() {
    let pki = Pki::new();
    let mut fixture = Fixture::without_servers("database-verified", Access::open()).await;
    let plain = fixture.database_url().to_owned();
    Store::connect(&format!("{plain}?sslmode=require"))
        .await
        .expect_err("a database without TLS is refused where TLS is required");

    fixture.encrypt_database(&pki).await;
    let url = fixture.database_url();
    let trusting = |authority: &str| {
        let path = pki.path(authority);
        format!("{url}?sslmode=verify-full&sslrootcert={}", path.display())
    };
    Store::connect(&format!("{url}?sslmode=require"))
        .await
        .expect("an encrypted connection does not verify the database unless told to");
    Store::connect(&trusting("nodes-ca.pem"))
        .await
        .expect("the database's certificate is from the authority the URL names");
    Store::connect(&trusting("clients-ca.pem"))
        .await
        .expect_err("the database's certificate is from another authority");
    Store::connect(&format!("{url}?sslmode=verify-full"))
        .await
        .expect_err("the database's certificate is not from a public authority");
}

//! A node asked to stop reports that it does not serve before it stops taking calls, then
//! refuses connections, and stops whether or not its clients leave.
//!
//! Runs a development server (Turso, in memory), so it needs no Docker.

use std::net::{Ipv4Addr, SocketAddr};
use std::time::{Duration, Instant};

use lamport_server::{
    Access, ClientSettings, CommandSettings, Config, Database, Durability, LeaderSettings, Limits, ProcessorSettings,
    QuerySettings, Tls,
};
use lamport_tests::pki::Pki;
use serde_json::Value;
use tokio::net::TcpStream;
use tonic::transport::{Channel, ClientTlsConfig};
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;

/// How long the node reports that it does not serve before it stops.
const SHUTDOWN_DELAY: Duration = Duration::from_secs(2);

/// How long the node then waits for its clients to leave.
const SHUTDOWN_DRAIN: Duration = Duration::from_secs(1);

fn config() -> Config {
    let any_port = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    Config {
        database: Database::Embedded { path: None },
        grpc_addr: any_port,
        http_addr: any_port,
        metrics_addr: any_port,
        node_name: "stopping".to_owned(),
        host_name: "localhost".to_owned(),
        internal_host_name: "localhost".to_owned(),
        internal_grpc_port: None,
        access: Access::open(),
        tls: Tls::default(),
        sso: None,
        processors: ProcessorSettings::default(),
        leaders: LeaderSettings::default(),
        clients: ClientSettings::default(),
        commands: CommandSettings::default(),
        queries: QuerySettings::default(),
        limits: Limits::default(),
        append_durability: Durability::Flushed,
        reclaim: lamport_server::ReclaimSettings::default(),
        shutdown_delay: SHUTDOWN_DELAY,
        shutdown_drain: SHUTDOWN_DRAIN,
    }
}

/// Waits until the node's `GET /health` answers with `status`, and returns its report.
async fn health_until(base: &str, status: u16) -> Value {
    for _ in 0..100 {
        if let Ok(answer) = reqwest::get(format!("{base}/health")).await
            && answer.status().as_u16() == status
        {
            return answer.json().await.expect("the health is JSON");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the health endpoint never answered {status}");
}

/// Waits until the gRPC health service reports the whole node as `wanted`.
async fn grpc_health_until(client: &mut HealthClient<Channel>, wanted: ServingStatus) {
    for _ in 0..100 {
        let request = HealthCheckRequest { service: String::new() };
        if client
            .check(request)
            .await
            .expect("the gRPC health service answers")
            .into_inner()
            .status()
            == wanted
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the gRPC health service never reported {wanted:?}");
}

#[tokio::test]
async fn a_stopping_node_reports_that_it_does_not_serve_before_it_stops() {
    lamport_server::security::tls::install_default_provider();
    let running = lamport_server::start(config()).await.expect("the server starts");
    let base = format!("http://{}", running.http_addr);
    let channel = Channel::from_shared(format!("http://{}", running.grpc_addr))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = HealthClient::new(channel);
    health_until(&base, 200).await;
    grpc_health_until(&mut client, ServingStatus::Serving).await;

    let asked = Instant::now();
    running.stop();
    let report = health_until(&base, 503).await;
    let node = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "node")
        .expect("the report has the node's own check");
    assert_eq!(
        (node["status"].as_str(), node["detail"].as_str()),
        (Some("NOT_SERVING"), Some("stopping"))
    );
    grpc_health_until(&mut client, ServingStatus::NotServing).await;
    assert!(
        asked.elapsed() < SHUTDOWN_DELAY,
        "the node still takes calls while it says so"
    );

    running.wait().await.expect("the server stops cleanly");
    assert!(asked.elapsed() >= SHUTDOWN_DELAY, "the node stops only after the delay");
}

#[tokio::test]
async fn a_node_stops_without_the_clients_that_keep_a_stream_open() {
    lamport_server::security::tls::install_default_provider();
    let running = lamport_server::start(Config {
        shutdown_delay: Duration::ZERO,
        ..config()
    })
    .await
    .expect("the server starts");
    let channel = Channel::from_shared(format!("http://{}", running.grpc_addr))
        .unwrap()
        .connect()
        .await
        .unwrap();
    // Like the stream every Axon client holds, this one ends only when a side gives up.
    let mut stream = HealthClient::new(channel)
        .watch(HealthCheckRequest { service: String::new() })
        .await
        .expect("the stream opens")
        .into_inner();
    stream.message().await.unwrap().expect("the stream reports");

    let asked = Instant::now();
    running.stop();
    let stopped = tokio::time::timeout(SHUTDOWN_DRAIN * 5, running.wait()).await;
    assert!(
        stopped.is_ok(),
        "the node still waits for its client after {:?}",
        asked.elapsed()
    );
    stopped.unwrap().expect("the server stops cleanly");
    assert!(asked.elapsed() >= SHUTDOWN_DRAIN, "the client gets its time to leave");
}

/// Has a node that speaks `tls` drain while `client` keeps a stream open. A client that was told
/// to leave connects anew, to the same address, and must learn there that nobody answers.
async fn refuses_connections_while_it_drains(tls: Tls, client: Option<ClientTlsConfig>) {
    lamport_server::security::tls::install_default_provider();
    let running = lamport_server::start(Config {
        tls,
        shutdown_delay: Duration::ZERO,
        shutdown_drain: Duration::from_secs(60),
        ..config()
    })
    .await
    .expect("the server starts");
    let address = running.grpc_addr;
    let scheme = if client.is_some() { "https" } else { "http" };
    let mut endpoint = Channel::from_shared(format!("{scheme}://{address}")).unwrap();
    if let Some(client) = client {
        endpoint = endpoint.tls_config(client).unwrap();
    }
    let mut stream = HealthClient::new(endpoint.connect().await.unwrap())
        .watch(HealthCheckRequest { service: String::new() })
        .await
        .expect("the stream opens")
        .into_inner();
    stream.message().await.unwrap().expect("the stream reports");
    TcpStream::connect(address)
        .await
        .expect("a running node takes connections");

    running.stop();
    let refused = tokio::time::timeout(Duration::from_secs(5), async {
        while TcpStream::connect(address).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    assert!(refused.await.is_ok(), "a node that drains still takes connections");

    let waiting = running.wait();
    tokio::pin!(waiting);
    let open = tokio::time::timeout(Duration::from_millis(200), &mut waiting).await;
    assert!(open.is_err(), "the node waits for the client that is still there");
    drop(stream);
    tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .expect("the node stops once its client left")
        .expect("the server stops cleanly");
}

#[tokio::test]
async fn a_node_that_drains_refuses_connections() {
    refuses_connections_while_it_drains(Tls::default(), None).await;
}

#[tokio::test]
async fn a_node_that_drains_refuses_connections_over_tls() {
    let pki = Pki::new();
    refuses_connections_while_it_drains(pki.server(false), Some(pki.grpc_client(false))).await;
}

//! The HTTP endpoints and context lifecycle against PostgreSQL.

use lamport_tests as common;

use common::{Fixture, event, subscribe};
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::{GetEventsRequest, GetLastTokenRequest};
use serde_json::Value;
use tokio_stream::StreamExt as _;
use tonic::Code;

async fn contexts(fixture: &Fixture) -> Vec<(String, bool)> {
    let listed: Value = reqwest::get(format!("{}/internal/raft/contexts", fixture.http(0)))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    listed
        .as_array()
        .unwrap()
        .iter()
        .map(|context| {
            (
                context["context"].as_str().unwrap().to_owned(),
                context["dcbContext"].as_bool().unwrap(),
            )
        })
        .collect()
}

#[tokio::test]
async fn contexts_are_managed_over_http() {
    let fixture = Fixture::start().await;
    let client = reqwest::Client::new();
    let base = fixture.http(0);

    assert_eq!(contexts(&fixture).await, [] as [(std::string::String, bool); 0]);
    assert_eq!(
        client
            .post(format!("{base}/v1/context/init"))
            .send()
            .await
            .unwrap()
            .status(),
        202
    );
    assert_eq!(
        client
            .post(format!("{base}/v1/context/init"))
            .send()
            .await
            .unwrap()
            .status(),
        202
    );
    assert_eq!(
        contexts(&fixture).await,
        [("_admin".to_owned(), true), ("default".to_owned(), true)],
        "every context is a DCB context"
    );

    fixture.context("tagged").await;
    assert!(contexts(&fixture).await.contains(&("tagged".to_owned(), true)));

    // A request for a context that stores aggregate events gets a DCB context all the same.
    let asked_for_aggregates = client
        .post(format!("{base}/v1/context"))
        .json(&serde_json::json!({ "context": "aggregates", "dcbContext": false }))
        .send()
        .await
        .unwrap();
    assert_eq!(asked_for_aggregates.status(), 202);
    assert!(contexts(&fixture).await.contains(&("aggregates".to_owned(), true)));

    assert_eq!(
        client
            .delete(format!("{base}/v1/context/tagged"))
            .send()
            .await
            .unwrap()
            .status(),
        202
    );
    assert_eq!(
        client
            .delete(format!("{base}/v1/context/tagged"))
            .send()
            .await
            .unwrap()
            .status(),
        202
    );
    assert!(!contexts(&fixture).await.iter().any(|(name, _)| name == "tagged"));

    let nameless = client
        .post(format!("{base}/v1/context"))
        .json(&serde_json::json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(nameless.status(), 400);
}

#[tokio::test]
async fn a_context_gets_no_name_that_means_something_else() {
    let fixture = Fixture::start().await;
    let client = reqwest::Client::new();
    let create = async |path: &str, request: serde_json::Value| {
        let url = format!("{}{path}", fixture.http(0));
        client.post(url).json(&request).send().await.unwrap().status().as_u16()
    };
    let (long, longest) = ("n".repeat(256), "n".repeat(255));
    // `lamport-system` is what a permission names to give a role in every context.
    for refused in [
        "lamport-system",
        "",
        "with space",
        "with/slash",
        "with:colon",
        "\u{e9}t\u{e9}",
        &long,
    ] {
        for (path, key) in [("/v1/context", "context"), ("/api/v1/contexts", "name")] {
            let named = create(path, serde_json::json!({ key: refused })).await;
            assert_eq!(named, 400, "{path} takes no context {refused:?}");
            if !refused.is_empty() {
                let grouped = serde_json::json!({ key: "orders", "replicationGroup": refused });
                assert_eq!(create(path, grouped).await, 400, "{path} takes no group {refused:?}");
            }
        }
    }
    for name in ["with-dash_and.dot@home", "1st", &longest] {
        assert_eq!(
            create("/v1/context", serde_json::json!({ "context": name })).await,
            202,
            "{name}"
        );
    }
    assert_eq!(contexts(&fixture).await.len(), 3, "nothing else was created");
}

#[tokio::test]
async fn deleting_a_context_discards_its_events_and_ends_its_streams() {
    let fixture = Fixture::start().await;
    let mut store = EventStoreClient::new(fixture.context("orders").await);
    store
        .append_event(tokio_stream::iter(vec![event("a", 1)]))
        .await
        .unwrap();

    let request = GetEventsRequest {
        tracking_token: 1,
        number_of_permits: 10,
        ..GetEventsRequest::default()
    };
    let mut stream = subscribe({
        let mut store = store.clone();
        async move {
            store
                .list_events(tokio_stream::iter(vec![request]).chain(tokio_stream::pending()))
                .await
        }
    });
    stream.assert_quiet().await;

    let client = reqwest::Client::new();
    client
        .delete(format!("{}/v1/context/orders", fixture.http(0)))
        .send()
        .await
        .unwrap();
    assert!(stream.ended().await.is_none(), "the stream ends without a failure");

    let gone = store
        .get_last_token(GetLastTokenRequest {})
        .await
        .expect_err("the context no longer exists");
    assert_eq!(gone.code(), Code::NotFound);
    let rejected = store.append_event(tokio_stream::iter(vec![event("b", 2)])).await;
    assert_eq!(
        rejected
            .expect_err("nothing can be appended to a deleted context")
            .code(),
        Code::NotFound
    );

    let mut recreated = EventStoreClient::new(fixture.context("orders").await);
    assert_eq!(
        recreated
            .get_last_token(GetLastTokenRequest {})
            .await
            .unwrap()
            .into_inner()
            .token,
        -1
    );
}

/// The rows of the events, tags, and snapshots of every context, deleted or not, and the
/// number of deleted contexts still waiting to be reclaimed.
async fn stored_rows(fixture: &Fixture) -> (i64, i64) {
    let rows = fixture
        .in_database(
            "SELECT (SELECT COUNT(*) FROM dcb_events) + (SELECT COUNT(*) FROM dcb_tags) \
             + (SELECT COUNT(*) FROM dcb_snapshots) || ',' || (SELECT COUNT(*) FROM contexts WHERE name IS NULL)",
        )
        .await;
    let (rows, deleted) = rows.split_once(',').expect("two counts");
    (rows.parse().unwrap(), deleted.parse().unwrap())
}

#[tokio::test]
async fn a_deleted_context_is_reclaimed_by_the_servers_while_its_name_is_used_again() {
    let fixture = Fixture::start().await;
    fixture.require_postgres();
    let mut client = EventStoreClient::new(fixture.context("orders").await);
    let events: Vec<_> = (0..250).map(|index| event(&format!("e{index}"), index)).collect();
    client.append_event(tokio_stream::iter(events)).await.unwrap();
    let before = stored_rows(&fixture).await;

    let deleted = reqwest::Client::new()
        .delete(format!("{}/v1/context/orders", fixture.http(0)))
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), 202);
    // The name is free at once; the new context starts empty and is not touched by the
    // removal of the old one's events, which the servers do a batch at a time.
    let mut client = EventStoreClient::new(fixture.context("orders").await);
    assert_eq!(
        client
            .get_last_token(GetLastTokenRequest {})
            .await
            .unwrap()
            .into_inner()
            .token,
        -1
    );
    client
        .append_event(tokio_stream::iter(vec![event("new", 1)]))
        .await
        .unwrap();

    let started = tokio::time::Instant::now();
    loop {
        let (rows, waiting) = stored_rows(&fixture).await;
        if waiting == 0 {
            assert!(rows < before.0, "the old context's rows are gone");
            break;
        }
        assert!(
            started.elapsed() < common::EVENTUALLY,
            "the deleted context is reclaimed"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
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

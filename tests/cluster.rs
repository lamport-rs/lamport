//! Several nodes serving one PostgreSQL database.

use lamport_tests as common;

use std::time::Duration;

use common::{EVENTUALLY, Fixture, event, payload, subscribe};
use lamport_frontend::proto::grpc::control::ClientIdentification;
use lamport_frontend::proto::grpc::control::platform_service_client::PlatformServiceClient;
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::{
    AppendEventsRequest, ConsistencyCondition, Criterion, Event as TaggedBody, StreamEventsRequest, Tag, TaggedEvent,
    TagsAndNamesCriterion,
};
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::{GetEventsRequest, GetLastTokenRequest};
use lamport_persistence::{Change, Store};
use serde_json::Value;
use sqlx::Connection as _;
use tokio_stream::StreamExt as _;

fn from_start() -> impl tokio_stream::Stream<Item = GetEventsRequest> {
    let request = GetEventsRequest {
        tracking_token: 0,
        number_of_permits: 1_000,
        ..GetEventsRequest::default()
    };
    tokio_stream::iter(vec![request]).chain(tokio_stream::pending())
}

#[tokio::test]
async fn a_stream_on_one_node_follows_appends_made_on_another() {
    let mut fixture = Fixture::start().await;
    let other = fixture.add_server().await;
    fixture.context("orders").await;
    let mut writer = EventStoreClient::new(fixture.channel_to(0, "orders").await);
    let mut reader = EventStoreClient::new(fixture.channel_to(other, "orders").await);

    let mut stream = subscribe({
        let mut reader = reader.clone();
        async move { reader.list_events(from_start()).await }
    });
    stream.assert_quiet().await;

    writer
        .append_event(tokio_stream::iter(vec![event("first", 1)]))
        .await
        .unwrap();
    assert_eq!(payload(stream.next().await.event.as_ref().unwrap()), "first");

    reader
        .append_event(tokio_stream::iter(vec![event("second", 2)]))
        .await
        .unwrap();
    let second = stream.next().await;
    assert_eq!(
        (second.token, payload(second.event.as_ref().unwrap())),
        (1, "second".to_owned())
    );
    assert_eq!(
        writer
            .get_last_token(GetLastTokenRequest {})
            .await
            .unwrap()
            .into_inner()
            .token,
        1
    );
}

#[tokio::test]
async fn a_stream_follows_other_nodes_while_the_registration_waits() {
    let mut fixture = Fixture::start().await;
    fixture.context("orders").await;
    let other = fixture.add_server().await;
    // Its own append would wake the stream whatever the relay does.
    let leader = fixture.in_database("SELECT node_id FROM replication_groups WHERE name = 'orders'");
    assert_eq!(leader.await, fixture.node(0));
    let mut writer = EventStoreClient::new(fixture.channel_to(0, "orders").await);
    let mut reader = EventStoreClient::new(fixture.channel_to(other, "orders").await);
    let mut stream = subscribe(async move { reader.list_events(from_start()).await });
    stream.assert_quiet().await;

    let mut held = sqlx::PgConnection::connect(fixture.database_url()).await.unwrap();
    let mut held = held.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM nodes WHERE name = $1 FOR UPDATE")
        .bind(fixture.node(other))
        .execute(&mut *held)
        .await
        .unwrap();
    let waiting =
        "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE 'INSERT INTO nodes%'";
    tokio::time::timeout(EVENTUALLY, async {
        while fixture.in_database(waiting).await != "1" {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the node waits to refresh its registration");

    writer
        .append_event(tokio_stream::iter(vec![event("first", 1)]))
        .await
        .unwrap();
    let first = stream
        .next_within(EVENTUALLY)
        .await
        .expect("the stream hears of the append");
    assert_eq!(payload(first.event.as_ref().unwrap()), "first");
    held.rollback().await.unwrap();
}

#[tokio::test]
async fn deleting_a_context_on_one_node_ends_its_streams_on_every_node() {
    let mut fixture = Fixture::start().await;
    let other = fixture.add_server().await;
    fixture.context("orders").await;
    let mut reader = EventStoreClient::new(fixture.channel_to(other, "orders").await);
    let mut stream = subscribe(async move { reader.list_events(from_start()).await });
    stream.assert_quiet().await;

    reqwest::Client::new()
        .delete(format!("{}/v1/context/orders", fixture.http(0)))
        .send()
        .await
        .unwrap();
    assert!(stream.ended().await.is_none(), "the stream ends without a failure");
}

#[tokio::test]
async fn a_consistency_condition_holds_across_nodes() {
    let mut fixture = Fixture::start().await;
    fixture.add_server().await;
    fixture.add_server().await;
    fixture.context("courses").await;
    let seat = Tag {
        key: b"seat".to_vec(),
        value: b"1".to_vec(),
    };

    let mut observer = DcbEventStoreClient::new(fixture.channel_to(2, "courses").await);
    let mut stream = subscribe(async move { observer.stream(StreamEventsRequest::default()).await });

    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..30 {
        let mut store = DcbEventStoreClient::new(fixture.channel_to(writer % 3, "courses").await);
        let seat = seat.clone();
        writers.spawn(async move {
            let criterion = Criterion {
                tags_and_names: Some(TagsAndNamesCriterion {
                    name: Vec::new(),
                    tag: vec![seat.clone()],
                }),
            };
            let request = AppendEventsRequest {
                condition: Some(ConsistencyCondition {
                    consistency_marker: 0,
                    criterion: vec![criterion],
                }),
                event: vec![TaggedEvent {
                    event: Some(TaggedBody {
                        identifier: format!("w{writer}"),
                        name: "booked".to_owned(),
                        ..TaggedBody::default()
                    }),
                    tag: vec![seat],
                }],
            };
            store.append(tokio_stream::iter(vec![request])).await.is_ok()
        });
    }
    let admitted = writers
        .join_all()
        .await
        .into_iter()
        .filter(|admitted| *admitted)
        .count();
    assert_eq!(admitted, 1);

    assert_eq!(stream.next().await.event.unwrap().sequence, 0);
    stream.assert_quiet().await;
}

#[tokio::test]
async fn every_node_is_listed_and_keeps_clients_on_the_connection_they_have() {
    let mut fixture = Fixture::start().await;
    let other = fixture.add_server().await;

    let mut names = Vec::new();
    for _ in 0..50 {
        let nodes: Value = reqwest::get(format!("{}/v1/public", fixture.http(other)))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        names = nodes
            .as_array()
            .unwrap()
            .iter()
            .map(|node| node["name"].as_str().unwrap().to_owned())
            .collect();
        if names.len() == 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(names, ["node-0", "node-1"]);

    let mut platform = PlatformServiceClient::new(fixture.channel_to(other, "orders").await);
    let info = platform
        .get_platform_server(ClientIdentification::default())
        .await
        .unwrap()
        .into_inner();
    assert!(info.same_connection);
    assert_eq!(info.primary.unwrap().node_name, "node-1");
}

#[tokio::test]
async fn a_persistent_stream_change_is_announced_as_one() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let store = Store::connect(fixture.database_url()).await.unwrap();
    let mut changes = store.changes().await.unwrap();

    store.delete_stream("orders", "invoices").await.unwrap();

    // The context was just created, so the news of its first leader may still come.
    let not_of_leaders = async {
        loop {
            match changes.next().await {
                Change::Leader(_) => {}
                change => break change,
            }
        }
    };
    let change = tokio::time::timeout(EVENTUALLY, not_of_leaders).await.unwrap();
    assert_eq!(change, Change::Stream("orders/invoices".to_owned()));
}

//! Reading streams of events from a replica of the database: a stream follows the replica
//! and misses nothing, and a reader that must see everything written reads the database.

use std::time::Duration;

use lamport_tests as common;

use common::native::{Events, client, order_event};
use common::{EVENTUALLY, Fixture, QUIET, assert_quiet, event, next, payload, subscribe};
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::{
    AppendEventsRequest, Event as TaggedBody, GetHeadRequest, StreamEventsRequest, TaggedEvent,
};
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::{GetAggregateEventsRequest, GetEventsRequest, GetLastTokenRequest};
use lamport_frontend_native::proto::{AppendRequest, FindRequest, Next, ReadReply, ReadRequest, find_request};
use lamport_persistence::{Database, Store};
use tokio_stream::StreamExt as _;
use tonic::{Code, Streaming};

fn tracking(force_read_from_leader: bool) -> impl tokio_stream::Stream<Item = GetEventsRequest> {
    let request = GetEventsRequest {
        tracking_token: 0,
        number_of_permits: 1_000,
        force_read_from_leader,
        ..GetEventsRequest::default()
    };
    tokio_stream::iter(vec![request]).chain(tokio_stream::pending())
}

fn tagged(name: &str) -> TaggedEvent {
    TaggedEvent {
        event: Some(TaggedBody {
            identifier: name.to_owned(),
            name: name.to_owned(),
            ..TaggedBody::default()
        }),
        tag: Vec::new(),
    }
}

async fn with_replica() -> Fixture {
    let mut fixture = Fixture::without_servers("node", lamport_server::Access::open()).await;
    fixture.add_replica().await;
    fixture.add_server().await;
    // The server made the schema in the database, and the replica shows it a moment later. A
    // test that pauses the replica before that would leave the server without its tables there.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while fixture.in_replica("SELECT to_regclass('contexts') IS NOT NULL").await != "t" {
        assert!(tokio::time::Instant::now() < deadline, "the replica has no schema");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    fixture
}

#[tokio::test]
async fn a_stream_follows_the_replica_and_a_forced_one_the_database() {
    let fixture = with_replica().await;
    let channel = fixture.context("orders").await;
    let mut events = EventStoreClient::new(channel.clone());
    events
        .append_event(tokio_stream::iter(vec![event("first", 1)]))
        .await
        .unwrap();

    let mut from_replica = {
        let mut events = events.clone();
        subscribe(async move { events.list_events(tracking(false)).await })
    };
    let mut from_leader = {
        let mut events = events.clone();
        subscribe(async move { events.list_events(tracking(true)).await })
    };
    assert_eq!(payload(from_replica.next().await.event.as_ref().unwrap()), "first");
    assert_eq!(payload(from_leader.next().await.event.as_ref().unwrap()), "first");

    // While the replica stands still, what is appended reaches only the reader that asked
    // for the leader's events.
    fixture.pause_replica().await;
    events
        .append_event(tokio_stream::iter(vec![event("second", 2)]))
        .await
        .unwrap();
    assert_eq!(payload(from_leader.next().await.event.as_ref().unwrap()), "second");
    from_replica.assert_quiet().await;

    // What decides an append is read from the database: the aggregate's events and the
    // last token are all there.
    let last = events
        .get_last_token(GetLastTokenRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(last.token, 1);

    // Once the replica follows again its stream gets the event, without another append to
    // wake it.
    fixture.resume_replica().await;
    assert_eq!(payload(from_replica.next().await.event.as_ref().unwrap()), "second");
}

#[tokio::test]
async fn a_tagged_stream_that_starts_while_the_replica_is_behind_misses_nothing() {
    let fixture = with_replica().await;
    let channel = fixture.context("orders").await;
    let mut store = DcbEventStoreClient::new(channel);
    let append = |name: &'static str| AppendEventsRequest {
        event: vec![tagged(name)],
        condition: None,
    };
    store.append(tokio_stream::iter(vec![append("first")])).await.unwrap();
    // The replica shows the first event before it stands still.
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    while fixture
        .in_replica("SELECT next_token FROM contexts WHERE name = 'orders'")
        .await
        != "1"
    {
        assert!(tokio::time::Instant::now() < deadline, "the replica does not follow");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    fixture.pause_replica().await;
    store.append(tokio_stream::iter(vec![append("second")])).await.unwrap();
    // The head is the replica's, as a stream's events are.
    let head = store.get_head(GetHeadRequest {}).await.unwrap().into_inner();
    assert_eq!(head.sequence, 1);

    let mut stream = {
        let mut store = store.clone();
        subscribe(async move {
            store
                .stream(StreamEventsRequest {
                    from_sequence: 0,
                    criterion: Vec::new(),
                })
                .await
        })
    };
    let first = stream.next().await.event.unwrap();
    assert_eq!(first.event.unwrap().name, "first");
    tokio::time::sleep(QUIET).await;

    fixture.resume_replica().await;
    let second = stream.next().await.event.unwrap();
    assert_eq!(second.sequence, 1);
    assert_eq!(second.event.unwrap().name, "second");
}

#[tokio::test]
async fn an_aggregate_is_read_from_the_database() {
    let fixture = with_replica().await;
    let channel = fixture.context("orders").await;
    let mut events = EventStoreClient::new(channel);
    fixture.pause_replica().await;
    events
        .append_event(tokio_stream::iter(vec![common::domain_event("placed", "order-1", 0)]))
        .await
        .unwrap();

    let read: Vec<_> = events
        .list_aggregate_events(GetAggregateEventsRequest {
            aggregate_id: "order-1".to_owned(),
            ..GetAggregateEventsRequest::default()
        })
        .await
        .unwrap()
        .into_inner()
        .collect()
        .await;
    assert_eq!(read.len(), 1);
    assert_eq!(payload(read[0].as_ref().unwrap()), "placed");
    fixture.resume_replica().await;
}

#[tokio::test]
async fn a_stream_hears_of_an_append_nobody_announced_before_it_started() {
    let mut fixture = with_replica().await;
    let channel = fixture.context("orders").await;
    EventStoreClient::new(channel)
        .append_event(tokio_stream::iter(vec![event("first", 1)]))
        .await
        .unwrap();
    // A node that appended nothing, and so knows of the context only what it reads.
    let reading = fixture.add_server().await;
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    while fixture
        .in_replica("SELECT next_token FROM contexts WHERE name = 'orders'")
        .await
        != "1"
    {
        assert!(tokio::time::Instant::now() < deadline, "the replica does not follow");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Whether or not a stream watched the context here before.
    let mut events = EventStoreClient::new(fixture.channel_to(reading, "orders").await);
    let mut earlier = {
        let mut events = events.clone();
        subscribe(async move { events.list_events(tracking(false)).await })
    };
    assert_eq!(earlier.next().await.token, 0);
    earlier.close();

    // An append whose announcement was lost while the replica is behind.
    fixture.pause_replica().await;
    fixture
        .in_database(
            "INSERT INTO dcb_events (context_id, sequence, timestamp, name, body, tag_keys, tag_values) \
             SELECT context_id, 1, timestamp, name, body, tag_keys, tag_values FROM dcb_events \
             WHERE context_id = (SELECT id FROM contexts WHERE name = 'orders') AND sequence = 0; \
             UPDATE contexts SET next_token = 2 WHERE name = 'orders'",
        )
        .await;
    let mut stream = subscribe(async move { events.list_events(tracking(false)).await });
    assert_eq!(stream.next().await.token, 0);
    stream.assert_quiet().await;

    fixture.resume_replica().await;
    assert_eq!(stream.next().await.token, 1);
}

/// Follows `orders` over Lamport's own protocol, from the position `from` on.
async fn follow(client: &mut Events, from: i64) -> Result<Streaming<ReadReply>, tonic::Status> {
    let request = ReadRequest {
        from,
        follow: true,
        ..ReadRequest::default()
    };
    client.read(request).await.map(tonic::Response::into_inner)
}

/// The positions of the events of `reply`, and how far its reader has come.
fn shown(reply: &ReadReply) -> (Vec<i64>, Option<i64>) {
    (reply.events.iter().map(|event| event.position).collect(), reply.next)
}

#[tokio::test]
async fn the_newest_event_and_the_head_come_from_the_database() {
    let mut fixture = with_replica().await;
    fixture.context("orders").await;
    let mut writer = client(&fixture, 0, "orders").await;
    let append = AppendRequest {
        events: vec![order_event("Placed", "1")],
        ..AppendRequest::default()
    };
    // Stored by the only node, which leads the context from then on.
    writer.append(append.clone()).await.unwrap();
    let second = fixture.add_server().await;
    let mut reader = client(&fixture, second, "orders").await;
    fixture.pause_replica().await;
    writer.append(append).await.unwrap();

    // A condition starts there: from the replica, it would be broken again and again.
    let newest = ReadRequest {
        backward: true,
        limit: 1,
        ..ReadRequest::default()
    };
    let mut replies = reader.read(newest).await.unwrap().into_inner();
    assert_eq!(shown(&next(&mut replies).await), (vec![1], Some(2)));
    for of in [find_request::Of::Next(Next {}), find_request::Of::Time(i64::MAX)] {
        let found = reader.find(FindRequest { of: Some(of) }).await.unwrap();
        assert_eq!(found.into_inner().position, 2);
    }
    fixture.resume_replica().await;
}

#[tokio::test]
async fn a_follower_waits_for_a_replica_that_is_behind_and_misses_nothing() {
    let mut fixture = with_replica().await;
    fixture.context("orders").await;
    let database = Store::connect(fixture.database_url()).await.unwrap();
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    while database
        .context_leader("orders")
        .await
        .unwrap()
        .is_none_or(|leader| leader.node.is_none())
    {
        assert!(tokio::time::Instant::now() < deadline, "the only node leads");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The first node leads, so what is stored is in its memory. The second has only the replica.
    let second = fixture.add_server().await;
    let mut writer = client(&fixture, 0, "orders").await;
    let mut reader = client(&fixture, second, "orders").await;
    let mut append = async || {
        let request = AppendRequest {
            events: vec![order_event("Placed", "1")],
            ..AppendRequest::default()
        };
        writer.append(request).await.unwrap();
    };
    append().await;
    while fixture
        .in_replica("SELECT next_token FROM contexts WHERE name = 'orders'")
        .await
        != "1"
    {
        assert!(tokio::time::Instant::now() < deadline, "the replica does not follow");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    fixture.pause_replica().await;
    append().await;
    let mut early = follow(&mut reader, 0).await.unwrap();
    assert_eq!(shown(&next(&mut early).await), (vec![0], Some(1)));
    // Where the database is and the replica is not: that is not beyond the head.
    let mut late = follow(&mut reader, 2).await.unwrap();
    assert_eq!(shown(&next(&mut late).await), (vec![], Some(2)));
    let refusal = follow(&mut reader, 3).await.expect_err("it is beyond the head");
    assert_eq!(refusal.code(), Code::OutOfRange, "{refusal}");
    append().await;
    assert_quiet(&mut late).await;

    fixture.resume_replica().await;
    let (mut positions, mut end) = (Vec::new(), None);
    while end != Some(3) {
        let (more, next) = shown(&next(&mut early).await);
        positions.extend(more);
        end = next;
    }
    assert_eq!(positions, [1, 2]);
    assert_eq!(shown(&next(&mut late).await), (vec![2], Some(3)));
}

#[tokio::test]
async fn a_context_the_replica_does_not_show_yet_can_be_followed() {
    let fixture = with_replica().await;
    fixture.pause_replica().await;
    fixture.context("orders").await;
    let mut reader = client(&fixture, 0, "orders").await;

    let mut replies = follow(&mut reader, 0).await.expect("the context is there");
    assert_eq!(shown(&next(&mut replies).await), (vec![], Some(0)));
    let refusal = follow(&mut reader, 1).await.expect_err("it is beyond the head");
    assert_eq!(refusal.code(), Code::OutOfRange, "{refusal}");
    let mut nowhere = client(&fixture, 0, "nowhere").await;
    let refusal = follow(&mut nowhere, 0).await.expect_err("there is no such context");
    assert_eq!(refusal.code(), Code::NotFound, "{refusal}");

    fixture.resume_replica().await;
    let request = AppendRequest {
        events: vec![order_event("Placed", "1")],
        ..AppendRequest::default()
    };
    reader.append(request).await.unwrap();
    assert_eq!(shown(&next(&mut replies).await), (vec![0], Some(1)));
}

/// Opens the store of the fixture's database with the replica at `url`, and returns why not.
async fn refused_with_replica(fixture: &Fixture, url: String) -> String {
    Store::open(&Database::Postgres {
        url: fixture.database_url().to_owned(),
        replica_url: Some(url),
        connections: None,
        event_cache: None,
    })
    .await
    .expect_err("the replica is refused")
    .to_string()
}

/// Streams would deliver the events of that database, and event processors handle them.
#[tokio::test]
async fn a_replica_of_the_database_of_another_lamport_is_refused() {
    let fixture = Fixture::without_servers("node", lamport_server::Access::open()).await;
    assert_eq!(fixture.in_database("CREATE DATABASE another").await, "CREATE DATABASE");
    let (server, _) = fixture.database_url().rsplit_once('/').unwrap();
    let another = format!("{server}/another");
    Store::connect(&another).await.unwrap();

    let refusal = refused_with_replica(&fixture, another).await;
    assert!(refusal.contains("shows another database"), "{refusal}");
}

/// Whoever reads why a node does not start has to know which of its databases is meant.
#[tokio::test]
async fn a_node_that_does_not_reach_its_replica_says_which_and_that_it_starts_without() {
    let fixture = Fixture::without_servers("node", lamport_server::Access::open()).await;
    let away = "postgres://postgres:secret@replica.invalid:5433/postgres";

    let refusal = refused_with_replica(&fixture, away.to_owned()).await;
    assert!(refusal.contains("the replica at replica.invalid:5433"), "{refusal}");
    assert!(refusal.contains("Without a replica the node starts"), "{refusal}");
    assert!(!refusal.contains("secret"), "{refusal}");

    let refusal = refused_with_replica(&fixture, "replica".to_owned()).await;
    assert!(refusal.contains("the replica"), "{refusal}");

    let socket = "postgres:///postgres?host=/nowhere/replica";
    let refusal = refused_with_replica(&fixture, socket.to_owned()).await;
    assert!(refusal.contains("the replica at /nowhere/replica"), "{refusal}");
}

/// The pool tries again for 30 seconds, and then says no more than that its time is up.
#[tokio::test]
async fn a_node_whose_replica_is_stopped_says_that_it_takes_no_connection() {
    let fixture = Fixture::without_servers("node", lamport_server::Access::open()).await;

    // Nothing listens on that port.
    let stopped = "postgres://postgres:secret@127.0.0.1:1/postgres";
    let refusal = refused_with_replica(&fixture, stopped.to_owned()).await;
    assert!(refusal.contains("the replica at 127.0.0.1:1:"), "{refusal}");
    assert!(refusal.contains("refused"), "{refusal}");
    assert!(!refusal.contains("pool"), "{refusal}");
}

//! The scenarios of the connector's `EventHandlingIntegrationTest` on a classic context.
//!
//! The connector runs this class against a classic context, one that stores aggregate
//! events. Each test here names the connector scenario it is the classic version of, asserts
//! what the connector's test asserts, and makes the calls the connector makes: its
//! translation of tokens, the permits its buffers ask for, the columns it reads. They pass
//! against Axon Server. `event_handling.rs` holds the same scenarios as a DCB context
//! answers them.
//!
//! Lamport has no classic context yet, so every test is ignored until it has. To run them
//! against Axon Server:
//!
//! ```text
//! LAMPORT_TEST_SERVER=http://localhost:8124,http://localhost:8024 \
//!   cargo test -p lamport-tests --test classic_event_handling -- --ignored
//! ```

use std::collections::BTreeSet;
use std::time::Duration;

use lamport_frontend::proto::grpc::SerializedObject;
use lamport_frontend::proto::grpc::event::event_scheduler_client::EventSchedulerClient;
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::query_events_response::Data;
use lamport_frontend::proto::grpc::event::query_value::Data as Value;
use lamport_frontend::proto::grpc::event::{
    CancelScheduledEventRequest, Event, GetAggregateEventsRequest, GetFirstTokenRequest, GetTokenAtRequest,
    QueryEventsRequest, QueryEventsResponse, ScheduleEventRequest,
};
use lamport_tests::connector::EventStream;
use lamport_tests::{ContextChannel, Proxy, Subscription, Target, subscribe};
use tokio_stream::StreamExt as _;
use tonic::Status;
use uuid::Uuid;

type Store = EventStoreClient<ContextChannel>;

const EVENT_PAYLOAD_ONE: &str = "event1";
const EVENT_PAYLOAD_TWO: &str = "event2";
const SNAPSHOT_PAYLOAD: &str = "snapshot1";
const AGGREGATE_IDENTIFIER: &str = "test";

/// The columns of a row of an ad-hoc query on a classic context, over events and over
/// snapshots alike, in the order Axon Server names them.
const COLUMNS: [&str; 10] = [
    "token",
    "eventIdentifier",
    "aggregateIdentifier",
    "aggregateSequenceNumber",
    "aggregateType",
    "payloadType",
    "payloadRevision",
    "payloadData",
    "timestamp",
    "metaData",
];

/// How long the connector's test waits for the answer to a scheduling call.
const ANSWERED_WITHIN: Duration = Duration::from_secs(1);

fn now() -> i64 {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("the clock is past the epoch");
    i64::try_from(elapsed.as_millis()).expect("the time fits")
}

/// The connector's `MessageFactory.createEvent`.
fn create_event(payload: &str, timestamp: i64) -> Event {
    Event {
        payload: Some(SerializedObject {
            data: payload.as_bytes().to_vec(),
            r#type: "string".to_owned(),
            revision: String::new(),
        }),
        message_identifier: Uuid::new_v4().to_string(),
        timestamp,
        ..Event::default()
    }
}

/// The connector's `MessageFactory.createDomainEvent`.
fn create_domain_event(payload: &str, aggregate: &str, sequence: i64) -> Event {
    Event {
        aggregate_type: "Aggregate".to_owned(),
        aggregate_identifier: aggregate.to_owned(),
        aggregate_sequence_number: sequence,
        ..create_event(payload, now())
    }
}

fn payload(event: &Event) -> String {
    String::from_utf8_lossy(&event.payload.as_ref().expect("the event has a payload").data).into_owned()
}

async fn append(store: &mut Store, events: Vec<Event>) -> Result<bool, Status> {
    store
        .append_event(tokio_stream::iter(events))
        .await
        .map(|confirmation| confirmation.into_inner().success)
}

/// Reads an aggregate the way the connector's `openAggregateStream(id)` does.
fn open_aggregate_stream(store: &Store, aggregate: &str) -> Subscription<Event> {
    let mut store = store.clone();
    let request = GetAggregateEventsRequest {
        aggregate_id: aggregate.to_owned(),
        allow_snapshots: true,
        ..GetAggregateEventsRequest::default()
    };
    subscribe(async move { store.list_aggregate_events(request).await })
}

/// Connector scenario: `EventHandlingIntegrationTest#testCallbackNotifiedOfAvailableEvent`.
///
/// The classic version. It asserts what the DCB version does.
#[tokio::test]
#[ignore = "needs a classic context: parity step 5"]
async fn callback_notified_of_available_event() {
    let target = Target::start_classic().await;
    let reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);

    let mut stream = EventStream::open(&reader, -1, 1000);
    assert_eq!(stream.next_within(Duration::from_millis(100)).await, None);

    assert!(
        append(&mut publisher, vec![create_event("Hello world", now())])
            .await
            .unwrap()
    );

    let available = stream
        .next_within(Duration::from_secs(1))
        .await
        .expect("the event arrives");
    assert_eq!(payload(available.event.as_ref().unwrap()), "Hello world");
}

/// Appends an event of `aggregate1` between two events of no aggregate, in one transaction.
async fn append_around_aggregate_event(store: &mut Store, sequence: i64) -> Result<bool, Status> {
    let events = vec![
        create_event("event0", now()),
        create_domain_event(EVENT_PAYLOAD_ONE, "aggregate1", sequence),
        create_event(EVENT_PAYLOAD_TWO, now()),
    ];
    append(store, events).await
}

/// Connector scenario: `EventHandlingIntegrationTest#testReadAggregateEvents`.
///
/// The classic version. It asserts what the DCB version does.
#[tokio::test]
#[ignore = "needs a classic context: parity step 5"]
async fn read_aggregate_events() {
    let target = Target::start_classic().await;
    let reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);
    append_around_aggregate_event(&mut publisher, 0).await.unwrap();

    let events = open_aggregate_stream(&reader, "aggregate1").drain().await;

    assert_eq!(events.len(), 1);
    assert_eq!(payload(&events[0]), EVENT_PAYLOAD_ONE);
}

/// Connector scenario: `EventHandlingIntegrationTest#testCancelAggregateStream`.
///
/// The classic version. The connector numbers the aggregate's events 0 to 199, one per
/// transaction, and a classic context accepts every one of them: the aggregate's events are
/// numbered from 0, whatever was appended in between. The connector then cancels a read of
/// the aggregate; that the stream stops is its own doing, so this test shows what the server
/// owes it, the numbering and a full read after a read was cancelled.
#[tokio::test]
#[ignore = "needs a classic context: parity step 5"]
async fn cancel_aggregate_stream() {
    let target = Target::start_classic().await;
    let reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);

    for sequence in 0..200 {
        assert!(
            append_around_aggregate_event(&mut publisher, sequence).await.unwrap(),
            "the aggregate's event {sequence} is accepted"
        );
    }

    let mut stream = open_aggregate_stream(&reader, "aggregate1");
    let first = stream.next().await;
    assert_eq!(first.aggregate_sequence_number, 0);
    stream.close();

    // Cancelling a read leaves the server able to serve the aggregate in full.
    let all = open_aggregate_stream(&reader, "aggregate1").drain().await;
    let numbers: Vec<i64> = all.iter().map(|event| event.aggregate_sequence_number).collect();
    assert_eq!(numbers, (0..200).collect::<Vec<i64>>());
}

/// Connector scenario: `EventHandlingIntegrationTest#testReadAggregateEventsAsStream`.
///
/// The classic version. It asserts what the DCB version does.
#[tokio::test]
#[ignore = "needs a classic context: parity step 5"]
async fn read_aggregate_events_as_stream() {
    let target = Target::start_classic().await;
    let reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);
    append_around_aggregate_event(&mut publisher, 0).await.unwrap();

    let payloads: Vec<String> = open_aggregate_stream(&reader, "aggregate1")
        .drain()
        .await
        .iter()
        .map(payload)
        .collect();

    assert_eq!(payloads, [EVENT_PAYLOAD_ONE]);
}

/// Connector scenario: `EventHandlingIntegrationTest#testEventChannelReconnectsAutomatically`.
///
/// The classic version. Reconnecting is the connector's doing. What the server owes it: a
/// stream ends when the connection is cut, nothing is served while it is down, and a new
/// connection reads on.
#[tokio::test]
#[ignore = "needs a classic context: parity step 5"]
async fn event_channel_reconnects_automatically() {
    let target = Target::start_classic().await;
    let proxy = Proxy::start(target.grpc()).await;
    let mut publisher = EventStoreClient::new(target.channel().await);
    assert!(
        append(&mut publisher, vec![create_event(EVENT_PAYLOAD_ONE, now())])
            .await
            .unwrap()
    );

    let reader = EventStoreClient::new(target.channel_through(&proxy.url()).await);
    let mut stream = EventStream::open(&reader, -1, 64);
    stream.next().await;
    proxy.disable();
    assert!(
        stream.ended().await.is_some(),
        "the stream fails when the connection is cut"
    );

    let mut while_down = EventStream::open(&reader, -1, 64);
    assert!(
        while_down.ended().await.is_some(),
        "no stream opens while the connection is down"
    );

    proxy.enable();
    let reader = EventStoreClient::new(target.channel_through(&proxy.url()).await);
    let mut stream = EventStream::open(&reader, -1, 64);
    assert_eq!(payload(stream.next().await.event.as_ref().unwrap()), EVENT_PAYLOAD_ONE);
}

/// Returns whether the connector's scheduling tests run against a server of this version.
/// They are skipped unless it reads as a year (`20[0-9]{2}.*`) or as 4.4 to 4.9
/// (`4\.[4-9].*`).
fn schedules(version: &str) -> bool {
    let bytes = version.as_bytes();
    let a_year = version.starts_with("20") && bytes.len() >= 4 && bytes[2..4].iter().all(u8::is_ascii_digit);
    let four = version.starts_with("4.") && bytes.get(2).is_some_and(|minor| (b'4'..=b'9').contains(minor));
    a_year || four
}

/// Asserts that the server reports a version the connector's scheduling tests run against,
/// which they read from `/actuator/info` the way this does.
async fn assert_version_schedules(target: &Target) {
    let info: serde_json::Value = reqwest::Client::new()
        .get(format!("{}/actuator/info", target.http()))
        .send()
        .await
        .expect("the server answers")
        .json()
        .await
        .expect("the answer is JSON");
    let version = info["app"]["version"].as_str().expect("the server reports its version");
    assert!(
        schedules(version),
        "the connector skips its scheduling tests on version {version}"
    );
}

/// Schedules an event a day ahead, as the connector's two scheduling tests do, and returns
/// the token the server gives for it.
async fn schedule_a_day_ahead(scheduler: &mut EventSchedulerClient<ContextChannel>) -> String {
    let request = ScheduleEventRequest {
        instant: now() + 86_400_000,
        event: Some(create_event("payload", now())),
    };
    let token = tokio::time::timeout(ANSWERED_WITHIN, scheduler.schedule_event(request))
        .await
        .expect("scheduling is answered in time")
        .expect("the event is scheduled")
        .into_inner()
        .token;
    assert!(!token.is_empty(), "the server gives a token for the scheduled event");
    token
}

/// Cancels a scheduled event the way the connector's `cancelSchedule(token)` does, and
/// asserts that the server acknowledges it.
async fn assert_cancels(scheduler: &mut EventSchedulerClient<ContextChannel>, token: String) {
    let cancelled = tokio::time::timeout(
        ANSWERED_WITHIN,
        scheduler.cancel_scheduled_event(CancelScheduledEventRequest { token }),
    )
    .await
    .expect("cancelling is answered in time")
    .expect("the cancellation is taken")
    .into_inner();
    assert!(cancelled.success);
}

/// Connector scenario: `EventHandlingIntegrationTest#testScheduleAndCancel`.
///
/// The classic version. A classic context schedules events: the server gives a token for an
/// event scheduled a day ahead, and acknowledges its cancellation. The DCB version asserts
/// that Lamport refuses.
#[tokio::test]
#[ignore = "needs event scheduling on a classic context: parity step 6"]
async fn schedule_and_cancel() {
    let target = Target::start_classic().await;
    assert_version_schedules(&target).await;
    let mut scheduler = EventSchedulerClient::new(target.channel().await);

    let token = schedule_a_day_ahead(&mut scheduler).await;

    assert_cancels(&mut scheduler, token).await;
}

/// Connector scenario: `EventHandlingIntegrationTest#testCancelUnknownToken`.
///
/// The classic version. The connector's test, whatever its name, does what
/// `testScheduleAndCancel` does: it cancels the token it was just given. This test does
/// that, and then what the name says, with a token the server never gave out, which Axon
/// Server acknowledges as well.
#[tokio::test]
#[ignore = "needs event scheduling on a classic context: parity step 6"]
async fn cancel_unknown_token() {
    let target = Target::start_classic().await;
    assert_version_schedules(&target).await;
    let mut scheduler = EventSchedulerClient::new(target.channel().await);

    let token = schedule_a_day_ahead(&mut scheduler).await;
    assert_cancels(&mut scheduler, token).await;

    assert_cancels(&mut scheduler, Uuid::new_v4().to_string()).await;
}

/// Connector scenario: `EventHandlingIntegrationTest#testSubscribeUsingInitialToken`.
///
/// The classic version. It asserts what the DCB version does.
#[tokio::test]
#[ignore = "needs a classic context: parity step 5"]
async fn subscribe_using_initial_token() {
    let target = Target::start_classic().await;
    let mut reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);
    let events = vec![
        create_event(EVENT_PAYLOAD_ONE, now()),
        create_event(EVENT_PAYLOAD_TWO, now()),
    ];
    append(&mut publisher, events).await.unwrap();

    // The connector reports the first token one lower than the server does.
    let first = reader
        .get_first_token(GetFirstTokenRequest {})
        .await
        .unwrap()
        .into_inner();
    let first_token = first.token.max(0) - 1;
    let mut stream = EventStream::open(&reader, first_token, 10);

    assert_eq!(payload(stream.next().await.event.as_ref().unwrap()), EVENT_PAYLOAD_ONE);
    assert_eq!(payload(stream.next().await.event.as_ref().unwrap()), EVENT_PAYLOAD_TWO);
    stream.assert_quiet().await;
}

/// Connector scenario:
/// `EventHandlingIntegrationTest#testResubscribeUsingReceivedTokenContinuesOnStream`.
///
/// The classic version. It asserts what the DCB version does.
#[tokio::test]
#[ignore = "needs a classic context: parity step 5"]
async fn resubscribe_using_received_token_continues_on_stream() {
    let target = Target::start_classic().await;
    let reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);
    let events = vec![
        create_event(EVENT_PAYLOAD_ONE, now()),
        create_event(EVENT_PAYLOAD_TWO, now()),
    ];
    append(&mut publisher, events).await.unwrap();

    let mut first_stream = EventStream::open(&reader, -1, 10);
    let first = first_stream.next().await;
    assert_eq!(payload(first.event.as_ref().unwrap()), EVENT_PAYLOAD_ONE);
    first_stream.close();

    let mut second_stream = EventStream::open(&reader, first.token, 10);
    let second = second_stream
        .next_within(Duration::from_secs(1))
        .await
        .expect("the stream continues");
    assert_eq!(payload(second.event.as_ref().unwrap()), EVENT_PAYLOAD_TWO);
}

/// Opens an ad-hoc query the way the connector's `queryEvents` and `querySnapshotEvents` do.
fn query(store: &Store, live: bool, snapshots: bool) -> Subscription<QueryEventsResponse> {
    let mut store = store.clone();
    let request = QueryEventsRequest {
        query: String::new(),
        number_of_permits: 100,
        live_events: live,
        query_snapshots: snapshots,
        ..QueryEventsRequest::default()
    };
    subscribe(async move {
        store
            .query_events(tokio_stream::iter(vec![request]).chain(tokio_stream::pending()))
            .await
    })
}

/// Returns the value of the column `payloadData` of a reply, if the reply is a row. This is
/// the column the connector's assertions read. A row without it fails the test, as a row
/// without it fails the connector's.
fn payload_data(reply: &QueryEventsResponse) -> Option<String> {
    let Some(Data::Row(row)) = &reply.data else { return None };
    let value = row.values.get("payloadData").and_then(|value| value.data.as_ref());
    match value {
        Some(Value::TextValue(text)) => Some(text.clone()),
        other => panic!("expected the row to carry payloadData as text, got {other:?} in {row:?}"),
    }
}

/// Returns the column names of a reply, if the reply names the columns.
fn columns(reply: &QueryEventsResponse) -> Option<&[String]> {
    match &reply.data {
        Some(Data::Columns(columns)) => Some(&columns.column),
        _ => None,
    }
}

/// Reads the rows a query sends until it has been silent for half a second, as the
/// connector's tests do.
async fn rows(stream: &mut Subscription<QueryEventsResponse>) -> BTreeSet<String> {
    let mut data = BTreeSet::new();
    while let Some(reply) = stream.next_within(Duration::from_millis(500)).await {
        data.extend(payload_data(&reply));
    }
    data
}

/// Appends two events of one aggregate and a snapshot of it, as the query scenarios do.
async fn append_events_and_a_snapshot(store: &mut Store) {
    let events = vec![
        create_domain_event(EVENT_PAYLOAD_ONE, AGGREGATE_IDENTIFIER, 0),
        create_domain_event(EVENT_PAYLOAD_TWO, AGGREGATE_IDENTIFIER, 1),
    ];
    append(store, events).await.unwrap();
    let stored = store
        .append_snapshot(create_domain_event(SNAPSHOT_PAYLOAD, AGGREGATE_IDENTIFIER, 0))
        .await
        .unwrap()
        .into_inner();
    assert!(stored.success);
}

fn set(values: &[&str]) -> BTreeSet<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

/// Connector scenario: `EventHandlingIntegrationTest#testQueryEvents_WithLive`.
///
/// The classic version. A row's payload is in the column `payloadData`, where the DCB
/// version reads `data`.
#[tokio::test]
#[ignore = "needs a classic context: parity step 5"]
async fn query_events_with_live() {
    let target = Target::start_classic().await;
    let reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);
    append_events_and_a_snapshot(&mut publisher).await;

    let mut results = query(&reader, true, false);
    assert_eq!(rows(&mut results).await, set(&[EVENT_PAYLOAD_ONE, EVENT_PAYLOAD_TWO]));

    append(&mut publisher, vec![create_event("event3", now())])
        .await
        .unwrap();
    let live = results
        .next_within(Duration::from_millis(500))
        .await
        .expect("a live query reports the new event");
    assert_eq!(payload_data(&live).as_deref(), Some("event3"));
    results.assert_quiet().await;
}

/// Connector scenario: `EventHandlingIntegrationTest#testQueryEvents_WithoutLive`.
///
/// The classic version. A row's payload is in the column `payloadData`, where the DCB
/// version reads `data`, and the query names the columns of a classic context first.
#[tokio::test]
#[ignore = "needs a classic context: parity step 5"]
async fn query_events_without_live() {
    let target = Target::start_classic().await;
    let reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);
    append_events_and_a_snapshot(&mut publisher).await;

    let mut results = query(&reader, false, false);
    let replies = results.drain().await;

    assert_eq!(columns(&replies[0]), Some(COLUMNS.map(str::to_owned).as_slice()));
    let data: BTreeSet<String> = replies.iter().filter_map(payload_data).collect();
    assert_eq!(data, set(&[EVENT_PAYLOAD_ONE, EVENT_PAYLOAD_TWO]));
}

/// Connector scenario: `EventHandlingIntegrationTest#testQuerySnapshotEvents_WithLive`.
///
/// The classic version. A live query over the snapshots of a classic context stays open and
/// reports a snapshot appended later, which is what the connector expects. On a DCB context
/// it ends with the stored snapshots.
#[tokio::test]
#[ignore = "needs a classic context: parity step 5"]
async fn query_snapshot_events_with_live() {
    let target = Target::start_classic().await;
    let reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);
    append_events_and_a_snapshot(&mut publisher).await;

    let mut results = query(&reader, true, true);
    assert_eq!(rows(&mut results).await, set(&[SNAPSHOT_PAYLOAD]));

    publisher
        .append_snapshot(create_domain_event("snapshot2", AGGREGATE_IDENTIFIER, 1))
        .await
        .unwrap();
    let live = results
        .next_within(Duration::from_millis(500))
        .await
        .expect("a live query reports the new snapshot");
    assert_eq!(payload_data(&live).as_deref(), Some("snapshot2"));
    results.assert_quiet().await;
}

/// Connector scenario: `EventHandlingIntegrationTest#testQuerySnapshotEvents_WithoutLive`.
///
/// The classic version. A row's payload is in the column `payloadData`, where the DCB
/// version reads `data`, and the query names the columns of a classic context first.
#[tokio::test]
#[ignore = "needs a classic context: parity step 5"]
async fn query_snapshot_events_without_live() {
    let target = Target::start_classic().await;
    let reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);
    append_events_and_a_snapshot(&mut publisher).await;

    let mut results = query(&reader, false, true);
    let replies = results.drain().await;

    assert_eq!(columns(&replies[0]), Some(COLUMNS.map(str::to_owned).as_slice()));
    let data: BTreeSet<String> = replies.iter().filter_map(payload_data).collect();
    assert_eq!(data, set(&[SNAPSHOT_PAYLOAD]));
}

/// Connector scenario: `EventHandlingIntegrationTest#testCreateTokenAt`.
///
/// The classic version. The token at an instant is that of the first event at or after it,
/// so a stream opened there starts with that event, which is what the connector expects. On
/// a DCB context it is the last event at or before the instant.
#[tokio::test]
#[ignore = "needs a classic context: parity step 5"]
async fn create_token_at() {
    let target = Target::start_classic().await;
    let mut store = EventStoreClient::new(target.channel().await);
    let now = now();
    let events = vec![
        create_event(EVENT_PAYLOAD_ONE, now - 1000),
        create_event(EVENT_PAYLOAD_TWO, now - 100),
        create_event("event3", now - 100),
        create_event("event4", now - 100),
        create_event("event5", now - 50),
        create_event("event6", now - 10),
    ];
    append(&mut store, events).await.unwrap();

    let at = store
        .get_token_at(GetTokenAtRequest { instant: now - 100 })
        .await
        .unwrap()
        .into_inner()
        .token;
    assert_eq!(at, 1, "event2 is the first event at that instant");

    // The connector reports the token at an instant one lower than the server does.
    let token = at.max(0) - 1;
    let mut stream = EventStream::open(&store, token, 5);
    for expected in [EVENT_PAYLOAD_TWO, "event3", "event4", "event5", "event6"] {
        let next = stream
            .next_within(Duration::from_secs(1))
            .await
            .expect("the stream has the event");
        assert_eq!(payload(next.event.as_ref().unwrap()), expected);
    }
    stream.assert_quiet().await;
}

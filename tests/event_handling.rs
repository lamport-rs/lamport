//! The scenarios of the connector's `EventHandlingIntegrationTest`, one to one.
//!
//! Each test names the connector scenario it stands for. The connector runs these against a
//! context that stores aggregate events; Lamport has only DCB contexts, so each scenario is
//! held to what the aggregate API does on a DCB context. Where that differs from what the
//! connector's own assertions expect, the test says so.
//!
//! The connector translates tokens on the way: opening a stream at token `t` asks the server
//! for `t + 1`, and the first and last token are reported one lower. The tests make the
//! calls the connector makes.

use std::collections::BTreeSet;
use std::time::Duration;

use lamport_frontend::proto::compat::CONSISTENCY_CONDITION_NOT_MET;
use lamport_frontend::proto::grpc::SerializedObject;
use lamport_frontend::proto::grpc::event::event_scheduler_client::EventSchedulerClient;
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::query_events_response::Data;
use lamport_frontend::proto::grpc::event::query_value::Data as Value;
use lamport_frontend::proto::grpc::event::{
    Event, EventWithToken, GetAggregateEventsRequest, GetEventsRequest, GetFirstTokenRequest, GetTokenAtRequest,
    QueryEventsRequest, QueryEventsResponse, ScheduleEventRequest,
};
use lamport_tests::{ContextChannel, Proxy, Subscription, Target, subscribe};
use tokio_stream::StreamExt as _;
use tonic::{Code, Status};
use uuid::Uuid;

type Store = EventStoreClient<ContextChannel>;

const EVENT_PAYLOAD_ONE: &str = "event1";
const EVENT_PAYLOAD_TWO: &str = "event2";
const SNAPSHOT_PAYLOAD: &str = "snapshot1";
const AGGREGATE_IDENTIFIER: &str = "test";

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

/// Opens an event stream the way the connector's `openStream(token, buffer)` does.
fn open_stream(store: &Store, token: i64, buffer: i64) -> Subscription<EventWithToken> {
    let mut store = store.clone();
    let request = GetEventsRequest {
        tracking_token: token + 1,
        number_of_permits: buffer,
        ..GetEventsRequest::default()
    };
    subscribe(async move {
        store
            .list_events(tokio_stream::iter(vec![request]).chain(tokio_stream::pending()))
            .await
    })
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
#[tokio::test]
async fn callback_notified_of_available_event() {
    let target = Target::start().await;
    let reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);

    let mut stream = open_stream(&reader, -1, 1000);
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
#[tokio::test]
async fn read_aggregate_events() {
    let target = Target::start().await;
    let reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);
    append_around_aggregate_event(&mut publisher, 0).await.unwrap();

    let events = open_aggregate_stream(&reader, "aggregate1").drain().await;

    assert_eq!(events.len(), 1);
    assert_eq!(payload(&events[0]), EVENT_PAYLOAD_ONE);
}

/// Connector scenario: `EventHandlingIntegrationTest#testCancelAggregateStream`.
///
/// The connector numbers the aggregate's events 0 to 199. On a DCB context an aggregate
/// event's sequence number is its global sequence, so the second of those appends names a
/// sequence at which the aggregate already has an event, and is refused. The scenario is
/// kept with sequence numbers a DCB context accepts: each append expects the aggregate's
/// next event at the head.
#[tokio::test]
async fn cancel_aggregate_stream() {
    let target = Target::start().await;
    let reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);

    append_around_aggregate_event(&mut publisher, 0).await.unwrap();
    let as_the_connector_numbers = append_around_aggregate_event(&mut publisher, 1)
        .await
        .expect_err("the aggregate has an event at sequence 1");
    assert_eq!(as_the_connector_numbers.code(), Code::Cancelled);
    assert_eq!(as_the_connector_numbers.message(), CONSISTENCY_CONDITION_NOT_MET);
    for transaction in 1..200 {
        // Three events per transaction, so the head is three times the transaction's number.
        append_around_aggregate_event(&mut publisher, transaction * 3)
            .await
            .unwrap();
    }

    let mut stream = open_aggregate_stream(&reader, "aggregate1");
    let first = stream.next().await;
    assert_eq!(first.aggregate_sequence_number, 1);
    stream.close();

    // Cancelling a read leaves the server able to serve the aggregate in full.
    let all = open_aggregate_stream(&reader, "aggregate1").drain().await;
    assert_eq!(all.len(), 200);
    assert_eq!(all[199].aggregate_sequence_number, 199 * 3 + 1);
}

/// Connector scenario: `EventHandlingIntegrationTest#testReadAggregateEventsAsStream`.
#[tokio::test]
async fn read_aggregate_events_as_stream() {
    let target = Target::start().await;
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
/// Reconnecting is the connector's doing. What the server owes it: a stream ends when the
/// connection is cut, nothing is served while it is down, and a new connection reads on.
#[tokio::test]
async fn event_channel_reconnects_automatically() {
    let target = Target::start().await;
    let proxy = Proxy::start(target.grpc()).await;
    let mut publisher = EventStoreClient::new(target.channel().await);
    assert!(
        append(&mut publisher, vec![create_event(EVENT_PAYLOAD_ONE, now())])
            .await
            .unwrap()
    );

    let reader = EventStoreClient::new(target.channel_through(&proxy.url()).await);
    let mut stream = open_stream(&reader, -1, 64);
    stream.next().await;
    proxy.disable();
    assert!(
        stream.ended().await.is_some(),
        "the stream fails when the connection is cut"
    );

    let mut while_down = open_stream(&reader, -1, 64);
    assert!(
        while_down.ended().await.is_some(),
        "no stream opens while the connection is down"
    );

    proxy.enable();
    let reader = EventStoreClient::new(target.channel_through(&proxy.url()).await);
    let mut stream = open_stream(&reader, -1, 64);
    assert_eq!(payload(stream.next().await.event.as_ref().unwrap()), EVENT_PAYLOAD_ONE);
}

/// Asserts that Lamport offers no event scheduling: the scheduler service is not there.
async fn assert_scheduling_is_not_offered() {
    let target = Target::start().await;
    if !target.in_process() {
        // Another server may schedule events; that is not what Lamport replicates.
        return;
    }
    let mut scheduler = EventSchedulerClient::new(target.channel().await);

    let refused = scheduler
        .schedule_event(ScheduleEventRequest {
            instant: now() + 86_400_000,
            event: Some(create_event("payload", now())),
        })
        .await
        .expect_err("the proxy does not schedule events");

    assert_eq!(refused.code(), Code::Unimplemented);
}

/// Connector scenario: `EventHandlingIntegrationTest#testScheduleAndCancel`.
///
/// Lamport does not schedule events, so the scenario comes down to the refusal.
#[tokio::test]
async fn schedule_and_cancel_is_not_offered() {
    assert_scheduling_is_not_offered().await;
}

/// Connector scenario: `EventHandlingIntegrationTest#testCancelUnknownToken`.
///
/// Lamport does not schedule events, so the scenario comes down to the refusal.
#[tokio::test]
async fn cancel_unknown_token_is_not_offered() {
    assert_scheduling_is_not_offered().await;
}

/// Connector scenario: `EventHandlingIntegrationTest#testSubscribeUsingInitialToken`.
#[tokio::test]
async fn subscribe_using_initial_token() {
    let target = Target::start().await;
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
    let mut stream = open_stream(&reader, first_token, 10);

    assert_eq!(payload(stream.next().await.event.as_ref().unwrap()), EVENT_PAYLOAD_ONE);
    assert_eq!(payload(stream.next().await.event.as_ref().unwrap()), EVENT_PAYLOAD_TWO);
    stream.assert_quiet().await;
}

/// Connector scenario:
/// `EventHandlingIntegrationTest#testResubscribeUsingReceivedTokenContinuesOnStream`.
#[tokio::test]
async fn resubscribe_using_received_token_continues_on_stream() {
    let target = Target::start().await;
    let reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);
    let events = vec![
        create_event(EVENT_PAYLOAD_ONE, now()),
        create_event(EVENT_PAYLOAD_TWO, now()),
    ];
    append(&mut publisher, events).await.unwrap();

    let mut first_stream = open_stream(&reader, -1, 10);
    let first = first_stream.next().await;
    assert_eq!(payload(first.event.as_ref().unwrap()), EVENT_PAYLOAD_ONE);
    first_stream.close();

    let mut second_stream = open_stream(&reader, first.token, 10);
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

/// Returns the value of the `data` column of a reply, if the reply is a row.
///
/// On a DCB context the payload of a row is in the column `data`; the connector's
/// assertions read `payloadData`, the column of a context that stores aggregate events.
fn row_data(reply: &QueryEventsResponse) -> Option<String> {
    let Some(Data::Row(row)) = &reply.data else { return None };
    match row.values.get("data")?.data.as_ref()? {
        Value::TextValue(text) => Some(text.clone()),
        _ => None,
    }
}

/// Reads the rows a query sends until it has been silent for half a second.
async fn rows(stream: &mut Subscription<QueryEventsResponse>) -> BTreeSet<String> {
    let mut data = BTreeSet::new();
    while let Some(reply) = stream.next_within(Duration::from_millis(500)).await {
        data.extend(row_data(&reply));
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
    store
        .append_snapshot(create_domain_event(SNAPSHOT_PAYLOAD, AGGREGATE_IDENTIFIER, 0))
        .await
        .unwrap();
}

fn set(values: &[&str]) -> BTreeSet<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

/// Connector scenario: `EventHandlingIntegrationTest#testQueryEvents_WithLive`.
#[tokio::test]
async fn query_events_with_live() {
    let target = Target::start().await;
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
    assert_eq!(row_data(&live).as_deref(), Some("event3"));
    results.assert_quiet().await;
}

/// Connector scenario: `EventHandlingIntegrationTest#testQueryEvents_WithoutLive`.
#[tokio::test]
async fn query_events_without_live() {
    let target = Target::start().await;
    let reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);
    append_events_and_a_snapshot(&mut publisher).await;

    let mut results = query(&reader, false, false);
    let replies = results.drain().await;

    let data: BTreeSet<String> = replies.iter().filter_map(row_data).collect();
    assert_eq!(data, set(&[EVENT_PAYLOAD_ONE, EVENT_PAYLOAD_TWO]));
}

/// Connector scenario: `EventHandlingIntegrationTest#testQuerySnapshotEvents_WithLive`.
///
/// The connector expects a snapshot appended later to arrive on the open query. A query
/// over the snapshots of a DCB context is not live: it ends with the stored snapshots.
#[tokio::test]
async fn query_snapshot_events_with_live() {
    let target = Target::start().await;
    let reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);
    append_events_and_a_snapshot(&mut publisher).await;

    let mut results = query(&reader, true, true);
    let replies = results.drain().await;

    let data: BTreeSet<String> = replies.iter().filter_map(row_data).collect();
    assert_eq!(data, set(&[SNAPSHOT_PAYLOAD]));
}

/// Connector scenario: `EventHandlingIntegrationTest#testQuerySnapshotEvents_WithoutLive`.
#[tokio::test]
async fn query_snapshot_events_without_live() {
    let target = Target::start().await;
    let reader = EventStoreClient::new(target.channel().await);
    let mut publisher = EventStoreClient::new(target.channel().await);
    append_events_and_a_snapshot(&mut publisher).await;

    let mut results = query(&reader, false, true);
    let replies = results.drain().await;

    let data: BTreeSet<String> = replies.iter().filter_map(row_data).collect();
    assert_eq!(data, set(&[SNAPSHOT_PAYLOAD]));
}

/// Connector scenario: `EventHandlingIntegrationTest#testCreateTokenAt`.
///
/// The connector expects the token at an instant to lead to the first event at or after it.
/// On a DCB context the token at an instant is the sequence of the last event at or before
/// it, so a stream opened there continues with the events after that one.
#[tokio::test]
async fn create_token_at() {
    let target = Target::start().await;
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

    let token = store
        .get_token_at(GetTokenAtRequest { instant: now - 100 })
        .await
        .unwrap()
        .into_inner()
        .token;
    assert_eq!(token, 3, "event4 is the last event at that instant");

    let mut stream = open_stream(&store, token, 5);
    assert_eq!(payload(stream.next().await.event.as_ref().unwrap()), "event5");
    assert_eq!(payload(stream.next().await.event.as_ref().unwrap()), "event6");
    stream.assert_quiet().await;
}

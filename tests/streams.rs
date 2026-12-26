//! Persistent streams against PostgreSQL, on one node and across nodes.

use lamport_tests as common;

use common::{
    ContextChannel, DEATH_NOTICED, EVENTUALLY, Fixture, Proxy, QUIET, assert_ends, assert_quiet, domain_event, drain,
    event, event_of, next,
};
use lamport_frontend::proto::grpc::event::Event;
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::streams::persistent_stream_service_client::PersistentStreamServiceClient;
use lamport_frontend::proto::grpc::streams::reset_stream_configuration::Type as ResetTo;
use lamport_frontend::proto::grpc::streams::stream_request::Request as Action;
use lamport_frontend::proto::grpc::streams::stream_signal::Type as Signal;
use lamport_frontend::proto::grpc::streams::{
    CreateResult, CreateStreamRequest, DeleteStreamRequest, InitializationProperties, ListStreamsRequest, Open,
    ProgressAcknowledgement, Requests, ResetStreamConfiguration, ResetStreamRequest, SegmentError, SequencingPolicy,
    StreamRequest, StreamSignal, StreamStatus, UpdateStreamRequest,
};
use lamport_persistence::{Store, StreamDefinition};
use lamport_server::Access;
use serde_json::json;
use sqlx::Connection as _;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Streaming};

type Client = PersistentStreamServiceClient<ContextChannel>;

const PER_AGGREGATE: &str = "SequentialPerAggregatePolicy";

/// Position a client confirms to say it is done with a segment it was told is closed.
const DONE: i64 = -45;

fn properties(segments: i32, policy: &str, position: i64) -> InitializationProperties {
    InitializationProperties {
        segments,
        initial_position: position,
        sequencing_policy: Some(SequencingPolicy {
            policy_name: policy.to_owned(),
            parameter: Vec::new(),
        }),
        filter: String::new(),
        stream_name: "projection".to_owned(),
    }
}

async fn create(
    client: &mut Client,
    id: &str,
    properties: InitializationProperties,
) -> Result<CreateResult, tonic::Status> {
    let request = CreateStreamRequest {
        stream_id: id.to_owned(),
        initialization_properties: Some(properties),
    };
    client
        .create_stream(request)
        .await
        .map(|response| response.into_inner().result())
}

async fn status(client: &mut Client, id: &str) -> StreamStatus {
    let listed = drain(&mut client.list_streams(ListStreamsRequest {}).await.unwrap().into_inner()).await;
    listed
        .into_iter()
        .find(|status| status.stream_id == id)
        .expect("the stream is listed")
}

/// A connection to a persistent stream as a client drives it.
struct Connection {
    signals: Streaming<StreamSignal>,
    requests: Option<mpsc::Sender<StreamRequest>>,
}

impl Connection {
    async fn open(
        client: &mut Client,
        stream_id: &str,
        client_id: &str,
        create: Option<InitializationProperties>,
    ) -> Self {
        let (requests, inbound) = mpsc::channel(64);
        let open = Open {
            stream_id: stream_id.to_owned(),
            client_id: client_id.to_owned(),
            initialization_properties: create,
        };
        requests
            .send(StreamRequest {
                request: Some(Action::Open(open)),
            })
            .await
            .unwrap();
        let signals = client
            .open_stream(ReceiverStream::new(inbound))
            .await
            .expect("the call opens")
            .into_inner();
        Self {
            signals,
            requests: Some(requests),
        }
    }

    async fn send(&self, action: Action) {
        let requests = self.requests.as_ref().expect("the connection has not hung up");
        requests
            .send(StreamRequest { request: Some(action) })
            .await
            .expect("the request is queued");
    }

    /// Ends the client's side of the call, as a client that is done with the stream does.
    fn hang_up(&mut self) {
        self.requests = None;
    }

    /// Waits for `count` segments to open, grants each `permits`, and returns their numbers.
    async fn opened(&mut self, count: usize, permits: i32) -> Vec<i32> {
        let mut segments = Vec::new();
        while segments.len() < count {
            let signal = next(&mut self.signals).await;
            assert!(
                matches!(signal.r#type, Some(Signal::Open(_))),
                "expected a segment to open, got {signal:?}"
            );
            self.send(Action::Requests(Requests {
                segment: signal.segment,
                requests: permits,
            }))
            .await;
            segments.push(signal.segment);
        }
        segments.sort_unstable();
        segments
    }

    /// Reads `count` events as `(segment, token, payload, replay)`.
    async fn events(&mut self, count: usize) -> Vec<(i32, i64, String, bool)> {
        let mut events = Vec::new();
        while events.len() < count {
            let signal = next(&mut self.signals).await;
            let Some(Signal::Event(delivered)) = signal.r#type else {
                panic!("expected an event, got {signal:?}")
            };
            let stored = delivered.event.expect("an event signal carries the event");
            events.push((
                signal.segment,
                stored.token,
                common::payload(stored.event.as_ref().unwrap()),
                delivered.replay,
            ));
        }
        events
    }

    /// Reads `count` close signals and returns the segments they name.
    async fn closed(&mut self, count: usize) -> Vec<i32> {
        let mut segments = Vec::new();
        while segments.len() < count {
            let signal = next(&mut self.signals).await;
            assert_eq!(signal.r#type, Some(Signal::Closed(true)), "expected a segment to close");
            segments.push(signal.segment);
        }
        segments.sort_unstable();
        segments
    }

    /// Reads on until the call ends, and returns its error if it ends with one.
    async fn ended(&mut self) -> Option<tonic::Status> {
        tokio::time::timeout(EVENTUALLY, async {
            loop {
                match self.signals.message().await {
                    Ok(Some(_)) => {}
                    Ok(None) => return None,
                    Err(error) => return Some(error),
                }
            }
        })
        .await
        .expect("the call ends")
    }

    async fn confirm(&self, segment: i32, position: i64) {
        self.send(Action::AcknowledgeProgress(ProgressAcknowledgement {
            segment,
            position,
        }))
        .await;
    }
}

/// Appends events of three aggregates, interleaved, and returns their payloads in token order.
async fn append_orders(fixture: &Fixture, context: &str, rounds: i64) -> Vec<String> {
    let mut store = EventStoreClient::new(fixture.channel(context).await);
    let mut events: Vec<Event> = Vec::new();
    for round in 0..rounds {
        for aggregate in ["a", "b", "c"] {
            events.push(domain_event(
                &format!("{aggregate}{round}"),
                &format!("order-{aggregate}"),
                round,
            ));
        }
    }
    let payloads = events.iter().map(common::payload).collect();
    store.append_event(tokio_stream::iter(events)).await.unwrap();
    payloads
}

/// Pages end by their size too, and a stream goes on where the page before it ended.
#[tokio::test]
async fn large_events_between_small_ones_are_delivered_once_and_in_order() {
    const COUNT: usize = 40;
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut events = Vec::new();
    for index in 0..COUNT {
        let mut stored = domain_event(&index.to_string(), &format!("order-{}", index % 3), 0);
        if index % 2 == 1 {
            let text = format!("{index} {}", "x".repeat(1024 * 1024));
            stored.payload.as_mut().unwrap().data = text.into_bytes();
        }
        events.push(stored);
    }
    let expected: Vec<(i64, String)> = (0..).zip(events.iter().map(common::payload)).collect();
    let mut store = EventStoreClient::new(channel.clone());
    store.append_event(tokio_stream::iter(events)).await.unwrap();

    let mut client = PersistentStreamServiceClient::new(channel);
    let created = Some(properties(2, PER_AGGREGATE, 0));
    let mut connection = Connection::open(&mut client, "projection", "c", created).await;
    connection.opened(2, 1_000).await;
    let events = connection.events(COUNT).await;
    for number in 0..2 {
        let of_segment = events.iter().filter(|(segment, ..)| *segment == number);
        let tokens: Vec<i64> = of_segment.map(|(_, token, ..)| *token).collect();
        assert!(!tokens.is_empty() && tokens.is_sorted(), "segment {number}: {tokens:?}");
    }
    let mut delivered: Vec<(i64, String)> = events
        .into_iter()
        .map(|(_, token, payload, _)| (token, payload))
        .collect();
    delivered.sort_unstable();
    // Compared without printing them: they are 20 MiB.
    assert!(delivered == expected, "{} events", delivered.len());
}

#[tokio::test]
async fn streams_are_created_once_and_start_where_asked() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    append_orders(&fixture, "orders", 2).await;

    assert_eq!(
        create(&mut client, "tail", properties(2, PER_AGGREGATE, 0))
            .await
            .unwrap(),
        CreateResult::Created
    );
    assert_eq!(
        create(&mut client, "tail", properties(2, PER_AGGREGATE, 0))
            .await
            .unwrap(),
        CreateResult::AlreadyExists
    );
    assert_eq!(
        create(&mut client, "head", properties(1, "SequentialPolicy", -99))
            .await
            .unwrap(),
        CreateResult::Created
    );
    assert_eq!(
        create(&mut client, "third", properties(1, "FullConcurrencyPolicy", 3))
            .await
            .unwrap(),
        CreateResult::Created
    );

    let conflict = create(&mut client, "tail", properties(2, "SequentialPolicy", 0))
        .await
        .expect_err("the policy differs");
    assert_eq!(conflict.code(), Code::Cancelled);
    assert!(
        conflict
            .message()
            .contains("has the sequencing policy SequentialPerAggregatePolicy"),
        "{}",
        conflict.message()
    );
    let unknown = create(&mut client, "odd", properties(1, "NoSuchPolicy", 0))
        .await
        .expect_err("the policy is unknown");
    assert!(
        unknown
            .message()
            .starts_with("the sequencing policy NoSuchPolicy is not one of"),
        "{}",
        unknown.message()
    );
    let mut bad_filter = properties(1, PER_AGGREGATE, 0);
    bad_filter.filter = "nonsense = 1".to_owned();
    assert_eq!(
        create(&mut client, "bad", bad_filter)
            .await
            .expect_err("the filter is invalid")
            .code(),
        Code::Cancelled
    );

    let positions = |status: StreamStatus| {
        status
            .segments
            .iter()
            .map(|segment| segment.position)
            .collect::<Vec<_>>()
    };
    let tail = status(&mut client, "tail").await;
    assert_eq!(
        (
            tail.stream_name.as_str(),
            tail.sequencing_policy.as_ref().unwrap().policy_name.as_str()
        ),
        ("projection", PER_AGGREGATE)
    );
    assert_eq!(positions(tail), [-1, -1]);
    assert_eq!(positions(status(&mut client, "head").await), [5]);
    assert_eq!(positions(status(&mut client, "third").await), [2]);
}

#[tokio::test]
async fn a_connection_receives_each_aggregate_in_order_and_resumes_after_what_it_confirmed() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    let appended = append_orders(&fixture, "orders", 4).await;

    let mut connection = Connection::open(
        &mut client,
        "projection",
        "worker-1",
        Some(properties(3, PER_AGGREGATE, 0)),
    )
    .await;
    assert_eq!(connection.opened(3, 100).await, [0, 1, 2]);
    let delivered = connection.events(12).await;

    let mut tokens: Vec<i64> = delivered.iter().map(|(_, token, _, _)| *token).collect();
    tokens.sort_unstable();
    assert_eq!(
        tokens,
        (0..12).collect::<Vec<_>>(),
        "every event is delivered exactly once"
    );
    assert!(
        delivered
            .iter()
            .all(|(_, token, payload, replay)| *payload == appended[usize::try_from(*token).unwrap()] && !replay)
    );
    for aggregate in ["a", "b", "c"] {
        let of_aggregate: Vec<&(i32, i64, String, bool)> = delivered
            .iter()
            .filter(|(_, _, payload, _)| payload.starts_with(aggregate))
            .collect();
        assert!(
            of_aggregate.iter().all(|(segment, ..)| *segment == of_aggregate[0].0),
            "an aggregate stays in one segment"
        );
        assert!(
            of_aggregate.is_sorted_by_key(|(_, token, ..)| *token),
            "an aggregate's events arrive in order"
        );
    }
    assert_quiet(&mut connection.signals).await;

    // Confirm everything in one segment and nothing in the others, then reconnect.
    let segment = delivered[0].0;
    let last = delivered
        .iter()
        .rfind(|(delivered_in, ..)| *delivered_in == segment)
        .expect("the segment has events")
        .1;
    connection.confirm(segment, last).await;
    connection
        .send(Action::Error(SegmentError {
            segment: (segment + 1) % 3,
            error: "handler failed".to_owned(),
        }))
        .await;
    let listed = loop {
        let listed = status(&mut client, "projection").await;
        if listed.segments.iter().any(|status| !status.error.is_empty()) {
            break listed;
        }
    };
    let confirmed = &listed.segments[usize::try_from(segment).unwrap()];
    assert_eq!((confirmed.position, confirmed.client_id.as_str()), (last, "worker-1"));
    assert_eq!(
        listed.segments[usize::try_from((segment + 1) % 3).unwrap()].error,
        "handler failed"
    );

    connection.hang_up();
    assert_eq!(connection.closed(3).await, [0, 1, 2]);
    assert_ends(&mut connection.signals).await;

    let mut again = Connection::open(&mut client, "projection", "worker-1", None).await;
    again.opened(3, 100).await;
    let expected = delivered
        .iter()
        .filter(|(delivered_in, ..)| *delivered_in != segment)
        .count();
    let redelivered = again.events(expected).await;
    assert!(
        redelivered
            .iter()
            .all(|(redelivered_in, ..)| *redelivered_in != segment),
        "a confirmed segment is not sent again"
    );
    assert_quiet(&mut again.signals).await;

    let mut store = EventStoreClient::new(fixture.channel("orders").await);
    store
        // An aggregate's next event is expected at the head: 12 events are stored.
        .append_event(tokio_stream::iter(vec![domain_event("a4", "order-a", 12)]))
        .await
        .unwrap();
    assert_eq!(again.events(1).await[0].2, "a4");
}

#[tokio::test]
async fn a_segment_is_sent_only_what_it_has_permits_for() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    append_orders(&fixture, "orders", 3).await;

    let mut connection =
        Connection::open(&mut client, "one", "worker", Some(properties(1, "SequentialPolicy", 0))).await;
    connection.opened(1, 2).await;
    assert_eq!(
        connection
            .events(2)
            .await
            .iter()
            .map(|(_, token, ..)| *token)
            .collect::<Vec<_>>(),
        [0, 1]
    );
    assert_quiet(&mut connection.signals).await;
    connection
        .send(Action::Requests(Requests {
            segment: 0,
            requests: 3,
        }))
        .await;
    assert_eq!(
        connection
            .events(3)
            .await
            .iter()
            .map(|(_, token, ..)| *token)
            .collect::<Vec<_>>(),
        [2, 3, 4]
    );
    assert_quiet(&mut connection.signals).await;
}

#[tokio::test]
async fn connections_share_the_segments_even_across_nodes() {
    let mut fixture = Fixture::start().await;
    let other = fixture.add_server().await;
    fixture.context("orders").await;
    let mut here = PersistentStreamServiceClient::new(fixture.channel_to(0, "orders").await);
    let mut there = PersistentStreamServiceClient::new(fixture.channel_to(other, "orders").await);
    create(&mut here, "shared", properties(4, PER_AGGREGATE, 0))
        .await
        .unwrap();

    let mut first = Connection::open(&mut here, "shared", "worker-1", None).await;
    assert_eq!(first.opened(4, 0).await, [0, 1, 2, 3]);

    let mut second = Connection::open(&mut there, "shared", "worker-2", None).await;
    let released = first.closed(2).await;
    let mut taken = second.opened(2, 0).await;
    taken.sort_unstable();
    assert_eq!(
        taken, released,
        "the second connection takes exactly what the first gave up"
    );

    let listed = status(&mut here, "shared").await;
    let mut clients: Vec<&str> = listed
        .segments
        .iter()
        .map(|segment| segment.client_id.as_str())
        .collect();
    clients.sort_unstable();
    assert_eq!(clients, ["worker-1", "worker-1", "worker-2", "worker-2"]);

    second.hang_up();
    second.closed(2).await;
    assert_ends(&mut second.signals).await;
    let mut regained = first.opened(2, 0).await;
    regained.sort_unstable();
    assert_eq!(
        regained, released,
        "the first connection takes the segments back when the second leaves"
    );
}

#[tokio::test]
async fn a_reset_reopens_segments_and_marks_what_was_confirmed_as_replay() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    append_orders(&fixture, "orders", 2).await;

    let mut connection = Connection::open(
        &mut client,
        "replayed",
        "worker",
        Some(properties(1, "SequentialPolicy", 0)),
    )
    .await;
    connection.opened(1, 100).await;
    connection.events(6).await;
    connection.confirm(0, 3).await;
    while status(&mut client, "replayed").await.segments[0].position != 3 {}

    let reset = |to| ResetStreamRequest {
        stream_id: "replayed".to_owned(),
        options: Some(ResetStreamConfiguration { r#type: Some(to) }),
    };
    assert_ends(
        &mut client
            .reset_stream(reset(ResetTo::Tail(())))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert_eq!(connection.closed(1).await, [0]);
    connection.confirm(0, DONE).await;
    connection.opened(1, 100).await;
    let replayed = connection.events(6).await;
    assert_eq!(
        replayed
            .iter()
            .map(|(_, token, _, replay)| (*token, *replay))
            .collect::<Vec<_>>(),
        [(0, true), (1, true), (2, true), (3, true), (4, false), (5, false)]
    );

    assert_ends(
        &mut client
            .reset_stream(reset(ResetTo::Position(4)))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    connection.closed(1).await;
    connection.confirm(0, DONE).await;
    connection.opened(1, 100).await;
    assert_eq!(
        connection
            .events(2)
            .await
            .iter()
            .map(|(_, token, ..)| *token)
            .collect::<Vec<_>>(),
        [4, 5]
    );

    assert_ends(
        &mut client
            .reset_stream(reset(ResetTo::Head(())))
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    connection.closed(1).await;
    connection.confirm(0, DONE).await;
    connection.opened(1, 100).await;
    assert_quiet(&mut connection.signals).await;
    assert_eq!(status(&mut client, "replayed").await.segments[0].position, 5);

    let unknown = ResetStreamRequest {
        stream_id: "nope".to_owned(),
        options: None,
    };
    let rejected = client
        .reset_stream(unknown)
        .await
        .expect_err("the stream does not exist");
    assert_eq!(
        (rejected.code(), rejected.message()),
        (Code::Cancelled, "no persistent stream orders/nope")
    );
}

/// Asks for the reset of a stream to its first event.
async fn reset_to_tail(client: &mut Client, id: &str) {
    let reset = ResetStreamRequest {
        stream_id: id.to_owned(),
        options: Some(ResetStreamConfiguration {
            r#type: Some(ResetTo::Tail(())),
        }),
    };
    assert_ends(&mut client.reset_stream(reset).await.unwrap().into_inner()).await;
}

/// Reports an error for a segment and waits until it shows, which is when the node has taken
/// in everything the connection sent before.
async fn taken_in(client: &mut Client, id: &str, connection: &Connection, segment: i32) -> StreamStatus {
    connection
        .send(Action::Error(SegmentError {
            segment,
            error: "a mark".to_owned(),
        }))
        .await;
    tokio::time::timeout(EVENTUALLY, async {
        loop {
            let listed = status(client, id).await;
            if listed.segments.iter().any(|segment| !segment.error.is_empty()) {
                return listed;
            }
        }
    })
    .await
    .expect("the error shows")
}

/// A client that is at the events of a segment when the stream is reset confirms them later.
#[tokio::test]
async fn a_late_confirmation_does_not_undo_a_reset() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    append_orders(&fixture, "orders", 2).await;
    let sequential = properties(1, "SequentialPolicy", 0);
    let mut connection = Connection::open(&mut client, "replayed", "worker", Some(sequential)).await;
    connection.opened(1, 100).await;
    connection.events(6).await;
    connection.confirm(0, 3).await;
    while status(&mut client, "replayed").await.segments[0].position != 3 {}

    reset_to_tail(&mut client, "replayed").await;
    assert_eq!(connection.closed(1).await, [0]);
    connection.confirm(0, 5).await;
    connection.confirm(0, DONE).await;
    connection.opened(1, 0).await;
    let listed = taken_in(&mut client, "replayed", &connection, 0).await;
    assert_eq!(listed.segments[0].position, -1);

    connection.hang_up();
    connection.closed(1).await;
    assert_ends(&mut connection.signals).await;
    let mut again = Connection::open(&mut client, "replayed", "worker", None).await;
    again.opened(1, 100).await;
    let replayed = again.events(6).await;
    assert_eq!(
        replayed
            .iter()
            .map(|(_, token, _, replay)| (*token, *replay))
            .collect::<Vec<_>>(),
        [(0, true), (1, true), (2, true), (3, true), (4, false), (5, false)]
    );
}

/// What a client confirms names a segment and a position only. If the segment opened again on the
/// call where the client may still be at the events from before the reset, what it confirms of
/// those would undo the reset, and the events after it would never come.
#[tokio::test]
async fn a_client_that_is_late_after_a_reset_has_to_open_its_stream_again() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    append_orders(&fixture, "orders", 2).await;
    let sequential = properties(1, "SequentialPolicy", 0);
    let mut connection = Connection::open(&mut client, "replayed", "worker", Some(sequential)).await;
    connection.opened(1, 100).await;
    connection.events(6).await;
    reset_to_tail(&mut client, "replayed").await;
    assert_eq!(connection.closed(1).await, [0]);

    // 30 seconds for the client, and the time to look.
    let end = tokio::time::timeout(Duration::from_secs(40), connection.signals.message()).await;
    let end = end.expect("the client is not waited for any longer");
    assert_eq!(end.expect_err("the call ends").code(), Code::Unavailable);
    let mut again = Connection::open(&mut client, "replayed", "worker", None).await;
    again.opened(1, 100).await;
    let tokens: Vec<i64> = again.events(6).await.iter().map(|(_, token, ..)| *token).collect();
    assert_eq!(tokens, [0, 1, 2, 3, 4, 5]);
}

/// A stream of two segments that was reset while the client `late` of the server `server` was at
/// their events. It said that it is done with the second and is at the events after the reset,
/// and it was silent about the first for too long, which costs it the call. The connection was told so.
///
/// Returns it with the last event that it was sent of the second segment.
async fn a_client_late_with_one_of_two_segments(fixture: &Fixture, server: usize) -> (Connection, i64) {
    append_orders(fixture, "orders", 10).await;
    let mut client = PersistentStreamServiceClient::new(fixture.channel_to(server, "orders").await);
    let concurrent = properties(2, "FullConcurrencyPolicy", 0);
    let mut late = Connection::open(&mut client, "s", "late", Some(concurrent)).await;
    late.opened(2, 100).await;
    let sent = late.events(30).await;
    reset_to_tail(&mut client, "s").await;
    assert_eq!(late.closed(2).await, [0, 1]);
    late.confirm(1, DONE).await;
    assert_eq!(late.opened(1, 100).await, [1]);
    let of_second = sent.iter().filter(|(segment, ..)| *segment == 1).count();
    let last = late.events(of_second).await.pop().expect("it has events").1;

    // 30 seconds for the client, and the time to look.
    let told = tokio::time::timeout(Duration::from_secs(40), late.signals.message()).await;
    let told = told.expect("the first segment is not waited for any longer");
    let told = told.expect("the call goes on").expect("the call goes on");
    assert_eq!((told.segment, told.r#type), (1, Some(Signal::Closed(true))));
    (late, last)
}

/// Its call has to end, but it is still at the events of its other segments, which nobody else is
/// to have meanwhile.
#[tokio::test]
async fn a_client_that_is_late_with_one_segment_finishes_the_others_first() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    let (mut late, last) = a_client_late_with_one_of_two_segments(&fixture, 0).await;
    let mut other = Connection::open(&mut client, "s", "other", None).await;
    assert_quiet(&mut other.signals).await;

    late.confirm(1, last).await;
    let end = late.ended().await.expect("the stream is still there");
    assert_eq!(end.code(), Code::Unavailable);
    assert_eq!(other.opened(2, 100).await, [0, 1]);
    let listed = status(&mut client, "s").await;
    assert_eq!((listed.segments[0].position, listed.segments[1].position), (-1, last));
}

/// The others wait no longer for the node than its clients have to finish.
#[tokio::test]
async fn a_node_that_stops_waits_no_longer_for_a_client_that_was_late() {
    let mut fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    fixture.drain_for(Duration::from_secs(4));
    let server = fixture.add_server().await;
    let (mut late, _) = a_client_late_with_one_of_two_segments(&fixture, server).await;
    let freed = async {
        let mut other = Connection::open(&mut client, "s", "other", None).await;
        let opened = tokio::time::timeout(Duration::from_secs(6), other.opened(2, 0)).await;
        assert_eq!(opened.expect("the segments are free"), [0, 1]);
        let end = late.ended().await.expect("the stream is still there");
        assert_eq!(end.code(), Code::Unavailable);
    };
    tokio::join!(fixture.stop(server), freed);
}

/// The segments of a stream that was divided anew hold other events than those of the same
/// numbers before, so what is confirmed of the old ones says nothing of them.
#[tokio::test]
async fn a_late_confirmation_does_not_reach_a_stream_that_was_divided_anew() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    append_orders(&fixture, "orders", 2).await;
    let created = Some(properties(2, PER_AGGREGATE, 0));
    let mut connection = Connection::open(&mut client, "divided", "worker", created).await;
    connection.opened(2, 100).await;
    let delivered = connection.events(6).await;

    let update = UpdateStreamRequest {
        stream_id: "divided".to_owned(),
        segments: 3,
        stream_name: String::new(),
    };
    assert_ends(&mut client.update_stream(update).await.unwrap().into_inner()).await;
    assert_eq!(connection.closed(2).await, [0, 1]);
    for (segment, token, ..) in &delivered {
        connection.confirm(*segment, *token).await;
    }
    connection.confirm(0, DONE).await;
    connection.confirm(1, DONE).await;
    assert_eq!(connection.opened(3, 0).await, [0, 1, 2]);
    let listed = taken_in(&mut client, "divided", &connection, 0).await;
    let positions: Vec<i64> = listed.segments.iter().map(|segment| segment.position).collect();
    assert_eq!(positions, [-1, -1, -1]);
}

/// A stream of 4 segments with 40 events, all of which `worker-1` was sent and none of which
/// it confirmed when `worker-2` joins. Returns both, the segments `worker-1` was told are
/// closed, and the last event of each that it was sent.
async fn a_client_joins_one_at_work(
    fixture: &Fixture,
    client: &mut Client,
) -> (Connection, Connection, [(i32, i64); 2]) {
    let mut store = EventStoreClient::new(fixture.channel("orders").await);
    let events: Vec<Event> = (0..40).map(|index| event(&format!("e{index}"), index)).collect();
    store.append_event(tokio_stream::iter(events)).await.unwrap();
    let concurrent = properties(4, "FullConcurrencyPolicy", 0);
    let mut first = Connection::open(client, "shared", "worker-1", Some(concurrent)).await;
    first.opened(4, 100).await;
    let delivered = first.events(40).await;
    let second = Connection::open(client, "shared", "worker-2", None).await;
    let released = first.closed(2).await;
    let with_last = |segment: i32| {
        let last = delivered.iter().rfind(|(of, ..)| *of == segment);
        (segment, last.expect("every segment has events").1)
    };
    (first, second, [with_last(released[0]), with_last(released[1])])
}

#[tokio::test]
async fn a_segment_waits_for_the_client_that_is_still_at_its_events() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    let (first, mut second, [told, confirmed]) = a_client_joins_one_at_work(&fixture, &mut client).await;
    assert_quiet(&mut second.signals).await;

    // One that says it is done hands over what it did not confirm.
    first.confirm(told.0, DONE).await;
    assert_eq!(second.opened(1, 100).await, [told.0]);
    let again = second.events(1).await;
    assert_eq!((again[0].0, again[0].3), (told.0, false));
    while second.events(1).await[0].1 != told.1 {}
    assert_quiet(&mut second.signals).await;

    // One that confirms the last event it was sent is done with the segment too.
    first.confirm(confirmed.0, confirmed.1).await;
    assert_eq!(second.opened(1, 100).await, [confirmed.0]);
    assert_quiet(&mut second.signals).await;
}

#[tokio::test]
async fn a_segment_does_not_wait_for_a_client_that_never_answers() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    let (_first, mut second, released) = a_client_joins_one_at_work(&fixture, &mut client).await;
    assert_quiet(&mut second.signals).await;
    fixture
        .in_database("UPDATE persistent_stream_segments SET closing_since = closing_since - interval '31 s'")
        .await;
    assert_eq!(second.opened(2, 0).await, released.map(|(segment, _)| segment));
}

/// A stream of one segment whose three events a client of a second node was sent and did not
/// confirm. The node waits for its clients for `drain` when it stops.
///
/// Returns the client of the first node, the number of the second, and that connection.
async fn a_client_at_work_on_a_second_node(drain: Duration) -> (Fixture, Client, usize, Connection) {
    let mut fixture = Fixture::start().await;
    let client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    append_orders(&fixture, "orders", 1).await;
    fixture.drain_for(drain);
    let server = fixture.add_server().await;
    let mut second = PersistentStreamServiceClient::new(fixture.channel_to(server, "orders").await);
    let sequential = properties(1, "SequentialPolicy", 0);
    let mut leaving = Connection::open(&mut second, "s", "leaving", Some(sequential)).await;
    leaving.opened(1, 100).await;
    leaving.events(3).await;
    (fixture, client, server, leaving)
}

/// Its client gets the time that the node waits for its clients. Nobody else has its events
/// meanwhile, and what it finishes does not come again.
#[tokio::test]
async fn a_node_that_stops_lets_a_client_finish_before_its_segment_moves() {
    let (mut fixture, mut client, server, mut leaving) =
        a_client_at_work_on_a_second_node(Duration::from_secs(12)).await;
    let finished = async {
        assert_eq!(leaving.closed(1).await, [0]);
        let mut staying = Connection::open(&mut client, "s", "staying", None).await;
        assert_quiet(&mut staying.signals).await;
        leaving.confirm(0, 2).await;
        let end = leaving.ended().await.expect("the stream is still there");
        assert_eq!(end.code(), Code::Unavailable);
        staying
    };
    let ((), mut staying) = tokio::join!(fixture.stop(server), finished);
    assert_eq!(staying.opened(1, 100).await, [0]);
    assert_quiet(&mut staying.signals).await;
}

/// The others need not wait until they take the connections of the node for gone, which is after
/// 10 seconds.
#[tokio::test]
async fn a_node_that_stops_frees_the_segments_of_a_client_that_never_answers() {
    let (mut fixture, mut client, server, mut leaving) =
        a_client_at_work_on_a_second_node(Duration::from_secs(4)).await;
    let freed = async {
        assert_eq!(leaving.closed(1).await, [0]);
        let mut staying = Connection::open(&mut client, "s", "staying", None).await;
        let opened = tokio::time::timeout(Duration::from_secs(6), staying.opened(1, 100)).await;
        assert_eq!(opened.expect("the segment is free"), [0]);
        assert_eq!(staying.events(3).await[0].1, 0);
        let end = leaving.ended().await.expect("the stream is still there");
        assert_eq!(end.code(), Code::Unavailable);
    };
    tokio::join!(fixture.stop(server), freed);
}

/// The time that its clients have runs already.
#[tokio::test]
async fn a_node_that_stops_tells_its_clients_so_while_it_reads() {
    let (mut fixture, server) = one_event_far_from_the_start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.channel("orders").await);
    let mut second = PersistentStreamServiceClient::new(fixture.channel_to(server, "orders").await);
    let mut locked = Locked::events(&fixture).await;
    let mut leaving = Connection::open(&mut second, "s", "leaving", Some(wanted(1))).await;
    leaving.opened(1, 100).await;
    locked.until_waited_for().await;
    let told = async {
        assert_eq!(leaving.closed(1).await, [0]);
        let end = leaving.ended().await.expect("the stream is still there");
        assert_eq!(end.code(), Code::Unavailable);
        let mut staying = Connection::open(&mut client, "s", "staying", None).await;
        let opened = tokio::time::timeout(Duration::from_secs(2), staying.opened(1, 0)).await;
        assert_eq!(opened.expect("the segment is free"), [0]);
    };
    tokio::join!(fixture.stop(server), told);
    locked.release().await;
}

/// A connection is taken for gone when its node does not renew it, not when its client is slow.
#[tokio::test]
async fn a_client_that_reads_slowly_keeps_its_segments() {
    const EVENTS: usize = 256;
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut store = EventStoreClient::new(channel.clone());
    let mut client = PersistentStreamServiceClient::new(channel);
    let mut slow_client = PersistentStreamServiceClient::new(fixture.narrow_channel("orders").await);
    let concurrent = properties(2, "FullConcurrencyPolicy", 0);
    let mut slow = Connection::open(&mut slow_client, "shared", "slow", Some(concurrent)).await;
    slow.opened(2, 0).await;
    let mut other = Connection::open(&mut client, "shared", "other", None).await;
    slow.closed(1).await;
    other.opened(1, 0).await;
    let holders = async |client: &mut Client| {
        let listed = status(client, "shared").await;
        let mut holders: Vec<String> = listed.segments.into_iter().map(|segment| segment.client_id).collect();
        holders.sort_unstable();
        holders
    };
    assert_eq!(holders(&mut client).await, ["other", "slow"]);

    // About 8 MiB for each segment, far more than there is room for on the way to a client.
    let body = "x".repeat(64 * 1_024);
    for start in (0..EVENTS).step_by(32) {
        let events = (start..start + 32).map(|number| event(&format!("{number} {body}"), 0));
        store
            .append_event(tokio_stream::iter(events.collect::<Vec<_>>()))
            .await
            .unwrap();
    }
    let listed = status(&mut client, "shared").await;
    let segment = listed.segments.iter().find(|segment| segment.client_id == "slow");
    let permits = Action::Requests(Requests {
        segment: segment.expect("the slow client has a segment").segment,
        requests: 1_000,
    });
    slow.send(permits).await;
    // Longer than a connection counts for that is not renewed, and than one looks for others.
    tokio::time::sleep(Duration::from_secs(13)).await;
    assert_eq!(holders(&mut client).await, ["other", "slow"]);

    // What it was not sent in the meantime comes once it reads.
    let mut tokens = Vec::new();
    while let Ok(signal) = tokio::time::timeout(QUIET * 4, slow.signals.message()).await {
        let signal = signal.unwrap().expect("the stream goes on");
        let Some(Signal::Event(delivered)) = signal.r#type else {
            panic!("expected an event, got {signal:?}")
        };
        tokens.push(delivered.event.unwrap().token);
    }
    let sent: std::collections::BTreeSet<i64> = tokens.iter().copied().collect();
    assert!(tokens.is_sorted());
    assert_eq!(tokens.len(), sent.len(), "every event is sent once");
    assert!(tokens.len() > 80, "{} events of about 128", tokens.len());
}

/// Its connection lives, since the transport answers for it, but its application takes nothing.
#[tokio::test]
async fn a_client_that_takes_nothing_gives_up_its_segments() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut store = EventStoreClient::new(channel.clone());
    let mut client = PersistentStreamServiceClient::new(channel);
    let mut stuck_client = PersistentStreamServiceClient::new(fixture.narrow_channel("orders").await);
    let concurrent = properties(2, "FullConcurrencyPolicy", 0);
    let mut stuck = Connection::open(&mut stuck_client, "shared", "stuck", Some(concurrent)).await;
    stuck.opened(2, 1_000).await;
    let body = "x".repeat(64 * 1_024);
    for _ in 0..4 {
        let events = (0..32).map(|number| event(&format!("{number} {body}"), 0));
        store
            .append_event(tokio_stream::iter(events.collect::<Vec<_>>()))
            .await
            .unwrap();
    }
    let _other = Connection::open(&mut client, "shared", "other", None).await;
    let taken_over = async {
        while status(&mut client, "shared")
            .await
            .segments
            .iter()
            .any(|segment| segment.client_id != "other")
        {
            tokio::time::sleep(QUIET).await;
        }
    };
    // 30 seconds for the client, and the time to look.
    tokio::time::timeout(Duration::from_secs(40), taken_over)
        .await
        .expect("the other client has the segments");
    let end = stuck.ended().await.expect("the stream is still there");
    assert_eq!(end.code(), Code::Unavailable);
}

/// It takes an event every few seconds. The large one waits until all before it are taken, which
/// is longer than a client may take nothing.
#[tokio::test]
async fn a_client_that_takes_events_keeps_its_segments_while_a_large_one_waits() {
    const SMALLER: usize = 6;
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut store = EventStoreClient::new(channel);
    let sizes = (0..=SMALLER).map(|index| if index < SMALLER { 500_000 } else { 2_100_000 });
    let events: Vec<_> = (0..)
        .zip(sizes.clone())
        .map(|(number, size)| event_of(size, number))
        .collect();
    store.append_event(tokio_stream::iter(events)).await.unwrap();

    let mut client = PersistentStreamServiceClient::new(fixture.narrow_channel("orders").await);
    let one = Some(properties(1, "SequentialPolicy", 0));
    let mut slow = Connection::open(&mut client, "shared", "slow", one).await;
    slow.opened(1, 1_000).await;
    for (token, size) in (0..).zip(sizes) {
        if size < 1_000_000 {
            tokio::time::sleep(Duration::from_secs(9)).await;
        }
        let signal = next(&mut slow.signals).await;
        let Some(Signal::Event(delivered)) = signal.r#type else {
            panic!("expected event {token}, got {:?}", signal.r#type)
        };
        let delivered = delivered.event.unwrap();
        assert_eq!(delivered.token, token);
        assert_eq!(common::payload(&delivered.event.unwrap()).len(), size);
    }
}

/// Its connection waits for the database when the time is up, and its client has read everything
/// long before.
#[tokio::test]
async fn a_client_that_reads_again_in_time_is_not_given_up() {
    // One alone could be kept by chance.
    const STREAMS: usize = 8;
    const EVENTS: usize = 128;
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut store = EventStoreClient::new(channel);
    let body = "x".repeat(64 * 1_024);
    for _ in 0..EVENTS / 32 {
        let events = (0..32).map(|number| event(&format!("{number} {body}"), 0));
        store
            .append_event(tokio_stream::iter(events.collect::<Vec<_>>()))
            .await
            .unwrap();
    }
    let mut connections = Vec::new();
    for number in 0..STREAMS {
        let mut client = PersistentStreamServiceClient::new(fixture.narrow_channel("orders").await);
        let sequential = properties(1, "SequentialPolicy", 0);
        let mut connection = Connection::open(&mut client, &format!("s{number}"), "slow", Some(sequential)).await;
        connection.opened(1, 1_000).await;
        connections.push(connection);
    }
    // Until there is no room for more, and each has noticed.
    tokio::time::sleep(Duration::from_secs(4)).await;
    let mut holder = streams_held(&fixture).await;
    let read = connections.into_iter().map(|mut connection| {
        tokio::spawn(async move {
            for _ in 0..EVENTS {
                let signal = connection.signals.message().await?;
                assert!(matches!(
                    signal,
                    Some(StreamSignal {
                        r#type: Some(Signal::Event(_)),
                        ..
                    })
                ));
            }
            Ok::<_, tonic::Status>(connection)
        })
    });
    let read: Vec<_> = read.collect();
    tokio::time::sleep(Duration::from_secs(31)).await;
    sqlx::raw_sql("COMMIT").execute(&mut holder).await.unwrap();
    for read in read {
        let read = tokio::time::timeout(EVENTUALLY, read).await.expect("the rest comes");
        read.unwrap().expect("the call goes on");
    }
}

/// A client that asked for more events than it reads still says what it is done with, and still
/// has to hand segments over.
#[tokio::test]
async fn a_client_is_heard_while_it_reads_nothing() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut store = EventStoreClient::new(channel.clone());
    let mut client = PersistentStreamServiceClient::new(channel);
    let mut busy_client = PersistentStreamServiceClient::new(fixture.narrow_channel("orders").await);
    let concurrent = properties(2, "FullConcurrencyPolicy", 0);
    let mut busy = Connection::open(&mut busy_client, "shared", "busy", Some(concurrent)).await;
    busy.opened(2, 1_000).await;
    // Far more than there is room for on the way to the client.
    let body = "x".repeat(64 * 1_024);
    for _ in 0..4 {
        let events = (0..32).map(|number| event(&format!("{number} {body}"), 0));
        store
            .append_event(tokio_stream::iter(events.collect::<Vec<_>>()))
            .await
            .unwrap();
    }
    let (segment, token, ..) = busy.events(1).await.remove(0);
    tokio::time::sleep(QUIET).await;

    busy.confirm(segment, token).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        let number = usize::try_from(segment).unwrap();
        while status(&mut client, "shared").await.segments[number].position != token {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("what it confirms is stored");
    let mut other = Connection::open(&mut client, "shared", "other", None).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        let closing = "SELECT count(*) FROM persistent_stream_segments WHERE closing_since IS NOT NULL";
        while fixture.in_database(closing).await != "1" {}
    })
    .await
    .expect("a segment is to go to the client that joined");

    // It is told in turn, after the events that it was sent before.
    let closed = loop {
        let signal = next(&mut busy.signals).await;
        match signal.r#type {
            Some(Signal::Event(_)) => {}
            Some(Signal::Closed(true)) => break signal.segment,
            other => panic!("expected an event or a segment to close, got {other:?}"),
        }
    };
    busy.confirm(closed, DONE).await;
    assert_eq!(other.opened(1, 0).await, [closed]);
}

/// Holds the row of every stream, for which each connection waits when it looks at its
/// segments, and with it all that its client says meanwhile.
async fn streams_held(fixture: &Fixture) -> sqlx::PgConnection {
    let mut holder = sqlx::PgConnection::connect(fixture.database_url()).await.unwrap();
    sqlx::raw_sql("BEGIN; SELECT FROM persistent_streams FOR UPDATE")
        .execute(&mut holder)
        .await
        .unwrap();
    tokio::time::timeout(EVENTUALLY, async {
        let waiting = "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE wait_event_type = 'Lock')";
        while !sqlx::query_scalar::<_, bool>(waiting)
            .fetch_one(&mut holder)
            .await
            .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the connection looks at its segments");
    holder
}

/// Stored one by one, the confirmations of a quick client would be behind for good.
#[tokio::test]
async fn confirmations_that_arrived_together_are_stored_once() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    append_orders(&fixture, "orders", 100).await;
    let sequential = properties(1, "SequentialPolicy", 0);
    let mut connection = Connection::open(&mut client, "s", "worker", Some(sequential)).await;
    connection.opened(1, 1_000).await;
    connection.events(300).await;
    fixture
        .in_database(
            "CREATE TABLE stored (position bigint); \
             CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS \
               $$ BEGIN INSERT INTO stored VALUES (NEW.position); RETURN NULL; END $$; \
             CREATE TRIGGER note AFTER UPDATE OF position ON persistent_stream_segments \
               FOR EACH ROW EXECUTE FUNCTION note()",
        )
        .await;

    let mut holder = streams_held(&fixture).await;
    for position in 0..300 {
        connection.confirm(0, position).await;
    }
    tokio::time::sleep(QUIET).await;
    sqlx::raw_sql("COMMIT").execute(&mut holder).await.unwrap();
    tokio::time::timeout(EVENTUALLY, async {
        while status(&mut client, "s").await.segments[0].position != 299 {}
    })
    .await
    .expect("the last one is stored");
    assert_eq!(fixture.in_database("SELECT * FROM stored").await, "299");
}

/// Others take a connection for gone that does not renew its claim, however busy it is with what
/// its client said.
#[tokio::test]
async fn a_connection_keeps_its_claim_while_it_stores_what_its_client_said() {
    const SEGMENTS: i32 = 160;
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    let mut open = async |id: &str, segments: i32| {
        let created = Some(properties(segments * 2, PER_AGGREGATE, 0));
        let count = usize::try_from(segments).unwrap();
        let mut worker = Connection::open(&mut client, id, "worker", created).await;
        worker.opened(count * 2, 0).await;
        let mut other = Connection::open(&mut client, id, "other", None).await;
        let closed = worker.closed(count).await;
        other.opened(count, 0).await;
        let held = (0..segments * 2)
            .filter(|segment| !closed.contains(segment))
            .collect::<Vec<_>>();
        (worker, other, held)
    };
    let (mut confirming, _other, segments) = open("confirming", SEGMENTS).await;
    let (mut failing, _another, failed) = open("failing", 1).await;
    fixture
        .in_database(
            "CREATE FUNCTION take_long() RETURNS trigger LANGUAGE plpgsql AS \
               $$ BEGIN PERFORM pg_sleep(0.1); RETURN NULL; END $$; \
             CREATE TRIGGER take_long BEFORE UPDATE OF position, error ON persistent_stream_segments \
               FOR EACH STATEMENT EXECUTE FUNCTION take_long()",
        )
        .await;
    for number in 0..SEGMENTS {
        confirming.confirm(segments[usize::try_from(number).unwrap()], 0).await;
        let error = format!("error {number}");
        failing
            .send(Action::Error(SegmentError {
                segment: failed[0],
                error,
            }))
            .await;
    }
    // As long as the statements take, and longer than a connection counts for that is not renewed.
    tokio::time::sleep(Duration::from_millis(100) * SEGMENTS.unsigned_abs() + Duration::from_secs(2)).await;
    assert_quiet(&mut confirming.signals).await;
    assert_quiet(&mut failing.signals).await;
}

/// The client is still there, so it must not take the end for the end of its stream.
#[tokio::test]
async fn a_message_that_cannot_be_read_ends_the_call_with_an_error() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    append_orders(&fixture, "orders", 1).await;
    let sequential = properties(1, "SequentialPolicy", 0);
    let mut connection = Connection::open(&mut client, "s", "worker", Some(sequential)).await;
    connection.opened(1, 100).await;
    connection.events(3).await;
    connection.confirm(0, 1).await;
    // More than the server takes in one message.
    let error = "x".repeat(5 * 1_024 * 1_024);
    connection.send(Action::Error(SegmentError { segment: 0, error })).await;
    let end = connection.ended().await.expect("the stream is still there");
    assert_eq!(end.code(), Code::OutOfRange);
    assert_eq!(status(&mut client, "s").await.segments[0].position, 1);
}

/// The transport closes a connection on which too many small messages wait to be read, and with
/// it the calls for the commands and queries of the application.
#[tokio::test]
async fn confirmations_that_wait_to_be_read_do_not_end_the_connection() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    let mut connection = Connection::open(&mut client, "s", "worker", Some(properties(1, PER_AGGREGATE, 0))).await;
    connection.opened(1, 0).await;
    let _holder = streams_held(&fixture).await;
    for position in 0..3_000 {
        connection.confirm(0, position).await;
        // Sent at once, many of them would travel as one.
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_quiet(&mut connection.signals).await;
}

/// A client takes a call that ends without an error for the end of its stream, and never opens
/// it again.
#[tokio::test]
async fn a_connection_that_was_taken_for_gone_ends_with_an_error() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    let mut connection = Connection::open(&mut client, "s", "worker", Some(properties(1, PER_AGGREGATE, 0))).await;
    connection.opened(1, 0).await;

    fixture.in_database("DELETE FROM persistent_stream_connections").await;
    let end = connection.ended().await.expect("the stream is still there");
    assert_eq!(end.code(), Code::Unavailable);

    let mut again = Connection::open(&mut client, "s", "worker", None).await;
    assert_eq!(again.opened(1, 0).await, [0]);
}

/// While the database is away, no connection can say that it is there.
#[tokio::test]
async fn connections_outlast_a_database_that_was_away() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    let mut first = Connection::open(&mut client, "shared", "first", Some(properties(2, PER_AGGREGATE, 0))).await;
    first.opened(2, 0).await;
    let mut second = Connection::open(&mut client, "shared", "second", None).await;
    first.closed(1).await;
    second.opened(1, 0).await;

    let away = "UPDATE persistent_stream_connections SET seen_at = seen_at - interval '15 s'";
    assert_eq!(fixture.in_database(away).await, "UPDATE 2");
    // Long enough for each to look twice.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let there = "SELECT count(*) FROM persistent_stream_connections";
    assert_eq!(fixture.in_database(there).await, "2");
    assert_quiet(&mut first.signals).await;
    assert_quiet(&mut second.signals).await;
}

/// A clock that ran ahead and was set right leaves times that are yet to come.
#[tokio::test]
async fn a_vanished_connection_is_removed_after_the_clock_of_the_database_went_back() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    let mut connection = Connection::open(&mut client, "s", "worker", Some(properties(1, PER_AGGREGATE, 0))).await;
    connection.opened(1, 0).await;
    let ahead = "UPDATE persistent_stream_connections SET seen_at = seen_at + interval '1 h', \
         steady_since = steady_since + interval '1 h'";
    assert_eq!(fixture.in_database(ahead).await, "UPDATE 1");
    let vanished = "INSERT INTO persistent_stream_connections (id, context, stream_id, client_id, seen_at) \
         SELECT 'vanished', context, stream_id, client_id, now() - interval '1 h' FROM persistent_stream_connections";
    assert_eq!(fixture.in_database(vanished).await, "INSERT 0 1");

    let there = "SELECT count(*) FROM persistent_stream_connections WHERE id = 'vanished'";
    let removed = tokio::time::timeout(DEATH_NOTICED, async {
        while fixture.in_database(there).await != "0" {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });
    removed.await.expect("the living connection takes it for gone");
}

/// A connection that ends while the database is away cannot leave its stream then. The client that
/// opens the stream again is not to wait until the others take that connection for gone.
#[tokio::test]
async fn a_connection_that_ended_while_the_database_was_away_keeps_no_segment() {
    let mut fixture = Fixture::without_servers("node", Access::open()).await;
    let relay = Proxy::start(&fixture.database_address()).await;
    fixture.reach_database_through(Some(&relay));
    fixture.add_server().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    let mut connection = Connection::open(&mut client, "s", "worker", Some(properties(1, PER_AGGREGATE, 0))).await;
    connection.opened(1, 0).await;

    relay.disable();
    connection.confirm(0, 0).await;
    let ended = tokio::time::timeout(EVENTUALLY, async {
        while connection.signals.message().await.is_ok() {}
    });
    ended.await.expect("the call ends with an error");
    // Longer than a connection to the database may be idle and still be used without being asked.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    relay.enable();

    let mut again = Connection::open(&mut client, "s", "worker", None).await;
    let opened = tokio::time::timeout(Duration::from_secs(5), again.opened(1, 0)).await;
    assert_eq!(
        opened.ok(),
        Some(vec![0]),
        "the segment is free soon after the database is back"
    );
}

/// Nothing is there to remove, and a database that refuses one refuses the other, for as long as
/// it takes no writes.
#[tokio::test]
async fn a_connection_that_the_database_refused_is_not_removed() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    let mut connection = Connection::open(&mut client, "s", "worker", Some(properties(1, PER_AGGREGATE, 0))).await;
    connection.opened(1, 0).await;
    connection.hang_up();
    let there = "SELECT count(*) FROM persistent_stream_connections";
    tokio::time::timeout(EVENTUALLY, async {
        while fixture.in_database(there).await != "0" {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the connection leaves");
    let mut database = sqlx::PgConnection::connect(fixture.database_url()).await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE removals (); \
         CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS \
           $$ BEGIN RAISE EXCEPTION 'no writes' USING ERRCODE = 'read_only_sql_transaction'; END $$; \
         CREATE FUNCTION count_removal() RETURNS trigger LANGUAGE plpgsql AS \
           $$ BEGIN INSERT INTO removals DEFAULT VALUES; RETURN NULL; END $$; \
         CREATE TRIGGER refuse BEFORE INSERT ON persistent_stream_connections EXECUTE FUNCTION refuse(); \
         CREATE TRIGGER removal AFTER DELETE ON persistent_stream_connections EXECUTE FUNCTION count_removal()",
    )
    .execute(&mut database)
    .await
    .unwrap();

    let mut refused = Connection::open(&mut client, "s", "worker", None).await;
    let refusal = tokio::time::timeout(EVENTUALLY, refused.signals.message())
        .await
        .unwrap();
    refusal.expect_err("the database refused");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(fixture.in_database("SELECT count(*) FROM removals").await, "0");
}

/// Whatever changes the segments of a stream holds the stream's row, or two would wait for each
/// other.
#[tokio::test]
async fn a_connection_leaves_in_turn_with_what_changes_the_segments() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    let mut connection = Connection::open(&mut client, "s", "worker", Some(properties(2, PER_AGGREGATE, 0))).await;
    connection.opened(2, 0).await;
    let mut changing = sqlx::PgConnection::connect(fixture.database_url()).await.unwrap();
    sqlx::raw_sql("BEGIN; SELECT FROM persistent_streams FOR UPDATE")
        .execute(&mut changing)
        .await
        .unwrap();
    connection.hang_up();
    tokio::time::sleep(QUIET * 2).await;
    let there = "SELECT count(*) FROM persistent_stream_connections";
    assert_eq!(fixture.in_database(there).await, "1");
    sqlx::raw_sql("COMMIT").execute(&mut changing).await.unwrap();
    tokio::time::timeout(EVENTUALLY, async {
        while fixture.in_database(there).await != "0" {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the connection leaves");
}

/// A database that failed may come back without its last commits, and other events come to the
/// positions of those it lost.
#[tokio::test]
async fn a_stream_goes_on_with_the_events_there_are_after_the_database_lost_some() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut store = EventStoreClient::new(channel.clone());
    let mut client = PersistentStreamServiceClient::new(channel);
    let first = ["kept", "kept too", "kept as well", "lost", "lost too"].map(|payload| event(payload, 0));
    store.append_event(tokio_stream::iter(first)).await.unwrap();
    let ordered = properties(1, "SequentialPolicy", 0);
    let mut connection = Connection::open(&mut client, "s", "worker", Some(ordered)).await;
    connection.opened(1, 100).await;
    connection.events(5).await;
    connection.confirm(0, 1).await;
    tokio::time::timeout(EVENTUALLY, async {
        while status(&mut client, "s").await.segments[0].position != 1 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the confirmation is stored");

    fixture
        .in_database(
            "DELETE FROM dcb_events WHERE sequence >= 3; UPDATE contexts SET next_token = 3 WHERE name = 'orders'; \
             SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'LISTEN%'",
        )
        .await;
    connection.confirm(0, 4).await;
    assert_eq!(connection.closed(1).await, [0]);
    assert_eq!(connection.opened(1, 100).await, [0]);
    store.append_event(tokio_stream::iter([event("new", 0)])).await.unwrap();
    let events = connection.events(2).await;
    assert_eq!(events[0], (0, 2, "kept as well".to_owned(), false));
    assert_eq!(events[1], (0, 3, "new".to_owned(), false));
}

/// What a client is still at when its segment closes may be gone as well. That it is done with
/// those events says nothing of the ones that came to their positions.
#[tokio::test]
async fn a_client_that_is_done_with_lost_events_does_not_confirm_the_ones_in_their_place() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut store = EventStoreClient::new(channel.clone());
    let mut client = PersistentStreamServiceClient::new(channel);
    let first = ["kept", "lost", "lost too"].map(|payload| event(payload, 0));
    store.append_event(tokio_stream::iter(first)).await.unwrap();
    let ordered = properties(1, "SequentialPolicy", 0);
    let mut connection = Connection::open(&mut client, "s", "worker", Some(ordered)).await;
    connection.opened(1, 100).await;
    connection.events(3).await;
    let reset = ResetStreamRequest {
        stream_id: "s".to_owned(),
        options: None,
    };
    client.reset_stream(reset).await.unwrap();
    assert_eq!(connection.closed(1).await, [0]);

    // The reset is lost with the events.
    fixture
        .in_database(
            "DELETE FROM dcb_events WHERE sequence >= 1; UPDATE contexts SET next_token = 1 WHERE name = 'orders'; \
             UPDATE persistent_stream_segments SET epoch = 0, closing_since = NULL; \
             SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'LISTEN%'",
        )
        .await;
    // The connection looks at its segments, twice at least.
    tokio::time::sleep(Duration::from_millis(4_500)).await;
    let new = ["new", "new too", "newest"].map(|payload| event(payload, 0));
    store.append_event(tokio_stream::iter(new)).await.unwrap();
    connection.confirm(0, 2).await;
    connection.opened(1, 100).await;
    let events = connection.events(4).await;
    let payloads: Vec<&str> = events.iter().map(|(_, _, payload, _)| payload.as_str()).collect();
    assert_eq!(payloads, ["kept", "new", "new too", "newest"]);
}

#[tokio::test]
async fn a_filter_limits_what_a_stream_delivers() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    append_orders(&fixture, "orders", 3).await;

    // An event's aggregate sequence number is its global sequence: b0, b1, b2 are at 1, 4, 7.
    let mut filtered = properties(1, PER_AGGREGATE, 0);
    filtered.filter = r#"aggregateIdentifier = "order-b" and aggregateSequenceNumber >= 4"#.to_owned();
    let mut connection = Connection::open(&mut client, "only-b", "worker", Some(filtered)).await;
    connection.opened(1, 100).await;
    assert_eq!(
        connection
            .events(2)
            .await
            .iter()
            .map(|(_, _, payload, _)| payload.clone())
            .collect::<Vec<_>>(),
        ["b1", "b2"]
    );
    assert_quiet(&mut connection.signals).await;
    assert_eq!(
        status(&mut client, "only-b").await.filter,
        r#"aggregateIdentifier = "order-b" and aggregateSequenceNumber >= 4"#
    );
}

/// Events before the one that a scan is after, in many times the batch it reads.
const PASSED_OVER: i64 = 1_500;

/// Stores [`PASSED_OVER`] events and then one of the aggregate `order-w`, and adds a server
/// that has none of them in memory, so that a scan for that one reads the database.
async fn one_event_far_from_the_start() -> (Fixture, usize) {
    let mut fixture = Fixture::start().await;
    let mut store = EventStoreClient::new(fixture.context("orders").await);
    let passed_over = (0..PASSED_OVER).map(|number| event(&number.to_string(), 0));
    store
        .append_event(tokio_stream::iter(passed_over.collect::<Vec<_>>()))
        .await
        .unwrap();
    let wanted = domain_event("wanted", "order-w", 0);
    store.append_event(tokio_stream::iter(vec![wanted])).await.unwrap();
    let server = fixture.add_server().await;
    (fixture, server)
}

/// A stream that delivers what [`one_event_far_from_the_start`] put there.
fn wanted(segments: i32) -> InitializationProperties {
    InitializationProperties {
        filter: r#"aggregateIdentifier = "order-w""#.to_owned(),
        ..properties(segments, "SequentialPolicy", 0)
    }
}

/// Keeps everyone from reading events until it is dropped.
struct Locked(sqlx::PgConnection);

impl Locked {
    async fn events(fixture: &Fixture) -> Self {
        let mut connection = sqlx::PgConnection::connect(fixture.database_url()).await.unwrap();
        sqlx::raw_sql("BEGIN; LOCK TABLE dcb_events IN ACCESS EXCLUSIVE MODE")
            .execute(&mut connection)
            .await
            .unwrap();
        Self(connection)
    }

    /// Waits until somebody waits to read.
    async fn until_waited_for(&mut self) {
        let waiting = "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted AND relation = 'dcb_events'::regclass)";
        tokio::time::timeout(EVENTUALLY, async {
            while !sqlx::query_scalar::<_, bool>(waiting)
                .fetch_one(&mut self.0)
                .await
                .unwrap()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a scan begins");
    }

    async fn release(mut self) {
        sqlx::raw_sql("COMMIT").execute(&mut self.0).await.unwrap();
    }
}

#[tokio::test]
async fn a_stream_hears_of_a_reset_while_it_scans_for_what_its_filter_matches() {
    let (fixture, server) = one_event_far_from_the_start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.channel_to(server, "orders").await);
    // Holds the other segment on the same node, and so sees when the node hears of the reset.
    let mut witness = Connection::open(&mut client, "scanned", "witness", Some(wanted(2))).await;
    witness.opened(2, 0).await;
    let mut locked = Locked::events(&fixture).await;
    let mut scanning = Connection::open(&mut client, "scanned", "scanning", None).await;
    assert_eq!(witness.closed(1).await, [1]);
    assert_eq!(scanning.opened(1, 100).await, [1]);
    locked.until_waited_for().await;

    let reset = ResetStreamRequest {
        stream_id: "scanned".to_owned(),
        options: Some(ResetStreamConfiguration {
            r#type: Some(ResetTo::Tail(())),
        }),
    };
    assert_ends(&mut client.reset_stream(reset).await.unwrap().into_inner()).await;
    assert_eq!(witness.closed(1).await, [0]);
    locked.release().await;

    let signal = next(&mut scanning.signals).await;
    assert_eq!(signal.r#type, Some(Signal::Closed(true)), "the scan went on to its end");
    // A scan that is looked away from still gets there.
    assert_eq!(scanning.opened(1, 100).await, [1]);
    assert_eq!(scanning.events(1).await[0].1, PASSED_OVER);
}

/// Large events, or a database that is busy, make every read take longer than a turn.
#[tokio::test]
async fn a_stream_gets_on_however_long_its_reads_take() {
    let (fixture, server) = one_event_far_from_the_start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.channel_to(server, "orders").await);
    let everything = properties(1, "SequentialPolicy", 0);
    let mut connection = Connection::open(&mut client, "slow", "worker", Some(everything)).await;
    let mut locked = Locked::events(&fixture).await;
    connection.opened(1, 1_000).await;
    for _ in 0..2 {
        locked.until_waited_for().await;
        let release = async {
            tokio::time::sleep(Duration::from_millis(2_300)).await;
            locked.release().await;
        };
        // In line behind the read that waits, and so before the next.
        (locked, ()) = tokio::join!(Locked::events(&fixture), release);
    }
    assert_eq!(connection.events(1).await[0].1, 0);
}

/// A read that takes long does not make a node look gone.
#[tokio::test]
async fn a_connection_keeps_its_claim_while_it_reads() {
    let (fixture, server) = one_event_far_from_the_start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.channel_to(server, "orders").await);
    let everything = properties(1, "SequentialPolicy", 0);
    let mut connection = Connection::open(&mut client, "slow", "worker", Some(everything)).await;
    let mut locked = Locked::events(&fixture).await;
    connection.opened(1, 1_000).await;
    locked.until_waited_for().await;

    let mut renewed = Vec::new();
    tokio::time::timeout(EVENTUALLY, async {
        while renewed.len() < 3 {
            let seen: f64 =
                sqlx::query_scalar("SELECT EXTRACT(EPOCH FROM seen_at)::float8 FROM persistent_stream_connections")
                    .fetch_one(&mut locked.0)
                    .await
                    .unwrap();
            if renewed.last() != Some(&seen) {
                renewed.push(seen);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the claim is renewed while the read waits");
    locked.release().await;
    assert_eq!(connection.events(1).await[0].1, 0);
}

/// The others are at the events by then.
#[tokio::test]
async fn a_connection_that_was_taken_for_gone_while_it_read_sends_nothing() {
    let (fixture, server) = one_event_far_from_the_start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.channel_to(server, "orders").await);
    let everything = properties(1, "SequentialPolicy", 0);
    let mut first = Connection::open(&mut client, "shared", "first", Some(everything)).await;
    let mut locked = Locked::events(&fixture).await;
    first.opened(1, 1_000).await;
    locked.until_waited_for().await;
    let mut second = Connection::open(&mut client, "shared", "second", None).await;
    fixture
        .in_database("DELETE FROM persistent_stream_connections WHERE client_id = 'first'")
        .await;
    second.opened(1, 0).await;
    locked.release().await;

    assert_eq!(first.closed(1).await, [0]);
    let end = tokio::time::timeout(EVENTUALLY, first.signals.message()).await.unwrap();
    assert_eq!(end.unwrap_err().code(), Code::Unavailable);
}

/// The segment is not the one it read for any more, and may be another client's.
#[tokio::test]
async fn a_connection_sends_nothing_of_a_stream_that_was_divided_anew_while_it_read() {
    let (fixture, server) = one_event_far_from_the_start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.channel_to(server, "orders").await);
    let everything = properties(1, "SequentialPolicy", 0);
    let mut connection = Connection::open(&mut client, "divided", "worker", Some(everything)).await;
    let mut locked = Locked::events(&fixture).await;
    connection.opened(1, 1_000).await;
    locked.until_waited_for().await;
    let update = UpdateStreamRequest {
        stream_id: "divided".to_owned(),
        segments: 2,
        stream_name: String::new(),
    };
    assert_ends(&mut client.update_stream(update).await.unwrap().into_inner()).await;
    // Longer than a turn.
    tokio::time::sleep(Duration::from_millis(2_300)).await;
    locked.release().await;

    assert_eq!(connection.closed(1).await, [0]);
    assert_eq!(connection.opened(2, 0).await, [0, 1]);
}

/// A node has few connections to the database, and a slow client makes room again and again.
#[tokio::test]
async fn a_claim_is_renewed_once_at_a_time_while_its_client_is_slow() {
    const EVENTS: usize = 256;
    let fixture = Fixture::start().await;
    let mut store = EventStoreClient::new(fixture.context("orders").await);
    let body = "x".repeat(64 * 1_024);
    for start in (0..EVENTS).step_by(32) {
        let events = (start..start + 32).map(|number| event(&format!("{number} {body}"), 0));
        store
            .append_event(tokio_stream::iter(events.collect::<Vec<_>>()))
            .await
            .unwrap();
    }
    let mut client = PersistentStreamServiceClient::new(fixture.narrow_channel("orders").await);
    let everything = properties(1, "SequentialPolicy", 0);
    let mut slow = Connection::open(&mut client, "shared", "slow", Some(everything)).await;
    slow.opened(1, 0).await;
    // The next renewal is due while events are sent, which they are for 2 seconds.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mut holder = sqlx::PgConnection::connect(fixture.database_url()).await.unwrap();
    sqlx::raw_sql("BEGIN; SELECT FROM persistent_stream_connections FOR UPDATE")
        .execute(&mut holder)
        .await
        .unwrap();
    slow.send(Action::Requests(Requests {
        segment: 0,
        requests: 1_000,
    }))
    .await;

    let mut tokens = Vec::new();
    let mut most = 0;
    let began = tokio::time::Instant::now();
    while began.elapsed() < Duration::from_secs(3) {
        if let Ok(signal) = tokio::time::timeout(Duration::from_millis(20), slow.signals.message()).await {
            tokens.push(token_of(signal.unwrap().expect("the stream goes on")));
        }
        let waiting: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'")
            .fetch_one(&mut holder)
            .await
            .unwrap();
        most = most.max(waiting);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(most, 1, "renewals under way at the same time");

    sqlx::raw_sql("COMMIT").execute(&mut holder).await.unwrap();
    while tokens.len() < EVENTS {
        tokens.push(token_of(next(&mut slow.signals).await));
    }
    assert!(tokens.into_iter().eq(0..i64::try_from(EVENTS).unwrap()));
}

/// Returns the token of the event that `signal` carries.
fn token_of(signal: StreamSignal) -> i64 {
    let Some(Signal::Event(delivered)) = signal.r#type else {
        panic!("expected an event, got {signal:?}")
    };
    delivered.event.expect("an event signal carries the event").token
}

/// One segment that is far behind does not keep the events of the others back.
#[tokio::test]
async fn the_segments_of_a_connection_take_turns() {
    let mut fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut store = EventStoreClient::new(channel.clone());
    let mut client = PersistentStreamServiceClient::new(channel);

    // Which of the two segments an aggregate is in is seen with a stream of its own.
    let aggregates: Vec<String> = (0..8).map(|number| format!("order-{number}")).collect();
    for aggregate in &aggregates {
        let first = domain_event("first", aggregate, 0);
        store.append_event(tokio_stream::iter(vec![first])).await.unwrap();
    }
    let mut seen = Connection::open(&mut client, "seen", "worker", Some(properties(2, PER_AGGREGATE, 0))).await;
    seen.opened(2, 100).await;
    let segments: Vec<(i32, i64)> = seen
        .events(8)
        .await
        .iter()
        .map(|(segment, token, ..)| (*segment, *token))
        .collect();
    let in_segment = |wanted: i32| {
        let (_, token) = segments
            .iter()
            .find(|(segment, _)| *segment == wanted)
            .expect("both segments have an event");
        aggregates[usize::try_from(*token).unwrap()].clone()
    };
    let (near, far) = (in_segment(1), in_segment(0));

    // After these the segment 1 has its event at once, and the segment 0 after many batches.
    let start = i64::try_from(aggregates.len()).unwrap();
    store
        .append_event(tokio_stream::iter(vec![domain_event("near", &near, start)]))
        .await
        .unwrap();
    let passed_over = (0..PASSED_OVER).map(|number| event(&number.to_string(), 0));
    store
        .append_event(tokio_stream::iter(passed_over.collect::<Vec<_>>()))
        .await
        .unwrap();
    store
        .append_event(tokio_stream::iter(vec![domain_event(
            "far",
            &far,
            start + 1 + PASSED_OVER,
        )]))
        .await
        .unwrap();

    let wanted = InitializationProperties {
        filter: format!(r#"aggregateIdentifier = "{near}" or aggregateIdentifier = "{far}""#),
        ..properties(2, PER_AGGREGATE, start)
    };
    // A server that has none of the events in memory, whose scan for the segment 0 is held
    // until it has the permits for the other.
    let server = fixture.add_server().await;
    let mut client = PersistentStreamServiceClient::new(fixture.channel_to(server, "orders").await);
    let mut locked = Locked::events(&fixture).await;
    let mut connection = Connection::open(&mut client, "turns", "worker", Some(wanted)).await;
    connection.opened(2, 0).await;
    let permits = |segment| Action::Requests(Requests { segment, requests: 100 });
    connection.send(permits(0)).await;
    locked.until_waited_for().await;
    connection.send(permits(1)).await;
    tokio::time::sleep(QUIET).await;
    locked.release().await;

    let delivered = connection.events(2).await;
    assert_eq!(
        delivered.iter().map(|(segment, ..)| *segment).collect::<Vec<_>>(),
        [1, 0]
    );
}

#[tokio::test]
async fn a_stream_takes_in_what_its_client_confirmed_while_it_scans() {
    let (fixture, server) = one_event_far_from_the_start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.channel_to(server, "orders").await);
    let mut locked = Locked::events(&fixture).await;
    let mut scanning = Connection::open(&mut client, "confirmed", "scanning", Some(wanted(1))).await;
    scanning.opened(1, 100).await;
    locked.until_waited_for().await;

    // More than the batches that are left to read.
    for position in 0..50 {
        scanning.confirm(0, position).await;
    }
    tokio::time::sleep(QUIET).await;
    locked.release().await;

    assert_eq!(scanning.events(1).await[0].1, PASSED_OVER);
    assert_eq!(status(&mut client, "confirmed").await.segments[0].position, 49);
}

#[tokio::test]
async fn the_sequencing_policy_decides_how_events_spread_over_segments() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut client = PersistentStreamServiceClient::new(channel.clone());
    let mut store = EventStoreClient::new(channel);
    let events: Vec<Event> = (0..40).map(|index| event(&format!("e{index}"), index)).collect();
    store.append_event(tokio_stream::iter(events)).await.unwrap();

    let mut sequential = Connection::open(
        &mut client,
        "sequential",
        "worker",
        Some(properties(4, "SequentialPolicy", 0)),
    )
    .await;
    sequential.opened(4, 100).await;
    let delivered = sequential.events(40).await;
    assert!(
        delivered.iter().all(|(segment, ..)| *segment == delivered[0].0),
        "one key means one segment"
    );
    assert!(delivered.is_sorted_by_key(|(_, token, ..)| *token));

    let mut concurrent = Connection::open(
        &mut client,
        "concurrent",
        "worker",
        Some(properties(4, "FullConcurrencyPolicy", 0)),
    )
    .await;
    concurrent.opened(4, 100).await;
    let delivered = concurrent.events(40).await;
    let mut used: Vec<i32> = delivered.iter().map(|(segment, ..)| *segment).collect();
    used.sort_unstable();
    used.dedup();
    assert!(used.len() > 1, "independent events spread over the segments");
}

#[tokio::test]
async fn updating_and_deleting_a_stream_reaches_its_connections() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    append_orders(&fixture, "orders", 2).await;

    let mut connection =
        Connection::open(&mut client, "managed", "worker", Some(properties(2, PER_AGGREGATE, 0))).await;
    connection.opened(2, 100).await;
    let delivered = connection.events(6).await;
    for (segment, token, ..) in &delivered {
        connection.confirm(*segment, *token).await;
    }
    while status(&mut client, "managed")
        .await
        .segments
        .iter()
        .map(|segment| segment.position)
        .max()
        != Some(5)
    {}

    let update = UpdateStreamRequest {
        stream_id: "managed".to_owned(),
        segments: 3,
        stream_name: "renamed".to_owned(),
    };
    assert_ends(&mut client.update_stream(update).await.unwrap().into_inner()).await;
    assert_eq!(connection.closed(2).await, [0, 1]);
    assert_eq!(connection.opened(3, 100).await, [0, 1, 2]);
    let listed = status(&mut client, "managed").await;
    assert_eq!((listed.stream_name.as_str(), listed.segments.len()), ("renamed", 3));

    let missing = UpdateStreamRequest {
        stream_id: "nope".to_owned(),
        segments: 2,
        stream_name: String::new(),
    };
    assert_eq!(
        client
            .update_stream(missing)
            .await
            .expect_err("the stream does not exist")
            .code(),
        Code::Cancelled
    );

    assert_ends(
        &mut client
            .delete_stream(DeleteStreamRequest {
                stream_id: "managed".to_owned(),
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    // The connection ends once it has noticed; whatever it still had queued comes first.
    let _remaining = drain(&mut connection.signals).await;
    assert_eq!(
        drain(&mut client.list_streams(ListStreamsRequest {}).await.unwrap().into_inner()).await,
        [] as [lamport_frontend::proto::grpc::streams::StreamStatus; 0]
    );
    assert_ends(
        &mut client
            .delete_stream(DeleteStreamRequest {
                stream_id: "managed".to_owned(),
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await;

    let mut unknown = Connection::open(&mut client, "managed", "worker", None).await;
    let rejected = tokio_stream::StreamExt::next(&mut unknown.signals)
        .await
        .unwrap()
        .expect_err("the stream is gone");
    assert_eq!(
        (rejected.code(), rejected.message()),
        (Code::Cancelled, "no persistent stream orders/managed")
    );
}

/// Lamport's own protocol keeps its subscriptions among the persistent streams, under orders
/// these clients do not know. Served as a persistent stream, one would deliver every event; and
/// a reset or another division by its name alone would undo what its own consumers rely on.
#[tokio::test]
async fn a_subscription_of_lamports_own_protocol_is_listed_and_nothing_else() {
    let fixture = Fixture::start().await;
    let mut client = PersistentStreamServiceClient::new(fixture.context("orders").await);
    append_orders(&fixture, "orders", 2).await;
    let definition = StreamDefinition {
        stream_id: "native".to_owned(),
        name: "native".to_owned(),
        segments: 2,
        policy: "lamport.tag".to_owned(),
        policy_parameters: vec!["order".to_owned()],
        filter: String::new(),
        selection: Some(vec![1]),
    };
    let store = Store::connect(fixture.database_url()).await.unwrap();
    store.create_stream("orders", &definition, 0).await.unwrap();
    let before = status(&mut client, "native").await;
    assert_eq!(before.sequencing_policy.as_ref().unwrap().policy_name, "lamport.tag");
    assert_eq!(before.segments.len(), 2);

    let mut connection = Connection::open(&mut client, "native", "worker", None).await;
    let refused = connection.signals.message().await.expect_err("it is not opened");
    assert_eq!(refused.code(), Code::Cancelled);
    let mut connection = Connection::open(&mut client, "native", "worker", Some(properties(2, PER_AGGREGATE, 0))).await;
    let refused = connection.signals.message().await.expect_err("it is not opened");
    assert_eq!(refused.code(), Code::Cancelled);

    let reset = ResetStreamRequest {
        stream_id: "native".to_owned(),
        options: Some(ResetStreamConfiguration {
            r#type: Some(ResetTo::Head(())),
        }),
    };
    let update = UpdateStreamRequest {
        stream_id: "native".to_owned(),
        segments: 3,
        stream_name: "renamed".to_owned(),
    };
    let delete = DeleteStreamRequest {
        stream_id: "native".to_owned(),
    };
    let reset = client.reset_stream(reset).await.map(drop);
    let update = client.update_stream(update).await.map(drop);
    let delete = client.delete_stream(delete).await.map(drop);
    for answer in [reset, update, delete] {
        assert_eq!(answer.expect_err("it is another protocol's").code(), Code::Cancelled);
    }

    let stream = format!("{}/api/v1/contexts/orders/streams/native", fixture.http(0));
    let http = reqwest::Client::new();
    let reset = http
        .post(format!("{stream}/reset"))
        .json(&json!({ "to": "head" }))
        .send();
    assert_eq!(reset.await.unwrap().status(), 409);
    assert_eq!(http.delete(stream).send().await.unwrap().status(), 409);
    assert_eq!(status(&mut client, "native").await, before);
}

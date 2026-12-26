//! The metrics a node publishes in the Prometheus text format.

use lamport_tests as common;

use std::time::Duration;

use lamport_server::Access;

use common::commands::{self, answer_of, command, dispatch, start};
use common::queries::{self, ask, query};
use common::{EVENTUALLY, Fixture, QUIET, assert_quiet, domain_event, drain, event, event_of, next, take};
use lamport_frontend::metrics::{self as metric, Family};
use lamport_frontend::proto::WRITE_ID_METADATA_KEY;
use lamport_frontend::proto::grpc::command::CommandResponse;
use lamport_frontend::proto::grpc::control::platform_inbound_instruction::Request as Inbound;
use lamport_frontend::proto::grpc::control::platform_service_client::PlatformServiceClient;
use lamport_frontend::proto::grpc::control::{ClientIdentification, PlatformInboundInstruction};
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::{
    AddTagsRequest, AppendEventsRequest, ConsistencyCondition, Criterion, Event as TaggedBody, SourceEventsRequest,
    StreamEventsRequest, Tag, TaggedEvent, TagsAndNamesCriterion,
};
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::event_transformation_service_client::EventTransformationServiceClient;
use lamport_frontend::proto::grpc::event::{
    GetAggregateEventsRequest, GetAggregateSnapshotsRequest, GetEventsRequest, StartTransformationRequest,
};
use lamport_frontend::proto::grpc::query::query_service_client::QueryServiceClient;
use lamport_frontend::proto::grpc::query::{SubscriptionQuery, SubscriptionQueryRequest, subscription_query_request};
use lamport_frontend::proto::grpc::streams::persistent_stream_service_client::PersistentStreamServiceClient;
use lamport_frontend::proto::grpc::streams::stream_request::Request as StreamAction;
use lamport_frontend::proto::grpc::streams::{
    InitializationProperties, Open, ProgressAcknowledgement, Requests, SequencingPolicy, StreamRequest,
};
use tokio::sync::mpsc;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::ReceiverStream;
use tonic::codegen::Service as _;
use tonic::metadata::MetadataValue;

/// Returns the value of the sample with this name whose labels include all of `labels`.
fn sample(scrape: &str, name: &str, labels: &[(&str, &str)]) -> Option<f64> {
    scrape.lines().filter(|line| !line.starts_with('#')).find_map(|line| {
        let (series, value) = line.rsplit_once(' ')?;
        let (series_name, series_labels) = series.split_once('{').unwrap_or((series, ""));
        let matches = series_name == name
            && labels
                .iter()
                .all(|(label, expected)| series_labels.contains(&format!("{label}=\"{expected}\"")));
        if matches { value.parse().ok() } else { None }
    })
}

async fn scrape(fixture: &Fixture) -> String {
    let response = reqwest::get(fixture.metrics(0)).await.expect("the scrape is answered");
    assert!(
        response.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/plain")
    );
    response.text().await.expect("the scrape has a body")
}

/// Scrapes until `ready` holds, for metrics that settle just after the call that causes them.
async fn scrape_until(fixture: &Fixture, ready: impl Fn(&str) -> bool) -> String {
    for _ in 0..100 {
        let scraped = scrape(fixture).await;
        if ready(&scraped) {
            return scraped;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    scrape(fixture).await
}

fn of<'a>(node: &'a str, context: &'a str) -> [(&'static str, &'a str); 2] {
    [(metric::NODE_LABEL, node), (metric::CONTEXT_LABEL, context)]
}

/// Asserts what a family reports for a context after `requests` successful operations
/// that did `units` units of work.
fn assert_family(scrape: &str, node: &str, family: &Family, context: &str, requests: f64, units: f64) {
    let labels = of(node, context);
    assert_eq!(
        sample(scrape, family.active, &labels),
        Some(0.0),
        "{} is idle",
        family.active
    );
    if let Some(count) = family.count {
        assert_eq!(sample(scrape, count, &labels), Some(units), "{count}");
    }
    if let Some(duration) = family.duration {
        assert_eq!(
            sample(scrape, &format!("{duration}_count"), &labels),
            Some(requests),
            "{duration}_count"
        );
        assert!(
            sample(scrape, &format!("{duration}_sum"), &labels).is_some_and(|sum| sum > 0.0),
            "{duration}_sum"
        );
        let median = [labels[0], labels[1], ("quantile", "0.5")];
        assert!(
            sample(scrape, duration, &median).is_some(),
            "{duration} is a summary with quantiles"
        );
    }
}

/// What waits for a client is limited in bytes: few events of 1 MiB leave the node for a client of a
/// persistent stream that takes none.
#[tokio::test]
async fn few_large_events_are_delivered_to_a_client_that_takes_none() {
    const EVENTS: usize = 40;
    let fixture = Fixture::start_as("large", Access::open()).await;
    let mut store = EventStoreClient::new(fixture.context("orders").await);
    let events: Vec<_> = (0..EVENTS).map(|number| event_of(1 << 20, number)).collect();
    store.append_event(tokio_stream::iter(events)).await.unwrap();

    let mut client = PersistentStreamServiceClient::new(fixture.narrow_channel("orders").await);
    let (requests, inbound) = mpsc::channel(4);
    let properties = InitializationProperties {
        segments: 1,
        initial_position: 0,
        sequencing_policy: Some(SequencingPolicy {
            policy_name: "SequentialPolicy".to_owned(),
            parameter: Vec::new(),
        }),
        filter: String::new(),
        stream_name: "projection".to_owned(),
    };
    let open = StreamAction::Open(Open {
        stream_id: "projection".to_owned(),
        client_id: "stuck".to_owned(),
        initialization_properties: Some(properties),
    });
    let permits = StreamAction::Requests(Requests {
        segment: 0,
        requests: 1_000,
    });
    for request in [open, permits] {
        let request = StreamRequest { request: Some(request) };
        requests.send(request).await.unwrap();
    }
    let _signals = client.open_stream(ReceiverStream::new(inbound)).await.unwrap();

    let node = of("large-0", "orders");
    let labels = [node[0], node[1], ("kind", "persistent")];
    let delivered = |scrape: &str| sample(scrape, "lamport_events_delivered_total", &labels).unwrap_or(0.0);
    let mut before = 0.0;
    let settled = loop {
        // Far longer than the node takes for the next event while there is room.
        tokio::time::sleep(QUIET * 4).await;
        let now = delivered(&scrape(&fixture).await);
        if now > 0.0 && now <= before {
            break now;
        }
        before = now;
    };
    assert!(settled <= 5.0, "{settled} events of 1 MiB left the node for one client");
}

#[tokio::test]
async fn aggregate_event_operations_are_measured_per_context() {
    let fixture = Fixture::start_as("aggregate", Access::open()).await;
    let channel = fixture.context("orders").await;
    let mut store = EventStoreClient::new(channel);
    fixture.context("quiet").await;

    store
        .append_event(tokio_stream::iter(vec![event("a", 1), domain_event("b", "order-1", 0)]))
        .await
        .unwrap();
    store
        .append_event(tokio_stream::iter(vec![event("c", 2)]))
        .await
        .unwrap();
    store
        .append_event(tokio_stream::iter(vec![domain_event("again", "order-1", 0)]))
        .await
        .unwrap_err();
    store.append_snapshot(domain_event("s", "order-1", 0)).await.unwrap();
    for _ in 0..3 {
        let read = GetAggregateEventsRequest {
            aggregate_id: "order-1".to_owned(),
            ..GetAggregateEventsRequest::default()
        };
        drain(&mut store.list_aggregate_events(read).await.unwrap().into_inner()).await;
    }
    let snapshots = GetAggregateSnapshotsRequest {
        aggregate_id: "order-1".to_owned(),
        max_sequence: i64::MAX,
        max_results: 5,
        ..GetAggregateSnapshotsRequest::default()
    };
    drain(&mut store.list_aggregate_snapshots(snapshots).await.unwrap().into_inner()).await;
    let scrape = scrape(&fixture).await;
    assert_eq!(
        sample(&scrape, metric::CONTEXT_EVENTS, &of("aggregate-0", "orders")),
        Some(3.0)
    );
    assert_eq!(
        sample(&scrape, metric::CONTEXT_SNAPSHOTS, &of("aggregate-0", "orders")),
        Some(1.0)
    );
    assert_eq!(
        sample(&scrape, metric::CONTEXT_EVENTS, &of("aggregate-0", "quiet")),
        Some(0.0)
    );

    assert_family(&scrape, "aggregate-0", &metric::APPEND, "orders", 2.0, 3.0);
    assert_family(&scrape, "aggregate-0", &metric::SNAPSHOT_APPEND, "orders", 1.0, 1.0);
    assert_family(&scrape, "aggregate-0", &metric::READ_AGGREGATE, "orders", 3.0, 3.0);
    assert_family(&scrape, "aggregate-0", &metric::SNAPSHOT_READ, "orders", 1.0, 1.0);

    let rejected = [
        of("aggregate-0", "orders")[0],
        of("aggregate-0", "orders")[1],
        (metric::STATUS_LABEL, "CANCELLED"),
    ];
    assert_eq!(
        sample(&scrape, metric::APPEND.errors.unwrap(), &rejected),
        Some(1.0),
        "the rejected append is an error"
    );
    assert_eq!(
        sample(&scrape, metric::APPEND.count.unwrap(), &of("aggregate-0", "quiet")),
        None,
        "an untouched context has no append series"
    );
}

#[tokio::test]
async fn tagged_event_operations_are_measured_per_context() {
    let fixture = Fixture::start_as("tagged", Access::open()).await;
    let mut store = DcbEventStoreClient::new(fixture.context("courses").await);
    let seat = Tag {
        key: b"seat".to_vec(),
        value: b"1".to_vec(),
    };
    let booking = |condition| AppendEventsRequest {
        condition,
        event: vec![TaggedEvent {
            event: Some(TaggedBody {
                identifier: "e".to_owned(),
                name: "booked".to_owned(),
                ..TaggedBody::default()
            }),
            tag: vec![seat.clone()],
        }],
    };
    let unchanged = ConsistencyCondition {
        consistency_marker: 0,
        criterion: vec![Criterion {
            tags_and_names: Some(TagsAndNamesCriterion {
                name: Vec::new(),
                tag: vec![seat.clone()],
            }),
        }],
    };
    store.append(tokio_stream::iter(vec![booking(None)])).await.unwrap();
    store
        .append(tokio_stream::iter(vec![booking(Some(unchanged))]))
        .await
        .unwrap_err();
    for _ in 0..2 {
        drain(&mut store.source(SourceEventsRequest::default()).await.unwrap().into_inner()).await;
    }
    let mut live = store.stream(StreamEventsRequest::default()).await.unwrap().into_inner();
    next(&mut live).await;

    let streaming = scrape_until(&fixture, |scrape| {
        sample(scrape, metric::SOURCE.count.unwrap(), &of("tagged-0", "courses")) == Some(2.0)
    })
    .await;
    assert_family(&streaming, "tagged-0", &metric::APPEND, "courses", 1.0, 1.0);
    assert_family(&streaming, "tagged-0", &metric::SOURCE, "courses", 2.0, 2.0);
    let sourced = [
        of("tagged-0", "courses")[0],
        of("tagged-0", "courses")[1],
        ("kind", "source"),
    ];
    assert_eq!(
        sample(&streaming, metric::EVENTS_DELIVERED, &sourced),
        Some(2.0),
        "each source returned the one event"
    );
    assert_eq!(
        sample(&streaming, metric::STREAM.active, &of("tagged-0", "courses")),
        Some(1.0),
        "the stream is open"
    );
    let conflict = [
        of("tagged-0", "courses")[0],
        of("tagged-0", "courses")[1],
        (metric::STATUS_LABEL, "CANCELLED"),
    ];
    assert_eq!(
        sample(&streaming, metric::APPEND.errors.unwrap(), &conflict),
        Some(1.0),
        "the violated condition is an error"
    );
    let tagged = [
        of("tagged-0", "courses")[0],
        of("tagged-0", "courses")[1],
        ("kind", "tagged"),
    ];
    assert_eq!(sample(&streaming, "lamport_events_delivered_total", &tagged), Some(1.0));

    drop(live);
    let closed = scrape_until(&fixture, |scrape| {
        sample(scrape, metric::STREAM.active, &of("tagged-0", "courses")) == Some(0.0)
    })
    .await;
    assert_eq!(
        sample(&closed, metric::STREAM.active, &of("tagged-0", "courses")),
        Some(0.0),
        "the stream is gone once the client leaves"
    );
}

/// A source by tag made again gets the bodies of its events from the node's memory, and
/// the node says how many it took from there and how many it read.
#[tokio::test]
async fn bodies_that_sources_take_from_memory_are_counted() {
    let fixture = Fixture::start_as("bodies", Access::open()).await;
    let mut store = DcbEventStoreClient::new(fixture.context("courses").await);
    let seat = Tag {
        key: b"seat".to_vec(),
        value: b"1".to_vec(),
    };
    let booked = AppendEventsRequest {
        condition: None,
        event: vec![TaggedEvent {
            event: Some(TaggedBody {
                identifier: "e".to_owned(),
                name: "booked".to_owned(),
                ..TaggedBody::default()
            }),
            tag: vec![seat.clone()],
        }],
    };
    store.append(tokio_stream::iter(vec![booked])).await.unwrap();
    // The node holds the events it appended last in memory, tags and all, and forgets them
    // when their tags change. From then on a source by tag is read from the database.
    let row = Tag {
        key: b"row".to_vec(),
        value: b"1".to_vec(),
    };
    store
        .add_tags(AddTagsRequest {
            sequence: 0,
            tag: vec![row],
        })
        .await
        .unwrap();
    let by_seat = SourceEventsRequest {
        from_sequence: 0,
        criterion: vec![Criterion {
            tags_and_names: Some(TagsAndNamesCriterion {
                name: Vec::new(),
                tag: vec![seat],
            }),
        }],
    };
    for _ in 0..2 {
        drain(&mut store.source(by_seat.clone()).await.unwrap().into_inner()).await;
    }

    let scraped = scrape_until(&fixture, |scrape| {
        sample(scrape, metric::SOURCE.count.unwrap(), &of("bodies-0", "courses")) == Some(2.0)
    })
    .await;
    // On PostgreSQL the second source got the body from memory. A development server reads
    // in its own process and keeps none.
    let (read, held) = if common::embedded() { (0.0, 0.0) } else { (1.0, 1.0) };
    let bodies = |result| {
        let labels = [(metric::NODE_LABEL, "bodies-0"), (metric::RESULT_LABEL, result)];
        sample(&scraped, metric::EVENT_CACHE_BODIES, &labels)
    };
    assert_eq!(
        (bodies("read"), bodies("held"), bodies("missed")),
        (Some(read), Some(held), Some(0.0))
    );
    let kept = sample(&scraped, metric::EVENT_CACHE_BYTES, &[(metric::NODE_LABEL, "bodies-0")]);
    assert_eq!(kept.is_some_and(|bytes| bytes > 0.0), !common::embedded());
}

/// A node says how it wrote its transactions of appends. An append that carries an identifier is
/// written in one statement, unless it is sent again.
#[tokio::test]
async fn transactions_of_appends_are_counted_by_how_they_were_written() {
    let fixture = Fixture::start_as("paths", Access::open()).await;
    let mut store = DcbEventStoreClient::new(fixture.context("courses").await);
    for id in ["first", "second", "third", "third"] {
        let booked = AppendEventsRequest {
            condition: None,
            event: vec![TaggedEvent {
                event: Some(TaggedBody {
                    identifier: id.to_owned(),
                    name: "booked".to_owned(),
                    ..TaggedBody::default()
                }),
                tag: Vec::new(),
            }],
        };
        let mut append = tonic::Request::new(tokio_stream::iter(vec![booked]));
        append
            .metadata_mut()
            .insert(WRITE_ID_METADATA_KEY, MetadataValue::from_static(id));
        store.append(append).await.unwrap();
    }
    let scraped = scrape(&fixture).await;
    let written = |path| {
        let labels = [(metric::NODE_LABEL, "paths-0"), (metric::PATH_LABEL, path)];
        sample(&scraped, metric::APPEND_TRANSACTIONS, &labels)
    };
    // The first is written under the lock, as the node has to learn where the context stands, and
    // so is the one sent again. A development server has one way to write, and counts none.
    let expected = if common::embedded() { (0.0, 0.0) } else { (2.0, 2.0) };
    assert_eq!(
        (written("statement"), written("locked")),
        (Some(expected.0), Some(expected.1))
    );
}

#[tokio::test]
async fn connected_applications_are_counted_until_they_disconnect() {
    let fixture = Fixture::start_as("applications", Access::open()).await;
    let mut platform = PlatformServiceClient::new(fixture.context("orders").await);
    let component = [
        of("applications-0", "orders")[0],
        of("applications-0", "orders")[1],
        (metric::COMPONENT_LABEL, "billing"),
    ];

    let (instructions, inbound) = mpsc::channel(4);
    let registration = ClientIdentification {
        client_id: "billing-1".to_owned(),
        component_name: "billing".to_owned(),
        ..ClientIdentification::default()
    };
    instructions
        .send(PlatformInboundInstruction {
            request: Some(Inbound::Register(registration)),
            instruction_id: "r1".to_owned(),
        })
        .await
        .unwrap();
    let mut outbound = platform
        .open_stream(ReceiverStream::new(inbound))
        .await
        .unwrap()
        .into_inner();
    next(&mut outbound).await;

    let connected = scrape(&fixture).await;
    assert_eq!(
        sample(&connected, metric::CLIENTS_CONNECTED, &of("applications-0", "orders")),
        Some(1.0)
    );
    assert_eq!(sample(&connected, metric::CLIENT_CONNECTS, &component), Some(1.0));

    drop(instructions);
    let left = scrape_until(&fixture, |scrape| {
        sample(scrape, metric::CLIENTS_CONNECTED, &of("applications-0", "orders")) == Some(0.0)
    })
    .await;
    assert_eq!(
        sample(&left, metric::CLIENTS_CONNECTED, &of("applications-0", "orders")),
        Some(0.0)
    );
    assert_eq!(sample(&left, metric::CLIENT_DISCONNECTS, &component), Some(1.0));
    let connections = format!("{}_count", metric::CLIENT_CONNECTION_DURATION);
    assert_eq!(
        sample(&left, &connections, &component),
        Some(1.0),
        "the connection's duration is recorded when it ends"
    );
}

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "one scenario exercises every kind of stream before a single scrape"
)]
async fn streams_calls_and_the_node_itself_are_measured() {
    let fixture = Fixture::start_as("streams", Access::open()).await;
    let channel = fixture.context("orders").await;
    let mut store = EventStoreClient::new(channel.clone());
    let events = (0..6)
        .map(|index| domain_event(&format!("e{index}"), "order-1", index))
        .collect::<Vec<_>>();
    store.append_event(tokio_stream::iter(events)).await.unwrap();
    store
        .append_event(tokio_stream::iter(vec![domain_event("bad", "order-1", 0)]))
        .await
        .unwrap_err();

    let request = GetEventsRequest {
        tracking_token: 0,
        number_of_permits: 100,
        ..GetEventsRequest::default()
    };
    let mut tracking = store
        .list_events(tokio_stream::iter(vec![request]).chain(tokio_stream::pending()))
        .await
        .unwrap()
        .into_inner();
    take(&mut tracking, 6).await;

    let mut streams = PersistentStreamServiceClient::new(channel);
    let (requests, inbound) = mpsc::channel(8);
    let open = Open {
        stream_id: "projection".to_owned(),
        client_id: "worker".to_owned(),
        initialization_properties: Some(InitializationProperties {
            segments: 1,
            initial_position: 0,
            sequencing_policy: Some(SequencingPolicy {
                policy_name: "SequentialPolicy".to_owned(),
                parameter: Vec::new(),
            }),
            filter: String::new(),
            stream_name: "projection".to_owned(),
        }),
    };
    requests
        .send(StreamRequest {
            request: Some(StreamAction::Open(open)),
        })
        .await
        .unwrap();
    let mut signals = streams
        .open_stream(ReceiverStream::new(inbound))
        .await
        .unwrap()
        .into_inner();
    next(&mut signals).await;
    requests
        .send(StreamRequest {
            request: Some(StreamAction::Requests(Requests {
                segment: 0,
                requests: 4,
            })),
        })
        .await
        .unwrap();
    take(&mut signals, 4).await;
    let confirm = ProgressAcknowledgement {
        segment: 0,
        position: 1,
    };
    requests
        .send(StreamRequest {
            request: Some(StreamAction::AcknowledgeProgress(confirm)),
        })
        .await
        .unwrap();
    assert_quiet(&mut signals).await;

    let segment = [
        of("streams-0", "orders")[0],
        of("streams-0", "orders")[1],
        ("stream", "projection"),
        ("segment", "0"),
    ];
    let scrape = scrape_until(&fixture, |scrape| {
        sample(scrape, "lamport_persistent_stream_segment_position", &segment) == Some(1.0)
    })
    .await;

    assert_eq!(
        sample(&scrape, "lamport_persistent_stream_segment_position", &segment),
        Some(1.0)
    );
    assert_eq!(
        sample(&scrape, "lamport_persistent_stream_segment_lag", &segment),
        Some(4.0),
        "tokens 2 to 5 are unconfirmed"
    );
    let stream = [
        of("streams-0", "orders")[0],
        of("streams-0", "orders")[1],
        ("stream", "projection"),
    ];
    assert_eq!(
        sample(&scrape, "lamport_persistent_stream_segments_claimed", &stream),
        Some(1.0)
    );
    assert_eq!(
        sample(
            &scrape,
            "lamport_persistent_stream_connections_active",
            &of("streams-0", "orders")
        ),
        Some(1.0)
    );
    assert_eq!(
        sample(&scrape, "lamport_tracking_streams_active", &of("streams-0", "orders")),
        Some(1.0)
    );
    let delivered = |kind| {
        [
            of("streams-0", "orders")[0],
            of("streams-0", "orders")[1],
            ("kind", kind),
        ]
    };
    assert_eq!(
        sample(&scrape, "lamport_events_delivered_total", &delivered("tracking")),
        Some(6.0)
    );
    assert_eq!(
        sample(&scrape, "lamport_events_delivered_total", &delivered("persistent")),
        Some(4.0)
    );

    let call = |method, status| {
        [
            (metric::NODE_LABEL, "streams-0"),
            ("method", method),
            ("status", status),
        ]
    };
    assert_eq!(
        sample(&scrape, "lamport_rpc_server_calls_total", &call("AppendEvent", "OK")),
        Some(1.0)
    );
    assert_eq!(
        sample(
            &scrape,
            "lamport_rpc_server_calls_total",
            &call("AppendEvent", "CANCELLED")
        ),
        Some(1.0)
    );
    let appends = [(metric::NODE_LABEL, "streams-0"), ("method", "AppendEvent")];
    assert_eq!(
        sample(&scrape, "lamport_rpc_server_duration_seconds_count", &appends),
        Some(2.0)
    );

    let pool = |state| [(metric::NODE_LABEL, "streams-0"), ("state", state)];
    assert!(sample(&scrape, "lamport_database_pool_connections", &pool("idle")).is_some());
    assert!(sample(&scrape, "lamport_database_pool_connections", &pool("in_use")).is_some());
    let node = [(metric::NODE_LABEL, "streams-0")];
    assert_eq!(
        sample(&scrape, "lamport_change_subscription_interruptions_total", &node),
        Some(0.0)
    );

    // What the database measures about itself is left to its own monitoring.
    for absent in ["storage_size", "force_seconds", "replication_", "segments_count"] {
        assert!(!scrape.contains(absent), "{absent} is not published by Lamport");
    }
}

fn named<'a>(node: &'a str, name: &'a str) -> [(&'static str, &'a str); 3] {
    [
        (metric::NODE_LABEL, node),
        (metric::CONTEXT_LABEL, "default"),
        (metric::NAME_LABEL, name),
    ]
}

fn with_code<'a>(node: &'a str, name: &'a str, code: &'a str) -> [(&'static str, &'a str); 4] {
    let [node, context, name] = named(node, name);
    [node, context, name, (metric::CODE_LABEL, code)]
}

/// Waits until the node has heard of the context `default`, by calling `send` until an error
/// of `family` with `code` is counted there.
///
/// A node hears of a new context a moment after it was created, and until then counts what
/// nobody handles there under no context. `send` sends something nobody handles.
async fn heard_of_default(fixture: &Fixture, node: &str, family: &Family, code: &str, send: impl AsyncFn()) {
    let errors = family.errors.unwrap();
    let counted = |scraped: &str| sample(scraped, errors, &with_code(node, "", code)).is_some();
    let sending = async {
        loop {
            send().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let scraped = tokio::select! {
        scraped = scrape_until(fixture, counted) => scraped,
        () = sending => unreachable!("it is sent until it is counted"),
    };
    assert!(counted(&scraped), "the node hears of the context");
}

/// Waits until the node has heard of `default`, counting nothing as a query.
async fn heard_by_commands(fixture: &Fixture, node: &str, channel: &common::ContextChannel) {
    let send = async || drop(dispatch(channel, command("", "nobody")).await);
    heard_of_default(fixture, node, &metric::COMMAND, "AXONIQ-4000", send).await;
}

/// Waits until the node has heard of `default`, counting nothing as a command.
async fn heard_by_queries(fixture: &Fixture, node: &str, channel: &common::ContextChannel) {
    let send = async || drop(ask(channel, query("", "nobody")).drain().await);
    heard_of_default(fixture, node, &metric::QUERY, "AXONIQ-5000", send).await;
}

#[tokio::test]
async fn commands_are_measured_by_the_names_that_have_handlers() {
    let node = "commands-0";
    let fixture = Fixture::start_as("commands", Access::open()).await;
    let channel = fixture.context("default").await;
    heard_by_queries(&fixture, node, &channel).await;
    let mut handler = commands::handler_of(&channel, "book").await;
    let answered = async |handler: &mut commands::Handler, id: &str| {
        let sent = start(&channel, command(id, "book"));
        let received = handler.command().await;
        handler.answer(&received).await;
        assert_eq!(answer_of(sent).await.error_code, "");
    };

    answered(&mut handler, "c-1").await;
    answered(&mut handler, "c-2").await;
    // Sent again, it is answered from its record.
    assert_eq!(dispatch(&channel, command("c-1", "book")).await.error_code, "");
    // An error of the protocol is counted by its code, and any other as one of the rest.
    for (id, code) in [("c-3", "AXONIQ-4002"), ("c-4", "made-up-by-the-handler")] {
        let sent = start(&channel, command(id, "book"));
        let received = handler.command().await;
        handler
            .respond(CommandResponse {
                error_code: code.to_owned(),
                request_identifier: received.message_identifier,
                ..CommandResponse::default()
            })
            .await;
        assert_eq!(answer_of(sent).await.error_code, code);
    }
    // Nobody handles these, so their names are the sender's own.
    dispatch(&channel, command("c-5", "made-up-1")).await;
    dispatch(&channel, command("c-6", "made-up-2")).await;

    let scraped = scrape(&fixture).await;
    let book = named(node, "book");
    assert_eq!(sample(&scraped, metric::COMMAND.count.unwrap(), &book), Some(3.0));
    let durations = format!("{}_count", metric::COMMAND.duration.unwrap());
    assert_eq!(sample(&scraped, &durations, &book), Some(3.0));
    assert_eq!(sample(&scraped, metric::COMMANDS_RECALLED, &book), Some(1.0));
    let active = of(node, "default");
    assert_eq!(sample(&scraped, metric::COMMAND.active, &active), Some(0.0));
    for (name, code, errors) in [
        ("book", "AXONIQ-4002", 1.0),
        ("book", "other", 1.0),
        ("", "AXONIQ-4000", 2.0),
    ] {
        let labels = with_code(node, name, code);
        assert_eq!(
            sample(&scraped, metric::COMMAND.errors.unwrap(), &labels),
            Some(errors),
            "{name} {code}"
        );
    }
    assert!(!scraped.contains("made-up"), "a name nobody handles is no label");
}

#[tokio::test]
async fn commands_that_wait_are_counted_until_they_do_not() {
    let node = "waiting-0";
    let fixture = Fixture::start_as("waiting", Access::open()).await;
    let channel = fixture.context("default").await;
    let read = |scraped: &str, name: &str| {
        [metric::COMMAND_HANDLERS, metric::COMMANDS_WAITING].map(|gauge| sample(scraped, gauge, &named(node, name)))
    };
    let until = async |name: &str, expected: [Option<f64>; 2]| {
        let scraped = scrape_until(&fixture, |scraped| read(scraped, name) == expected).await;
        assert_eq!(read(&scraped, name), expected, "{name}");
    };

    let mut handler = commands::Handler::connect(channel.clone(), "slow");
    handler.subscribe("book").await;
    until("book", [Some(1.0), Some(0.0)]).await;
    let first = start(&channel, command("c-1", "book"));
    let second = start(&channel, command("c-2", "book"));
    until("book", [Some(1.0), Some(2.0)]).await;
    let sending = sample(&scrape(&fixture).await, metric::COMMAND.active, &of(node, "default"));
    assert_eq!(sending, Some(2.0));

    handler.permit(5).await;
    for _ in 0..2 {
        let received = handler.command().await;
        handler.answer(&received).await;
    }
    answer_of(first).await;
    answer_of(second).await;
    // What is no more is said to be none, not left as it was.
    until("book", [Some(1.0), Some(0.0)]).await;
    handler.hang_up();
    until("book", [Some(0.0), Some(0.0)]).await;
}

#[tokio::test]
async fn queries_are_measured_by_the_names_that_have_handlers() {
    let node = "queries-0";
    let fixture = Fixture::start_as("queries", Access::open()).await;
    let channel = fixture.context("default").await;
    heard_by_commands(&fixture, node, &channel).await;
    let mut handler = queries::Handler::of(&channel, "one", "app", "seats").await;

    let mut answered = ask(&channel, query("q-1", "seats"));
    let received = handler.query().await;
    handler.answer(&received).await;
    assert_eq!(answered.drain().await.len(), 1);
    let mut refused = ask(&channel, query("q-2", "seats"));
    let received = handler.query().await;
    handler.refuse(&received).await;
    handler.complete(&received).await;
    assert_eq!(refused.drain().await[0].error_code, queries::EXECUTION_ERROR);
    ask(&channel, query("q-3", "made-up")).drain().await;
    // A sender that has its first response and leaves was answered.
    let mut first_only = ask(&channel, query("q-5", "seats"));
    let received = handler.query().await;
    handler.respond(&received, 1).await;
    first_only.next().await;
    first_only.close();
    handler.cancelled("q-5").await;
    // A query whose sender leaves without one is neither answered nor an error.
    let given_up = ask(&channel, query("q-4", "seats"));
    handler.query().await;
    let open = scrape_until(&fixture, |scraped| {
        sample(scraped, metric::QUERY.active, &of(node, "default")) == Some(1.0)
    })
    .await;
    assert_eq!(sample(&open, metric::QUERY.active, &of(node, "default")), Some(1.0));
    given_up.close();

    let scraped = scrape_until(&fixture, |scraped| {
        sample(scraped, metric::QUERY.active, &of(node, "default")) == Some(0.0)
    })
    .await;
    let seats = named(node, "seats");
    assert_eq!(sample(&scraped, metric::QUERY.active, &of(node, "default")), Some(0.0));
    assert_eq!(sample(&scraped, metric::QUERY.count.unwrap(), &seats), Some(2.0));
    let durations = format!("{}_count", metric::QUERY.duration.unwrap());
    assert_eq!(sample(&scraped, &durations, &seats), Some(2.0));
    for (name, code) in [("seats", queries::EXECUTION_ERROR), ("", "AXONIQ-5000")] {
        assert_eq!(
            sample(&scraped, metric::QUERY.errors.unwrap(), &with_code(node, name, code)),
            Some(1.0),
            "{name} {code}"
        );
    }
    assert_eq!(sample(&scraped, metric::QUERY_HANDLERS, &seats), Some(1.0));
    assert_eq!(sample(&scraped, metric::QUERIES_WAITING, &seats), Some(0.0));
    assert!(!scraped.contains("made-up"), "a name nobody handles is no label");
}

#[tokio::test]
async fn errors_in_a_context_there_is_not_are_counted_under_no_context() {
    let node = "nowhere-0";
    let fixture = Fixture::start_as("nowhere", Access::open()).await;
    for name in ["no-context-1", "no-context-2"] {
        let channel = fixture.channel(name).await;
        assert_eq!(
            dispatch(&channel, command("c-1", "book")).await.error_code,
            "AXONIQ-4000"
        );
        ask(&channel, query("q-1", "seats")).drain().await;
    }
    // Where the context exists, its errors are its own.
    let channel = fixture.context("default").await;
    heard_by_commands(&fixture, node, &channel).await;
    let scraped = scrape(&fixture).await;

    for (family, code) in [(metric::COMMAND, "AXONIQ-4000"), (metric::QUERY, "AXONIQ-5000")] {
        let errors = family.errors.unwrap();
        let [node, _, name, code] = with_code(node, "", code);
        let labels = [node, (metric::CONTEXT_LABEL, ""), name, code];
        assert!(sample(&scraped, errors, &labels) >= Some(2.0), "{errors}");
        assert!(
            !scraped
                .lines()
                .any(|line| line.starts_with(errors) && line.contains("no-context")),
            "{errors}"
        );
    }
}

/// The series of `scraped` that never expire: all but the gauges, which age out.
fn lasting(scraped: &str) -> Vec<&str> {
    let gauges: Vec<&str> = scraped
        .lines()
        .filter_map(|line| line.strip_prefix("# TYPE ")?.strip_suffix(" gauge"))
        .collect();
    let series = scraped
        .lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty());
    series
        .filter(|line| !gauges.iter().any(|gauge| line.starts_with(&format!("{gauge}{{"))))
        .collect()
}

#[tokio::test]
async fn calls_to_methods_there_are_not_share_one_series() {
    let node = "pathless-0";
    let fixture = Fixture::start_as("pathless", Access::open()).await;
    let mut channel = fixture.channel("default").await;
    let paths = [
        "/made.up.Service1/Call",
        "/made.up.Service2/Call",
        "/io.axoniq.axonserver.grpc.control.PlatformService/MadeUp",
        "/io.axoniq.axonserver.grpc.event.EventStore/MadeUp",
        "/made-up",
        "/made/up/deeper",
    ];
    for path in paths {
        let request = tonic::codegen::http::Request::post(path)
            .header("content-type", "application/grpc")
            .body(tonic::body::Body::empty())
            .unwrap();
        std::future::poll_fn(|context| channel.poll_ready(context))
            .await
            .unwrap();
        channel.call(request).await.unwrap();
    }
    let scraped = scrape(&fixture).await;

    let labels = [(metric::NODE_LABEL, node), ("service", ""), ("method", "")];
    assert_eq!(
        sample(&scraped, "lamport_rpc_server_calls_total", &labels),
        Some(6.0),
        "every one is counted"
    );
    let made_up: Vec<&str> = scraped
        .lines()
        .filter(|line| !line.starts_with('#') && (line.contains("made") || line.contains("MadeUp")))
        .collect();
    assert_eq!(made_up, [] as [&str; 0]);
}

#[tokio::test]
async fn calls_a_dcb_context_refuses_are_counted_under_their_method() {
    let node = "transforming-0";
    let fixture = Fixture::start_as("transforming", Access::open()).await;
    let mut client = EventTransformationServiceClient::new(fixture.channel("default").await);
    client.transformations(()).await.unwrap();
    client
        .start_transformation(StartTransformationRequest::default())
        .await
        .unwrap_err();
    let scraped = scrape(&fixture).await;

    for method in ["Transformations", "StartTransformation"] {
        let labels = [
            (metric::NODE_LABEL, node),
            ("service", "io.axoniq.axonserver.grpc.event.EventTransformationService"),
            ("method", method),
        ];
        let calls = sample(&scraped, "lamport_rpc_server_calls_total", &labels);
        assert_eq!(calls, Some(1.0), "{method}");
    }
}

#[tokio::test]
async fn what_is_done_in_a_context_there_is_not_leaves_no_series_that_lasts() {
    let node = "placeless-0";
    let fixture = Fixture::start_as("placeless", Access::open()).await;
    for name in ["no-place-1", "no-place-2"] {
        let channel = fixture.channel(name).await;
        let mut store = EventStoreClient::new(channel.clone());
        let mut tagged = DcbEventStoreClient::new(channel.clone());
        store
            .append_event(tokio_stream::iter([event("a", 1)]))
            .await
            .unwrap_err();
        store
            .append_snapshot(domain_event("a", "order-1", 0))
            .await
            .unwrap_err();
        // Whatever these answer.
        for max_sequence in [0, 10] {
            let request = GetAggregateEventsRequest {
                aggregate_id: "order-1".to_owned(),
                max_sequence,
                ..GetAggregateEventsRequest::default()
            };
            let _answer = store.list_aggregate_events(request).await;
        }
        let snapshots = GetAggregateSnapshotsRequest {
            aggregate_id: "order-1".to_owned(),
            max_sequence: 10,
            max_results: 1,
            ..GetAggregateSnapshotsRequest::default()
        };
        let _answer = store.list_aggregate_snapshots(snapshots).await;
        tagged.source(SourceEventsRequest::default()).await.unwrap_err();
        tagged.stream(StreamEventsRequest::default()).await.unwrap_err();

        let (requests, inbound) = mpsc::channel(1);
        let register = PlatformInboundInstruction {
            request: Some(Inbound::Register(ClientIdentification {
                client_id: "lost".to_owned(),
                component_name: "lost".to_owned(),
                ..ClientIdentification::default()
            })),
            instruction_id: "registered".to_owned(),
        };
        requests.send(register).await.unwrap();
        let platform = PlatformServiceClient::new(channel)
            .open_stream(ReceiverStream::new(inbound))
            .await;
        next(&mut platform.unwrap().into_inner()).await;
        drop(requests);
    }
    let disconnected = [
        (metric::NODE_LABEL, node),
        (metric::CONTEXT_LABEL, ""),
        (metric::COMPONENT_LABEL, "lost"),
    ];
    let scraped = scrape_until(&fixture, |scraped| {
        sample(scraped, metric::CLIENT_DISCONNECTS, &disconnected) == Some(2.0)
    })
    .await;

    let misplaced: Vec<&str> = lasting(&scraped)
        .into_iter()
        .filter(|line| line.contains("no-place"))
        .collect();
    assert_eq!(misplaced, [] as [&str; 0]);
    let refused = [
        (metric::NODE_LABEL, node),
        (metric::CONTEXT_LABEL, ""),
        (metric::STATUS_LABEL, "NOT_FOUND"),
    ];
    for family in [metric::APPEND, metric::SOURCE, metric::STREAM] {
        let errors = family.errors.unwrap();
        assert_eq!(sample(&scraped, errors, &refused), Some(2.0), "{errors}");
    }
}

#[tokio::test]
async fn subscription_queries_are_counted_while_they_are_open() {
    let node = "watching-0";
    let fixture = Fixture::start_as("watching", Access::open()).await;
    let channel = fixture.context("default").await;
    let _handler = queries::Handler::of(&channel, "one", "app", "seats").await;
    let (requests, outbound) = mpsc::channel(4);
    let subscribed = SubscriptionQueryRequest {
        request: Some(subscription_query_request::Request::Subscribe(SubscriptionQuery {
            subscription_identifier: "s-1".to_owned(),
            query_request: Some(query("q-1", "seats")),
            ..SubscriptionQuery::default()
        })),
    };
    requests.send(subscribed).await.unwrap();
    let open = async |expected: f64| {
        let labels = of(node, "default");
        let read = |scraped: &str| sample(scraped, metric::SUBSCRIPTION_QUERIES, &labels);
        let scraped = scrape_until(&fixture, |scraped| read(scraped) == Some(expected)).await;
        assert_eq!(read(&scraped), Some(expected));
    };
    let updates = tokio::time::timeout(
        EVENTUALLY,
        QueryServiceClient::new(channel).subscription(ReceiverStream::new(outbound)),
    )
    .await
    .expect("the stream opens")
    .unwrap();
    open(1.0).await;
    drop((requests, updates));
    open(0.0).await;
}

//! The metrics a node publishes in the Prometheus text format.

use lamport_tests as common;

use std::time::Duration;

use lamport_server::Access;

use common::{Fixture, assert_quiet, domain_event, drain, event, next, take};
use lamport_frontend::metrics::{self as metric, Family};
use lamport_frontend::proto::grpc::control::platform_inbound_instruction::Request as Inbound;
use lamport_frontend::proto::grpc::control::platform_service_client::PlatformServiceClient;
use lamport_frontend::proto::grpc::control::{ClientIdentification, PlatformInboundInstruction};
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::{
    AddTagsRequest, AppendEventsRequest, ConsistencyCondition, Criterion, Event as TaggedBody, SourceEventsRequest,
    StreamEventsRequest, Tag, TaggedEvent, TagsAndNamesCriterion,
};
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::{GetAggregateEventsRequest, GetAggregateSnapshotsRequest, GetEventsRequest};
use lamport_frontend::proto::grpc::streams::persistent_stream_service_client::PersistentStreamServiceClient;
use lamport_frontend::proto::grpc::streams::stream_request::Request as StreamAction;
use lamport_frontend::proto::grpc::streams::{
    InitializationProperties, Open, ProgressAcknowledgement, Requests, SequencingPolicy, StreamRequest,
};
use tokio::sync::mpsc;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::ReceiverStream;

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

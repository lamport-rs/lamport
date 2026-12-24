//! The aggregate API and the tagged API used on one context, each reading what the other wrote.
//!
//! The context must be a DCB context and empty.

use std::collections::HashMap;

use lamport_frontend::proto::grpc::event::dcb;
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::dcb_snapshot_store_client::DcbSnapshotStoreClient;
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::event_transformation_service_client::EventTransformationServiceClient;
use lamport_frontend::proto::grpc::event::{
    ApplyTransformationRequest, Event, GetAggregateEventsRequest, GetAggregateSnapshotsRequest, GetEventsRequest,
    GetLastTokenRequest, QueryEventsRequest, TransformationId,
};
use lamport_frontend::proto::grpc::{MetaDataValue, SerializedObject, meta_data_value};
use tokio_stream::StreamExt;

use crate::{Intercepted, drain, show};

const BASE: i64 = 1_700_000_000_000;

fn value(data: meta_data_value::Data) -> MetaDataValue {
    MetaDataValue { data: Some(data) }
}

/// An aggregate-API event with every field filled in.
fn rich(id: &str, aggregate: &str, sequence: i64) -> Event {
    Event {
        message_identifier: id.to_owned(),
        aggregate_identifier: aggregate.to_owned(),
        aggregate_sequence_number: sequence,
        aggregate_type: if aggregate.is_empty() {
            String::new()
        } else {
            "Order".to_owned()
        },
        timestamp: BASE,
        payload: Some(SerializedObject {
            r#type: "com.example.Placed".to_owned(),
            revision: "2".to_owned(),
            data: id.as_bytes().to_vec(),
        }),
        meta_data: HashMap::from([
            (
                "text".to_owned(),
                value(meta_data_value::Data::TextValue("t".to_owned())),
            ),
            ("number".to_owned(), value(meta_data_value::Data::NumberValue(42))),
            ("flag".to_owned(), value(meta_data_value::Data::BooleanValue(true))),
            ("ratio".to_owned(), value(meta_data_value::Data::DoubleValue(1.5))),
            (
                "blob".to_owned(),
                value(meta_data_value::Data::BytesValue(SerializedObject {
                    r#type: "bin".to_owned(),
                    revision: "r".to_owned(),
                    data: vec![1, 2, 3],
                })),
            ),
        ]),
        snapshot: false,
    }
}

fn plain(id: &str, aggregate: &str, sequence: i64) -> Event {
    Event {
        meta_data: HashMap::new(),
        ..rich(id, aggregate, sequence)
    }
}

fn tag(key: &str, value: &str) -> dcb::Tag {
    dcb::Tag {
        key: key.as_bytes().to_vec(),
        value: value.as_bytes().to_vec(),
    }
}

fn tagged(id: &str, name: &str, metadata: &[(&str, &str)], tags: &[dcb::Tag]) -> dcb::TaggedEvent {
    dcb::TaggedEvent {
        event: Some(dcb::Event {
            identifier: id.to_owned(),
            timestamp: BASE + 1,
            name: name.to_owned(),
            version: "7".to_owned(),
            payload: id.as_bytes().to_vec(),
            metadata: metadata
                .iter()
                .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                .collect(),
        }),
        tag: tags.to_vec(),
    }
}

async fn tokens(label: &str, store: &mut EventStoreClient<Intercepted>, from: i64) {
    drain(
        label,
        store.list_events(
            tokio_stream::iter(vec![GetEventsRequest {
                tracking_token: from,
                number_of_permits: 100,
                ..GetEventsRequest::default()
            }])
            .chain(tokio_stream::pending()),
        ),
    )
    .await;
}

async fn query(label: &str, store: &mut EventStoreClient<Intercepted>, expression: &str, snapshots: bool) {
    drain(
        label,
        store.query_events(
            tokio_stream::iter(vec![QueryEventsRequest {
                query: expression.to_owned(),
                number_of_permits: 100,
                live_events: false,
                query_snapshots: snapshots,
                ..QueryEventsRequest::default()
            }])
            .chain(tokio_stream::pending()),
        ),
    )
    .await;
}

/// Runs the scenario.
#[allow(clippy::too_many_lines, reason = "a scenario is a flat list of calls")]
pub(crate) async fn compat(channel: Intercepted) {
    let mut store = EventStoreClient::new(channel.clone());
    let mut tagged_store = DcbEventStoreClient::new(channel.clone());
    let mut snapshots = DcbSnapshotStoreClient::new(channel.clone());
    let mut transformer = EventTransformationServiceClient::new(channel);
    let append = |events: Vec<Event>| tokio_stream::iter(events);
    let append_tagged = |events: Vec<dcb::TaggedEvent>| {
        tokio_stream::iter(vec![dcb::AppendEventsRequest {
            condition: None,
            event: events,
        }])
    };

    // ---- What an aggregate-API append stores -------------------------------------------
    show(
        "classic.append(rich aggregate + rich plain)",
        &store
            .append_event(append(vec![rich("c0", "order-1", 0), rich("c1", "", 0)]))
            .await,
    );
    drain(
        "dcb.source(all) after classic append",
        tagged_store.source(dcb::SourceEventsRequest::default()),
    )
    .await;
    for sequence in 0..2 {
        show(
            &format!("dcb.tags({sequence})"),
            &tagged_store.get_tags(dcb::GetTagsRequest { sequence }).await,
        );
    }
    tokens("classic.list_events after classic append", &mut store, 0).await;

    // ---- Which sequence numbers an aggregate-API append accepts -------------------------
    // The store holds tokens 0 (order-1) and 1. Head is 2.
    for (label, events) in [
        ("seq=0 again", vec![plain("s0", "order-1", 0)]),
        (
            "seq=1 (after its last event, below head)",
            vec![plain("s1", "order-1", 1)],
        ),
        ("seq=head for another aggregate", vec![plain("s2", "order-2", 3)]),
        ("seq=head+1 (beyond head)", vec![plain("s3", "order-3", 99)]),
        (
            "two events of one aggregate, second far ahead",
            vec![plain("s4", "order-4", 0), plain("s5", "order-4", 50)],
        ),
        (
            "two events of one aggregate, second behind",
            vec![plain("s6", "order-5", 4), plain("s7", "order-5", 0)],
        ),
        (
            "two aggregates, one stale",
            vec![plain("s8", "order-6", 0), plain("s9", "order-1", 0)],
        ),
        (
            "two aggregates, both fresh",
            vec![plain("s10", "order-7", 0), plain("s11", "order-8", 0)],
        ),
        ("no aggregate, sequence 77", vec![plain("s12", "", 77)]),
        ("negative sequence", vec![plain("s13", "order-9", -1)]),
        (
            "aggregate id without type",
            vec![Event {
                aggregate_type: String::new(),
                ..plain("s14", "order-10", 0)
            }],
        ),
        (
            "type without aggregate id",
            vec![Event {
                aggregate_type: "Loose".to_owned(),
                ..plain("s15", "", 0)
            }],
        ),
        (
            "no payload",
            vec![Event {
                payload: None,
                ..plain("s16", "", 0)
            }],
        ),
    ] {
        show(
            &format!("classic.append({label})"),
            &store.append_event(append(events)).await,
        );
        show("  last_token", &store.get_last_token(GetLastTokenRequest {}).await);
    }
    tokens("classic.list_events after sequence cases", &mut store, 2).await;
    drain(
        "dcb.source from 2 after sequence cases",
        tagged_store.source(dcb::SourceEventsRequest {
            from_sequence: 2,
            criterion: Vec::new(),
        }),
    )
    .await;
    let head = tagged_store
        .get_head(dcb::GetHeadRequest {})
        .await
        .map_or(0, |reply| reply.into_inner().sequence);
    println!("## head\n{head}\n");
    for sequence in 2..head {
        show(
            &format!("dcb.tags({sequence})"),
            &tagged_store.get_tags(dcb::GetTagsRequest { sequence }).await,
        );
    }

    // ---- What the aggregate API makes of tagged events ----------------------------------
    show(
        "dcb.append(various tags)",
        &tagged_store
            .append(append_tagged(vec![
                tagged("d0", "Shipped", &[("k", "v")], &[tag("AGGREGATE_ID", "order-1")]),
                tagged(
                    "d1",
                    "Shipped",
                    &[],
                    &[tag("AGGREGATE_ID", "order-1"), tag("Order", "order-1")],
                ),
                tagged(
                    "d2",
                    "Shipped",
                    &[],
                    &[tag("Order", "order-1"), tag("AGGREGATE_ID", "order-1")],
                ),
                tagged(
                    "d3",
                    "Shipped",
                    &[],
                    &[
                        tag("Customer", "cust-1"),
                        tag("AGGREGATE_ID", "order-1"),
                        tag("Zeta", "order-1"),
                        tag("Alpha", "order-1"),
                    ],
                ),
                tagged("d4", "Shipped", &[], &[tag("Order", "order-1")]),
                tagged("d5", "Loose", &[], &[tag("colour", "red")]),
                tagged("d6", "Bare", &[], &[]),
                tagged(
                    "d7",
                    "Twice",
                    &[],
                    &[tag("AGGREGATE_ID", "order-1"), tag("AGGREGATE_ID", "order-2")],
                ),
            ]))
            .await,
    );
    tokens("classic.list_events of tagged events", &mut store, head).await;
    for (label, request) in [
        (
            "order-1",
            GetAggregateEventsRequest {
                aggregate_id: "order-1".to_owned(),
                ..GetAggregateEventsRequest::default()
            },
        ),
        (
            "order-1,initial=1",
            GetAggregateEventsRequest {
                aggregate_id: "order-1".to_owned(),
                initial_sequence: 1,
                ..GetAggregateEventsRequest::default()
            },
        ),
        (
            "order-1,initial=head",
            GetAggregateEventsRequest {
                aggregate_id: "order-1".to_owned(),
                initial_sequence: head,
                ..GetAggregateEventsRequest::default()
            },
        ),
        (
            "order-1,max=head+1",
            GetAggregateEventsRequest {
                aggregate_id: "order-1".to_owned(),
                max_sequence: head + 1,
                ..GetAggregateEventsRequest::default()
            },
        ),
        (
            "order-1,max=head+2",
            GetAggregateEventsRequest {
                aggregate_id: "order-1".to_owned(),
                max_sequence: head + 2,
                ..GetAggregateEventsRequest::default()
            },
        ),
        (
            "order-1,min_token=head+1",
            GetAggregateEventsRequest {
                aggregate_id: "order-1".to_owned(),
                min_token: head + 1,
                ..GetAggregateEventsRequest::default()
            },
        ),
        (
            "order-2",
            GetAggregateEventsRequest {
                aggregate_id: "order-2".to_owned(),
                ..GetAggregateEventsRequest::default()
            },
        ),
        ("empty id", GetAggregateEventsRequest::default()),
    ] {
        drain(
            &format!("classic.aggregate_events({label})"),
            store.list_aggregate_events(request),
        )
        .await;
    }

    // ---- Snapshots, both ways -----------------------------------------------------------
    for (label, sequence) in [("@5", 5), ("@9", 9), ("@5 again", 5)] {
        show(
            &format!("classic.append_snapshot(order-1{label})"),
            &store
                .append_snapshot(Event {
                    snapshot: true,
                    ..rich(&format!("snap{label}"), "order-1", sequence)
                })
                .await,
        );
    }
    for key in ["order-1", "sn-order-1", "AGGREGATE_ID=order-1"] {
        drain(
            &format!("dcb.snapshots.list({key})"),
            snapshots.list(dcb::ListSnapshotsRequest {
                key: key.as_bytes().to_vec(),
                from_sequence: 0,
                to_sequence: i64::MAX,
            }),
        )
        .await;
    }
    show(
        "dcb.snapshots.add(order-1@20, order-2@3)",
        &snapshots
            .add(dcb::AddSnapshotRequest {
                key: b"order-1".to_vec(),
                sequence: 20,
                prune: false,
                snapshot: Some(dcb::Snapshot {
                    name: "OrderState".to_owned(),
                    version: "3".to_owned(),
                    payload: b"state".to_vec(),
                    timestamp: BASE + 5,
                    metadata: HashMap::from([("k".to_owned(), "v".to_owned())]),
                }),
            })
            .await,
    );
    for (label, request) in [
        (
            "order-1, defaults",
            GetAggregateSnapshotsRequest {
                aggregate_id: "order-1".to_owned(),
                ..GetAggregateSnapshotsRequest::default()
            },
        ),
        (
            "order-1, max=MAX, results=10",
            GetAggregateSnapshotsRequest {
                aggregate_id: "order-1".to_owned(),
                max_sequence: i64::MAX,
                max_results: 10,
                ..GetAggregateSnapshotsRequest::default()
            },
        ),
        (
            "order-1, max=MAX, results=1",
            GetAggregateSnapshotsRequest {
                aggregate_id: "order-1".to_owned(),
                max_sequence: i64::MAX,
                max_results: 1,
                ..GetAggregateSnapshotsRequest::default()
            },
        ),
        (
            "order-1, 6..=9, results=10",
            GetAggregateSnapshotsRequest {
                aggregate_id: "order-1".to_owned(),
                initial_sequence: 6,
                max_sequence: 9,
                max_results: 10,
            },
        ),
        (
            "order-1, 6..=10, results=10",
            GetAggregateSnapshotsRequest {
                aggregate_id: "order-1".to_owned(),
                initial_sequence: 6,
                max_sequence: 10,
                max_results: 10,
            },
        ),
    ] {
        drain(
            &format!("classic.aggregate_snapshots({label})"),
            store.list_aggregate_snapshots(request),
        )
        .await;
    }
    drain(
        "classic.aggregate_events(order-1, allow_snapshots)",
        store.list_aggregate_events(GetAggregateEventsRequest {
            aggregate_id: "order-1".to_owned(),
            allow_snapshots: true,
            ..GetAggregateEventsRequest::default()
        }),
    )
    .await;

    // ---- Queries ------------------------------------------------------------------------
    for expression in [
        "",
        "type = \"Shipped\"",
        "eventIdentifier = \"c0\"",
        "token >= 2 | limit(2)",
        "select(token, type)",
        "count()",
        "aggregateIdentifier = \"order-1\"",
        "payloadType = \"Shipped\"",
        "tags.AGGREGATE_ID = \"order-1\"",
        "metaData.text = \"t\"",
        "this is not a query",
    ] {
        query(&format!("classic.query({expression:?})"), &mut store, expression, false).await;
    }
    for expression in ["", "key = \"order-1\"", "sequence > 5", "count()"] {
        query(
            &format!("classic.query_snapshots({expression:?})"),
            &mut store,
            expression,
            true,
        )
        .await;
    }

    // ---- Transformations ----------------------------------------------------------------
    let id = TransformationId {
        id: "no-such-transformation".to_owned(),
    };
    drain("transformations", transformer.transformations(())).await;
    drain(
        "cancel_transformation(unknown)",
        transformer.cancel_transformation(id.clone()),
    )
    .await;
    drain(
        "apply_transformation(unknown)",
        transformer.apply_transformation(ApplyTransformationRequest {
            transformation_id: Some(id),
            last_sequence: 0,
        }),
    )
    .await;
}

/// Builds the events of a case from the head of the context.
type Events = Box<dyn Fn(i64) -> Vec<Event>>;

/// Runs the cases that tell how an aggregate append's condition is derived.
pub(crate) async fn markers(channel: Intercepted) {
    let mut store = EventStoreClient::new(channel);
    let untyped = |id: &str, aggregate: &str, sequence: i64| Event {
        aggregate_type: String::new(),
        ..plain(id, aggregate, sequence)
    };
    show(
        "setup",
        &store
            .append_event(tokio_stream::iter(vec![
                plain("x0", "X", 0),
                plain("p1", "", 0),
                plain("p2", "", 0),
            ]))
            .await,
    );
    let cases: Vec<(&str, Events)> = vec![
        (
            "[X head, X 0]",
            Box::new(|head| vec![plain("a", "X", head), plain("b", "X", 0)]),
        ),
        (
            "[X 0, X head]",
            Box::new(|head| vec![plain("c", "X", 0), plain("d", "X", head)]),
        ),
        (
            "[Y 0, X head]",
            Box::new(|head| vec![plain("e", "Y", 0), plain("f", "X", head)]),
        ),
        (
            "[X head, Z 0]",
            Box::new(|head| vec![plain("g", "X", head), plain("h", "Z", 0)]),
        ),
        (
            "[W head, X 0]",
            Box::new(|head| vec![plain("g2", "W", head), plain("h2", "X", 0)]),
        ),
        ("[untyped X 0]", Box::new(move |_| vec![untyped("i", "X", 0)])),
        (
            "[plain 0, X 0]",
            Box::new(|_| vec![plain("j", "", 0), plain("k", "X", 0)]),
        ),
        (
            "[plain 999, X head]",
            Box::new(|head| vec![plain("l", "", 999), plain("m", "X", head)]),
        ),
        (
            "[plain head, X 0]",
            Box::new(|head| vec![plain("n", "", head), plain("o", "X", 0)]),
        ),
        ("[X head-1]", Box::new(|head| vec![plain("q", "X", head - 1)])),
    ];
    for (label, events) in cases {
        let head = store
            .get_last_token(GetLastTokenRequest {})
            .await
            .map_or(0, |reply| reply.into_inner().token + 1);
        show(
            &format!("append {label} at head {head}"),
            &store.append_event(tokio_stream::iter(events(head))).await,
        );
    }
    tokens("all", &mut store, 0).await;
}

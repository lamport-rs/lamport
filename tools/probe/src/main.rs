//! Drives the event-side client protocol against a running server and prints every response.
//!
//! Usage: `lamport-probe <grpc-endpoint> <classic|dcb|streams|compat|markers|processors|commands|queries> [context]`. The
//! context, `default` unless named, must exist and be empty, and must be a DCB context for the `dcb`, `compat`,
//! and `markers` scenarios. The `processors` scenario stores nothing in the context; it plays applications that
//! report event processors and administers them, and neither does `commands`, which plays command handlers
//! and dispatches commands at them, and `queries`, which does the same for queries.

mod commands;
mod compat;
mod processors;
mod queries;

use std::fmt::Debug;
use std::time::Duration;

use lamport_frontend::proto::compat::{ACCESS_TOKEN_METADATA_KEY, CONTEXT_METADATA_KEY};
use lamport_frontend::proto::grpc::SerializedObject;
use lamport_frontend::proto::grpc::control::platform_inbound_instruction::Request as Inbound;
use lamport_frontend::proto::grpc::control::platform_service_client::PlatformServiceClient;
use lamport_frontend::proto::grpc::control::{ClientIdentification, Heartbeat, PlatformInboundInstruction};
use lamport_frontend::proto::grpc::event::dcb;
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::dcb_snapshot_store_client::DcbSnapshotStoreClient;
use lamport_frontend::proto::grpc::event::dcb::snapshotted_dcb_event_store_client::SnapshottedDcbEventStoreClient;
use lamport_frontend::proto::grpc::event::event_scheduler_client::EventSchedulerClient;
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::event_transformation_service_client::EventTransformationServiceClient;
use lamport_frontend::proto::grpc::event::{
    self, ApplyTransformationRequest, CancelScheduledEventRequest, DeletedEvent, Event, GetAggregateEventsRequest,
    GetAggregateSnapshotsRequest, GetEventsRequest, GetFirstTokenRequest, GetLastTokenRequest, GetTokenAtRequest,
    QueryEventsRequest, ReadHighestSequenceNrRequest, ScheduleEventRequest, StartTransformationRequest,
    TransformRequest, TransformedEvent,
};
use lamport_frontend::proto::grpc::streams;
use lamport_frontend::proto::grpc::streams::persistent_stream_service_client::PersistentStreamServiceClient;
use lamport_frontend::proto::grpc::streams::stream_request::Request as StreamAction;
use tokio_stream::StreamExt;
use tonic::metadata::MetadataValue;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;
use tonic::{Request, Status, Streaming};

/// Context the scenario runs in, when one was named on the command line.
static CONTEXT: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// Access token sent with every call, when `LAMPORT_PROBE_TOKEN` is set.
static TOKEN: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// How long a stream may stay silent before the probe stops reading it.
const QUIET: Duration = Duration::from_millis(700);

type Intercepted = InterceptedService<Channel, fn(Request<()>) -> Result<Request<()>, Status>>;

/// Adds the context metadata every call must carry.
///
/// # Errors
///
/// Never fails; the signature is the one an interceptor must have.
#[allow(clippy::unnecessary_wraps, reason = "an interceptor returns a Result")]
fn with_context(mut request: Request<()>) -> Result<Request<()>, Status> {
    request.metadata_mut().insert(
        CONTEXT_METADATA_KEY,
        MetadataValue::from_static(CONTEXT.get().map_or("default", String::as_str)),
    );
    if let Some(token) = TOKEN.get() {
        request
            .metadata_mut()
            .insert(ACCESS_TOKEN_METADATA_KEY, MetadataValue::from_static(token));
    }
    Ok(request)
}

fn show<T: Debug>(label: &str, result: &Result<T, Status>) {
    match result {
        Ok(value) => println!("## {label}\nOK {value:?}\n"),
        Err(status) => println!(
            "## {label}\nERR code={:?} message={:?} metadata={:?}\n",
            status.code(),
            status.message(),
            status.metadata()
        ),
    }
}

/// Prints stream messages until the stream ends, fails, or stays quiet.
///
/// A server may withhold response headers until it has a first message, so opening the
/// stream is subject to the same quiet period as reading it.
async fn drain<T, F>(label: &str, open: F)
where
    T: Debug,
    F: Future<Output = Result<tonic::Response<Streaming<T>>, Status>>,
{
    println!("## {label}");
    let mut stream = match tokio::time::timeout(QUIET, open).await {
        Ok(Ok(response)) => response.into_inner(),
        Ok(Err(status)) => {
            println!("OPEN-ERR code={:?} message={:?}\n", status.code(), status.message());
            return;
        }
        Err(_) => {
            println!("QUIET (no response headers yet)\n");
            return;
        }
    };
    loop {
        match tokio::time::timeout(QUIET, stream.next()).await {
            Ok(Some(Ok(message))) => println!("MSG {message:?}"),
            Ok(Some(Err(status))) => {
                println!(
                    "END-ERR code={:?} message={:?} metadata={:?}\n",
                    status.code(),
                    status.message(),
                    status.metadata()
                );
                return;
            }
            Ok(None) => {
                println!("END-OK trailers={:?}\n", stream.trailers().await);
                return;
            }
            Err(_) => {
                println!("QUIET (stream still open)\n");
                return;
            }
        }
    }
}

fn classic_event(payload: &str, timestamp: i64) -> Event {
    Event {
        message_identifier: format!("id-{payload}"),
        timestamp,
        payload: Some(SerializedObject {
            r#type: "string".to_owned(),
            revision: String::new(),
            data: payload.as_bytes().to_vec(),
        }),
        ..Event::default()
    }
}

fn domain_event(payload: &str, aggregate: &str, sequence: i64, timestamp: i64) -> Event {
    Event {
        aggregate_identifier: aggregate.to_owned(),
        aggregate_sequence_number: sequence,
        aggregate_type: "Aggregate".to_owned(),
        ..classic_event(payload, timestamp)
    }
}

async fn platform(channel: Intercepted) {
    let mut client = PlatformServiceClient::new(channel);
    let identification = ClientIdentification {
        client_id: "probe-1".to_owned(),
        component_name: "probe".to_owned(),
        version: "4.0".to_owned(),
        ..ClientIdentification::default()
    };
    show(
        "platform.get_platform_server",
        &client.get_platform_server(identification.clone()).await,
    );

    let instructions = vec![
        PlatformInboundInstruction {
            request: Some(Inbound::Register(identification)),
            instruction_id: "reg-1".to_owned(),
        },
        PlatformInboundInstruction {
            request: Some(Inbound::Heartbeat(Heartbeat {})),
            instruction_id: "hb-1".to_owned(),
        },
        PlatformInboundInstruction {
            request: Some(Inbound::Heartbeat(Heartbeat {})),
            instruction_id: String::new(),
        },
    ];
    let outbound = tokio_stream::iter(instructions).chain(tokio_stream::pending());
    drain("platform.open_stream", client.open_stream(outbound)).await;
}

#[allow(clippy::too_many_lines, reason = "a linear script reads best in one place")]
async fn classic(channel: Intercepted) {
    let mut store = EventStoreClient::new(channel.clone());
    let mut scheduler = EventSchedulerClient::new(channel.clone());
    let mut transformer = EventTransformationServiceClient::new(channel);
    let base = 1_700_000_000_000_i64;

    show(
        "empty.first_token",
        &store.get_first_token(GetFirstTokenRequest {}).await,
    );
    show("empty.last_token", &store.get_last_token(GetLastTokenRequest {}).await);
    show(
        "empty.token_at",
        &store.get_token_at(GetTokenAtRequest { instant: base }).await,
    );
    drain(
        "empty.list_events(token=0,permits=10)",
        store.list_events(
            tokio_stream::iter(vec![GetEventsRequest {
                tracking_token: 0,
                number_of_permits: 10,
                ..GetEventsRequest::default()
            }])
            .chain(tokio_stream::pending()),
        ),
    )
    .await;
    show(
        "empty.highest_sequence",
        &store
            .read_highest_sequence_nr(ReadHighestSequenceNrRequest {
                aggregate_id: "agg1".to_owned(),
                from_sequence_nr: 0,
            })
            .await,
    );

    let batch = vec![
        classic_event("e0", base),
        domain_event("e1", "agg1", 0, base + 100),
        domain_event("e2", "agg1", 1, base + 100),
        classic_event("e3", base + 200),
    ];
    show("append(4 events)", &store.append_event(tokio_stream::iter(batch)).await);
    show(
        "append(empty)",
        &store.append_event(tokio_stream::iter(Vec::<Event>::new())).await,
    );
    show(
        "append(duplicate aggregate sequence)",
        &store
            .append_event(tokio_stream::iter(vec![domain_event("dup", "agg1", 1, base)]))
            .await,
    );
    show(
        "append(gap in aggregate sequence)",
        &store
            .append_event(tokio_stream::iter(vec![domain_event("gap", "agg1", 5, base)]))
            .await,
    );
    show("first_token", &store.get_first_token(GetFirstTokenRequest {}).await);
    show("last_token", &store.get_last_token(GetLastTokenRequest {}).await);
    for (label, instant) in [
        ("token_at(before all)", base - 1),
        ("token_at(first)", base),
        ("token_at(between)", base + 50),
        ("token_at(e1/e2)", base + 100),
        ("token_at(last)", base + 200),
        ("token_at(after all)", base + 10_000),
    ] {
        show(label, &store.get_token_at(GetTokenAtRequest { instant }).await);
    }
    show(
        "highest_sequence(agg1)",
        &store
            .read_highest_sequence_nr(ReadHighestSequenceNrRequest {
                aggregate_id: "agg1".to_owned(),
                from_sequence_nr: 0,
            })
            .await,
    );

    for (label, token, permits) in [
        ("list_events(token=0,permits=10)", 0, 10),
        ("list_events(token=-1,permits=10)", -1, 10),
        ("list_events(token=2,permits=1)", 2, 1),
        ("list_events(token=99,permits=10)", 99, 10),
    ] {
        drain(
            label,
            store.list_events(
                tokio_stream::iter(vec![GetEventsRequest {
                    tracking_token: token,
                    number_of_permits: permits,
                    ..GetEventsRequest::default()
                }])
                .chain(tokio_stream::pending()),
            ),
        )
        .await;
    }

    show(
        "append_snapshot(agg1@1)",
        &store
            .append_snapshot(Event {
                snapshot: true,
                ..domain_event("snap1", "agg1", 1, base + 300)
            })
            .await,
    );
    for (label, request) in [
        (
            "aggregate_events(agg1)",
            GetAggregateEventsRequest {
                aggregate_id: "agg1".to_owned(),
                ..GetAggregateEventsRequest::default()
            },
        ),
        (
            "aggregate_events(agg1,allow_snapshots)",
            GetAggregateEventsRequest {
                aggregate_id: "agg1".to_owned(),
                allow_snapshots: true,
                ..GetAggregateEventsRequest::default()
            },
        ),
        (
            "aggregate_events(agg1,initial=1)",
            GetAggregateEventsRequest {
                aggregate_id: "agg1".to_owned(),
                initial_sequence: 1,
                ..GetAggregateEventsRequest::default()
            },
        ),
        (
            "aggregate_events(unknown)",
            GetAggregateEventsRequest {
                aggregate_id: "nope".to_owned(),
                ..GetAggregateEventsRequest::default()
            },
        ),
    ] {
        drain(label, store.list_aggregate_events(request)).await;
    }
    drain(
        "aggregate_snapshots(agg1)",
        store.list_aggregate_snapshots(GetAggregateSnapshotsRequest {
            aggregate_id: "agg1".to_owned(),
            max_sequence: i64::MAX,
            max_results: 10,
            ..GetAggregateSnapshotsRequest::default()
        }),
    )
    .await;

    for (label, live, snapshots) in [
        ("query(events,not live)", false, false),
        ("query(events,live)", true, false),
        ("query(snapshots,not live)", false, true),
        ("query(snapshots,live)", true, true),
    ] {
        drain(
            label,
            store.query_events(
                tokio_stream::iter(vec![QueryEventsRequest {
                    number_of_permits: 100,
                    live_events: live,
                    query_snapshots: snapshots,
                    ..QueryEventsRequest::default()
                }])
                .chain(tokio_stream::pending()),
            ),
        )
        .await;
    }

    let schedule_reply = scheduler
        .schedule_event(ScheduleEventRequest {
            instant: base * 2,
            event: Some(classic_event("later", base)),
        })
        .await;
    show("schedule", &schedule_reply);
    if let Ok(token) = schedule_reply {
        let token = token.into_inner().token;
        show(
            "cancel_schedule",
            &scheduler
                .cancel_scheduled_event(CancelScheduledEventRequest { token: token.clone() })
                .await,
        );
        show(
            "cancel_schedule(again)",
            &scheduler
                .cancel_scheduled_event(CancelScheduledEventRequest { token })
                .await,
        );
    }
    show(
        "cancel_schedule(unknown)",
        &scheduler
            .cancel_scheduled_event(CancelScheduledEventRequest {
                token: "unknown".to_owned(),
            })
            .await,
    );

    drain("transformations(none)", transformer.transformations(())).await;
    let started = transformer
        .start_transformation(StartTransformationRequest {
            description: "first".to_owned(),
        })
        .await;
    show("start_transformation", &started);
    show(
        "start_transformation(while active)",
        &transformer
            .start_transformation(StartTransformationRequest {
                description: "second".to_owned(),
            })
            .await,
    );
    if let Ok(id) = started {
        let id = id.into_inner();
        let requests = vec![
            TransformRequest {
                transformation_id: Some(id.clone()),
                sequence: 0,
                request: Some(event::transform_request::Request::DeleteEvent(DeletedEvent {
                    token: 0,
                })),
            },
            TransformRequest {
                transformation_id: Some(id.clone()),
                sequence: 1,
                request: Some(event::transform_request::Request::ReplaceEvent(TransformedEvent {
                    token: 3,
                    event: Some(classic_event("replaced", base + 200)),
                })),
            },
        ];
        drain(
            "transform_events",
            transformer.transform_events(tokio_stream::iter(requests).chain(tokio_stream::pending())),
        )
        .await;
        drain("transformations(active)", transformer.transformations(())).await;
        drain(
            "apply_transformation",
            transformer.apply_transformation(ApplyTransformationRequest {
                transformation_id: Some(id.clone()),
                last_sequence: 1,
            }),
        )
        .await;
        for attempt in 0..20 {
            tokio::time::sleep(Duration::from_millis(250)).await;
            drain(
                &format!("transformations(after apply, poll {attempt})"),
                transformer.transformations(()),
            )
            .await;
        }
        drain(
            "list_events(after transformation)",
            store.list_events(
                tokio_stream::iter(vec![GetEventsRequest {
                    tracking_token: 0,
                    number_of_permits: 10,
                    ..GetEventsRequest::default()
                }])
                .chain(tokio_stream::pending()),
            ),
        )
        .await;
        drain("cancel_transformation(applied)", transformer.cancel_transformation(id)).await;
    }
    let second = transformer
        .start_transformation(StartTransformationRequest {
            description: "to cancel".to_owned(),
        })
        .await;
    show("start_transformation(second)", &second);
    if let Ok(id) = second {
        drain(
            "cancel_transformation",
            transformer.cancel_transformation(id.into_inner()),
        )
        .await;
        drain("transformations(after cancel)", transformer.transformations(())).await;
    }
}

fn tag(key: &str, value: &str) -> dcb::Tag {
    dcb::Tag {
        key: key.as_bytes().to_vec(),
        value: value.as_bytes().to_vec(),
    }
}

fn dcb_event(id: &str, name: &str, timestamp: i64, tags: &[dcb::Tag]) -> dcb::TaggedEvent {
    dcb::TaggedEvent {
        event: Some(dcb::Event {
            identifier: id.to_owned(),
            timestamp,
            name: name.to_owned(),
            version: "0.0.1".to_owned(),
            ..dcb::Event::default()
        }),
        tag: tags.to_vec(),
    }
}

fn criterion(names: &[&str], tags: &[dcb::Tag]) -> dcb::Criterion {
    dcb::Criterion {
        tags_and_names: Some(dcb::TagsAndNamesCriterion {
            name: names.iter().map(|name| (*name).to_owned()).collect(),
            tag: tags.to_vec(),
        }),
    }
}

fn snapshot(payload: &str) -> dcb::Snapshot {
    dcb::Snapshot {
        name: "snapshot-name".to_owned(),
        version: "0.0.1".to_owned(),
        payload: payload.as_bytes().to_vec(),
        timestamp: 1,
        ..dcb::Snapshot::default()
    }
}

#[allow(clippy::too_many_lines, reason = "a linear script reads best in one place")]
async fn dcb_scenario(channel: Intercepted) {
    let mut store = DcbEventStoreClient::new(channel.clone());
    let mut snapshots = DcbSnapshotStoreClient::new(channel.clone());
    let mut snapshotted = SnapshottedDcbEventStoreClient::new(channel);
    let base = 1_700_000_000_000_i64;
    let (a, b) = (tag("k", "a"), tag("k", "b"));

    show("empty.head", &store.get_head(dcb::GetHeadRequest {}).await);
    show("empty.tail", &store.get_tail(dcb::GetTailRequest {}).await);
    show(
        "empty.sequence_at",
        &store
            .get_sequence_at(dcb::GetSequenceAtRequest { timestamp: base })
            .await,
    );
    drain("empty.source", store.source(dcb::SourceEventsRequest::default())).await;
    drain("empty.stream", store.stream(dcb::StreamEventsRequest::default())).await;
    show(
        "empty.tags_for(0)",
        &store.get_tags(dcb::GetTagsRequest { sequence: 0 }).await,
    );

    let append = |condition: Option<dcb::ConsistencyCondition>, events: Vec<dcb::TaggedEvent>| {
        tokio_stream::iter(vec![dcb::AppendEventsRequest {
            condition,
            event: events,
        }])
    };
    show(
        "append(e0 tag a)",
        &store
            .append(append(
                None,
                vec![dcb_event("e0", "n1", base, std::slice::from_ref(&a))],
            ))
            .await,
    );
    show(
        "append(e1 tag b, e2 no tag)",
        &store
            .append(append(
                None,
                vec![
                    dcb_event("e1", "n2", base + 500, std::slice::from_ref(&b)),
                    dcb_event("e2", "n1", base + 1000, &[]),
                ],
            ))
            .await,
    );
    show(
        "append(two requests in one call)",
        &store
            .append(tokio_stream::iter(vec![
                dcb::AppendEventsRequest {
                    condition: None,
                    event: vec![dcb_event("e3", "n3", base + 1500, &[])],
                },
                dcb::AppendEventsRequest {
                    condition: None,
                    event: vec![dcb_event("e4", "n3", base + 1500, &[])],
                },
            ]))
            .await,
    );
    // An append call that sends no request never completes on Axon Server, so it is not probed.
    show(
        "append(condition marker=0, tag a) -> conflict",
        &store
            .append(append(
                Some(dcb::ConsistencyCondition {
                    consistency_marker: 0,
                    criterion: vec![criterion(&[], std::slice::from_ref(&a))],
                }),
                vec![dcb_event("c1", "n1", base, std::slice::from_ref(&a))],
            ))
            .await,
    );
    show(
        "append(condition marker=1, tag a) -> ok",
        &store
            .append(append(
                Some(dcb::ConsistencyCondition {
                    consistency_marker: 1,
                    criterion: vec![criterion(&[], std::slice::from_ref(&a))],
                }),
                vec![dcb_event("c2", "n1", base + 2000, std::slice::from_ref(&a))],
            ))
            .await,
    );
    show(
        "append(condition marker=0, no criterion)",
        &store
            .append(append(
                Some(dcb::ConsistencyCondition {
                    consistency_marker: 0,
                    criterion: Vec::new(),
                }),
                vec![dcb_event("c3", "n9", base + 2000, &[])],
            ))
            .await,
    );
    show("head", &store.get_head(dcb::GetHeadRequest {}).await);
    show("tail", &store.get_tail(dcb::GetTailRequest {}).await);
    for (label, timestamp) in [
        ("sequence_at(before all)", base - 1),
        ("sequence_at(exact e1)", base + 500),
        ("sequence_at(between e1,e2)", base + 750),
        ("sequence_at(after all)", base + 100_000),
    ] {
        show(
            label,
            &store.get_sequence_at(dcb::GetSequenceAtRequest { timestamp }).await,
        );
    }

    for (label, request) in [
        ("source(all)", dcb::SourceEventsRequest::default()),
        (
            "source(from=2)",
            dcb::SourceEventsRequest {
                from_sequence: 2,
                criterion: Vec::new(),
            },
        ),
        (
            "source(from=head+10)",
            dcb::SourceEventsRequest {
                from_sequence: 99,
                criterion: Vec::new(),
            },
        ),
        (
            "source(tag a)",
            dcb::SourceEventsRequest {
                from_sequence: 0,
                criterion: vec![criterion(&[], std::slice::from_ref(&a))],
            },
        ),
        (
            "source(name n1)",
            dcb::SourceEventsRequest {
                from_sequence: 0,
                criterion: vec![criterion(&["n1"], &[])],
            },
        ),
        (
            "source(tag a AND name n1)",
            dcb::SourceEventsRequest {
                from_sequence: 0,
                criterion: vec![criterion(&["n1"], std::slice::from_ref(&a))],
            },
        ),
        (
            "source(tag a AND tag b)",
            dcb::SourceEventsRequest {
                from_sequence: 0,
                criterion: vec![criterion(&[], &[a.clone(), b.clone()])],
            },
        ),
        (
            "source(tag a OR tag b)",
            dcb::SourceEventsRequest {
                from_sequence: 0,
                criterion: vec![
                    criterion(&[], std::slice::from_ref(&a)),
                    criterion(&[], std::slice::from_ref(&b)),
                ],
            },
        ),
        (
            "source(name n1 or n2)",
            dcb::SourceEventsRequest {
                from_sequence: 0,
                criterion: vec![criterion(&["n1", "n2"], &[])],
            },
        ),
    ] {
        drain(label, store.source(request)).await;
    }
    drain(
        "stream(from=3)",
        store.stream(dcb::StreamEventsRequest {
            from_sequence: 3,
            criterion: Vec::new(),
        }),
    )
    .await;
    drain(
        "stream(tag b)",
        store.stream(dcb::StreamEventsRequest {
            from_sequence: 0,
            criterion: vec![criterion(&[], std::slice::from_ref(&b))],
        }),
    )
    .await;

    show(
        "tags_for(0)",
        &store.get_tags(dcb::GetTagsRequest { sequence: 0 }).await,
    );
    show(
        "tags_for(unknown 99)",
        &store.get_tags(dcb::GetTagsRequest { sequence: 99 }).await,
    );
    show(
        "add_tags(0, b + a)",
        &store
            .add_tags(dcb::AddTagsRequest {
                sequence: 0,
                tag: vec![b.clone(), a.clone()],
            })
            .await,
    );
    show(
        "tags_for(0) after add",
        &store.get_tags(dcb::GetTagsRequest { sequence: 0 }).await,
    );
    show(
        "remove_tags(0, a + missing)",
        &store
            .remove_tags(dcb::RemoveTagsRequest {
                sequence: 0,
                tag: vec![a.clone(), tag("x", "y")],
            })
            .await,
    );
    show(
        "tags_for(0) after remove",
        &store.get_tags(dcb::GetTagsRequest { sequence: 0 }).await,
    );
    // Adding tags to a sequence that does not exist never completes on Axon Server, so it is not probed.
    drain(
        "source(tag a) after retag",
        store.source(dcb::SourceEventsRequest {
            from_sequence: 0,
            criterion: vec![criterion(&[], std::slice::from_ref(&a))],
        }),
    )
    .await;

    let key = b"key-1".to_vec();
    let add = |sequence: i64, prune: bool, payload: &str| dcb::AddSnapshotRequest {
        key: b"key-1".to_vec(),
        sequence,
        prune,
        snapshot: Some(snapshot(payload)),
    };
    drain(
        "snapshots.list(empty request)",
        snapshots.list(dcb::ListSnapshotsRequest::default()),
    )
    .await;
    show(
        "snapshots.get_last(missing)",
        &snapshots
            .get_last(dcb::GetLastSnapshotRequest { key: key.clone() })
            .await,
    );
    for sequence in [50, 25, 75, 100] {
        show(
            &format!("snapshots.add({sequence})"),
            &snapshots.add(add(sequence, false, "v1")).await,
        );
    }
    show("snapshots.add(75 again)", &snapshots.add(add(75, false, "v2")).await);
    show(
        "snapshots.get_last",
        &snapshots
            .get_last(dcb::GetLastSnapshotRequest { key: key.clone() })
            .await,
    );
    for (label, from, to) in [
        ("snapshots.list(0..max)", 0, i64::MAX),
        ("snapshots.list(50..100)", 50, 100),
        ("snapshots.list(0..0)", 0, 0),
        ("snapshots.list(60..70)", 60, 70),
    ] {
        drain(
            label,
            snapshots.list(dcb::ListSnapshotsRequest {
                key: key.clone(),
                from_sequence: from,
                to_sequence: to,
            }),
        )
        .await;
    }
    drain(
        "snapshots.list(other key)",
        snapshots.list(dcb::ListSnapshotsRequest {
            key: b"other".to_vec(),
            from_sequence: 0,
            to_sequence: i64::MAX,
        }),
    )
    .await;
    show(
        "snapshots.delete(to=50)",
        &snapshots
            .delete(dcb::DeleteSnapshotsRequest {
                key: key.clone(),
                to_sequence: 50,
            })
            .await,
    );
    drain(
        "snapshots.list after delete(to=50)",
        snapshots.list(dcb::ListSnapshotsRequest {
            key: key.clone(),
            from_sequence: 0,
            to_sequence: i64::MAX,
        }),
    )
    .await;
    show("snapshots.add(90, prune)", &snapshots.add(add(90, true, "v3")).await);
    drain(
        "snapshots.list after prune at 90",
        snapshots.list(dcb::ListSnapshotsRequest {
            key: key.clone(),
            from_sequence: 0,
            to_sequence: i64::MAX,
        }),
    )
    .await;
    show(
        "snapshots.delete(to=max)",
        &snapshots
            .delete(dcb::DeleteSnapshotsRequest {
                key: key.clone(),
                to_sequence: i64::MAX,
            })
            .await,
    );
    show(
        "snapshots.get_last(after delete all)",
        &snapshots
            .get_last(dcb::GetLastSnapshotRequest { key: key.clone() })
            .await,
    );

    drain(
        "snapshotted.source(no snapshot)",
        snapshotted.source(dcb::SnapshottedSourceRequest {
            snapshot_key: b"none".to_vec(),
            criterion: vec![criterion(&["n1"], &[])],
        }),
    )
    .await;
    show(
        "snapshots.add(2 for sourcing)",
        &snapshots.add(add(2, false, "at-2")).await,
    );
    drain(
        "snapshotted.source(snapshot at 2)",
        snapshotted.source(dcb::SnapshottedSourceRequest {
            snapshot_key: key,
            criterion: vec![criterion(&["n1"], &[])],
        }),
    )
    .await;
}

fn stream_properties(segments: i32, policy: &str, position: i64) -> streams::InitializationProperties {
    streams::InitializationProperties {
        segments,
        initial_position: position,
        sequencing_policy: Some(streams::SequencingPolicy {
            policy_name: policy.to_owned(),
            parameter: Vec::new(),
        }),
        filter: String::new(),
        stream_name: "probe stream".to_owned(),
    }
}

fn stream_request(action: StreamAction) -> streams::StreamRequest {
    streams::StreamRequest { request: Some(action) }
}

/// Reads signals for a short while and prints them, returning what arrived.
async fn signals(label: &str, stream: &mut Streaming<streams::StreamSignal>) -> Vec<streams::StreamSignal> {
    println!("## {label}");
    let mut received = Vec::new();
    loop {
        match tokio::time::timeout(QUIET * 3, stream.next()).await {
            Ok(Some(Ok(signal))) => {
                println!("MSG {signal:?}");
                received.push(signal);
            }
            Ok(Some(Err(status))) => {
                println!("END-ERR code={:?} message={:?}\n", status.code(), status.message());
                return received;
            }
            Ok(None) => {
                println!("END-OK\n");
                return received;
            }
            Err(_) => {
                println!("QUIET (stream still open)\n");
                return received;
            }
        }
    }
}

async fn list_streams(label: &str, client: &mut PersistentStreamServiceClient<Intercepted>) {
    drain(label, client.list_streams(streams::ListStreamsRequest {})).await;
}

#[allow(clippy::too_many_lines, reason = "a linear script reads best in one place")]
async fn streams_scenario(channel: Intercepted) {
    let mut store = EventStoreClient::new(channel.clone());
    let mut client = PersistentStreamServiceClient::new(channel);
    let base = 1_700_000_000_000_i64;

    let mut batch = Vec::new();
    for index in 0..6 {
        batch.push(domain_event(&format!("a{index}"), "agg-a", index, base + index));
        batch.push(domain_event(&format!("b{index}"), "agg-b", index, base + index));
        batch.push(classic_event(&format!("n{index}"), base + index));
    }
    show(
        "append(18 events)",
        &store.append_event(tokio_stream::iter(batch)).await,
    );

    list_streams("list(none)", &mut client).await;
    for policy in [
        "SequentialPerAggregatePolicy",
        "SequentialPolicy",
        "FullConcurrencyPolicy",
        "NoSuchPolicy",
    ] {
        show(
            &format!("create({policy})"),
            &client
                .create_stream(streams::CreateStreamRequest {
                    stream_id: format!("probe-{policy}"),
                    initialization_properties: Some(stream_properties(2, policy, 0)),
                })
                .await,
        );
    }
    show(
        "create(again)",
        &client
            .create_stream(streams::CreateStreamRequest {
                stream_id: "probe-SequentialPerAggregatePolicy".to_owned(),
                initialization_properties: Some(stream_properties(4, "SequentialPolicy", 0)),
            })
            .await,
    );
    show(
        "create(head)",
        &client
            .create_stream(streams::CreateStreamRequest {
                stream_id: "probe-head".to_owned(),
                initialization_properties: Some(stream_properties(1, "SequentialPolicy", -99)),
            })
            .await,
    );
    show(
        "create(position 5)",
        &client
            .create_stream(streams::CreateStreamRequest {
                stream_id: "probe-five".to_owned(),
                initialization_properties: Some(stream_properties(1, "SequentialPolicy", 5)),
            })
            .await,
    );
    list_streams("list(after create)", &mut client).await;

    for (id, permits) in [
        ("probe-SequentialPerAggregatePolicy", 100),
        ("probe-SequentialPolicy", 100),
        ("probe-FullConcurrencyPolicy", 100),
        ("probe-head", 100),
        ("probe-five", 3),
    ] {
        let (requests, inbound) = tokio::sync::mpsc::channel(16);
        let open = streams::Open {
            stream_id: id.to_owned(),
            client_id: "probe-client".to_owned(),
            initialization_properties: None,
        };
        let _ignored = requests.send(stream_request(StreamAction::Open(open))).await;
        let Ok(response) = client
            .open_stream(tokio_stream::wrappers::ReceiverStream::new(inbound))
            .await
        else {
            println!("## open({id}) failed\n");
            continue;
        };
        let mut stream = response.into_inner();
        let opened = signals(&format!("open({id})"), &mut stream).await;
        for signal in &opened {
            let grant = streams::Requests {
                segment: signal.segment,
                requests: permits,
            };
            let _ignored = requests.send(stream_request(StreamAction::Requests(grant))).await;
        }
        let events = signals(&format!("events({id}, permits={permits})"), &mut stream).await;
        if id == "probe-SequentialPerAggregatePolicy" {
            list_streams("list(while connected, nothing acknowledged)", &mut client).await;
            for signal in events.iter().take(4) {
                if let Some(streams::stream_signal::Type::Event(event)) = &signal.r#type {
                    let position = event.event.as_ref().map_or(0, |event| event.token);
                    let ack = streams::ProgressAcknowledgement {
                        segment: signal.segment,
                        position,
                    };
                    let _ignored = requests
                        .send(stream_request(StreamAction::AcknowledgeProgress(ack)))
                        .await;
                }
            }
            let error = streams::SegmentError {
                segment: 1,
                error: "probe failure".to_owned(),
            };
            let _ignored = requests.send(stream_request(StreamAction::Error(error))).await;
            tokio::time::sleep(QUIET).await;
            list_streams("list(after acknowledgements and an error)", &mut client).await;

            let (second_requests, second_inbound) = tokio::sync::mpsc::channel(16);
            let open = streams::Open {
                stream_id: id.to_owned(),
                client_id: "probe-client-2".to_owned(),
                initialization_properties: None,
            };
            let _ignored = second_requests.send(stream_request(StreamAction::Open(open))).await;
            if let Ok(response) = client
                .open_stream(tokio_stream::wrappers::ReceiverStream::new(second_inbound))
                .await
            {
                let mut second = response.into_inner();
                signals("second client: signals after joining", &mut second).await;
                signals("first client: signals after a second client joined", &mut stream).await;
                list_streams("list(two clients)", &mut client).await;
                drop(second_requests);
                signals("second client: after closing its requests", &mut second).await;
            }
            signals("first client: signals after the second client left", &mut stream).await;

            drain(
                "reset(tail) while connected",
                client.reset_stream(streams::ResetStreamRequest {
                    stream_id: id.to_owned(),
                    options: Some(streams::ResetStreamConfiguration {
                        r#type: Some(streams::reset_stream_configuration::Type::Tail(())),
                    }),
                }),
            )
            .await;
            let after_reset = signals("first client: signals after reset", &mut stream).await;
            for signal in &after_reset {
                if matches!(signal.r#type, Some(streams::stream_signal::Type::Open(_))) {
                    let grant = streams::Requests {
                        segment: signal.segment,
                        requests: 3,
                    };
                    let _ignored = requests.send(stream_request(StreamAction::Requests(grant))).await;
                }
            }
            signals("first client: events after reset", &mut stream).await;
            drain(
                "update(segments=3, name)",
                client.update_stream(streams::UpdateStreamRequest {
                    stream_id: id.to_owned(),
                    segments: 3,
                    stream_name: "renamed".to_owned(),
                }),
            )
            .await;
            signals("first client: signals after update", &mut stream).await;
            list_streams("list(after update)", &mut client).await;
            drain(
                "delete while connected",
                client.delete_stream(streams::DeleteStreamRequest {
                    stream_id: id.to_owned(),
                }),
            )
            .await;
            signals("first client: signals after delete", &mut stream).await;
        }
        drop(requests);
        signals(&format!("after closing requests({id})"), &mut stream).await;
    }
    list_streams("list(at the end)", &mut client).await;

    let (requests, inbound) = tokio::sync::mpsc::channel(4);
    let open = streams::Open {
        stream_id: "probe-missing".to_owned(),
        client_id: "probe-client".to_owned(),
        initialization_properties: None,
    };
    let _ignored = requests.send(stream_request(StreamAction::Open(open))).await;
    drain(
        "open(unknown stream, no properties)",
        client.open_stream(tokio_stream::wrappers::ReceiverStream::new(inbound)),
    )
    .await;
    let (requests, inbound) = tokio::sync::mpsc::channel(4);
    let open = streams::Open {
        stream_id: "probe-created-on-open".to_owned(),
        client_id: "probe-client".to_owned(),
        initialization_properties: Some(stream_properties(1, "SequentialPolicy", 16)),
    };
    let _ignored = requests.send(stream_request(StreamAction::Open(open))).await;
    drain(
        "open(unknown stream, with properties)",
        client.open_stream(tokio_stream::wrappers::ReceiverStream::new(inbound)),
    )
    .await;
    drain(
        "delete(unknown)",
        client.delete_stream(streams::DeleteStreamRequest {
            stream_id: "nope".to_owned(),
        }),
    )
    .await;
    drain(
        "reset(unknown)",
        client.reset_stream(streams::ResetStreamRequest {
            stream_id: "nope".to_owned(),
            options: None,
        }),
    )
    .await;
}

/// Runs the platform handshake and then the named scenario.
///
/// # Errors
///
/// Fails when the arguments are missing or unknown, or when the endpoint cannot be reached.
///
/// # Panics
///
/// Panics if the async runtime cannot start.
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut arguments = std::env::args().skip(1);
    let endpoint = arguments.next().ok_or(
        "usage: lamport-probe <grpc-endpoint> <classic|dcb|streams|compat|markers|processors|commands|queries>",
    )?;
    let scenario = arguments.next().ok_or(
        "usage: lamport-probe <grpc-endpoint> <classic|dcb|streams|compat|markers|processors|commands|queries>",
    )?;

    if let Some(context) = arguments.next() {
        let _ignored = CONTEXT.set(context);
    }

    if let Ok(token) = std::env::var("LAMPORT_PROBE_TOKEN") {
        let _ignored = TOKEN.set(token);
    }

    let channel = Channel::from_shared(endpoint)?.connect().await?;
    let interceptor: fn(Request<()>) -> Result<Request<()>, Status> = with_context;
    let channel = InterceptedService::new(channel, interceptor);

    platform(channel.clone()).await;
    match scenario.as_str() {
        "classic" => classic(channel).await,
        "dcb" => dcb_scenario(channel).await,
        "streams" => streams_scenario(channel).await,
        "compat" => compat::compat(channel).await,
        "markers" => compat::markers(channel).await,
        "processors" => processors::processors(channel).await,
        "commands" => commands::commands(channel).await,
        "queries" => queries::queries(channel).await,
        other => return Err(format!("unknown scenario {other:?}").into()),
    }
    Ok(())
}

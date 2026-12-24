//! Writers read the tagged events of an entity and append on the condition that none was
//! added in between.

use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::source_events_response::Result as Sourced;
use lamport_frontend::proto::grpc::event::dcb::{
    AppendEventsRequest, ConsistencyCondition, Criterion, Event, SourceEventsRequest, Tag, TaggedEvent,
    TagsAndNamesCriterion,
};
use tokio_stream::StreamExt as _;

use super::{MAX_CONNECTIONS, PRELOAD_BATCH, Pace, Run, error_code, join, now_millis};
use crate::Error;
use crate::config::{Steps, TaggedAppend};
use crate::target::Connection;

/// The tag that identifies an entity.
fn tag_of(entity: usize) -> Tag {
    Tag {
        key: b"entity".to_vec(),
        value: entity.to_string().into_bytes(),
    }
}

/// Builds an event of an entity.
fn tagged_event(identifier: String, entity: usize, payload_bytes: usize) -> TaggedEvent {
    TaggedEvent {
        event: Some(Event {
            identifier,
            timestamp: now_millis(),
            name: "loadtest.Changed".to_owned(),
            version: "1".to_owned(),
            payload: vec![b'x'; payload_bytes],
            ..Event::default()
        }),
        tag: vec![tag_of(entity)],
    }
}

/// Gives every entity its history, without measuring.
///
/// The events are stored in turn, one of every entity before the next of any, as they would
/// be had the entities been written to over time: an entity's events then lie apart in the
/// store, not side by side as they would if each history were stored in one go.
pub(crate) async fn prepare(parameters: &TaggedAppend, run: &Run<'_>) -> Result<(), Error> {
    let events = parameters.entities * parameters.history;
    if events == 0 {
        return Ok(());
    }
    let connections = run.connections(MAX_CONNECTIONS).await?;
    let mut loaders = tokio::task::JoinSet::new();
    // Each loader takes every n-th batch, so batches of one loader never overlap another's.
    for (loader, connection) in connections.iter().cloned().enumerate() {
        let (parameters, loaders_count) = (parameters.clone(), connections.len());
        loaders.spawn(async move {
            let mut store = DcbEventStoreClient::new(connection);
            let mut first = loader * PRELOAD_BATCH;
            while first < events {
                let batch: Vec<TaggedEvent> = (first..events.min(first + PRELOAD_BATCH))
                    .map(|index| {
                        tagged_event(
                            format!("h{index}"),
                            index % parameters.entities,
                            parameters.payload_bytes,
                        )
                    })
                    .collect();
                let request = AppendEventsRequest {
                    condition: None,
                    event: batch,
                };
                store.append(tokio_stream::iter(vec![request])).await?;
                first += loaders_count * PRELOAD_BATCH;
            }
            Ok::<(), tonic::Status>(())
        });
    }
    while let Some(loaded) = loaders.join_next().await {
        loaded.map_err(|error| Error::Workload(error.to_string()))??;
    }
    Ok(())
}

/// Reads the events that match `criterion` and returns how many there are, with the marker.
async fn source(
    store: &mut DcbEventStoreClient<Connection>,
    criterion: Criterion,
) -> Result<(u64, i64), tonic::Status> {
    let request = SourceEventsRequest {
        from_sequence: 0,
        criterion: vec![criterion],
    };
    let mut replies = store.source(request).await?.into_inner();
    let (mut events, mut marker) = (0_u64, 0);
    while let Some(reply) = replies.next().await {
        match reply?.result {
            Some(Sourced::Event(_)) => events += 1,
            Some(Sourced::ConsistencyMarker(value)) => marker = value,
            None => {}
        }
    }
    Ok((events, marker))
}

pub(crate) async fn run(parameters: &TaggedAppend, run: &Run<'_>) -> Result<(), Error> {
    let connections = run.connections(parameters.writers).await?;
    let pace = Pace::new(run, parameters.rate);
    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..parameters.writers {
        let mut store = DcbEventStoreClient::new(connections[writer % connections.len()].clone());
        let (pace, stats, parameters) = (pace.clone(), std::sync::Arc::clone(&run.stats), parameters.clone());
        writers.spawn(async move {
            // A writer cycles through the entities that are its own, so conditions are
            // expected to hold; a violated one is counted as an error.
            let own: Vec<usize> = (writer..parameters.entities).step_by(parameters.writers).collect();
            // Where the writer's last append left each of its entities, for appends that are
            // not preceded by a read.
            let mut markers: Vec<Option<i64>> = vec![None; own.len()];
            let (mut turn, mut appended) = (0, 0_u64);
            while let Some(due) = pace.next().await {
                let slot = turn % own.len().max(1);
                let Some(entity) = own.get(slot).copied() else {
                    return;
                };
                turn += 1;
                let criterion = Criterion {
                    tags_and_names: Some(TagsAndNamesCriterion {
                        name: Vec::new(),
                        tag: vec![tag_of(entity)],
                    }),
                };

                let known = markers[slot].filter(|_| parameters.steps == Steps::Append);
                let marker = if let Some(marker) = known {
                    marker
                } else {
                    let source_started = std::time::Instant::now();
                    match source(&mut store, criterion.clone()).await {
                        Ok((events, marker)) => {
                            if parameters.steps != Steps::Append {
                                stats.succeeded("source", source_started.elapsed(), events);
                            }
                            marker
                        }
                        Err(status) => {
                            stats.failed("source", &error_code(&status));
                            continue;
                        }
                    }
                };
                if parameters.steps == Steps::Source {
                    continue;
                }

                appended += 1;
                let append_started = std::time::Instant::now();
                let request = AppendEventsRequest {
                    condition: Some(ConsistencyCondition {
                        consistency_marker: marker,
                        criterion: vec![criterion],
                    }),
                    event: vec![tagged_event(
                        format!("w{writer}-{appended}"),
                        entity,
                        parameters.payload_bytes,
                    )],
                };
                match store.append(tokio_stream::iter(vec![request])).await {
                    Ok(answer) => {
                        markers[slot] = Some(answer.into_inner().consistency_marker);
                        stats.succeeded("append", append_started.elapsed(), 1);
                        if parameters.steps == Steps::Cycle {
                            stats.succeeded("cycle", due.elapsed(), 1);
                        }
                    }
                    Err(status) => stats.failed("append", &error_code(&status)),
                }
            }
        });
    }
    join(writers).await
}

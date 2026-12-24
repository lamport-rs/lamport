//! Writers load an aggregate by replaying its events, then append its next event.

use lamport_frontend::proto::grpc::event::GetAggregateEventsRequest;
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use tokio_stream::StreamExt as _;

use super::{Pace, Run, aggregate_event, error_code, join};
use crate::Error;
use crate::config::EventSourcing;

fn name(aggregate: usize) -> String {
    format!("aggregate-{aggregate}")
}

/// Gives every aggregate its history, one aggregate per transaction.
///
/// An aggregate's event is numbered by its global sequence, and an append names where it
/// expects the aggregate's next event. A new aggregate is expected at 0, so its whole
/// history goes in one append; only the first event of an aggregate in an append is checked.
pub(crate) async fn prepare(parameters: &EventSourcing, run: &Run<'_>) -> Result<(), Error> {
    let connections = run.connections(super::MAX_CONNECTIONS).await?;
    let mut loaders = tokio::task::JoinSet::new();
    for (loader, connection) in connections.iter().cloned().enumerate() {
        let (parameters, loaders_count) = (parameters.clone(), connections.len());
        loaders.spawn(async move {
            let mut store = EventStoreClient::new(connection);
            for aggregate in (loader..parameters.aggregates).step_by(loaders_count) {
                let history: Vec<_> = (0..parameters.history)
                    .map(|_| aggregate_event(&name(aggregate), 0, parameters.payload_bytes))
                    .collect();
                store.append_event(tokio_stream::iter(history)).await?;
            }
            Ok::<(), tonic::Status>(())
        });
    }
    while let Some(loaded) = loaders.join_next().await {
        loaded.map_err(|error| Error::Workload(error.to_string()))??;
    }
    Ok(())
}

pub(crate) async fn run(parameters: &EventSourcing, run: &Run<'_>) -> Result<(), Error> {
    let connections = run.connections(parameters.writers).await?;
    let pace = Pace::new(run, parameters.rate);
    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..parameters.writers {
        let mut store = EventStoreClient::new(connections[writer % connections.len()].clone());
        let (pace, stats, parameters) = (pace.clone(), std::sync::Arc::clone(&run.stats), parameters.clone());
        writers.spawn(async move {
            // A writer cycles through the aggregates that are its own, so no two writers
            // ever race on one aggregate and every append is expected to succeed.
            let own: Vec<usize> = (writer..parameters.aggregates).step_by(parameters.writers).collect();
            let mut turn = 0;
            while let Some(due) = pace.next().await {
                let Some(aggregate) = own.get(turn % own.len().max(1)).map(|aggregate| name(*aggregate)) else {
                    return;
                };
                turn += 1;

                let load_started = std::time::Instant::now();
                let request = GetAggregateEventsRequest {
                    aggregate_id: aggregate.clone(),
                    ..GetAggregateEventsRequest::default()
                };
                let mut next_sequence = 0;
                let loaded = async {
                    let mut history = store.list_aggregate_events(request).await?.into_inner();
                    let mut events = 0_u64;
                    while let Some(event) = history.next().await {
                        next_sequence = event?.aggregate_sequence_number + 1;
                        events += 1;
                    }
                    Ok::<u64, tonic::Status>(events)
                }
                .await;
                match loaded {
                    Ok(events) => stats.succeeded("load", load_started.elapsed(), events),
                    Err(status) => {
                        stats.failed("load", &error_code(&status));
                        continue;
                    }
                }

                let append_started = std::time::Instant::now();
                let event = aggregate_event(&aggregate, next_sequence, parameters.payload_bytes);
                match store.append_event(tokio_stream::iter(vec![event])).await {
                    Ok(_) => {
                        stats.succeeded("append", append_started.elapsed(), 1);
                        stats.succeeded("cycle", due.elapsed(), 1);
                    }
                    Err(status) => stats.failed("append", &error_code(&status)),
                }
            }
        });
    }
    join(writers).await
}

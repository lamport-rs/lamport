//! Writers append batches of events.

use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;

use super::{Pace, Run, aggregate_event, error_code, event, join};
use crate::Error;
use crate::config::Append;

/// Events an aggregate receives before a writer moves on to a new one.
///
/// Keeps aggregates at a realistic size instead of growing a few without bound.
const EVENTS_PER_AGGREGATE: i64 = 100;

pub(crate) async fn run(parameters: &Append, run: &Run<'_>) -> Result<(), Error> {
    let connections = run.connections(parameters.writers).await?;
    let pace = Pace::new(run, parameters.rate);
    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..parameters.writers {
        let mut store = EventStoreClient::new(connections[writer % connections.len()].clone());
        let (pace, stats, parameters) = (pace.clone(), std::sync::Arc::clone(&run.stats), parameters.clone());
        writers.spawn(async move {
            // An aggregate's next event is expected at a sequence after its last one and no
            // later than the head. The head a writer's last append returned is such a
            // sequence for its own aggregate, and a new aggregate is expected at 0.
            let (mut aggregate, mut expected, mut written, mut appended) = (0_u64, 0_i64, 0_i64, 0_u64);
            while let Some(due) = pace.next().await {
                if parameters.aggregates && written >= EVENTS_PER_AGGREGATE {
                    aggregate += 1;
                    (expected, written) = (0, 0);
                }
                let batch: Vec<_> = (0..parameters.batch)
                    .map(|_| {
                        appended += 1;
                        if parameters.aggregates {
                            aggregate_event(&format!("w{writer}-a{aggregate}"), expected, parameters.payload_bytes)
                        } else {
                            event(format!("w{writer}-{appended}"), parameters.payload_bytes)
                        }
                    })
                    .collect();
                match store.append_event(tokio_stream::iter(batch)).await {
                    Ok(confirmation) => {
                        stats.succeeded("append", due.elapsed(), parameters.batch as u64);
                        written += i64::try_from(parameters.batch).unwrap_or(i64::MAX);
                        if let Some(marker) = confirmation.into_inner().consistency_marker {
                            expected = marker.token;
                        }
                    }
                    Err(status) => {
                        stats.failed("append", &error_code(&status));
                        // Whatever was refused, a new aggregate is valid again.
                        aggregate += 1;
                        (expected, written) = (0, 0);
                    }
                }
            }
        });
    }
    join(writers).await
}

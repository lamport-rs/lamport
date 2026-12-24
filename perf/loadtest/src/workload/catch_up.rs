//! Subscribers read a pre-loaded store from its first event to its last.

use lamport_frontend::proto::grpc::event::GetEventsRequest;
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use tokio::sync::mpsc;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::ReceiverStream;

use super::{Run, error_code, event, join, preload};
use crate::Error;
use crate::config::CatchUp;

/// Events a subscriber counts before it reports them, to keep reporting off the hot path.
const REPORT_EVERY: u64 = 1000;

pub(crate) async fn prepare(parameters: &CatchUp, run: &Run<'_>) -> Result<(), Error> {
    let payload_bytes = parameters.payload_bytes;
    preload(run, parameters.events, move |index| {
        event(format!("e{index}"), payload_bytes)
    })
    .await
}

pub(crate) async fn run(parameters: &CatchUp, run: &Run<'_>) -> Result<(), Error> {
    let connections = run.connections(parameters.subscribers).await?;
    let mut subscribers = tokio::task::JoinSet::new();
    for subscriber in 0..parameters.subscribers {
        let mut store = EventStoreClient::new(connections[subscriber % connections.len()].clone());
        let (stats, parameters) = (std::sync::Arc::clone(&run.stats), parameters.clone());
        subscribers.spawn(async move {
            // A subscriber reads the store again and again until the scenario ends, so the
            // measuring window sees steady reading whatever the store's size.
            while std::time::Instant::now() < stats.until() {
                let (requests, inbound) = mpsc::channel(8);
                let open = GetEventsRequest {
                    tracking_token: 0,
                    number_of_permits: parameters.permits,
                    ..GetEventsRequest::default()
                };
                if requests.send(open).await.is_err() {
                    return;
                }
                let mut stream = match store.list_events(ReceiverStream::new(inbound)).await {
                    Ok(stream) => stream.into_inner(),
                    Err(status) => {
                        stats.failed("read-1000", &error_code(&status));
                        return;
                    }
                };
                let pass_started = std::time::Instant::now();
                let (mut read, mut since_grant, mut since_report) = (0_usize, 0_i64, 0_u64);
                let mut report_started = std::time::Instant::now();
                while read < parameters.events && std::time::Instant::now() < stats.until() {
                    match stream.next().await {
                        Some(Ok(_)) => {
                            read += 1;
                            since_grant += 1;
                            since_report += 1;
                        }
                        Some(Err(status)) => {
                            stats.failed("read-1000", &error_code(&status));
                            return;
                        }
                        None => return,
                    }
                    // Grant more when half the window is used, as client libraries do.
                    if since_grant >= parameters.permits / 2 {
                        let more = GetEventsRequest {
                            number_of_permits: since_grant,
                            ..GetEventsRequest::default()
                        };
                        if requests.send(more).await.is_err() {
                            return;
                        }
                        since_grant = 0;
                    }
                    if since_report == REPORT_EVERY {
                        stats.succeeded("read-1000", report_started.elapsed(), since_report);
                        since_report = 0;
                        report_started = std::time::Instant::now();
                    }
                }
                if read == parameters.events {
                    stats.succeeded("full-pass", pass_started.elapsed(), read as u64);
                }
            }
        });
    }
    join(subscribers).await
}

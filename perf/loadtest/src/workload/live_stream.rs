//! Writers append at a fixed rate while subscribers tail the stream.

use std::time::{Duration, Instant};

use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::{GetEventsRequest, GetLastTokenRequest};
use tokio::sync::mpsc;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::ReceiverStream;

use super::{Pace, Run, error_code, event, join};
use crate::Error;
use crate::config::LiveStream;

/// Events a subscriber lets the server send before it grants more.
const PERMITS: i64 = 10_000;

/// How long subscribers are given to open their streams before writers start.
const SUBSCRIBE_HEAD_START: Duration = Duration::from_millis(500);

pub(crate) async fn run(parameters: &LiveStream, run: &Run<'_>) -> Result<(), Error> {
    let connections = run.connections(parameters.writers + parameters.subscribers).await?;
    // Send times travel in the payload as nanoseconds since this instant, which only this
    // process needs to interpret.
    let epoch = Instant::now();
    let mut workers = tokio::task::JoinSet::new();

    let mut probe = EventStoreClient::new(connections[0].clone());
    let head = probe.get_last_token(GetLastTokenRequest {}).await?.into_inner().token + 1;

    for subscriber in 0..parameters.subscribers {
        let mut store = EventStoreClient::new(connections[subscriber % connections.len()].clone());
        let stats = std::sync::Arc::clone(&run.stats);
        workers.spawn(async move {
            let (requests, inbound) = mpsc::channel(8);
            let open = GetEventsRequest {
                tracking_token: head,
                number_of_permits: PERMITS,
                ..GetEventsRequest::default()
            };
            if requests.send(open).await.is_err() {
                return;
            }
            let mut stream = match store.list_events(ReceiverStream::new(inbound)).await {
                Ok(stream) => stream.into_inner(),
                Err(status) => return stats.failed("deliver", &error_code(&status)),
            };
            let mut since_grant = 0;
            loop {
                // Writers stop at the end of the window; allow what they sent last to arrive.
                let remaining = (stats.until() + Duration::from_secs(1)).saturating_duration_since(Instant::now());
                let Ok(next) = tokio::time::timeout(remaining, stream.next()).await else {
                    return;
                };
                let delivered = match next {
                    Some(Ok(delivered)) => delivered,
                    Some(Err(status)) => return stats.failed("deliver", &error_code(&status)),
                    None => return,
                };
                let payload = delivered
                    .event
                    .and_then(|event| event.payload)
                    .map(|payload| payload.data)
                    .unwrap_or_default();
                if let Some(sent) = payload.get(..8).and_then(|bytes| <[u8; 8]>::try_from(bytes).ok()) {
                    let sent = epoch + Duration::from_nanos(u64::from_le_bytes(sent));
                    stats.succeeded("deliver", Instant::now().saturating_duration_since(sent), 1);
                }
                since_grant += 1;
                if since_grant >= PERMITS / 2 {
                    let more = GetEventsRequest {
                        number_of_permits: since_grant,
                        ..GetEventsRequest::default()
                    };
                    if requests.send(more).await.is_err() {
                        return;
                    }
                    since_grant = 0;
                }
            }
        });
    }
    tokio::time::sleep(SUBSCRIBE_HEAD_START).await;

    let pace = Pace::new(run, Some(parameters.rate));
    for writer in 0..parameters.writers {
        let mut store =
            EventStoreClient::new(connections[(parameters.subscribers + writer) % connections.len()].clone());
        let (pace, stats, parameters) = (pace.clone(), std::sync::Arc::clone(&run.stats), parameters.clone());
        workers.spawn(async move {
            let mut appended = 0_u64;
            while let Some(due) = pace.next().await {
                appended += 1;
                let mut event = event(format!("w{writer}-{appended}"), parameters.payload_bytes.max(8));
                if let Some(payload) = &mut event.payload {
                    let sent = u64::try_from(Instant::now().duration_since(epoch).as_nanos()).unwrap_or(u64::MAX);
                    payload.data[..8].copy_from_slice(&sent.to_le_bytes());
                }
                match store.append_event(tokio_stream::iter(vec![event])).await {
                    Ok(_) => stats.succeeded("append", due.elapsed(), 1),
                    Err(status) => stats.failed("append", &error_code(&status)),
                }
            }
        });
    }
    join(workers).await
}

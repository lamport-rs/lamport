//! The workloads a scenario can run.

mod append;
mod catch_up;
mod event_sourcing;
mod live_stream;
mod tagged_append;

use std::sync::Arc;
use std::time::{Duration, Instant};

use lamport_frontend::proto::compat::ERROR_CODE_METADATA_KEY;
use lamport_frontend::proto::grpc::SerializedObject;
use lamport_frontend::proto::grpc::event::Event;
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use tokio::sync::Semaphore;

use crate::Error;
use crate::config::Workload;
use crate::stats::Stats;
use crate::target::{Connection, Server};

/// Connections a scenario opens at most, however many workers share them.
///
/// HTTP/2 multiplexes many calls over one connection, but a single connection also caps
/// throughput at what one server-side connection handler manages; a handful spreads load
/// the way a small fleet of application instances would.
const MAX_CONNECTIONS: usize = 8;

/// Events per append while pre-loading a context.
const PRELOAD_BATCH: usize = 500;

/// What a workload needs to run: where to send load and where to record measurements.
pub(crate) struct Run<'a> {
    pub(crate) server: &'a Server,
    pub(crate) context: &'a str,
    pub(crate) stats: Arc<Stats>,
    /// When load starts. Measuring starts after the warm-up that follows.
    pub(crate) started: Instant,
}

impl Run<'_> {
    /// Opens the connections for `workers` workers.
    async fn connections(&self, workers: usize) -> Result<Vec<Connection>, Error> {
        self.server.connect(self.context, workers.min(MAX_CONNECTIONS)).await
    }
}

/// Paces a worker's operations and tells it when to stop.
#[derive(Clone)]
pub(crate) struct Pace {
    stats: Arc<Stats>,
    started: Instant,
    /// What gives the turns at a fixed rate, or `None` to run as fast as possible.
    turns: Option<Turns>,
}

/// The turns of operations at a fixed rate.
#[derive(Clone)]
struct Turns {
    /// Operations per second across all workers.
    rate: f64,
    /// One permit for every operation that is due and not started.
    due: Arc<Semaphore>,
}

/// Returns when the operation with this ordinal is due in a scenario that began at `started`.
#[allow(clippy::cast_precision_loss, reason = "operation counts stay far below 2^53")]
fn due_at(started: Instant, rate: f64, ordinal: u64) -> Instant {
    started + Duration::from_secs_f64(ordinal as f64 / rate)
}

impl Pace {
    pub(crate) fn new(run: &Run<'_>, rate: Option<f64>) -> Self {
        Self::starting(Arc::clone(&run.stats), run.started, rate)
    }

    /// Returns the pace of a scenario that started at `started`.
    ///
    /// At a fixed rate, a thread of its own gives the turns, until the scenario ends. The
    /// timer of Tokio wakes a task a millisecond or more after its time, which is longer than
    /// many an operation takes and would be measured as the target's; the system wakes a
    /// thread within a fraction of that.
    fn starting(stats: Arc<Stats>, started: Instant, rate: Option<f64>) -> Self {
        let turns = rate.map(|rate| {
            let due = Arc::new(Semaphore::new(0));
            let (until, given) = (stats.until(), Arc::clone(&due));
            std::thread::spawn(move || {
                for ordinal in 0.. {
                    let turn = due_at(started, rate, ordinal);
                    if turn >= until {
                        break;
                    }
                    std::thread::sleep(turn.saturating_duration_since(Instant::now()));
                    given.add_permits(1);
                }
                // Wakes the workers that wait for a turn that will not come.
                given.close();
            });
            Turns { rate, due }
        });
        Self { stats, started, turns }
    }

    /// Waits for the next operation's turn and returns when it was due, or `None` once the
    /// scenario is over.
    ///
    /// Without a rate, the turn is now, and nothing is waited for: whatever time passed here
    /// would count as the operation's.
    ///
    /// At a fixed rate, operations are due at evenly spaced instants regardless of how long
    /// earlier ones took. Latency is measured from the due instant, so time an operation
    /// spends waiting behind a slow one counts against it instead of going unseen.
    pub(crate) async fn next(&self) -> Option<Instant> {
        let Some(turns) = &self.turns else {
            let now = Instant::now();
            return (now < self.stats.until()).then_some(now);
        };
        turns.due.acquire().await.ok()?.forget();
        Some(due_at(self.started, turns.rate, self.stats.issue()))
    }
}

/// Returns the code under which a failed call is counted.
pub(crate) fn error_code(status: &tonic::Status) -> String {
    status
        .metadata()
        .get(ERROR_CODE_METADATA_KEY)
        .and_then(|code| code.to_str().ok())
        .map_or_else(|| format!("{:?}", status.code()), str::to_owned)
}

/// Builds an event with a payload of `payload_bytes` bytes.
pub(crate) fn event(identifier: String, payload_bytes: usize) -> Event {
    Event {
        message_identifier: identifier,
        timestamp: now_millis(),
        payload: Some(SerializedObject {
            r#type: "loadtest.Event".to_owned(),
            revision: "1".to_owned(),
            data: vec![b'x'; payload_bytes],
        }),
        ..Event::default()
    }
}

/// Builds an event of an aggregate.
pub(crate) fn aggregate_event(aggregate: &str, sequence: i64, payload_bytes: usize) -> Event {
    Event {
        aggregate_identifier: aggregate.to_owned(),
        aggregate_sequence_number: sequence,
        aggregate_type: "loadtest.Aggregate".to_owned(),
        ..event(format!("{aggregate}-{sequence}"), payload_bytes)
    }
}

pub(crate) fn now_millis() -> i64 {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
}

/// Appends `events` built by `build`, in large batches over several connections, without
/// measuring. Used to give a context its starting contents.
async fn preload(
    run: &Run<'_>,
    events: usize,
    build: impl Fn(usize) -> Event + Send + Sync + 'static,
) -> Result<(), Error> {
    let connections = run.connections(MAX_CONNECTIONS).await?;
    let build = Arc::new(build);
    let mut loaders = tokio::task::JoinSet::new();
    // Each loader takes every n-th batch, so batches of one loader never overlap another's.
    for (loader, connection) in connections.iter().cloned().enumerate() {
        let build = Arc::clone(&build);
        let loaders_count = connections.len();
        loaders.spawn(async move {
            let mut store = EventStoreClient::new(connection);
            let mut first = loader * PRELOAD_BATCH;
            while first < events {
                let batch: Vec<Event> = (first..events.min(first + PRELOAD_BATCH))
                    .map(|index| build(index))
                    .collect();
                store.append_event(tokio_stream::iter(batch)).await?;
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

/// Waits for every worker and fails if one of them panicked.
async fn join(mut workers: tokio::task::JoinSet<()>) -> Result<(), Error> {
    while let Some(ended) = workers.join_next().await {
        ended.map_err(|error| Error::Workload(error.to_string()))?;
    }
    Ok(())
}

/// Seconds a workload needs before load starts, to give the context its starting contents.
/// The measuring window is counted from after it.
pub(crate) async fn prepare(workload: &Workload, run: &Run<'_>) -> Result<(), Error> {
    match workload {
        Workload::EventSourcing(parameters) => event_sourcing::prepare(parameters, run).await,
        Workload::CatchUp(parameters) => catch_up::prepare(parameters, run).await,
        Workload::TaggedAppend(parameters) => tagged_append::prepare(parameters, run).await,
        Workload::Append(_) | Workload::LiveStream(_) => Ok(()),
    }
}

/// Runs a workload until the scenario's measuring window ends.
pub(crate) async fn run(workload: &Workload, run: &Run<'_>) -> Result<(), Error> {
    match workload {
        Workload::Append(parameters) => append::run(parameters, run).await,
        Workload::EventSourcing(parameters) => event_sourcing::run(parameters, run).await,
        Workload::CatchUp(parameters) => catch_up::run(parameters, run).await,
        Workload::LiveStream(parameters) => live_stream::run(parameters, run).await,
        Workload::TaggedAppend(parameters) => tagged_append::run(parameters, run).await,
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};
    use std::time::{Duration, Instant};

    use super::Pace;
    use crate::stats::Stats;

    /// A pace that starts now and ends after `length`.
    fn pace(rate: Option<f64>, length: Duration) -> Pace {
        let started = Instant::now();
        let stats = Arc::new(Stats::new("s", started, started + length));
        Pace::starting(stats, started, rate)
    }

    #[tokio::test]
    async fn without_a_rate_the_next_operation_starts_at_once() {
        let pace = pace(None, Duration::from_secs(60));
        let next = pin!(pace.next());
        let polled = next.poll(&mut Context::from_waker(Waker::noop()));
        assert!(
            matches!(polled, Poll::Ready(Some(_))),
            "a closed loop waited before its operation: {polled:?}"
        );
    }

    #[tokio::test]
    async fn at_a_rate_operations_start_when_they_are_due() {
        let pace = pace(Some(1000.0), Duration::from_millis(300));
        let (mut late, mut previous) = (Vec::new(), None);
        while let Some(due) = pace.next().await {
            let now = Instant::now();
            assert!(now >= due, "an operation started before it was due");
            if let Some(previous) = previous {
                assert_eq!(due.duration_since(previous), Duration::from_millis(1));
            }
            previous = Some(due);
            late.push(now.duration_since(due));
        }
        late.sort();
        assert!(late.len() > 250, "only {} operations were due", late.len());
        let median = late[late.len() / 2];
        assert!(
            median < Duration::from_micros(700),
            "operations started {median:?} after they were due"
        );
    }

    #[tokio::test]
    async fn the_pace_ends_with_the_scenario() {
        for rate in [None, Some(1000.0)] {
            assert_eq!(pace(rate, Duration::ZERO).next().await, None, "at rate {rate:?}");
        }
    }
}

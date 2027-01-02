//! The queue of appends, which commits those to one context together.
//!
//! An append locks its context, so appends to one context run one after another. With a transaction for each, a
//! context would be limited to the number of commits that the database makes one at a time. So the appends that arrive
//! during a transaction wait in a queue, and the next transaction takes all of them: one lock, one insert, one commit.
//!
//! Each append passes or fails by itself. One whose condition doesn't hold is left out of the transaction, and so is
//! one that was stored before under its write identifier. The queue is in this process. The lock on the context orders
//! the appends of several nodes.
//!
//! Everything here is the same for both engines. An engine only writes a transaction, see [`Batch`].

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use lamport_telemetry::names;
use lamport_telemetry::trace::Waiting;
use tokio::sync::oneshot;
use tokio::time::Instant;

use crate::memory::{Began, Memory};
use crate::tail::Stored;
use crate::{
    Append, Appended, Condition, Criterion, DATABASE, DatabaseError, Error, NewEvent, Result, StoreSettings, time,
};

/// Number of appends in one transaction at most.
const MAX_APPENDS: usize = 256;

/// Number of events after which a transaction takes no further append. A single append can exceed it.
const MAX_EVENTS: usize = 4096;

/// Number of bytes of events in one transaction at most. A single append can exceed it.
///
/// PostgreSQL accepts no message over 1 GiB, which the largest appends would exceed together.
const MAX_BYTES: usize = 64 << 20;

/// Number of bytes that `append` takes in memory approximately.
fn cost(append: &Append) -> usize {
    let events: usize = append.events.iter().map(NewEvent::cost).sum();
    let criteria = append.condition.iter().flat_map(|condition| &condition.criteria);
    let criteria: usize = criteria.map(Criterion::cost).sum();
    size_of::<Job>() + events + criteria + append.write_id.as_ref().map_or(0, String::len)
}

/// The memory for appends and snapshots that wait for the database or are being written.
#[derive(Debug)]
struct Room {
    limit: usize,
    taken: AtomicUsize,
    /// Whether one was refused since the room was last empty.
    refused: AtomicBool,
}

impl Room {
    /// Takes `bytes`, if they are free. Any number is taken while nothing else waits.
    ///
    /// Logs the first refusal, and no other until the room was empty.
    fn take(self: &Arc<Self>, bytes: usize) -> Option<Taken> {
        let taken = self.taken.try_update(Ordering::Relaxed, Ordering::Relaxed, |taken| {
            let with_it = taken.saturating_add(bytes);
            (taken == 0 || with_it <= self.limit).then_some(with_it)
        });
        if let Err(waiting) = taken {
            if !self.refused.swap(true, Ordering::Relaxed) {
                tracing::warn!(
                    name: "store.appends.full",
                    waiting,
                    limit = self.limit,
                    "rejecting appends and snapshots: those that wait take {{waiting}} bytes, with a limit of {{limit}}",
                );
            }
            return None;
        }
        Some(Taken {
            room: Arc::clone(self),
            bytes,
        })
    }
}

/// The memory of one append or snapshot, until this is dropped.
#[derive(Debug)]
pub(crate) struct Taken {
    room: Arc<Room>,
    bytes: usize,
}

impl Drop for Taken {
    fn drop(&mut self) {
        if self.room.taken.fetch_sub(self.bytes, Ordering::Relaxed) == self.bytes {
            self.room.refused.store(false, Ordering::Relaxed);
        }
    }
}

/// Why a transaction of appends failed.
#[derive(Debug)]
pub(crate) enum Failure {
    /// The database refused the transaction for a reason that can be one append. Nothing was stored.
    BeforeCommit(Error),
    /// The database failed for a reason that is none of the appends. Nothing was stored.
    Unavailable {
        error: Error,
        /// Whether there was a connection to the database.
        link: Link,
    },
    /// The commit failed, so the appends were stored or not.
    Commit(Error),
}

/// Whether there was a connection for a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Link {
    /// There was one, whatever became of it.
    Up,
    /// There was none, because the host was given up or unreachable. The next host can accept one at once.
    Lost,
    /// There was none within the time limit. The next transaction would wait as long, in vain.
    Down,
}

/// Learns of appends, also of those whose callers left.
pub trait AppendListener: fmt::Debug + Send + Sync + 'static {
    /// Called when a transaction stored events in `context`, or can have stored some because its commit failed. The
    /// callers receive their answers afterwards.
    fn appended(&self, context: &str);

    /// Whether someone follows the appends to `context`. Only then are its events kept in memory.
    fn is_followed(&self, context: &str) -> bool;
}

/// What a transaction did with an append.
#[derive(Debug)]
pub(crate) struct Written {
    pub(crate) outcome: Result<Appended>,
    /// Identifier of the context, if the transaction stored events of the append. An append that was repeated has an
    /// outcome, and none of its events were stored now.
    pub(crate) stored_in: Option<i64>,
}

impl Written {
    fn failed(error: Error) -> Self {
        Self {
            outcome: Err(error),
            stored_in: None,
        }
    }
}

/// What a transaction did with appends that have these `outcomes`, in order. `context` has the identifier of the
/// context, and its head before the transaction.
pub(crate) fn written(context: (i64, i64), outcomes: Vec<Result<Appended>>) -> Vec<Written> {
    let (id, mut head) = context;
    let mut written = Vec::with_capacity(outcomes.len());
    for outcome in outcomes {
        // Each stored append begins where the one before it ended. One that was stored earlier begins below.
        let now = outcome
            .as_ref()
            .ok()
            .filter(|at| at.first == head && at.first < at.next);
        head = now.map_or(head, |at| at.next);
        written.push(Written {
            stored_in: now.map(|_| id),
            outcome,
        });
    }
    written
}

/// What an engine does for appends: it writes several to one context in one transaction.
#[async_trait]
pub(crate) trait Batch: fmt::Debug + Send + Sync + 'static {
    /// Writes `appends` to `context` in one transaction, in order, and returns the outcome of each, as [`decide`] has
    /// it.
    async fn write_together(&self, context: &str, appends: &[&Append]) -> std::result::Result<Vec<Written>, Failure>;
}

#[derive(Debug)]
struct Job {
    append: Append,
    /// When the append came into the queue.
    queued: Instant,
    /// Its span in the queue, until a transaction takes it.
    waiting: Option<Waiting>,
    /// Number of bytes on the way to the database, counted before the queues are locked.
    size: usize,
    room: Taken,
    reply: oneshot::Sender<Result<Appended>>,
}

impl Job {
    /// Answers the caller. The memory is free before, so that the caller finds room for its next append.
    fn answer(self, outcome: Result<Appended>) {
        let Self {
            append, room, reply, ..
        } = self;
        drop((append, room));
        // Fails if the caller stopped waiting.
        let _caller_left = reply.send(outcome);
    }
}

/// The appends that wait, by context. A context has a queue only while a task writes it.
type Queues = Arc<Mutex<HashMap<String, VecDeque<Job>>>>;

/// The queues of appends, and the engine that writes them.
#[derive(Debug)]
pub(crate) struct Appends<B> {
    queues: Queues,
    batch: Arc<B>,
    room: Arc<Room>,
    listener: Arc<OnceLock<Arc<dyn AppendListener>>>,
    memory: Arc<Memory>,
}

impl<B> Clone for Appends<B> {
    fn clone(&self) -> Self {
        Self {
            queues: Arc::clone(&self.queues),
            batch: Arc::clone(&self.batch),
            room: Arc::clone(&self.room),
            listener: Arc::clone(&self.listener),
            memory: Arc::clone(&self.memory),
        }
    }
}

impl<B: Batch> Appends<B> {
    /// Creates empty queues, whose appends `batch` writes, with the limits of `settings`.
    pub(crate) fn new(batch: B, settings: StoreSettings) -> Self {
        Self {
            queues: Queues::default(),
            batch: Arc::new(batch),
            room: Arc::new(Room {
                limit: settings.waiting_bytes,
                taken: AtomicUsize::new(0),
                refused: AtomicBool::new(false),
            }),
            listener: Arc::default(),
            memory: Arc::new(Memory::new(settings)),
        }
    }

    /// The stored events that are in memory.
    pub(crate) fn memory(&self) -> &Arc<Memory> {
        &self.memory
    }

    /// Calls `listener` from now on, unless there is one already.
    pub(crate) fn listen(&self, listener: Arc<dyn AppendListener>) {
        let _there_is_one = self.listener.set(listener);
    }

    /// Takes `bytes` of the memory for what waits for the database.
    pub(crate) fn reserve(&self, bytes: usize) -> Result<Taken> {
        self.room.take(bytes).ok_or(Error::TooManyWaiting)
    }

    /// Stores `append` in `context`, in a transaction with the appends that wait with it.
    pub(crate) async fn submit(&self, context: &str, mut append: Append) -> Result<Appended> {
        append.events.iter_mut().for_each(NewEvent::remove_repeated_tags);
        let room = self.reserve(cost(&append))?;
        let (reply, outcome) = oneshot::channel();
        let job = Job {
            size: append.events.iter().map(NewEvent::size).sum(),
            room,
            append,
            queued: Instant::now(),
            waiting: Waiting::begin("queue", "append"),
            reply,
        };
        let idle = {
            let mut queues = self.queues.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(queue) = queues.get_mut(context) {
                queue.push_back(job);
                false
            } else {
                queues.insert(context.to_owned(), VecDeque::from([job]));
                true
            }
        };
        if idle {
            // The task ends as soon as the queue is empty, so it needs no shutdown signal.
            let drain = Drain {
                appends: self.clone(),
                context: context.to_owned(),
            };
            tokio::spawn(drain.run());
        }
        // Without an answer, the task ended early.
        outcome.await.unwrap_or_else(|_closed| {
            Err(Error::Database(DatabaseError::message(
                "the task that writes the appends ended",
            )))
        })
    }
}

/// The task that writes the queue of one context until it is empty.
struct Drain<B> {
    appends: Appends<B>,
    context: String,
}

impl<B: Batch> Drain<B> {
    async fn run(self) {
        let mut queue = QueueGuard {
            queues: Arc::clone(&self.appends.queues),
            context: self.context.clone(),
            emptied: false,
        };
        while let Some(mut jobs) = self.take() {
            let began = self.appends.memory.tail.begin();
            let span = Waiting::together(DATABASE, "append", jobs.iter_mut().filter_map(|job| job.waiting.take()));
            let appends: Vec<&Append> = jobs.iter().map(|job| &job.append).collect();
            let timer = time("append");
            let taken = Instant::now();
            let Together {
                outcomes,
                unknown,
                unreachable,
            } = write_each_or_together(&*self.appends.batch, &self.context, &appends).await;
            drop((appends, timer, span));
            count(&self.context, &outcomes);
            let waited = jobs.iter().map(|job| taken.duration_since(job.queued));
            time_waits(&self.context, waited, &outcomes);
            let stored = |written: &Written| written.outcome.as_ref().is_ok_and(|at| at.first < at.next);
            if let Some(listener) = self.appends.listener.get()
                && (unknown || outcomes.iter().any(stored))
            {
                self.keep(
                    began,
                    &mut jobs,
                    &outcomes,
                    !unknown && listener.is_followed(&self.context),
                );
                listener.appended(&self.context);
            }
            for (job, written) in jobs.into_iter().zip(outcomes) {
                job.answer(written.outcome);
            }
            if let Some(error) = unreachable {
                // What arrived in the meantime has waited as long, and would wait as long again.
                for job in self.take_waiting() {
                    job.answer(Err(Error::SharedTransaction(Arc::clone(&error))));
                }
            }
        }
        queue.emptied = true;
    }

    /// Moves the events of `jobs` that were stored into memory. Without `wanted`, what is there goes, because it doesn't
    /// reach the head any more.
    fn keep(&self, began: Began, jobs: &mut [Job], outcomes: &[Written], wanted: bool) {
        let tail = &self.appends.memory.tail;
        let stored = jobs.iter_mut().zip(outcomes).filter_map(|(job, written)| {
            Some(Stored {
                context_id: written.stored_in?,
                first: written.outcome.as_ref().ok()?.first,
                events: std::mem::take(&mut job.append.events),
            })
        });
        if wanted {
            tail.extend(began, &self.context, stored);
        } else {
            tail.remove(&self.context);
        }
    }

    /// Takes all appends that wait, and leaves the queue in place.
    fn take_waiting(&self) -> VecDeque<Job> {
        let mut queues = self.appends.queues.lock().unwrap_or_else(PoisonError::into_inner);
        queues.get_mut(&self.context).map_or_default(std::mem::take)
    }

    /// Takes the appends of the next transaction, or removes the queue if none waits.
    fn take(&self) -> Option<Vec<Job>> {
        let mut queues = self.appends.queues.lock().unwrap_or_else(PoisonError::into_inner);
        let queue = queues.get_mut(&self.context)?;
        let mut jobs: Vec<Job> = Vec::new();
        let (mut events, mut bytes) = (0, 0);
        while jobs.len() < MAX_APPENDS && events < MAX_EVENTS {
            let Some(job) = queue.pop_front() else { break };
            if job.reply.is_closed() {
                // The caller left without an answer, and can have repeated the append.
                continue;
            }
            if !jobs.is_empty() && bytes + job.size > MAX_BYTES {
                queue.push_front(job);
                break;
            }
            events += job.append.events.len();
            bytes += job.size;
            jobs.push(job);
        }
        if jobs.is_empty() {
            queues.remove(&self.context);
            return None;
        }
        Some(jobs)
    }
}

/// Counts the events that a transaction stored, and the appends whose condition didn't hold.
fn count(context: &str, outcomes: &[Written]) {
    // A repeated append has an outcome too, and stored nothing now.
    let stored = outcomes.iter().filter(|written| written.stored_in.is_some());
    let events = stored
        .filter_map(|written| written.outcome.as_ref().ok())
        .map(|at| at.next.abs_diff(at.first))
        .sum();
    let refused = outcomes
        .iter()
        .filter(|written| matches!(written.outcome, Err(Error::ConditionNotMet)))
        .count();
    for (name, number) in [
        (names::EVENTS_APPENDED, events),
        (names::APPEND_CONFLICTS, refused as u64),
    ] {
        if number > 0 {
            metrics::counter!(name, "context" => context.to_owned()).increment(number);
        }
    }
}

/// Records how long each append `waited` for the transaction, if its outcome proves that the context exists.
fn time_waits(context: &str, waited: impl Iterator<Item = Duration>, outcomes: &[Written]) {
    let found = |written: &Written| matches!(written.outcome, Ok(_) | Err(Error::ConditionNotMet));
    let mut waits = waited
        .zip(outcomes)
        .filter_map(|(waited, written)| found(written).then_some(waited))
        .peekable();
    if waits.peek().is_some() {
        let histogram = metrics::histogram!(names::APPEND_QUEUE_DURATION, "context" => context.to_owned());
        waits.for_each(|waited| histogram.record(waited));
    }
}

/// Removes the queue of a context if its task ends before the queue is empty, after a panic or when the runtime stops.
///
/// The callers then receive an error, and the next append starts a new task. Otherwise nothing would ever write the
/// queue.
struct QueueGuard {
    queues: Queues,
    context: String,
    /// Whether the task removed the queue itself. A queue that exists after that belongs to a newer task.
    emptied: bool,
}

impl Drop for QueueGuard {
    fn drop(&mut self) {
        if !self.emptied {
            let mut queues = self.queues.lock().unwrap_or_else(PoisonError::into_inner);
            queues.remove(&self.context);
        }
    }
}

/// What became of the appends of a transaction, or of each by itself.
struct Together {
    /// The outcome of each append, in order.
    outcomes: Vec<Written>,
    /// Whether a commit failed, so that its appends were stored or not.
    unknown: bool,
    /// The failure, if the database was unreachable.
    unreachable: Option<Arc<Error>>,
}

impl Together {
    /// The outcome of `number` appends that share `failure`.
    fn failed(number: usize, failure: Failure) -> Self {
        let gave_up = matches!(failure, Failure::Unavailable { link: Link::Down, .. });
        let unknown = matches!(failure, Failure::Commit(_));
        let (Failure::BeforeCommit(error) | Failure::Unavailable { error, .. } | Failure::Commit(error)) = failure;
        let shared = Arc::new(error);
        Self {
            outcomes: (0..number)
                .map(|_| Written::failed(Error::SharedTransaction(Arc::clone(&shared))))
                .collect(),
            unknown,
            unreachable: gave_up.then_some(shared),
        }
    }
}

/// Writes `appends` in one transaction, and a second time if the database failed for a reason that can have passed.
///
/// Nothing was stored the first time, so nothing is stored twice.
async fn write_together<B: Batch>(
    batch: &B,
    context: &str,
    appends: &[&Append],
) -> std::result::Result<Vec<Written>, Failure> {
    match batch.write_together(context, appends).await {
        Err(Failure::Unavailable {
            error,
            link: Link::Up | Link::Lost,
        }) => {
            tracing::warn!(
                name: "store.append.repeated",
                context,
                appends = appends.len(),
                error = %error,
                "the database failed a transaction of appends, repeating it once",
            );
            match batch.write_together(context, appends).await {
                // No host accepted a connection twice in a row, so the appends that wait wouldn't get one either.
                Err(Failure::Unavailable {
                    error,
                    link: Link::Lost,
                }) => Err(Failure::Unavailable {
                    error,
                    link: Link::Down,
                }),
                outcome => outcome,
            }
        }
        outcome => outcome,
    }
}

/// Writes `appends` in one transaction, or one by one if the database refused it for a reason that can be one of them,
/// such as text that it doesn't accept.
///
/// Then only the append with the fault fails. It stops at the first failure that is no append's fault, because the
/// others would fail the same way one after another.
async fn write_each_or_together<B: Batch>(batch: &B, context: &str, appends: &[&Append]) -> Together {
    let error = match write_together(batch, context, appends).await {
        Ok(outcomes) => {
            return Together {
                outcomes,
                unknown: false,
                unreachable: None,
            };
        }
        Err(Failure::BeforeCommit(error)) if appends.len() > 1 => error,
        Err(failure) => return Together::failed(appends.len(), failure),
    };
    tracing::warn!(
        name: "store.append.split",
        context,
        appends = appends.len(),
        error = %error,
        "the database refused a transaction of appends, repeating them one by one",
    );
    let mut together = Together {
        outcomes: Vec::with_capacity(appends.len()),
        unknown: false,
        unreachable: None,
    };
    for (index, append) in appends.iter().enumerate() {
        match write_together(batch, context, std::slice::from_ref(append)).await {
            Ok(outcomes) => together.outcomes.extend(outcomes),
            Err(Failure::BeforeCommit(error)) => together.outcomes.push(Written::failed(error)),
            Err(failure) => {
                let rest = Together::failed(appends.len() - index, failure);
                together.outcomes.extend(rest.outcomes);
                together.unknown = rest.unknown;
                together.unreachable = rest.unreachable;
                break;
            }
        }
    }
    together
}

/// The conditions of `appends`, in order, for the check against the stored events.
pub(crate) fn conditions<'a>(appends: &[&'a Append]) -> Vec<&'a Condition> {
    appends.iter().filter_map(|append| append.condition.as_ref()).collect()
}

/// The write identifiers of `appends`, in order.
pub(crate) fn write_ids<'a>(appends: &[&'a Append]) -> Vec<&'a str> {
    appends.iter().filter_map(|append| append.write_id.as_deref()).collect()
}

/// What a transaction of appends stores, and the outcome of each.
#[derive(Debug)]
pub(crate) struct Decision<'a> {
    /// The outcome of each append, in order.
    pub(crate) outcomes: Vec<Result<Appended>>,
    /// The accepted events, with their positions.
    pub(crate) accepted: Vec<(i64, &'a NewEvent)>,
    /// The write identifiers of the accepted appends, with their positions.
    pub(crate) receipts: Vec<(&'a str, Appended)>,
    /// The head of the context after the transaction.
    pub(crate) head: i64,
}

/// Decides each of `appends`, in order, on a locked context with the head `head`.
///
/// `receipts` has the positions of earlier appends under the same write identifiers, and `violated` tells for each of
/// [`conditions`] whether a stored event violates it. Events that are accepted earlier in the same transaction are
/// checked here.
pub(crate) fn decide<'a>(
    head: i64,
    mut receipts: HashMap<String, Appended>,
    violated: Vec<bool>,
    appends: &[&'a Append],
) -> Decision<'a> {
    let mut violated = violated.into_iter();
    let mut decision = Decision {
        outcomes: Vec::with_capacity(appends.len()),
        accepted: Vec::new(),
        receipts: Vec::new(),
        head,
    };
    for append in appends {
        // A condition without an answer counts as violated, which stores nothing.
        let violated = append.condition.is_some() && violated.next().unwrap_or(true);
        let first = decision.head;
        if let Some(appended) = append.write_id.as_ref().and_then(|id| receipts.get(id)) {
            decision.outcomes.push(Ok(*appended));
            continue;
        }
        if let Some(condition) = &append.condition {
            let position = condition.position;
            if position > first {
                let error = Error::ConditionBeyondHead { position, head: first };
                decision.outcomes.push(Err(error));
                continue;
            }
            let mut accepted = decision.accepted.iter();
            if violated || accepted.any(|(position, event)| condition.is_violated_by(*position, event)) {
                decision.outcomes.push(Err(Error::ConditionNotMet));
                continue;
            }
        }
        decision.accepted.extend((first..).zip(&append.events));
        decision.head += i64::try_from(append.events.len()).unwrap_or(i64::MAX);
        let appended = Appended {
            first,
            next: decision.head,
        };
        decision.outcomes.push(Ok(appended));
        // An append without events changed nothing, so it can be repeated.
        if let Some(id) = append.write_id.as_ref().filter(|_| !append.events.is_empty()) {
            // The same append can wait twice, if it was repeated while the first one waited.
            receipts.insert(id.clone(), appended);
            decision.receipts.push((id, appended));
        }
    }
    decision
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use tokio::sync::Semaphore;
    use tokio::task::JoinHandle;
    use tokio::time::timeout;

    use super::{AppendListener, Appends, Batch, Failure, Link, QueueGuard, Queues, Written, cost, decide, written};
    use crate::memory::Listening;
    use crate::{
        Append, Appended, Condition, Criterion, DatabaseError, Error, EventPage, NewEvent, PageQuery, Result,
        StoreSettings, StoredEvent, Tag,
    };

    fn tag() -> Tag {
        Tag {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        }
    }

    fn event() -> NewEvent {
        NewEvent {
            timestamp: 0,
            name: "n".to_owned(),
            tags: vec![tag()],
            body: Vec::new(),
        }
    }

    /// An append of two events, under a condition from `condition` on that an event of this kind violates.
    fn append(write_id: Option<&str>, condition: Option<i64>) -> Append {
        Append {
            write_id: write_id.map(str::to_owned),
            condition: condition.map(|position| Condition {
                position,
                criteria: vec![Criterion {
                    names: Vec::new(),
                    tags: vec![tag()],
                }],
            }),
            events: vec![event(), event()],
        }
    }

    const HEAD: i64 = 10;

    /// Identifier of the context.
    const ID: i64 = 3;

    fn outcome(outcome: &Result<Appended>) -> String {
        match outcome {
            Ok(appended) => format!("{}..{}", appended.first, appended.next),
            Err(Error::ConditionNotMet) => "violated".to_owned(),
            Err(Error::ConditionBeyondHead { position, head }) => format!("{position} beyond {head}"),
            Err(error) => error.to_string(),
        }
    }

    #[test]
    fn appends_are_decided_one_after_another_by_themselves() {
        let appends = [
            append(Some("a"), None),
            append(None, Some(10)),
            append(None, Some(12)),
            append(None, Some(15)),
            append(Some("a"), None),
        ];
        let appends: Vec<&Append> = appends.iter().collect();
        let decision = decide(HEAD, HashMap::new(), vec![false; 3], &appends);

        // The second one sees the events of the first. The third one checks only after them. The fourth one starts
        // beyond the head that the third left. The last one is the first again.
        let outcomes: Vec<String> = decision.outcomes.iter().map(outcome).collect();
        assert_eq!(outcomes, ["10..12", "violated", "12..14", "15 beyond 14", "10..12"]);
        assert_eq!(decision.head, 14);
        let positions: Vec<i64> = decision.accepted.iter().map(|(position, _)| *position).collect();
        assert_eq!(positions, [10, 11, 12, 13]);
        assert_eq!(decision.receipts, [("a", Appended { first: 10, next: 12 })]);
    }

    #[test]
    fn an_append_without_events_leaves_no_receipt() {
        let empty = Append {
            events: Vec::new(),
            ..append(Some("a"), None)
        };
        let appends = [&empty, &append(None, None), &empty];
        let decision = decide(HEAD, HashMap::new(), Vec::new(), &appends);

        let outcomes: Vec<String> = decision.outcomes.iter().map(outcome).collect();
        assert_eq!(outcomes, ["10..10", "10..12", "12..12"]);
        assert_eq!(decision.receipts, []);
    }

    #[test]
    fn appends_stored_before_or_violated_store_nothing() {
        let appends = [append(Some("a"), Some(0)), append(None, Some(0))];
        let appends: Vec<&Append> = appends.iter().collect();
        let before = HashMap::from([("a".to_owned(), Appended { first: 4, next: 6 })]);
        let decision = decide(HEAD, before, vec![true, true], &appends);

        let outcomes: Vec<String> = decision.outcomes.iter().map(outcome).collect();
        assert_eq!(outcomes, ["4..6", "violated"]);
        assert_eq!((decision.head, decision.accepted.len()), (HEAD, 0));
    }

    #[test]
    fn a_condition_without_an_answer_counts_as_violated() {
        let appends = [append(None, Some(10)), append(None, None), append(None, Some(12))];
        let appends: Vec<&Append> = appends.iter().collect();
        let decision = decide(HEAD, HashMap::new(), vec![false], &appends);
        let outcomes: Vec<String> = decision.outcomes.iter().map(outcome).collect();
        assert_eq!(outcomes, ["10..12", "12..14", "violated"]);
    }

    /// An engine that records the appends of each transaction, by the names of their first events. It holds the first
    /// transaction, and one with the append `held`, until it is released, and fails as `fails` tells.
    #[derive(Debug)]
    struct Scripted {
        calls: Mutex<Vec<Vec<String>>>,
        entered: Semaphore,
        released: Semaphore,
        /// The failure of the transaction with this number, counted from one, and these appends.
        fails: fn(usize, &[String]) -> Option<Failure>,
        head: Mutex<i64>,
        /// The receipt of an append that was stored before.
        receipts: HashMap<String, Appended>,
    }

    #[async_trait]
    impl Batch for Scripted {
        async fn write_together(
            &self,
            _context: &str,
            appends: &[&Append],
        ) -> std::result::Result<Vec<Written>, Failure> {
            let names: Vec<String> = appends.iter().map(|append| append.events[0].name.clone()).collect();
            let call = {
                let mut calls = self.calls.lock().unwrap();
                calls.push(names.clone());
                calls.len()
            };
            if call == 1 || names.iter().any(|name| name == "held") {
                self.entered.add_permits(1);
                let _released = self.released.acquire().await.unwrap();
            }
            if let Some(failure) = (self.fails)(call, &names) {
                return Err(failure);
            }
            let mut head = self.head.lock().unwrap();
            let decision = decide(*head, self.receipts.clone(), Vec::new(), appends);
            let before = std::mem::replace(&mut *head, decision.head);
            Ok(written((ID, before), decision.outcomes))
        }
    }

    /// The queues of an engine, with the first append at the engine and others behind it.
    struct Waiting {
        appends: Appends<Scripted>,
        context: &'static str,
        callers: Vec<JoinHandle<Result<Appended>>>,
    }

    impl Waiting {
        /// Waits until the append `1` is at the engine, and `others` are in the queue behind it, in order.
        async fn behind(fails: fn(usize, &[String]) -> Option<Failure>, others: Vec<Append>) -> Self {
            Self::within(usize::MAX, fails, others).await
        }

        /// Like [`Waiting::behind`], with a limit of `bytes` for the appends that wait.
        async fn within(bytes: usize, fails: fn(usize, &[String]) -> Option<Failure>, others: Vec<Append>) -> Self {
            Self::in_context("c", bytes, fails, others).await
        }

        async fn in_context(
            context: &'static str,
            bytes: usize,
            fails: fn(usize, &[String]) -> Option<Failure>,
            others: Vec<Append>,
        ) -> Self {
            let engine = Scripted {
                calls: Mutex::default(),
                entered: Semaphore::new(0),
                released: Semaphore::new(0),
                fails,
                head: Mutex::new(HEAD),
                receipts: HashMap::from([("again".to_owned(), Appended { first: 7, next: 9 })]),
            };
            let settings = StoreSettings {
                waiting_bytes: bytes,
                ..StoreSettings::default()
            };
            let mut waiting = Self {
                appends: Appends::new(engine, settings),
                context,
                callers: Vec::new(),
            };
            waiting.submit(named("1"));
            waiting.appends.batch.entered.acquire().await.unwrap().forget();
            for (index, append) in others.into_iter().enumerate() {
                waiting.submit(append);
                while waiting.queued() <= index {
                    tokio::task::yield_now().await;
                }
            }
            waiting
        }

        fn submit(&mut self, append: Append) {
            let (appends, context) = (self.appends.clone(), self.context);
            self.callers
                .push(tokio::spawn(async move { appends.submit(context, append).await }));
        }

        fn queued(&self) -> usize {
            let queues = self.appends.queues.lock().unwrap();
            queues.get(self.context).map_or(0, VecDeque::len)
        }

        /// Releases the engine, and returns its transactions and the outcome of each append.
        async fn settle(self) -> (Vec<Vec<String>>, Vec<Result<Appended>>) {
            self.appends.batch.released.add_permits(1);
            let mut outcomes = Vec::new();
            for caller in self.callers {
                match caller.await {
                    Ok(outcome) => outcomes.push(outcome),
                    Err(aborted) => assert!(aborted.is_cancelled()),
                }
            }
            let calls = self.appends.batch.calls.lock().unwrap().clone();
            (calls, outcomes)
        }
    }

    fn named(name: &str) -> Append {
        Append {
            events: vec![NewEvent {
                name: name.to_owned(),
                body: name.as_bytes().to_vec(),
                ..event()
            }],
            ..append(None, None)
        }
    }

    fn nine() -> Vec<Append> {
        (2..=10).map(|number| named(&number.to_string())).collect()
    }

    fn sizes(calls: &[Vec<String>]) -> Vec<usize> {
        calls.iter().map(Vec::len).collect()
    }

    fn refused() -> Failure {
        Failure::BeforeCommit(Error::Database(DatabaseError::message("text that it doesn't accept")))
    }

    fn unavailable(link: Link) -> Failure {
        Failure::Unavailable {
            error: Error::Database(DatabaseError::message("unavailable")),
            link,
        }
    }

    /// The appends behind the first one wait for its transaction. An append has to find its context to be measured,
    /// because a client can invent names.
    #[tokio::test]
    async fn the_wait_for_the_transaction_is_measured() {
        let metrics = lamport_telemetry::prometheus();
        let sum = || {
            let rendered = lamport_telemetry::render(&metrics);
            let sum = "lamport_append_queue_duration_seconds_sum{context=\"measured\"} ";
            let line = rendered
                .lines()
                .find_map(|line| line.strip_prefix(sum).map(str::to_owned));
            line.map(|sum| sum.parse::<f64>().unwrap())
        };
        let missing = |_: usize, _: &[String]| Some(Failure::BeforeCommit(Error::ContextMissing("c".to_owned())));
        let waiting = Waiting::in_context("measured", usize::MAX, missing, Vec::new()).await;
        waiting.settle().await;
        assert_eq!(sum(), None);

        let waiting = Waiting::in_context("measured", usize::MAX, |_, _| None, nine()).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        waiting.settle().await;
        let waited = sum().unwrap();
        assert!((0.9..9.0).contains(&waited), "{waited}");
    }

    #[tokio::test]
    async fn every_waiting_append_is_answered_when_the_database_is_unreachable() {
        let waiting = Waiting::behind(|_, _| Some(unavailable(Link::Down)), nine()).await;
        let (calls, outcomes) = waiting.settle().await;
        assert_eq!(sizes(&calls), [1]);
        assert_eq!(outcomes.len(), 10);
        assert!(outcomes.iter().all(Result::is_err));
    }

    #[tokio::test]
    async fn every_waiting_append_is_answered_when_the_next_host_is_unreachable_too() {
        let waiting = Waiting::behind(|_, _| Some(unavailable(Link::Lost)), nine()).await;
        let (calls, outcomes) = waiting.settle().await;
        assert_eq!(sizes(&calls), [1, 1], "repeated once, because the next host can answer");
        assert_eq!(outcomes.len(), 10);
        assert!(outcomes.iter().all(Result::is_err));
    }

    #[tokio::test]
    async fn appends_are_written_together_again_after_a_failure_that_passes() {
        let waiting = Waiting::behind(|call, _| (call == 2).then(|| unavailable(Link::Up)), nine()).await;
        let (calls, outcomes) = waiting.settle().await;
        assert_eq!(sizes(&calls), [1, 9, 9]);
        assert!(outcomes.iter().all(Result::is_ok));
    }

    #[tokio::test]
    async fn appends_fail_together_after_a_failure_that_stays() {
        let waiting = Waiting::behind(|call, _| (call > 1).then(|| unavailable(Link::Up)), nine()).await;
        let (calls, outcomes) = waiting.settle().await;
        assert_eq!(sizes(&calls), [1, 9, 9]);
        assert_eq!(outcomes.iter().filter(|outcome| outcome.is_err()).count(), 9);
    }

    /// The commit can have been carried out, so a second transaction could store the events twice.
    #[tokio::test]
    async fn appends_are_not_repeated_after_a_failed_commit() {
        let fails = |call, _: &[String]| {
            (call == 2).then(|| Failure::Commit(Error::Database(DatabaseError::message("the answer was lost"))))
        };
        let (calls, outcomes) = Waiting::behind(fails, nine()).await.settle().await;
        assert_eq!(sizes(&calls), [1, 9]);
        assert_eq!(outcomes.iter().filter(|outcome| outcome.is_err()).count(), 9);
    }

    #[tokio::test]
    async fn only_the_append_with_the_fault_fails() {
        let fails = |_, names: &[String]| names.iter().any(|name| name == "5").then(refused);
        let (calls, outcomes) = Waiting::behind(fails, nine()).await.settle().await;
        assert_eq!(sizes(&calls), [1, 9, 1, 1, 1, 1, 1, 1, 1, 1, 1]);
        let failed: Vec<usize> = (0..10).filter(|index| outcomes[*index].is_err()).collect();
        assert_eq!(failed, [4]);
    }

    #[tokio::test]
    async fn appends_are_not_tried_one_by_one_once_the_database_is_unreachable() {
        let fails = |call, _: &[String]| match call {
            1 | 3 => None,
            2 => Some(refused()),
            _ => Some(unavailable(Link::Down)),
        };
        let (calls, outcomes) = Waiting::behind(fails, nine()).await.settle().await;
        assert_eq!(sizes(&calls), [1, 9, 1, 1]);
        assert_eq!(outcomes.iter().filter(|outcome| outcome.is_ok()).count(), 2);
    }

    #[tokio::test]
    async fn an_append_whose_caller_left_is_not_written() {
        let mut waiting = Waiting::behind(|_, _| None, nine()).await;
        let left = waiting.callers.remove(3);
        left.abort();
        assert!(left.await.unwrap_err().is_cancelled());
        let (calls, outcomes) = waiting.settle().await;
        assert_eq!(calls[1], ["2", "3", "5", "6", "7", "8", "9", "10"]);
        assert!(outcomes.iter().all(Result::is_ok));
    }

    /// Counts the calls.
    #[derive(Debug, Default)]
    struct Listener(AtomicUsize);

    impl AppendListener for Listener {
        fn appended(&self, context: &str) {
            assert_eq!(context, "c");
            self.0.fetch_add(1, Ordering::Relaxed);
        }

        fn is_followed(&self, _context: &str) -> bool {
            true
        }
    }

    /// Follows the context `c` or not, and records the events that are in memory each time that it is called.
    #[derive(Debug)]
    struct Follower {
        appends: Appends<Scripted>,
        follows: bool,
        found: Mutex<Vec<Option<Vec<String>>>>,
        _listening: Listening,
    }

    impl AppendListener for Follower {
        fn appended(&self, _context: &str) {
            let query = PageQuery {
                context_id: Some(ID),
                criteria: &[],
                from: HEAD + 1,
                before: None,
                limit: 100,
                newest_first: false,
            };
            let names = |page: EventPage| {
                let name = |event: &StoredEvent| String::from_utf8(event.body.clone()).unwrap();
                page.events.iter().map(name).collect()
            };
            let found = self.appends.memory().tail.read("c", query).map(names);
            self.found.lock().unwrap().push(found);
        }

        fn is_followed(&self, context: &str) -> bool {
            assert_eq!(context, "c");
            self.follows
        }
    }

    /// Stores the event `1`, and then lets a follower listen.
    async fn with_follower(follows: bool) -> Arc<Follower> {
        let fails = |_, names: &[String]| {
            let lost = || Failure::Commit(Error::Database(DatabaseError::message("lost")));
            names.contains(&"lost".to_owned()).then(lost)
        };
        let waiting = Waiting::behind(fails, Vec::new()).await;
        let appends = waiting.appends.clone();
        waiting.settle().await;
        let follower = Arc::new(Follower {
            appends: appends.clone(),
            follows,
            found: Mutex::default(),
            _listening: appends.memory().listen(),
        });
        appends.listen(Arc::<Follower>::clone(&follower));
        follower
    }

    #[tokio::test]
    async fn a_follower_finds_what_was_stored_in_memory_once_it_is_woken() {
        let follower = with_follower(true).await;
        let repeated = Append {
            write_id: Some("again".to_owned()),
            ..named("repeated")
        };
        let rejected = Append {
            condition: append(None, Some(HEAD + 100)).condition,
            ..named("rejected")
        };
        for append in [named("2"), repeated, rejected, named("3"), named("lost"), named("4")] {
            let _outcome = follower.appends.submit("c", append).await;
        }
        let found = follower.found.lock().unwrap();
        let found: Vec<_> = found
            .iter()
            .map(|names| names.as_ref().map(|names| names.join(" ")))
            .collect();
        let some = |names: &str| Some(names.to_owned());
        // The rejected append wakes nobody. A failed commit can have stored its events, which are at `4` then.
        assert_eq!(found, [some("2"), some("2"), some("2 3"), None, None]);
    }

    /// Otherwise a follower could find a deleted context in memory, and never learn of the deletion.
    #[tokio::test]
    async fn what_is_stored_while_its_context_is_deleted_is_not_kept() {
        let follower = with_follower(true).await;
        let appends = &follower.appends;
        appends.batch.released.forget_permits(1);
        let deletion = async {
            appends.batch.entered.acquire().await.unwrap().forget();
            appends.memory().forget("c");
            appends.batch.released.add_permits(1);
        };
        let stored = async { tokio::join!(appends.submit("c", named("held")), deletion).0 };
        let stored = timeout(Duration::from_secs(5), stored).await;
        stored.expect("the append ends").unwrap();
        assert_eq!(*follower.found.lock().unwrap(), [None]);
    }

    #[tokio::test]
    async fn what_nobody_follows_is_not_kept() {
        let follower = with_follower(false).await;
        follower.appends.submit("c", named("2")).await.unwrap();
        assert_eq!(*follower.found.lock().unwrap(), [None]);
    }

    #[test]
    fn a_transaction_stored_only_the_appends_that_continue_its_context() {
        let appended = |first, next| Ok(Appended { first, next });
        let violated = Err(Error::ConditionNotMet);
        let outcomes = vec![
            appended(7, 9),
            appended(10, 12),
            violated,
            appended(12, 12),
            appended(12, 13),
            appended(10, 12),
        ];
        let stored: Vec<_> = written((ID, HEAD), outcomes).iter().map(|one| one.stored_in).collect();
        assert_eq!(stored, [None, Some(ID), None, None, Some(ID), None]);
    }

    impl Waiting {
        /// Like [`Waiting::settle`], and returns how often a listener was called.
        async fn heard(self) -> usize {
            let listener = Arc::new(Listener::default());
            self.appends.listen(Arc::<Listener>::clone(&listener));
            self.settle().await;
            listener.0.load(Ordering::Relaxed)
        }
    }

    #[tokio::test]
    async fn a_listener_learns_of_each_transaction_that_can_have_stored_events() {
        assert_eq!(Waiting::behind(|_, _| None, nine()).await.heard().await, 2);
        // Its events are stored or not, and no later append may come.
        let lost = |_, _: &[String]| Some(Failure::Commit(Error::Database(DatabaseError::message("lost"))));
        assert_eq!(Waiting::behind(lost, Vec::new()).await.heard().await, 1);
        let one_fails = |_, names: &[String]| names.iter().any(|name| name == "5").then(refused);
        assert_eq!(Waiting::behind(one_fails, nine()).await.heard().await, 2);
    }

    #[tokio::test]
    async fn a_listener_hears_nothing_of_a_transaction_that_stored_nothing() {
        let nothing = Waiting::behind(|_, _| Some(unavailable(Link::Down)), nine()).await;
        assert_eq!(nothing.heard().await, 0);
        let mut violated = Waiting::behind(|call, _| (call == 1).then(refused), Vec::new()).await;
        violated.submit(Append {
            condition: append(None, Some(HEAD + 1)).condition,
            ..named("2")
        });
        assert_eq!(violated.heard().await, 0);
    }

    #[tokio::test]
    async fn a_listener_learns_of_an_append_whose_caller_left_during_the_transaction() {
        let mut waiting = Waiting::behind(|_, _| None, Vec::new()).await;
        let listener = Arc::new(Listener::default());
        waiting.appends.listen(Arc::<Listener>::clone(&listener));
        waiting.callers.remove(0).abort();
        waiting.appends.batch.released.add_permits(1);
        timeout(Duration::from_secs(5), async {
            while listener.0.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the listener is called");
    }

    #[tokio::test]
    async fn a_transaction_has_a_limit_of_bytes_appends_and_events() {
        let large = |name: &str| {
            let mut append = named(name);
            append.events[0].body = vec![0; 40 << 20];
            append
        };
        let others = vec![large("2"), large("3"), named("4"), large("5")];
        let (calls, _) = Waiting::behind(|_, _| None, others).await.settle().await;
        assert_eq!(calls, [vec!["1"], vec!["2"], vec!["3", "4"], vec!["5"]]);

        let others = (0..257).map(|_| named("small")).collect();
        let (calls, _) = Waiting::behind(|_, _| None, others).await.settle().await;
        assert_eq!(sizes(&calls), [1, 256, 1]);

        let long = Append {
            events: vec![event(); 4096],
            ..append(None, None)
        };
        let (calls, _) = Waiting::behind(|_, _| None, vec![long.clone(), long])
            .await
            .settle()
            .await;
        assert_eq!(sizes(&calls), [1, 1, 1]);
    }

    #[test]
    fn the_cost_of_an_append_includes_its_condition() {
        let plain = cost(&named("1"));
        let with_condition = Append {
            condition: Some(Condition {
                position: 0,
                criteria: vec![Criterion {
                    names: vec!["n".repeat(1_000)],
                    tags: vec![Tag {
                        key: vec![0; 1_000],
                        value: vec![0; 1_000],
                    }],
                }],
            }),
            ..named("1")
        };
        assert!(cost(&with_condition) >= plain + 3_000);
        assert!(cost(&Append::default()) > 0, "many empty ones take memory too");
    }

    #[tokio::test]
    async fn an_append_over_the_limit_is_rejected_while_others_wait() {
        let limit = 2 * cost(&named("1"));
        let mut waiting = Waiting::within(limit, |_, _| None, vec![named("2")]).await;
        let rejected = timeout(Duration::from_secs(5), waiting.appends.submit("other", named("3")))
            .await
            .expect("rejected at once");
        assert!(matches!(rejected, Err(Error::TooManyWaiting)), "{rejected:?}");

        waiting.appends.batch.released.add_permits(1);
        for caller in waiting.callers.drain(..) {
            caller.await.unwrap().unwrap();
        }
        // The memory is free once the callers have their answers. An append of any size then fits.
        let mut large = named("4");
        large.events[0].body = vec![0; 2 * limit];
        waiting.appends.submit("c", large).await.unwrap();
    }

    #[test]
    fn a_task_that_emptied_its_queue_leaves_the_queue_of_the_next_task() {
        let queues = Queues::default();
        let guard = |emptied| QueueGuard {
            queues: Queues::clone(&queues),
            context: "c".to_owned(),
            emptied,
        };
        let exists = || queues.lock().unwrap().contains_key("c");

        // The next task's queue appears after the old task removed its own, and before it ends.
        let finished = guard(true);
        queues.lock().unwrap().insert("c".to_owned(), VecDeque::new());
        drop(finished);
        assert!(exists());

        // A task that ends before its queue is empty removes the queue.
        drop(guard(false));
        assert!(!exists());
    }
}

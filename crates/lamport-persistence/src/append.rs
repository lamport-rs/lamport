//! Appends, committed together.
//!
//! Every append is written while its context is locked, so appends to one context run one
//! after another and each pays for its own commit. Under concurrent writers that caps a
//! context at the number of commits the database can make one at a time. Here the appends
//! that arrive while the context is busy wait in a queue, and whoever is writing takes all
//! of them along in its next transaction: one lock, one insert, one commit for the lot.
//!
//! Each append still succeeds or fails on its own terms. One with an unmet condition, or
//! one accepted by a leader whose term has ended, is left out of the transaction and the
//! others go ahead. So is one that was written before: an append may carry an identifier,
//! and is then written once however often it arrives. The queue lives in this process; the
//! context lock still orders the appends of several nodes.
//!
//! What is decided here is the same for every engine. An engine only writes a transaction:
//! see [`Batch`]. What it reports as committed goes into the [`Tail`] before the callers are
//! answered, so that a stream woken by the append reads the events from memory.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use tokio::sync::oneshot;

use crate::dcb::{Criterion, NewDcbEvent};
use crate::ring;
use crate::tail::Tail;
use crate::{DatabaseError, Error, Result};

/// Most appends committed in one transaction.
const MAX_WRITES: usize = 256;

/// Events after which a transaction takes no further appends. One append may exceed it.
const MAX_EVENTS: usize = 4096;

/// Most bytes of events committed in one transaction. One append may exceed it alone. The
/// database takes no message larger than 1 GiB, and appends of the largest size a client may
/// send would pass that together.
const MAX_BYTES: usize = 64 << 20;

/// What one caller wants appended: tagged events, unless events matching the condition
/// exist at or after its marker.
#[derive(Debug)]
pub(crate) struct Write {
    /// Epoch of the term of leadership the append was accepted under. The append is refused
    /// if the context is in another term by the time it is written. `None` writes whoever
    /// leads.
    pub(crate) epoch: Option<i64>,
    /// Identifier under which the append is written at most once. If an append with this
    /// identifier was written before, this one is answered with the positions of that one.
    pub(crate) receipt: Option<String>,
    /// Identifier of the command whose handling made the append, if it is known. The
    /// command is recorded with the events, and the append is refused if the command has a
    /// record already: its events were appended before, or it was answered. An append
    /// without events records nothing.
    pub(crate) command: Option<String>,
    /// The marker and the criteria of the consistency condition, if there is one.
    pub(crate) condition: Option<(i64, Vec<Criterion>)>,
    /// The events to append.
    pub(crate) events: Vec<NewDcbEvent>,
}

impl Write {
    /// Returns about how many bytes the append is on its way to the database.
    fn size(&self) -> usize {
        self.events.iter().map(NewDcbEvent::size).sum()
    }

    /// Returns about how many bytes the append takes in memory, what it asks for included. The
    /// request it came in is not: only the frontend knows it.
    fn cost(&self) -> usize {
        let events: usize = self.events.iter().map(ring::cost).sum();
        let criteria = self.condition.iter().flat_map(|(_, criteria)| criteria);
        let condition: usize = criteria.map(Criterion::cost).sum();
        let names = [&self.receipt, &self.command].into_iter().flatten();
        std::mem::size_of::<Job>() + events + condition + names.map(String::len).sum::<usize>()
    }
}

/// How many bytes the appends of a node may take in memory while they wait to be written, or
/// are written. Shared by every handle of an engine.
#[derive(Debug)]
pub(crate) struct Room {
    limit: AtomicUsize,
    taken: AtomicUsize,
    /// Whether an append was refused since nothing waited last.
    refused: AtomicBool,
}

impl Default for Room {
    fn default() -> Self {
        Self {
            limit: AtomicUsize::new(usize::MAX),
            taken: AtomicUsize::new(0),
            refused: AtomicBool::new(false),
        }
    }
}

impl Room {
    /// Holds the appends from now on to `bytes` together.
    pub(crate) fn limit_to(&self, bytes: usize) {
        self.limit.store(bytes, Ordering::Relaxed);
    }

    /// Takes room for an append of `bytes`, if there is enough. One append is taken whatever
    /// its size when nothing else waits.
    ///
    /// The first append there is no room for is logged, and then none until nothing waited.
    fn take(self: &Arc<Self>, bytes: usize) -> Option<Taken> {
        let limit = self.limit.load(Ordering::Relaxed);
        let taken = self.taken.try_update(Ordering::Relaxed, Ordering::Relaxed, |taken| {
            let with_it = taken.saturating_add(bytes);
            (taken == 0 || with_it <= limit).then_some(with_it)
        });
        if let Err(waiting) = taken {
            if !self.refused.swap(true, Ordering::Relaxed) {
                tracing::warn!(
                    name: "persistence.appends.full",
                    waiting,
                    limit,
                    "refusing appends: those that wait for the database take {{waiting}} bytes, of {{limit}} at most",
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

/// Room an append takes, until this is dropped.
#[derive(Debug)]
struct Taken {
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

/// The positions an append was given.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Appended {
    /// Position of the first event appended.
    pub(crate) first: i64,
    /// Position the context hands out next.
    pub(crate) next: i64,
}

/// When an append is confirmed.
///
/// How an engine keeps to it is the engine's, and is described in this crate's README. An
/// engine in this process applies the setting to every write, not only to appends.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Durability {
    /// Once its commit is on disk, and on every standby the database waits for. An append
    /// that was confirmed survives any crash.
    #[default]
    Flushed,
    /// Once its commit is in the database's log, before the log is on disk, which the
    /// database sees to on its own within a fraction of a second. A crash of the database
    /// can lose the appends of that last fraction of a second, and only those: what remains
    /// is consistent, positions stay gap-free, and no later append survives an earlier one
    /// that was lost. This is when Axon Server confirms an append.
    Deferred,
}

/// The position of a context, read while it is locked against other appends.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Locked {
    /// The identifier of the context, which another one of its name does not have.
    pub(crate) id: i64,
    /// Position the next event appended to the context gets.
    pub(crate) next_token: i64,
    /// Epoch of the context's current term of leadership.
    pub(crate) leader_epoch: i64,
    /// Which history of the context's events this is a position in: two positions with
    /// different ones say nothing of each other's events.
    pub(crate) revision: i64,
}

/// Why a transaction of several appends came to nothing.
#[derive(Debug)]
pub(crate) enum Failure {
    /// The database did not take the transaction for something that one append may be at
    /// fault for. Nothing was stored.
    BeforeCommit(Error),
    /// The database failed for a reason no append is at fault for, so each of them would
    /// have met it. Nothing was stored.
    Unavailable {
        /// What the database, or the way to it, failed with.
        error: Error,
        /// Whether there was a connection to the database.
        link: Link,
    },
    /// The commit failed, which leaves it unknown whether the appends were stored.
    Commit(Error),
}

/// Whether there was a connection to write a transaction of appends on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Link {
    /// There was one, whatever became of it.
    Up,
    /// There was none: the host was given up, or could not be reached, before the time there is
    /// for a connection was over. The next host may take one at once.
    Lost,
    /// There was none in the time there is for it. The next transaction would wait as long, to
    /// no avail.
    Down,
}

/// What a transaction of appends stored, once it is committed.
#[derive(Debug)]
pub(crate) struct Committed<'a> {
    /// The position and term the appends were decided at.
    pub(crate) at: Locked,
    /// The events stored, with their positions, in order.
    pub(crate) accepted: Vec<(i64, &'a NewDcbEvent)>,
    /// The position the context hands out next.
    pub(crate) next: i64,
}

/// What became of a transaction of appends.
#[derive(Debug)]
pub(crate) struct Written<'a> {
    /// The outcome of each append, in order.
    pub(crate) outcomes: Vec<Result<Appended>>,
    /// What the transaction stored, if it stored anything: not the appends answered as
    /// written before, nor those refused.
    pub(crate) committed: Option<Committed<'a>>,
}

impl<'a> Written<'a> {
    /// The outcomes of `decision`, decided at `at`, once what it stores is committed.
    pub(crate) fn stored(at: Locked, decision: Decision<'a>) -> Self {
        Self {
            committed: decision.stores.then_some(Committed {
                at,
                accepted: decision.accepted,
                next: decision.next,
            }),
            outcomes: decision.outcomes,
        }
    }

    /// Outcomes that stored nothing.
    pub(crate) fn outcomes(outcomes: Vec<Result<Appended>>) -> Self {
        Self {
            outcomes,
            committed: None,
        }
    }
}

/// What an engine does for appends: write several to one context in one transaction.
#[async_trait]
pub(crate) trait Batch: fmt::Debug + Send + Sync + 'static {
    /// Whether the engine runs in this process, so that an append reaches it without a
    /// round trip in which a cancelled caller would be let go.
    const IN_PROCESS: bool = false;

    /// Writes `writes` to `context` in one transaction, in order, and returns each one's
    /// outcome, as [`decide`] has it, with what it committed.
    async fn write_together<'a>(
        &self,
        context: &str,
        writes: &[&'a Write],
    ) -> std::result::Result<Written<'a>, Failure>;
}

#[derive(Debug)]
struct Job {
    write: Write,
    /// The size of `write`, counted before the queues are locked.
    size: usize,
    room: Taken,
    reply: oneshot::Sender<Result<Appended>>,
}

impl Job {
    /// Answers the caller. What the append took is given back before, so that a caller finds
    /// room for its next one.
    fn answer(self, outcome: Result<Appended>) {
        let Self { write, room, reply, .. } = self;
        drop((write, room));
        // A caller that stopped waiting has no use for the outcome.
        let _ignored = reply.send(outcome);
    }
}

/// The appends waiting for one context. It exists only while something is draining it.
#[derive(Debug, Default)]
struct Queue {
    waiting: VecDeque<Job>,
}

/// The queues of appends, one per context being written to, and the engine that writes them.
#[derive(Debug)]
pub(crate) struct Appends<B> {
    queues: Arc<Mutex<HashMap<String, Queue>>>,
    batch: Arc<B>,
    /// Where what is committed goes.
    tail: Arc<Tail>,
    room: Arc<Room>,
}

impl<B> Clone for Appends<B> {
    fn clone(&self) -> Self {
        Self {
            queues: Arc::clone(&self.queues),
            batch: Arc::clone(&self.batch),
            tail: Arc::clone(&self.tail),
            room: Arc::clone(&self.room),
        }
    }
}

impl<B: Batch> Appends<B> {
    /// Returns empty queues whose appends `batch` writes, and whose events, once committed,
    /// go into `tail`. While they wait they take `room`.
    pub(crate) fn new(batch: B, tail: Arc<Tail>, room: Arc<Room>) -> Self {
        Self {
            queues: Arc::default(),
            batch: Arc::new(batch),
            tail,
            room,
        }
    }

    /// Appends `write` to `context`, in a transaction shared with the appends waiting with it.
    pub(crate) async fn submit(&self, context: &str, write: Write) -> Result<Appended> {
        // An append is written whether or not its caller still waits once a transaction has
        // taken it, and dropped if its caller left while it was queued. A caller that was
        // cancelled a moment ago is let go here first, as it would be at the first
        // round trip to a database, which an engine in this process does not make. An engine
        // across the network has that round trip anyway, and every append would pay for the
        // yield: a twentieth of what a context takes when its writers keep it busy.
        if B::IN_PROCESS {
            tokio::task::yield_now().await;
        }
        let room = self.room.take(write.cost()).ok_or(Error::TooManyAppends)?;
        let (reply, outcome) = oneshot::channel();
        let job = Job {
            size: write.size(),
            room,
            write,
            reply,
        };
        let idle = {
            let mut queues = self.queues.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(queue) = queues.get_mut(context) {
                queue.waiting.push_back(job);
                false
            } else {
                let queue = Queue {
                    waiting: VecDeque::from([job]),
                };
                queues.insert(context.to_owned(), queue);
                true
            }
        };
        if idle {
            // The task ends as soon as the queue is empty, and callers hold nothing but the
            // reply, so it needs no shutdown signal: a caller that goes away is not answered,
            // and a process that stops drops the queue.
            let drain = Drain {
                appends: self.clone(),
                context: context.to_owned(),
            };
            tokio::spawn(drain.run());
        }
        // The sender is dropped unanswered only if the draining task died.
        outcome.await.unwrap_or_else(|_| {
            Err(Error::Database(DatabaseError::message(
                "the task writing the appends ended",
            )))
        })
    }
}

/// The task that writes what is queued for one context, until nothing is.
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
        while let Some(jobs) = self.take() {
            let writes: Vec<&Write> = jobs.iter().map(|job| &job.write).collect();
            let writing = self.appends.tail.writing(&self.context);
            let Together {
                outcomes,
                committed,
                uncertain,
                unreachable,
            } = write_each_or_together(&*self.appends.batch, &self.context, &writes).await;
            // In the tail before anyone is answered, and so before anyone is woken.
            writing.finish(&committed, uncertain);
            drop(committed);
            drop(writes);
            for (job, outcome) in jobs.into_iter().zip(outcomes) {
                job.answer(outcome);
            }
            if let Some(error) = unreachable {
                // What waited meanwhile has waited as long as what was tried, and would wait
                // as long again.
                for job in self.take_waiting() {
                    job.answer(Err(Error::SharedTransaction(Arc::clone(&error))));
                }
            }
        }
        queue.emptied = true;
    }

    /// Takes every append waiting now, and leaves the queue in place.
    fn take_waiting(&self) -> VecDeque<Job> {
        let mut queues = self.appends.queues.lock().unwrap_or_else(PoisonError::into_inner);
        queues
            .get_mut(&self.context)
            .map(|queue| std::mem::take(&mut queue.waiting))
            .unwrap_or_default()
    }

    /// Takes the next appends to write together, or removes the queue if none is waiting.
    fn take(&self) -> Option<Vec<Job>> {
        let mut queues = self.appends.queues.lock().unwrap_or_else(PoisonError::into_inner);
        let queue = queues.get_mut(&self.context)?;
        let mut jobs: Vec<Job> = Vec::new();
        let (mut events, mut bytes) = (0, 0);
        while jobs.len() < MAX_WRITES && events < MAX_EVENTS {
            let Some(job) = queue.waiting.pop_front() else { break };
            if job.reply.is_closed() {
                // Its caller has left without an answer, and may have sent it again.
                continue;
            }
            if !jobs.is_empty() && bytes + job.size > MAX_BYTES {
                queue.waiting.push_front(job);
                break;
            }
            events += job.write.events.len();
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

/// Removes a context's queue if the task draining it ends before the queue is empty, which
/// only a panic or a stopping runtime brings about. The callers still waiting are told the
/// write failed, and the next append starts a new task; left in place, the queue would
/// never be drained again.
struct QueueGuard {
    queues: Arc<Mutex<HashMap<String, Queue>>>,
    context: String,
    /// Set once the task has found the queue empty and removed it. From then on a queue
    /// under this name belongs to a newer task and must be left alone.
    emptied: bool,
}

impl Drop for QueueGuard {
    fn drop(&mut self) {
        if !self.emptied {
            self.queues
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&self.context);
        }
    }
}

/// What became of the appends written together, or one by one.
struct Together<'a> {
    /// The outcome of each append, in order.
    outcomes: Vec<Result<Appended>>,
    /// What was committed, in the order it was.
    committed: Vec<Committed<'a>>,
    /// Whether a commit failed, which may have stored appends or not.
    uncertain: bool,
    /// What the attempt failed with, if the database could not be reached.
    unreachable: Option<Arc<Error>>,
}

impl Together<'_> {
    /// What becomes of `writes` appends that share `failure`.
    fn failed(writes: usize, failure: Failure) -> Self {
        let uncertain = matches!(failure, Failure::Commit(_));
        let gave_up = matches!(failure, Failure::Unavailable { link: Link::Down, .. });
        let (Failure::BeforeCommit(error) | Failure::Unavailable { error, .. } | Failure::Commit(error)) = failure;
        let shared = Arc::new(error);
        Self {
            outcomes: (0..writes)
                .map(|_| Err(Error::SharedTransaction(Arc::clone(&shared))))
                .collect(),
            committed: Vec::new(),
            uncertain,
            unreachable: gave_up.then_some(shared),
        }
    }
}

/// Writes `writes` in one transaction, and once more if the database failed for a reason that
/// may have passed. Nothing was stored then, so nothing is stored twice.
async fn write_together<'a, B: Batch>(
    batch: &B,
    context: &str,
    writes: &[&'a Write],
) -> std::result::Result<Written<'a>, Failure> {
    match batch.write_together(context, writes).await {
        Err(Failure::Unavailable {
            error,
            link: Link::Up | Link::Lost,
        }) => {
            tracing::warn!(
                name: "store.append.repeated",
                context,
                writes = writes.len(),
                error = %error,
                "the database failed a transaction of appends; writing it once more"
            );
            match batch.write_together(context, writes).await {
                // Twice in a row there was no host to connect to, so what waits would not find
                // one either.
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

/// Writes `writes` in one transaction, or one by one if one of them may be at fault for the
/// database not taking it, such as with text the database does not accept.
///
/// Nothing was stored then, so each append is tried again alone and only the one at fault
/// fails. That ends at the first failure no append is at fault for: the rest would meet it
/// one after another.
async fn write_each_or_together<'a, B: Batch>(batch: &B, context: &str, writes: &[&'a Write]) -> Together<'a> {
    let error = match write_together(batch, context, writes).await {
        Ok(written) => {
            return Together {
                outcomes: written.outcomes,
                committed: written.committed.into_iter().collect(),
                uncertain: false,
                unreachable: None,
            };
        }
        Err(Failure::BeforeCommit(error)) if writes.len() > 1 => error,
        Err(failure) => return Together::failed(writes.len(), failure),
    };
    tracing::warn!(
        name: "store.append.split",
        context,
        writes = writes.len(),
        error = %error,
        "a shared append transaction failed; retrying its appends one by one"
    );
    let mut together = Together {
        outcomes: Vec::with_capacity(writes.len()),
        committed: Vec::new(),
        uncertain: false,
        unreachable: None,
    };
    for (index, write) in writes.iter().enumerate() {
        match write_together(batch, context, std::slice::from_ref(write)).await {
            Ok(mut written) => {
                together.committed.extend(written.committed);
                together.outcomes.push(
                    written
                        .outcomes
                        .pop()
                        .unwrap_or_else(|| Err(Error::Database(DatabaseError::message("an append got no outcome")))),
                );
            }
            Err(Failure::BeforeCommit(error)) => together.outcomes.push(Err(error)),
            Err(failure) => {
                let rest = Together::failed(writes.len() - index, failure);
                together.outcomes.extend(rest.outcomes);
                together.uncertain = rest.uncertain;
                together.unreachable = rest.unreachable;
                break;
            }
        }
    }
    together
}

/// The conditions of `writes` that ask for anything, in order, to be checked against the
/// stored events.
pub(crate) fn conditions<'a>(writes: &[&'a Write]) -> Vec<(i64, &'a [Criterion])> {
    writes.iter().filter_map(|write| condition_of(write)).collect()
}

/// Tells, for each of `writes`, whether events already stored violate its condition, from
/// the answers given for [`conditions`]. An append without a condition violates none.
pub(crate) fn stored_violations(writes: &[&Write], answers: Vec<bool>) -> Vec<bool> {
    let mut violated = answers.into_iter();
    // A condition the database gave no answer for is taken as violated, which stores nothing.
    writes
        .iter()
        .map(|write| condition_of(write).is_some() && violated.next().unwrap_or(true))
        .collect()
}

/// The appends of `writes` whose conditions are not `proven` to be met, in order.
pub(crate) fn unproven<'a>(writes: &[&'a Write], proven: &[bool]) -> Vec<&'a Write> {
    writes
        .iter()
        .zip(proven)
        .filter(|(_, proven)| !**proven)
        .map(|(write, _)| *write)
        .collect()
}

/// Tells, for each append, whether stored events violate its condition, from whether its
/// condition was `proven` to be met and, for those that were not, in order, `violated`.
pub(crate) fn with_proven(proven: &[bool], violated: Vec<bool>) -> Vec<bool> {
    let mut violated = violated.into_iter();
    // An append neither proven nor answered for is taken as violated, which stores nothing.
    proven
        .iter()
        .map(|proven| !proven && violated.next().unwrap_or(true))
        .collect()
}

/// The condition of `write`, if it has one that asks for anything.
fn condition_of(write: &Write) -> Option<(i64, &[Criterion])> {
    match &write.condition {
        Some((marker, criteria)) if !criteria.is_empty() => Some((*marker, criteria.as_slice())),
        _ => None,
    }
}

/// What the database holds, when a transaction of appends is decided, of the appends and
/// the commands they name.
#[derive(Debug, Default)]
pub(crate) struct Before {
    /// What became of the appends made before under the identifiers these carry.
    pub(crate) receipts: HashMap<String, Appended>,
    /// The commands these name that have a record.
    pub(crate) commands: HashSet<String>,
}

/// What became of the appends of one transaction, and what it is to store.
#[derive(Debug)]
pub(crate) struct Decision<'a> {
    /// The outcome of each append, in order.
    pub(crate) outcomes: Vec<Result<Appended>>,
    /// The events accepted, with the positions they get.
    pub(crate) accepted: Vec<(i64, &'a NewDcbEvent)>,
    /// The identifiers of the appends of events accepted under one, with the positions
    /// they got.
    pub(crate) issued: Vec<(&'a str, Appended)>,
    /// The identifiers of the commands whose events were accepted.
    pub(crate) commands: Vec<&'a str>,
    /// The position the context hands out next once the transaction is committed.
    pub(crate) next: i64,
    /// Whether the transaction stores anything at all.
    pub(crate) stores: bool,
}

/// Decides each of `writes`, in order, on a context locked at `locked`.
///
/// `before` holds what the database has of the appends and commands these name, and
/// `violated_by_stored` whether the stored events violate each one's condition. What the
/// appends accepted earlier in the same transaction add is checked here.
pub(crate) fn decide<'a>(
    context: &str,
    locked: Locked,
    before: Before,
    violated_by_stored: &[bool],
    writes: &[&'a Write],
) -> Decision<'a> {
    let Before {
        mut receipts,
        commands: mut recorded,
    } = before;
    let mut commands: Vec<&str> = Vec::new();
    let mut issued: Vec<(&str, Appended)> = Vec::new();
    let mut accepted: Vec<(i64, &NewDcbEvent)> = Vec::new();
    let mut next = locked.next_token;
    let mut outcomes = Vec::with_capacity(writes.len());
    for (write, violated_by_stored) in writes.iter().zip(violated_by_stored) {
        let first = next;
        if let Some(epoch) = write.epoch.filter(|epoch| *epoch != locked.leader_epoch) {
            // The epoch was read with the lock that orders appends, and a change of leader
            // writes the row it was read from: no later term can have begun, and none can
            // begin before this transaction ends.
            outcomes.push(Err(Error::NotLeader {
                context: context.to_owned(),
                epoch,
            }));
            continue;
        }
        if let Some(appended) = write.receipt.as_deref().and_then(|id| receipts.get(id)) {
            outcomes.push(Ok(*appended));
            continue;
        }
        if let Some(id) = write.command.as_deref().filter(|id| recorded.contains(*id)) {
            outcomes.push(Err(Error::CommandRecorded { id: id.to_owned() }));
            continue;
        }
        let refusal = match &write.condition {
            Some((marker, criteria)) if !criteria.is_empty() => {
                if *marker > next {
                    Some(Error::MarkerAhead {
                        marker: *marker,
                        head: next,
                    })
                } else if *violated_by_stored || violated_by_accepted(&accepted, *marker, criteria) {
                    Some(Error::ConditionNotMet)
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some(refusal) = refusal {
            outcomes.push(Err(refusal));
            continue;
        }
        for event in &write.events {
            accepted.push((next, event));
            next += 1;
        }
        let appended = Appended { first, next };
        outcomes.push(Ok(appended));
        if write.events.is_empty() {
            // It changed nothing, so there is nothing to keep it from being made again. A
            // record would say that its command's events are stored.
            continue;
        }
        if let Some(id) = write.receipt.as_deref() {
            // The same append may be waiting twice, sent again while the first was queued.
            receipts.insert(id.to_owned(), appended);
            issued.push((id, appended));
        }
        if let Some(id) = write.command.as_deref() {
            // A command handled twice at once may have both its appends waiting.
            recorded.insert(id.to_owned());
            commands.push(id);
        }
    }
    Decision {
        outcomes,
        accepted,
        issued,
        commands,
        next,
        // Nothing was accepted, so there is nothing to commit.
        stores: next != locked.next_token,
    }
}

/// Whether a tagged event accepted earlier in this transaction, at or after `marker`,
/// matches one of `criteria`. Those events are not in the database yet.
fn violated_by_accepted(accepted: &[(i64, &NewDcbEvent)], marker: i64, criteria: &[Criterion]) -> bool {
    accepted
        .iter()
        .filter(|(sequence, _)| *sequence >= marker)
        .any(|(_, event)| criteria.iter().any(|criterion| criterion.matches(event)))
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use tokio::sync::Semaphore;

    use super::{
        Appended, Appends, Batch, Before, Failure, Link, Locked, Queue, QueueGuard, Room, Write, Written, decide,
        stored_violations, unproven, violated_by_accepted, with_proven,
    };
    use crate::dcb::{Criterion, NewDcbEvent, Tag};
    use crate::tail::Tail;
    use crate::{DatabaseError, Error, Result};

    fn tag() -> Tag {
        Tag {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        }
    }

    fn event() -> NewDcbEvent {
        NewDcbEvent {
            timestamp: 0,
            name: "n".to_owned(),
            tags: vec![tag()],
            body: Vec::new(),
        }
    }

    fn by_tag() -> Vec<Criterion> {
        vec![Criterion {
            names: Vec::new(),
            tags: vec![tag()],
        }]
    }

    fn write(epoch: Option<i64>, receipt: Option<&str>, condition: Option<i64>) -> Write {
        Write {
            epoch,
            receipt: receipt.map(str::to_owned),
            command: None,
            condition: condition.map(|marker| (marker, by_tag())),
            events: vec![event(), event()],
        }
    }

    fn of_command(id: &str, receipt: Option<&str>) -> Write {
        Write {
            command: Some(id.to_owned()),
            ..write(None, receipt, None)
        }
    }

    const LOCKED: Locked = Locked {
        id: 1,
        next_token: 10,
        leader_epoch: 3,
        revision: 7,
    };

    #[test]
    fn a_condition_sees_the_tagged_events_accepted_before_it() {
        let accepted = event();
        let by_other_name = [Criterion {
            names: vec!["other".to_owned()],
            tags: Vec::new(),
        }];

        assert!(violated_by_accepted(&[(7, &accepted)], 7, &by_tag()));
        assert!(!violated_by_accepted(&[(7, &accepted)], 8, &by_tag()));
        assert!(!violated_by_accepted(&[(7, &accepted)], 0, &by_other_name));
    }

    #[test]
    fn appends_are_decided_one_after_another_on_their_own_terms() {
        let writes = [
            write(Some(3), Some("a"), None),
            write(Some(2), None, None),
            write(None, None, Some(10)),
            write(None, None, Some(12)),
            write(None, None, Some(15)),
            write(None, Some("a"), None),
        ];
        let writes: Vec<&Write> = writes.iter().collect();
        let decision = decide("c", LOCKED, Before::default(), &[false; 6], &writes);

        let outcomes: Vec<String> = decision
            .outcomes
            .iter()
            .map(|outcome| match outcome {
                Ok(appended) => format!("{}..{}", appended.first, appended.next),
                Err(Error::NotLeader { epoch, .. }) => format!("not leader {epoch}"),
                Err(Error::ConditionNotMet) => "condition".to_owned(),
                Err(Error::MarkerAhead { marker, head }) => format!("ahead {marker} {head}"),
                Err(error) => error.to_string(),
            })
            .collect();
        // The third sees the events the first accepted, the fourth asks only after them,
        // the fifth's marker is beyond the head the fourth left, and the last is the first
        // again, under its identifier.
        assert_eq!(
            outcomes,
            ["10..12", "not leader 2", "condition", "12..14", "ahead 15 14", "10..12"]
        );
        assert_eq!(decision.next, 14);
        assert_eq!(decision.accepted.len(), 4);
        assert_eq!(decision.issued, [("a", Appended { first: 10, next: 12 })]);
        assert!(decision.stores);
    }

    #[test]
    fn a_command_appends_once_and_an_append_made_again_under_its_identifier_is_still_answered() {
        let writes = [
            of_command("new", None),
            of_command("recorded", None),
            of_command("new", None),
            of_command("recorded", Some("a")),
            of_command("other", Some("b")),
        ];
        let writes: Vec<&Write> = writes.iter().collect();
        let before = Before {
            receipts: HashMap::from([("a".to_owned(), Appended { first: 4, next: 6 })]),
            commands: HashSet::from(["recorded".to_owned()]),
        };
        let decision = decide("c", LOCKED, before, &[false; 5], &writes);

        let outcomes: Vec<String> = decision
            .outcomes
            .iter()
            .map(|outcome| match outcome {
                Ok(appended) => format!("{}..{}", appended.first, appended.next),
                Err(Error::CommandRecorded { id }) => format!("recorded {id}"),
                Err(error) => error.to_string(),
            })
            .collect();
        // The second's command has a record, the third's got one from the first, and the
        // fourth is an append made before, which is answered as then whatever its command.
        assert_eq!(
            outcomes,
            ["10..12", "recorded recorded", "recorded new", "4..6", "12..14"]
        );
        assert_eq!(decision.commands, ["new", "other"]);
        assert_eq!(decision.issued, [("b", Appended { first: 12, next: 14 })]);
    }

    #[test]
    fn an_append_without_events_records_nothing_whatever_shares_its_transaction() {
        let empty = Write {
            events: Vec::new(),
            ..of_command("empty", Some("a"))
        };
        let writes = [&empty, &write(None, None, None), &empty];
        let decision = decide("c", LOCKED, Before::default(), &[false; 3], &writes);

        let outcomes: Vec<_> = decision.outcomes.into_iter().map(Result::unwrap).collect();
        assert_eq!(outcomes[0], Appended { first: 10, next: 10 });
        assert_eq!(outcomes[2], Appended { first: 12, next: 12 });
        assert_eq!(decision.commands, Vec::<&str>::new());
        assert_eq!(decision.issued, []);
    }

    #[test]
    fn appends_written_before_or_refused_store_nothing() {
        let writes = [write(None, Some("a"), None), write(None, None, Some(0))];
        let writes: Vec<&Write> = writes.iter().collect();
        let before = Before {
            receipts: HashMap::from([("a".to_owned(), Appended { first: 4, next: 6 })]),
            commands: HashSet::new(),
        };
        let decision = decide("c", LOCKED, before, &[false, true], &writes);

        assert!(matches!(decision.outcomes[0], Ok(Appended { first: 4, next: 6 })));
        assert!(matches!(decision.outcomes[1], Err(Error::ConditionNotMet)));
        assert!(!decision.stores);
    }

    #[test]
    fn a_condition_left_unanswered_counts_as_violated() {
        let writes = [
            write(None, None, Some(0)),
            write(None, None, None),
            write(None, None, Some(0)),
        ];
        let writes: Vec<&Write> = writes.iter().collect();
        assert_eq!(stored_violations(&writes, vec![false]), [false, false, true]);
    }

    #[test]
    fn appends_proven_to_meet_their_conditions_are_not_asked_about() {
        let writes = [
            write(None, None, Some(0)),
            write(None, None, Some(0)),
            write(None, None, Some(0)),
        ];
        let writes: Vec<&Write> = writes.iter().collect();
        let proven = [true, false, true];
        assert_eq!(unproven(&writes, &proven).len(), 1);
        assert_eq!(with_proven(&proven, vec![true]), [false, true, false]);
        assert_eq!(with_proven(&proven, Vec::new()), [false, true, false]);
    }

    /// An engine that notes which appends it is given together, by the names of their first
    /// events, holds the first of them back until it is let go, and fails as it is told.
    #[derive(Debug)]
    struct Scripted {
        calls: Mutex<Vec<Vec<String>>>,
        entered: Semaphore,
        released: Semaphore,
        /// What the call with this number, counted from one, with these appends fails with.
        fails: fn(usize, &[String]) -> Option<Failure>,
    }

    #[async_trait]
    impl Batch for Scripted {
        async fn write_together<'a>(
            &self,
            _context: &str,
            writes: &[&'a Write],
        ) -> std::result::Result<Written<'a>, Failure> {
            let names: Vec<String> = writes.iter().map(|write| write.events[0].name.clone()).collect();
            let call = {
                let mut calls = self.calls.lock().unwrap();
                calls.push(names.clone());
                calls.len()
            };
            if call == 1 {
                self.entered.add_permits(1);
                let _released = self.released.acquire().await.unwrap();
            }
            match (self.fails)(call, &names) {
                Some(failure) => Err(failure),
                None => Ok(Written::outcomes(
                    writes.iter().map(|_| Ok(Appended { first: 0, next: 1 })).collect(),
                )),
            }
        }
    }

    /// The queues of an engine, with the first append at the engine and others behind it.
    struct Waiting {
        appends: Appends<Scripted>,
        callers: Vec<tokio::task::JoinHandle<Result<Appended>>>,
    }

    impl Waiting {
        /// Has the append `first` reach the engine, and `others` wait behind it, in order.
        async fn behind(fails: fn(usize, &[String]) -> Option<Failure>, first: Write, others: Vec<Write>) -> Self {
            let engine = Scripted {
                calls: Mutex::default(),
                entered: Semaphore::new(0),
                released: Semaphore::new(0),
                fails,
            };
            let mut waiting = Self {
                appends: Appends::new(engine, Arc::new(Tail::default()), Arc::default()),
                callers: Vec::new(),
            };
            waiting.submit(first);
            waiting.appends.batch.entered.acquire().await.unwrap().forget();
            for (index, write) in others.into_iter().enumerate() {
                waiting.submit(write);
                while waiting.queued() <= index {
                    tokio::task::yield_now().await;
                }
            }
            waiting
        }

        fn submit(&mut self, write: Write) {
            let appends = self.appends.clone();
            self.callers
                .push(tokio::spawn(async move { appends.submit("c", write).await }));
        }

        fn queued(&self) -> usize {
            let queues = self.appends.queues.lock().unwrap();
            queues.get("c").map_or(0, |queue| queue.waiting.len())
        }

        /// Lets the engine go on, and returns what it was given and the outcome of each
        /// append.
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

    fn named(name: &str) -> Write {
        Write {
            events: vec![NewDcbEvent {
                name: name.to_owned(),
                ..event()
            }],
            ..write(None, None, None)
        }
    }

    fn nine() -> Vec<Write> {
        (2..=10).map(|number| named(&number.to_string())).collect()
    }

    fn sizes(calls: &[Vec<String>]) -> Vec<usize> {
        calls.iter().map(Vec::len).collect()
    }

    fn failed(message: &str) -> Error {
        Error::Database(DatabaseError::message(message))
    }

    #[tokio::test]
    async fn everything_waiting_is_answered_when_the_database_cannot_be_reached() {
        let waiting = Waiting::behind(
            |_, _| {
                Some(Failure::Unavailable {
                    error: failed("unreachable"),
                    link: Link::Down,
                })
            },
            named("1"),
            nine(),
        )
        .await;
        let (calls, outcomes) = waiting.settle().await;
        assert_eq!(sizes(&calls), [1]);
        assert_eq!(outcomes.len(), 10);
        assert!(outcomes.iter().all(Result::is_err));
    }

    #[tokio::test]
    async fn appends_are_written_together_once_more_after_a_failure_that_passes() {
        let waiting = Waiting::behind(
            |call, _| {
                (call == 2).then(|| Failure::Unavailable {
                    error: failed("a deadlock"),
                    link: Link::Up,
                })
            },
            named("1"),
            nine(),
        )
        .await;
        let (calls, outcomes) = waiting.settle().await;
        assert_eq!(sizes(&calls), [1, 9, 9]);
        assert!(outcomes.iter().all(Result::is_ok));
    }

    #[tokio::test]
    async fn appends_fail_together_when_the_failure_does_not_pass() {
        let waiting = Waiting::behind(
            |call, _| {
                (call > 1).then(|| Failure::Unavailable {
                    error: failed("no more connections"),
                    link: Link::Up,
                })
            },
            named("1"),
            nine(),
        )
        .await;
        let (calls, outcomes) = waiting.settle().await;
        assert_eq!(sizes(&calls), [1, 9, 9]);
        assert_eq!(outcomes.iter().filter(|outcome| outcome.is_err()).count(), 9);
    }

    #[tokio::test]
    async fn everything_waiting_is_answered_when_the_next_host_cannot_be_reached_either() {
        let waiting = Waiting::behind(
            |_, _| {
                Some(Failure::Unavailable {
                    error: failed("given up"),
                    link: Link::Lost,
                })
            },
            named("1"),
            nine(),
        )
        .await;
        let (calls, outcomes) = waiting.settle().await;
        assert_eq!(sizes(&calls), [1, 1], "once more, as the next host may answer");
        assert_eq!(outcomes.len(), 10);
        assert!(outcomes.iter().all(Result::is_err));
    }

    #[test]
    fn an_append_costs_what_it_asks_for_as_well() {
        let plain = named("1").cost();
        let asking = Write {
            condition: Some((
                0,
                vec![Criterion {
                    names: vec!["n".repeat(1_000)],
                    tags: vec![Tag {
                        key: vec![0; 1_000],
                        value: vec![0; 1_000],
                    }],
                }],
            )),
            ..named("1")
        };
        assert!(asking.cost() >= plain + 3_000, "{} and {plain}", asking.cost());
        let nothing = Write {
            events: Vec::new(),
            ..named("1")
        };
        assert!(nothing.cost() > 0, "many that hold nothing take memory too");
    }

    #[tokio::test]
    async fn only_the_append_at_fault_fails() {
        let waiting = Waiting::behind(
            |_, names| {
                names
                    .iter()
                    .any(|name| name == "5")
                    .then(|| Failure::BeforeCommit(failed("text the database does not take")))
            },
            named("1"),
            nine(),
        )
        .await;
        let (calls, outcomes) = waiting.settle().await;
        assert_eq!(sizes(&calls), [1, 9, 1, 1, 1, 1, 1, 1, 1, 1, 1]);
        let at_fault: Vec<usize> = (0..10).filter(|index| outcomes[*index].is_err()).collect();
        assert_eq!(at_fault, [4]);
    }

    #[tokio::test]
    async fn appends_are_not_tried_one_by_one_once_the_database_cannot_be_reached() {
        let waiting = Waiting::behind(
            |call, _| match call {
                1 | 3 => None,
                2 => Some(Failure::BeforeCommit(failed("text the database does not take"))),
                _ => Some(Failure::Unavailable {
                    error: failed("unreachable"),
                    link: Link::Down,
                }),
            },
            named("1"),
            nine(),
        )
        .await;
        let (calls, outcomes) = waiting.settle().await;
        assert_eq!(sizes(&calls), [1, 9, 1, 1]);
        assert_eq!(outcomes.iter().filter(|outcome| outcome.is_ok()).count(), 2);
    }

    #[tokio::test]
    async fn an_append_nobody_waits_for_any_more_is_not_written() {
        let mut waiting = Waiting::behind(|_, _| None, named("1"), nine()).await;
        let left = waiting.callers.remove(3);
        left.abort();
        assert!(left.await.unwrap_err().is_cancelled());
        let (calls, outcomes) = waiting.settle().await;
        let written: Vec<&str> = calls[1].iter().map(String::as_str).collect();
        assert_eq!(written, ["2", "3", "5", "6", "7", "8", "9", "10"]);
        assert!(outcomes.iter().all(Result::is_ok));
    }

    #[tokio::test]
    async fn a_transaction_takes_no_more_than_its_bytes() {
        let large = |name: &str| {
            let mut write = named(name);
            write.events[0].body = vec![0; 40 << 20];
            write
        };
        let others = vec![large("2"), large("3"), named("4"), large("5")];
        let waiting = Waiting::behind(|_, _| None, named("1"), others).await;
        let (calls, outcomes) = waiting.settle().await;
        assert_eq!(calls, [vec!["1"], vec!["2"], vec!["3", "4"], vec!["5"]]);
        assert!(outcomes.iter().all(Result::is_ok));
    }

    #[test]
    fn there_is_room_up_to_the_limit_and_for_one_append_of_any_size() {
        let room = Arc::new(Room::default());
        room.limit_to(100);
        let first = room.take(60).unwrap();
        let second = room.take(40).unwrap();
        assert!(room.take(1).is_none(), "the limit is reached");
        drop(first);
        assert!(room.take(61).is_none(), "one byte more than is free");
        let third = room.take(60).unwrap();
        drop((second, third));

        let large = room.take(1_000).unwrap();
        assert!(room.take(1).is_none());
        drop(large);
        assert!(room.take(100).is_some());
    }

    #[tokio::test]
    async fn an_append_there_is_no_room_for_is_refused_while_the_others_wait() {
        let mut waiting = Waiting::behind(|_, _| None, named("1"), vec![named("2")]).await;
        // Room for what waits, and no more.
        waiting.appends.room.limit_to(2 * named("1").cost());
        let refused = tokio::time::timeout(Duration::from_secs(5), waiting.appends.submit("other", named("3")))
            .await
            .expect("the append is refused at once");
        assert!(matches!(refused, Err(Error::TooManyAppends)), "{refused:?}");

        waiting.appends.batch.released.add_permits(1);
        for caller in waiting.callers.drain(..) {
            caller.await.unwrap().unwrap();
        }
        // Whoever was answered finds what its append took given back.
        waiting.appends.submit("c", named("4")).await.unwrap();
    }

    fn queued(queues: &QueueGuard) -> bool {
        queues.queues.lock().unwrap().contains_key("c")
    }

    #[test]
    fn a_task_that_emptied_its_queue_leaves_the_next_tasks_queue_alone() {
        let queues = Arc::default();
        let guard = |emptied| QueueGuard {
            queues: Arc::clone(&queues),
            context: "c".to_owned(),
            emptied,
        };

        // A newer task's queue appears between the old task emptying its own and ending.
        let finished = guard(true);
        queues.lock().unwrap().insert("c".to_owned(), Queue::default());
        drop(finished);
        assert!(queued(&guard(true)));

        // A task that dies with its queue in place takes the queue with it.
        drop(guard(false));
        assert!(!queued(&guard(true)));
    }
}

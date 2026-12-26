//! This node's part in the leadership of contexts.
//!
//! One node at a time leads a context: it is the node that appends to it, and the others
//! send it the appends they receive. Contexts are not led one by one but by the replication
//! group: the leader of a group leads every context in it, in one term. [`Leaders`] does
//! two things for a node. It stands for election to every group nobody leads, on a database
//! session of its own ([`Leaders::run`]). And it knows the leader of each context
//! ([`Leaders::locate`]), from a cache it keeps current through the announcements the
//! database relays, a periodic look at the registry, and a look whenever someone found the
//! cache wrong.
//!
//! What is known here may be out of date; that is harmless. An append carries the epoch of
//! the term this node believes it is in, and the database refuses it if that term has
//! ended.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use lamport_persistence::{ContextLeader, Error, LeaderSession, Result, Store};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{Instant, MissedTickBehavior};

use crate::{EventStore, Name};

/// Seconds without a refreshed registration after which a node no longer counts as serving.
/// A little more than two of the heartbeats that refresh it.
const NODE_LIVE_SECONDS: i64 = 5;

/// Election intervals a node lets pass between two groups it hands over to even out who
/// leads what, so that a cluster that is changing settles before more is moved.
const SHED_EVERY: u32 = 5;

/// How long a node that leads its share leaves a group that was given up to the others, if the
/// election interval is not shorter. One that leads less takes it some milliseconds after it
/// hears of it. Which node has room is a guess, as one that is gone is counted for a while, so
/// this is also how long the group waits when none has.
const COURTESY: Duration = Duration::from_millis(200);

/// How long the record of an append that was sent on between nodes is kept. Far longer than
/// an append can be on its way.
const RECEIPT_RETENTION: Duration = Duration::from_secs(600);

/// How often a node removes the records older than that.
const PRUNE_INTERVAL: Duration = Duration::from_secs(60);

/// How long a node that starts waits for its name beyond the time after which the database ends
/// the session of a node that is gone.
const NAME_GRACE: Duration = Duration::from_secs(1);

/// How long it waits between two looks whether it can have its name.
const NAME_RETRY: Duration = Duration::from_millis(250);

/// How often a node says at most that the database went back: each look may find it again while
/// the node reaches two databases, one of which is further than the other.
const WENT_BACK_EVERY: Duration = Duration::from_secs(60);

/// Requests the elector takes one at a time; a handful is all that can be outstanding.
const REQUEST_BUFFER: usize = 16;

/// How a node takes part in the leadership of contexts.
#[derive(Debug, Clone)]
pub struct LeaderSettings {
    /// How often the node looks at the registry and stands for the replication groups it
    /// does not lead. A leader that dies is replaced within this time; one that steps down,
    /// or a new group, sooner, because those are announced.
    pub election_interval: Duration,
    /// How long an append waits for its context to get a leader that accepts it before it
    /// is refused. Longer than it takes to replace a leader whose host vanished; see
    /// [`LeaderSettings::waits_for_successor`].
    pub leader_wait: Duration,
    /// How long the leader session may go unanswered, in either direction, before it is
    /// given up. A session that does not answer cannot be told from one that is gone: the
    /// node stops leading through it after this time, and the database releases the locks
    /// of a node that has not used its session for this time, because it vanished or its
    /// process stands still. The node uses it at least three times as often.
    pub session_timeout: Duration,
    /// Whether the node hands replication groups over to nodes that lead fewer, so that the
    /// leaders of the groups are spread over the nodes.
    pub balance: bool,
}

impl Default for LeaderSettings {
    fn default() -> Self {
        Self {
            election_interval: Duration::from_secs(1),
            leader_wait: Duration::from_secs(8),
            session_timeout: Duration::from_secs(5),
            balance: true,
        }
    }
}

impl LeaderSettings {
    /// Returns whether a write waits long enough for the successor of a leader whose host
    /// vanished. Otherwise such a write is refused, and its client has to send it again.
    ///
    /// The database gives the leader's session up once it was not used for the timeout, and
    /// the other nodes find the group free at their next election.
    #[must_use]
    pub fn waits_for_successor(&self) -> bool {
        self.leader_wait > self.session_timeout + self.election_interval
    }

    /// Returns the longest a node waits, between two uses of its leader session, for anything
    /// else: two such waits in a row still leave the session in use in time.
    fn patience(&self) -> Duration {
        self.session_timeout / 3
    }
}

/// Where the leader of a context is, as far as this node knows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Located {
    /// This node leads the context, in the term with this epoch.
    Here {
        /// Epoch of the term.
        epoch: i64,
    },
    /// Another node leads the context.
    There {
        /// Name of the leader.
        node: String,
        /// URL of the leader's gRPC services.
        endpoint: String,
        /// Epoch of the leader's term.
        epoch: i64,
    },
    /// The context has no leader at the moment.
    Vacant {
        /// Epoch of the term that ended, or that a new group has before its first leader.
        epoch: i64,
    },
    /// The context does not exist.
    Unknown,
}

impl Located {
    /// Returns the epoch of the term this was said about, or 0 if there is none.
    #[must_use]
    pub fn epoch(&self) -> i64 {
        match self {
            Self::Here { epoch } | Self::There { epoch, .. } | Self::Vacant { epoch } => *epoch,
            Self::Unknown => 0,
        }
    }
}

/// What the registry said about a replication group when this node last heard of it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Term {
    epoch: i64,
    node: Option<String>,
    endpoint: Option<String>,
    /// When this node first heard of the term.
    heard: Instant,
}

#[derive(Debug, Default)]
struct State {
    /// The replication group of each context.
    groups: HashMap<String, String>,
    /// The term of each group that has a context.
    known: HashMap<String, Term>,
    /// The groups this node leads, with the epoch of its term.
    held: HashMap<String, i64>,
    /// When this node last said that the database went back.
    went_back: Option<Instant>,
}

#[derive(Debug)]
enum Request {
    /// Give up the leadership of a group. Answered with whether this node did.
    StepDown(String, oneshot::Sender<bool>),
    /// Look at everything now: something was found to be out of date.
    Reconcile,
}

/// This node's view of, and part in, the leadership of contexts.
#[derive(Debug)]
pub struct Leaders {
    events: Arc<EventStore>,
    node: String,
    endpoint: String,
    settings: LeaderSettings,
    state: Mutex<State>,
    /// Counts the changes of `state`, for those waiting for a context to get a leader.
    changed: watch::Sender<u64>,
    requests: mpsc::Sender<Request>,
    /// The receiving end of `requests`, until [`Leaders::run`] takes it.
    inbox: Mutex<Option<mpsc::Receiver<Request>>>,
    elections: AtomicU64,
    losses: AtomicU64,
    handovers: AtomicU64,
}

impl Leaders {
    /// Creates the leadership of the node named `node`, whose gRPC services the other nodes
    /// reach at `endpoint`.
    ///
    /// The node leads nothing until [`Leaders::run`] is running.
    #[must_use]
    pub fn new(events: Arc<EventStore>, node: String, endpoint: String, settings: LeaderSettings) -> Self {
        if !settings.waits_for_successor() {
            tracing::warn!(
                name: "leaders.wait.short",
                node,
                leader_wait_ms = settings.leader_wait.as_millis(),
                "writes wait {{leader_wait_ms}} ms for a leader, less than it takes to replace one whose host vanished",
            );
        }
        let (requests, inbox) = mpsc::channel(REQUEST_BUFFER);
        Self {
            events,
            node,
            endpoint,
            settings,
            state: Mutex::new(State::default()),
            changed: watch::channel(0).0,
            requests,
            inbox: Mutex::new(Some(inbox)),
            elections: AtomicU64::new(0),
            losses: AtomicU64::new(0),
            handovers: AtomicU64::new(0),
        }
    }

    /// Returns whether this node holds a leader session that answered when it was last
    /// asked. Without one the node leads nothing, and stands for nothing.
    #[must_use]
    pub fn session_open(&self) -> bool {
        self.events.has_name()
    }

    /// Returns the name of this node.
    #[must_use]
    pub fn node(&self) -> &str {
        &self.node
    }

    /// Returns how this node takes part in the leadership of contexts.
    #[must_use]
    pub fn settings(&self) -> &LeaderSettings {
        &self.settings
    }

    /// Returns how many terms as leader this node has begun since it started.
    #[must_use]
    pub fn elections(&self) -> u64 {
        self.elections.load(Ordering::Relaxed)
    }

    /// Returns how many terms as leader this node lost, rather than gave up, since it started.
    #[must_use]
    pub fn losses(&self) -> u64 {
        self.losses.load(Ordering::Relaxed)
    }

    /// Returns how many replication groups this node handed over to nodes that led fewer
    /// since it started.
    #[must_use]
    pub fn handovers(&self) -> u64 {
        self.handovers.load(Ordering::Relaxed)
    }

    /// Returns the number of contexts this node leads.
    #[must_use]
    pub fn led(&self) -> usize {
        let state = self.state();
        state
            .groups
            .values()
            .filter(|group| state.held.contains_key(*group))
            .count()
    }

    /// Returns the number of replication groups this node leads.
    #[must_use]
    pub fn groups_led(&self) -> usize {
        self.state().held.len()
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn announce(&self) {
        self.changed.send_modify(|count| *count += 1);
    }

    /// Returns where the leader of `context` is as far as this node has heard, without asking
    /// the database; `None` if it has heard of no such context.
    #[must_use]
    pub fn cached(&self, context: &str) -> Option<Located> {
        let state = self.state();
        let group = state.groups.get(context)?;
        self.located(&state, group)
    }

    /// Returns where the leader of the replication group `group` is according to the cache,
    /// if it is in there.
    fn group(&self, group: &str) -> Option<Located> {
        self.located(&self.state(), group)
    }

    fn located(&self, state: &State, group: &str) -> Option<Located> {
        if let Some(epoch) = state.held.get(group) {
            return Some(Located::Here { epoch: *epoch });
        }
        let known = state.known.get(group)?;
        Some(match (&known.node, &known.endpoint) {
            // Registered under this node's name but not held: the term of an earlier run of
            // this node, or one this node has just lost. Nobody leads.
            (Some(node), Some(endpoint)) if *node != self.node => Located::There {
                node: node.clone(),
                endpoint: endpoint.clone(),
                epoch: known.epoch,
            },
            _ => Located::Vacant { epoch: known.epoch },
        })
    }

    /// Returns whether `context` exists, as far as this node has heard. It looks nothing up:
    /// a context created a moment ago on another node may not be known yet.
    #[must_use]
    pub fn knows(&self, context: &str) -> bool {
        self.state().groups.contains_key(context)
    }

    /// Returns where the leader of `context` is.
    ///
    /// The answer comes from the cache; the registry is read for a context that is not in
    /// it.
    ///
    /// # Errors
    ///
    /// Returns an error if the registry has to be read and the database fails.
    pub async fn locate(&self, context: &str) -> Result<Located> {
        match self.cached(context) {
            Some(located) => Ok(located),
            None => self.refresh(context).await,
        }
    }

    /// Reads the registry for `context` and returns where its leader is.
    ///
    /// This is what to do when the cache turned out wrong: the leader it named refused an
    /// append, or could not be reached.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn refresh(&self, context: &str) -> Result<Located> {
        // Before anything waits for a connection.
        let asked = Instant::now();
        match self.events.store().context_leader(context).await? {
            Some(registered) => self.learn(registered, asked),
            None => self.forget(context),
        }
        Ok(self.cached(context).unwrap_or(Located::Unknown))
    }

    /// Waits until the leadership of `context` is no longer what `seen` says, for at most
    /// `wait`.
    pub async fn changed_within(&self, context: &str, seen: &Located, wait: Duration) {
        let mut changed = self.changed.subscribe();
        let different = async {
            while self.cached(context).as_ref() == Some(seen) {
                if changed.changed().await.is_err() {
                    return;
                }
            }
        };
        let _timed_out = tokio::time::timeout(wait, different).await;
    }

    /// Waits until this node hears of a leadership of `context` other than what `seen` says,
    /// for at most `wait`, and returns it.
    ///
    /// Not until it hears of none: a context that was created a moment ago may not be known
    /// here, and that there is no such context only the registry says.
    pub async fn heard_within(&self, context: &str, seen: &Located, wait: Duration) -> Option<Located> {
        let mut changed = self.changed.subscribe();
        let other = async {
            loop {
                match self.cached(context) {
                    Some(heard) if heard != *seen => return Some(heard),
                    _ => changed.changed().await.ok()?,
                }
            }
        };
        tokio::time::timeout(wait, other).await.ok().flatten()
    }

    /// Waits until a node leads `context` in another term than `before`, or until there is no
    /// such context.
    ///
    /// Not for as long as nobody leads it: the node whose term ended may still be at work. The
    /// other term is a later one, also with a lower epoch, or with the same and another leader:
    /// the database went back then.
    pub async fn succeeded(&self, context: &str, before: &Located) {
        let mut changed = self.changed.subscribe();
        loop {
            match self.cached(context) {
                Some(other @ (Located::Here { .. } | Located::There { .. })) if other != *before => return,
                None | Some(Located::Unknown) => return,
                Some(_) => {}
            }
            if changed.changed().await.is_err() {
                return;
            }
        }
    }

    /// Takes in what the registry, asked at `asked`, says about a context, which is what it says
    /// about the context's replication group.
    ///
    /// Epochs grow, so an earlier one than the known is old news: the look began before the known
    /// term did, and ended after this node had heard of that. If it began later, it had to show
    /// the known term. That it does not means the database went back: it lost its last commits
    /// in a failover, or was restored. Then what it says now is what holds.
    fn learn(&self, registered: ContextLeader, asked: Instant) {
        let ContextLeader {
            context,
            group,
            epoch,
            node,
            endpoint,
        } = registered;
        let mut state = self.state();
        let known = state.known.get(&group).map(|known| (known.epoch, known.heard));
        let late = known.is_some_and(|(known, heard)| known > epoch && heard >= asked);
        // A term of this node ends with its lock, or when a write of it is refused.
        if late || state.held.get(&group).is_some_and(|held| *held > epoch) {
            if state.groups.get(&context) != Some(&group) {
                state.groups.insert(context, group);
                drop(state);
                self.announce();
            }
            return;
        }
        if state.held.get(&group).is_some_and(|held| *held != epoch) {
            state.held.remove(&group);
            // With a leader, another term began while this node believed it was leading: it lost
            // the lock without noticing, which only a lost session explains. Without one, the
            // group was deleted and made anew, and nobody took the lead from this node.
            if node.is_some() {
                self.losses.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    name: "leaders.superseded",
                    group,
                    node = self.node,
                    epoch,
                    "lost the leadership of {{group}}: its term with epoch {{epoch}} began elsewhere",
                );
            }
            let _full_means_one_is_coming = self.requests.try_send(Request::Reconcile);
        }
        let now = Instant::now();
        let went_back = known.map(|(known, _)| known).filter(|known| *known > epoch);
        if let Some(known) = went_back
            && state.went_back.is_none_or(|said| now - said >= WENT_BACK_EVERY)
        {
            state.went_back = Some(now);
            tracing::warn!(
                name: "leaders.went_back",
                group,
                node = self.node,
                known,
                epoch,
                "the database went back: {{group}} was in the term with epoch {{known}}, and is in that with {{epoch}}",
            );
        }
        let same = |known: &&Term| known.epoch == epoch && known.node == node;
        let heard = state.known.get(&group).filter(same).map_or(now, |known| known.heard);
        let term = Term {
            epoch,
            node,
            endpoint,
            heard,
        };
        state.known.insert(group.clone(), term);
        state.groups.insert(context, group);
        drop(state);
        self.announce();
    }

    /// Drops a context that no longer exists, and its replication group if that was the
    /// group's last context.
    fn forget(&self, context: &str) {
        let mut state = self.state();
        let Some(group) = state.groups.remove(context) else {
            return;
        };
        if !state.groups.values().any(|other| *other == group) {
            state.known.remove(&group);
            state.held.remove(&group);
        }
        drop(state);
        self.announce();
    }

    /// Records that this node's term with `epoch` as leader of `context` has ended, as the
    /// database said when it refused an append of that term. The term was that of the
    /// context's replication group, so it has ended for every context of the group.
    pub fn renounce(&self, context: &str, epoch: i64) {
        let mut state = self.state();
        let Some(group) = state.groups.get(context).cloned() else {
            return;
        };
        if state.held.get(&group) != Some(&epoch) {
            return;
        }
        state.held.remove(&group);
        drop(state);
        self.losses.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            name: "leaders.fenced",
            context,
            group,
            node = self.node,
            epoch,
            "lost the leadership of {{group}}: a write to {{context}} of the term with epoch {{epoch}} was refused",
        );
        self.announce();
        let _full_means_one_is_coming = self.requests.try_send(Request::Reconcile);
    }

    /// Gives up the leadership of the replication group `group`, and with it that of every
    /// context in it, so that another node takes it, and returns whether it did: not if this
    /// node did not lead the group, or if a write in flight to one of its contexts took too
    /// long to wait for.
    ///
    /// This node does not stand for the group again for two election intervals. If no
    /// other node takes it by then, this node does.
    pub async fn step_down(&self, group: &str) -> bool {
        let (answer, answered) = oneshot::channel();
        if self
            .requests
            .send(Request::StepDown(group.to_owned(), answer))
            .await
            .is_err()
        {
            return false;
        }
        // Unanswered if the elector is not running, in which case this node leads nothing.
        answered.await.unwrap_or(false)
    }

    /// Stands for election until `shutdown` completes, then gives up what this node leads, and
    /// its name once `cleaned` completes.
    ///
    /// Begins on `session`, which [`claim_name`] opened. `cleaned` is to complete when all that
    /// the database keeps under the name of this node is removed: once the name is free, another
    /// node may write there. Runs once per [`Leaders`]; a second call returns at once.
    ///
    /// # Errors
    ///
    /// Returns [`Error::NameTaken`] once another node has the name of this one, which it can get
    /// while this one has no session. There is no place for this node then.
    pub async fn run(
        &self,
        session: LeaderSession,
        shutdown: impl Future<Output = ()>,
        cleaned: impl Future<Output = ()>,
    ) -> Result<()> {
        let Some(mut inbox) = self.inbox.lock().unwrap_or_else(PoisonError::into_inner).take() else {
            return Ok(());
        };
        let mut elector = Elector {
            leaders: self,
            session: Some(session),
            replaced: None,
            paused: HashMap::new(),
            vacant: HashMap::new(),
            again_at: None,
            serving: Vec::new(),
            shed_at: None,
            pruned_at: Instant::now(),
        };
        elector.check().await;
        let mut announcements = self.events.context_changes();
        let mut tick = tokio::time::interval(self.settings.election_interval);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // The database ends a session that is not used, so it is used whatever the elections
        // do. `interval` takes no period of zero.
        let mut using = tokio::time::interval(self.settings.patience().max(Duration::from_millis(1)));
        using.set_missed_tick_behavior(MissedTickBehavior::Delay);
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                biased;
                () = &mut shutdown => break,
                Some(request) = inbox.recv() => match request {
                    Request::StepDown(group, answer) => {
                        // Nobody waiting for the answer is not a failure.
                        let _ignored = answer.send(elector.step_down(&group).await);
                    }
                    Request::Reconcile => elector.reconcile().await,
                },
                // Before the announcements, of which there may be no end.
                _ = using.tick() => elector.use_session().await,
                _ = tick.tick() => elector.reconcile().await,
                () = until(elector.again_at) => elector.stand_after_all().await,
                announced = announcements.recv() => match announced {
                    Ok(name) if !name.is_empty() => elector.observe(&name).await,
                    Ok(_) | Err(RecvError::Lagged(_)) => elector.reconcile().await,
                    Err(RecvError::Closed) => break,
                },
            }
            if let Some(taken) = elector.replaced.take() {
                return Err(taken);
            }
        }
        // Whoever cleans up waits to hear that the name was this node's when it was asked to stop.
        self.events.stopped_at();
        elector.check().await;
        elector.resign_all().await;
        tokio::pin!(cleaned);
        // The session is used as before, or the database would end it, and the name be free.
        loop {
            tokio::select! {
                biased;
                () = &mut cleaned => break,
                _ = using.tick() => elector.check().await,
            }
        }
        elector.close().await;
        Ok(())
    }
}

/// Waits until `instant`, or for ever if there is none.
async fn until(instant: Option<Instant>) {
    match instant {
        Some(instant) => tokio::time::sleep_until(instant).await,
        None => std::future::pending().await,
    }
}

/// Takes the name `node` for a node that starts, on the leader session it is to run with.
///
/// Tries for as long as the database may keep the session of a node that had the name and is
/// gone.
///
/// # Errors
///
/// Returns why the name was not to be had at last: [`Error::NameTaken`] if another node has it.
/// Without the name a node must not run, whatever the reason: it would write over what the one
/// that has it keeps under it.
pub async fn claim_name(
    store: &Store,
    node: &str,
    settings: &LeaderSettings,
) -> std::result::Result<LeaderSession, SessionFailure> {
    let limit = settings.session_timeout;
    let until = Instant::now() + limit + NAME_GRACE;
    let mut waits = false;
    loop {
        let failure = match bounded(limit, store.leader_session(node, limit)).await {
            Ok(session) => return Ok(session),
            Err(failure) => failure,
        };
        if Instant::now() >= until {
            return Err(failure);
        }
        if !matches!(failure, SessionFailure::Storage(Error::NameTaken(_))) {
            unavailable(node, &failure);
        } else if !waits {
            waits = true;
            tracing::info!(
                name: "leaders.name.taken",
                node,
                "another node of this database has the name {{node}}; waiting for it to be gone",
            );
        }
        tokio::time::sleep(NAME_RETRY).await;
    }
}

/// Logs that `node` could not open its leader session.
fn unavailable(node: &str, error: &SessionFailure) {
    tracing::warn!(
        name: "leaders.session.unavailable",
        node,
        error = %error,
        "cannot open the leader session",
    );
}

/// The task that owns the leader session. Its end, however it comes about, ends every term
/// of this node: nothing would notice the session going away any more.
struct Elector<'a> {
    leaders: &'a Leaders,
    session: Option<LeaderSession>,
    /// Why this node has to end: another has its name.
    replaced: Option<Error>,
    /// Groups this node stepped down from, and until when it does not stand for them.
    paused: HashMap<String, Instant>,
    /// Groups seen without a leader, and since when.
    vacant: HashMap<String, Instant>,
    /// When to stand again for the groups nobody leads: this node left one to the others, or
    /// came too early for its lock.
    again_at: Option<Instant>,
    /// Names of the nodes that were serving and could lead at the last look, this one
    /// included.
    serving: Vec<String>,
    /// When this node last handed a group over to even out who leads what.
    shed_at: Option<Instant>,
    /// When this node last removed old records of appends sent on between nodes.
    pruned_at: Instant,
}

impl Drop for Elector<'_> {
    fn drop(&mut self) {
        self.leaders.state().held.clear();
        self.leaders.announce();
        self.leaders.events.name.send_if_modified(|name| {
            let had = matches!(name, Name::Held(_));
            if had {
                *name = Name::Unsure;
            }
            had
        });
    }
}

/// Why an operation on the leader session, or beside it, came to nothing.
#[derive(Debug, thiserror::Error)]
pub enum SessionFailure {
    /// There was no answer in time.
    #[error("the database did not answer in time")]
    Unanswered,
    /// The database failed the operation.
    #[error(transparent)]
    Storage(#[from] lamport_persistence::Error),
}

/// Bounds an operation on the database by `limit`.
async fn bounded<T>(
    limit: Duration,
    operation: impl Future<Output = Result<T>>,
) -> std::result::Result<T, SessionFailure> {
    match tokio::time::timeout(limit, operation).await {
        Ok(outcome) => Ok(outcome?),
        Err(_) => Err(SessionFailure::Unanswered),
    }
}

impl Elector<'_> {
    /// How long one operation on the leader session may take.
    fn limit(&self) -> Duration {
        self.leaders.settings.session_timeout
    }

    /// Uses the session, if there is one, so that the database does not take the node for
    /// gone. If it turns out to have ended, the node looks at everything at once.
    async fn use_session(&mut self) {
        if self.session.is_some() {
            self.check().await;
            if self.session.is_none() {
                self.reconcile().await;
            }
        }
    }

    /// Has the session, if there is one, answer that it is there, or gives it up.
    async fn check(&mut self) {
        let limit = self.limit();
        let Some(session) = self.session.as_mut() else { return };
        let asked = Instant::now();
        match bounded(limit, session.check()).await {
            Ok(()) => {
                self.leaders.events.name.send_replace(Name::Held(asked));
            }
            Err(error) => self.lost(&error),
        }
    }

    /// Does something that is not on the session, for no longer than the session may go
    /// unused meanwhile.
    async fn beside<T>(&self, operation: impl Future<Output = Result<T>>) -> std::result::Result<T, SessionFailure> {
        bounded(self.leaders.settings.patience(), operation).await
    }

    /// Reads the registry: what it says of the context or group `name`, or of every context.
    ///
    /// On the session, if there is one. The connections that clients read through may all be
    /// taken, and a node that waited for one of those would stand for nothing meanwhile.
    async fn registry(&mut self, name: Option<&str>) -> std::result::Result<Vec<ContextLeader>, SessionFailure> {
        let limit = self.limit();
        if let Some(session) = self.session.as_mut() {
            let registry = async {
                match name {
                    Some(name) => session.leaders_named(name).await,
                    None => session.context_leaders().await,
                }
            };
            match bounded(limit, registry).await {
                Ok(registry) => return Ok(registry),
                Err(error) => self.lost(&error),
            }
        }
        let store = self.leaders.events.store();
        self.beside(async {
            match name {
                Some(name) => store.leaders_named(name).await,
                None => store.context_leaders().await,
            }
        })
        .await
    }

    /// Gives up the session after a failure, and with it every term of this node.
    fn lost(&mut self, error: &SessionFailure) {
        self.session = None;
        self.leaders.events.name.send_replace(Name::Unsure);
        let ended = {
            let mut state = self.leaders.state();
            let ended = state.held.len();
            state.held.clear();
            ended
        };
        self.leaders
            .losses
            .fetch_add(u64::try_from(ended).unwrap_or(u64::MAX), Ordering::Relaxed);
        self.leaders.announce();
        tracing::warn!(
            name: "leaders.session.lost",
            node = self.leaders.node,
            groups = ended,
            error = %error,
            "lost the leader session, and with it the leadership of {{groups}} replication groups",
        );
    }

    /// Makes sure there is a session, and that it answers. Returns whether there is one.
    async fn connected(&mut self) -> bool {
        self.check().await;
        if self.session.is_none() {
            let (leaders, limit) = (self.leaders, self.limit());
            let asked = Instant::now();
            let opened = bounded(limit, leaders.events.store().leader_session(&leaders.node, limit)).await;
            match opened {
                Ok(session) => {
                    self.session = Some(session);
                    leaders.events.name.send_replace(Name::Held(asked));
                }
                Err(SessionFailure::Storage(taken @ Error::NameTaken(_))) => {
                    leaders.events.name.send_replace(Name::Taken);
                    self.replaced = Some(taken);
                }
                Err(error) => unavailable(&leaders.node, &error),
            }
        }
        self.session.is_some()
    }

    /// Returns how many groups a node leads when the groups are spread evenly over the
    /// nodes that serve and can lead, or no bound if this node does not even them out.
    fn share(&self) -> usize {
        if !self.leaders.settings.balance {
            return usize::MAX;
        }
        let groups = self.leaders.state().known.len();
        groups.div_ceil(self.serving.len().max(1))
    }

    /// Tries to become the leader of `group`.
    async fn stand(&mut self, group: &str) {
        let now = Instant::now();
        if self.paused.get(group).is_some_and(|until| *until > now) {
            return;
        }
        self.paused.remove(group);
        let leaders = self.leaders;
        let mut until = now;
        if matches!(leaders.group(group), Some(Located::Vacant { .. })) {
            // A node that leads its share already leaves a group that was given up to the
            // nodes that lead fewer, and takes it only if none of them did.
            let since = *self.vacant.entry(group.to_owned()).or_insert(now);
            let full = leaders.groups_led() >= self.share();
            until = since + COURTESY.min(leaders.settings.election_interval);
            if full && now < until {
                self.stand_again(until);
                return;
            }
        }
        let limit = self.limit();
        let Some(session) = self.session.as_mut() else { return };
        match bounded(limit, session.try_lead(group, &leaders.endpoint)).await {
            Ok(Some(epoch)) => {
                let term = Term {
                    epoch,
                    node: Some(leaders.node.clone()),
                    endpoint: Some(leaders.endpoint.clone()),
                    heard: Instant::now(),
                };
                let mut state = leaders.state();
                state.held.insert(group.to_owned(), epoch);
                state.known.insert(group.to_owned(), term);
                drop(state);
                self.vacant.remove(group);
                leaders.elections.fetch_add(1, Ordering::Relaxed);
                leaders.announce();
                tracing::info!(
                    name: "leaders.elected",
                    group,
                    node = leaders.node,
                    epoch,
                    "leading {{group}} in the term with epoch {{epoch}}",
                );
            }
            // The node that gave the group up lets go of the lock a moment after it announced
            // that, and nothing announces the lock.
            Ok(None) if now < until => self.stand_again(Instant::now() + COURTESY / 4),
            Ok(None) => {}
            Err(error) => self.lost(&error),
        }
    }

    /// Has this node stand at `at` for the groups nobody leads, if not before.
    fn stand_again(&mut self, at: Instant) {
        self.again_at = Some(self.again_at.map_or(at, |first| first.min(at)));
    }

    /// Stands for the groups that nobody took since this node last did.
    async fn stand_after_all(&mut self) {
        // Set again by those whose time is not up yet.
        self.again_at = None;
        let left: Vec<String> = self.vacant.keys().cloned().collect();
        for group in left {
            if matches!(self.leaders.group(&group), Some(Located::Vacant { .. })) {
                self.stand(&group).await;
            }
        }
    }

    /// Releases the locks of the groups this node no longer leads according to `state`.
    async fn release_ended(&mut self) {
        let limit = self.limit();
        for group in self.ended() {
            let Some(session) = self.session.as_mut() else { return };
            if let Err(error) = bounded(limit, session.release(&group)).await {
                self.lost(&error);
            }
        }
    }

    /// Returns the groups whose lock the session holds although this node no longer leads
    /// them: groups that are gone, or that another node leads, which also means the session
    /// is not what it was.
    fn ended(&self) -> Vec<String> {
        let Some(session) = self.session.as_ref() else {
            return Vec::new();
        };
        let state = self.leaders.state();
        session
            .led()
            .filter(|group| !state.held.contains_key(*group))
            .map(str::to_owned)
            .collect()
    }

    /// Looks at what an announcement named: a context that was created or deleted, or a
    /// replication group whose leader changed.
    async fn observe(&mut self, name: &str) {
        let leaders = self.leaders;
        let connected = self.session.is_some();
        let asked = Instant::now();
        let registry = self.registry(Some(name)).await;
        if connected && self.session.is_none() {
            // The terms of this node ended with its session, whatever was announced.
            self.reconcile().await;
            return;
        }
        let registry = match registry {
            Ok(registry) => registry,
            Err(error) => {
                tracing::warn!(name: "leaders.registry.unreadable", name, error = %error, "cannot read the leader registry");
                return;
            }
        };
        if !registry.iter().any(|registered| registered.context == name) {
            leaders.forget(name);
        }
        let groups: BTreeSet<String> = registry.iter().map(|registered| registered.group.clone()).collect();
        for registered in registry {
            leaders.learn(registered, asked);
        }
        let (vacant, led): (Vec<String>, Vec<String>) = groups
            .into_iter()
            .partition(|group| matches!(leaders.group(group), Some(Located::Vacant { .. })));
        for group in led {
            self.vacant.remove(&group);
        }
        if (vacant.is_empty() && self.ended().is_empty()) || !self.connected().await {
            return;
        }
        self.release_ended().await;
        for group in vacant {
            self.stand(&group).await;
        }
    }

    /// Looks at everything: brings the cache in line with the registry and stands for every
    /// group nobody leads.
    async fn reconcile(&mut self) {
        let connected = self.connected().await;
        let leaders = self.leaders;
        // A context this node hears of from now on may be missing from what it reads.
        let before: Vec<String> = leaders.state().groups.keys().cloned().collect();
        let asked = Instant::now();
        let registry = match self.registry(None).await {
            Ok(registry) => registry,
            Err(error) => {
                tracing::warn!(name: "leaders.registry.unreadable", error = %error, "cannot read the leader registry");
                return;
            }
        };
        let there: HashSet<&str> = registry.iter().map(|registered| registered.context.as_str()).collect();
        for context in before.iter().filter(|known| !there.contains(known.as_str())) {
            leaders.forget(context);
        }
        // The node each group is registered to: one entry per group, however many contexts.
        let mut registered: HashMap<String, Option<String>> = HashMap::new();
        for context in registry {
            registered.insert(context.group.clone(), context.node.clone());
            leaders.learn(context, asked);
        }
        self.vacant
            .retain(|group, _| matches!(leaders.group(group), Some(Located::Vacant { .. })));
        self.prune().await;
        if !connected {
            return;
        }
        self.release_ended().await;

        // Only the groups whose lock is free are worth standing for, and one look at the
        // locks tells which those are, however many groups there are.
        let limit = self.limit();
        let unled: Vec<String> = {
            let state = leaders.state();
            let mut unled: Vec<String> = registered
                .keys()
                .filter(|group| !state.held.contains_key(*group))
                .cloned()
                .collect();
            unled.sort_unstable();
            unled
        };
        let Some(session) = self.session.as_mut() else { return };
        let free: Vec<String> = match bounded(limit, session.free(&unled)).await {
            Ok(free) => free.into_iter().map(str::to_owned).collect(),
            Err(error) => {
                self.lost(&error);
                return;
            }
        };
        for group in free {
            self.stand(&group).await;
        }
        if leaders.settings.balance {
            self.even_out(&registered).await;
        }
    }

    /// Hands one group over if this node leads more than its share and a node that serves
    /// and can lead has so few that it is better off there.
    ///
    /// A registration says that a node serves, and its leader session that it can lead. A
    /// node without a session would not take what it is left, and a node that died or was
    /// cut off has none from the moment its groups are free.
    ///
    /// Nobody decides for the cluster who leads what. Each node gives up what it has too
    /// much of, the nodes that lead less than their share take what was given up at once,
    /// and the others leave it to them for a moment ([`COURTESY`]). `registered` is the node
    /// each group is registered to.
    async fn even_out(&mut self, registered: &HashMap<String, Option<String>>) {
        let leaders = self.leaders;
        let limit = self.limit();
        let Some(session) = self.session.as_mut() else { return };
        let others: Vec<String> = match bounded(limit, session.nodes()).await {
            Ok(nodes) => nodes
                .into_iter()
                .filter(|node| node.name != leaders.node && node.seconds_since_seen < NODE_LIVE_SECONDS)
                .map(|node| node.name)
                .collect(),
            Err(error) => {
                self.lost(&error);
                return;
            }
        };
        self.serving = match bounded(limit, session.present(&others)).await {
            Ok(present) => present.into_iter().map(str::to_owned).collect(),
            Err(error) => {
                self.lost(&error);
                return;
            }
        };
        self.serving.push(leaders.node.clone());
        let pause = leaders.settings.election_interval * SHED_EVERY;
        if self.shed_at.is_some_and(|at| at.elapsed() < pause) {
            return;
        }
        let led_by = |node: &str| {
            registered
                .values()
                .filter(|leader| leader.as_deref() == Some(node))
                .count()
        };
        let mine = leaders.groups_led();
        // Moving one group helps only if it leaves the other node with fewer than this one.
        let better_off = self
            .serving
            .iter()
            .any(|node| *node != leaders.node && led_by(node) + 1 < mine);
        if mine <= self.share() || !better_off {
            return;
        }
        let Some(group) = leaders.state().held.keys().max().cloned() else {
            return;
        };
        self.shed_at = Some(Instant::now());
        if self.step_down(&group).await {
            leaders.handovers.fetch_add(1, Ordering::Relaxed);
            tracing::info!(
                name: "leaders.handed_over",
                group,
                node = leaders.node,
                led = mine,
                "leading {{led}} replication groups, more than this node's share; gave up {{group}}",
            );
        }
    }

    /// Removes the old records of appends sent on between nodes, once in a while.
    async fn prune(&mut self) {
        if self.pruned_at.elapsed() < PRUNE_INTERVAL {
            return;
        }
        self.pruned_at = Instant::now();
        let store = self.leaders.events.store();
        if let Err(error) = self.beside(store.prune_append_receipts(RECEIPT_RETENTION)).await {
            tracing::warn!(name: "leaders.receipts.unpruned", error = %error, "cannot remove old append receipts");
        }
    }

    /// Gives up the leadership of `group` and stays out of its next election. Returns
    /// whether it did: a write in flight can keep it from that, and then it leads on.
    async fn step_down(&mut self, group: &str) -> bool {
        let leaders = self.leaders;
        let Some(epoch) = leaders.state().held.remove(group) else {
            return false;
        };
        leaders.announce();
        let limit = self.limit();
        if let Some(session) = self.session.as_mut() {
            match bounded(limit, session.resign(group)).await {
                Ok(true) => {}
                Ok(false) => {
                    let mut state = leaders.state();
                    // Unless the group was deleted meanwhile, or another term is known to have
                    // begun: then the next look releases the lock.
                    if state.known.get(group).is_some_and(|known| known.epoch == epoch) {
                        state.held.insert(group.to_owned(), epoch);
                    }
                    drop(state);
                    leaders.announce();
                    return false;
                }
                Err(error) => self.lost(&error),
            }
        }
        self.paused.insert(
            group.to_owned(),
            Instant::now() + leaders.settings.election_interval * 2,
        );
        tracing::info!(name: "leaders.stepped_down", group, node = leaders.node, "stepped down as leader of {{group}}");
        true
    }

    /// Gives up everything this node leads, so that other nodes take it, and keeps the session.
    async fn resign_all(&mut self) {
        self.leaders.state().held.clear();
        self.leaders.announce();
        let limit = self.limit();
        if let Some(session) = self.session.as_mut()
            && let Err(error) = bounded(limit, session.resign_all()).await
        {
            self.lost(&error);
        }
    }

    /// Closes the session, and gives up the name of this node with it.
    async fn close(mut self) {
        let limit = self.limit();
        if let Some(session) = self.session.take()
            && let Err(error) = bounded(limit, session.close()).await
        {
            tracing::warn!(
                name: "leaders.session.close_failed",
                node = self.leaders.node,
                error = %error,
                "cannot give up the leader session cleanly; its locks end with its connection",
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lamport_persistence::Database;

    /// Returns the part of a node named `node` that has heard of nothing yet.
    async fn part() -> Leaders {
        let store = Store::open(&Database::Embedded { path: None }).await.unwrap();
        let events = Arc::new(EventStore::new(store));
        Leaders::new(events, "node".to_owned(), String::new(), LeaderSettings::default())
    }

    /// What the registry says while `node` leads the context `orders` in the term with `epoch`.
    fn led_by(node: &str, epoch: i64) -> ContextLeader {
        ContextLeader {
            context: "orders".to_owned(),
            group: "orders".to_owned(),
            epoch,
            node: Some(node.to_owned()),
            endpoint: Some(format!("http://{node}")),
        }
    }

    /// Returns a moment later than everything heard so far.
    async fn later() -> Instant {
        tokio::time::sleep(Duration::from_millis(1)).await;
        Instant::now()
    }

    /// A database that failed may come back without its last changes of leader, and give the
    /// terms that begin then lower numbers than this node remembers.
    #[tokio::test]
    async fn an_earlier_term_is_late_news_unless_the_database_went_back() {
        let leaders = part().await;
        let before = later().await;
        leaders.learn(led_by("first", 50), before);
        let known = leaders.cached("orders").unwrap();
        leaders.learn(led_by("second", 37), before);
        assert_eq!(
            leaders.cached("orders").unwrap(),
            known,
            "that look began before the known term was heard of"
        );

        let after = later().await;
        leaders.learn(led_by("second", 37), after);
        let next = leaders.cached("orders").unwrap();
        assert_eq!(
            next.epoch(),
            37,
            "a later look has to show the known term, if there still is one"
        );
        let moment = Duration::from_millis(50);
        tokio::time::timeout(moment, leaders.succeeded("orders", &known))
            .await
            .expect("a write that waits for the leader before is given up");

        // The numbers go back with the database, so one may come again, with another leader.
        let sent_to = leaders.cached("orders").unwrap();
        let before = later().await;
        leaders.learn(led_by("third", 37), before);
        tokio::time::timeout(moment, leaders.succeeded("orders", &sent_to))
            .await
            .expect("a write that waits for the leader before is given up");
        let known = leaders.cached("orders").unwrap();
        leaders.learn(led_by("fourth", 36), before);
        assert_eq!(
            leaders.cached("orders").unwrap(),
            known,
            "that look is older than the term"
        );

        // What the node leads, it leads until it loses its lock or a write is refused.
        leaders.state().held.insert("orders".to_owned(), 60);
        leaders.learn(led_by("second", 37), later().await);
        assert_eq!(leaders.cached("orders"), Some(Located::Here { epoch: 60 }));
        // A group that is made anew is in a later term from the start.
        let mut anew = led_by("", 61);
        (anew.node, anew.endpoint) = (None, None);
        leaders.learn(anew, later().await);
        assert_eq!(leaders.cached("orders"), Some(Located::Vacant { epoch: 61 }));
        assert_eq!(leaders.losses(), 0, "nobody took the lead from this node");
    }

    /// A context may be created, and its first append be on its way, while this node reads a
    /// registry that does not have it yet.
    #[tokio::test]
    async fn a_context_that_is_not_known_here_is_not_heard_to_be_gone() {
        let leaders = part().await;
        leaders.learn(led_by("other", 1), Instant::now());
        let seen = leaders.cached("orders").unwrap();

        leaders.forget("orders");
        let moment = Duration::from_millis(50);
        assert_eq!(leaders.heard_within("orders", &seen, moment).await, None);
        let (heard, ()) = tokio::join!(leaders.heard_within("orders", &seen, Duration::from_secs(5)), async {
            tokio::time::sleep(moment).await;
            leaders.learn(led_by("other", 2), Instant::now());
        });
        assert_eq!(heard.map(|heard| heard.epoch()), Some(2));
    }

    #[test]
    fn writes_wait_for_a_successor_unless_the_settings_say_otherwise() {
        let waits = |leader_wait, session_timeout, election_interval| {
            LeaderSettings {
                leader_wait: Duration::from_millis(leader_wait),
                session_timeout: Duration::from_millis(session_timeout),
                election_interval: Duration::from_millis(election_interval),
                balance: true,
            }
            .waits_for_successor()
        };
        assert!(LeaderSettings::default().waits_for_successor());

        // The session is given up after its timeout, and the next election comes after that.
        assert!(waits(6001, 5000, 1000));
        assert!(!waits(6000, 5000, 1000));
        assert!(waits(7001, 5000, 2000));
        assert!(!waits(7000, 5000, 2000));
    }
}

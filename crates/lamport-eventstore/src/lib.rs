//! The Lamport event store.
//!
//! [`EventStore`] wraps the storage layer so that every write wakes the streams that are
//! tailing the written context. Reads go straight to [`EventStore::store`].
//!
//! The database may have a replica that streams of events read from, so that they do not
//! load the database that takes the writes ([`EventStore::reads`]). A replica shows an
//! append a moment after the database does, so a stream that reads from it is woken only
//! once the replica shows the append ([`EventStore::watch_reads`]).
//!
//! Several nodes can serve one database. [`EventStore::run`] is the background work that
//! makes that hold together: it relays the changes other nodes make to this node's streams,
//! and keeps this node registered.
//!
//! One node at a time leads a context and appends to it. [`Leaders`] is this node's part in
//! that: it stands for election, and knows where the leader of each context is.
//!
//! Whether the node can serve, and which checks decide it, is [`health`].
//!
//! What the body of a stored event or snapshot holds is [`record`]: every frontend writes
//! and reads bodies in that form.

pub mod health;
mod leaders;
mod reclaim;
pub mod record;

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use lamport_persistence::{Change, Criterion, DcbAppend, NewDcbEvent, Result, Store};
use tokio::sync::{Notify, broadcast, watch};

pub use crate::leaders::{LeaderSettings, Leaders, Located};
pub use crate::reclaim::ReclaimSettings;

/// How often a node refreshes its registration.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);

/// How long to wait before retrying after the change subscription could not be set up.
const RESUBSCRIBE_DELAY: Duration = Duration::from_secs(1);

/// How often a node looks whether the replica shows the appends it has heard of, while it
/// does not.
const REPLICA_POLL: Duration = Duration::from_millis(10);

/// Number of announcements about instructions a slow listener may fall behind by before it
/// is told that it missed some.
const ANNOUNCEMENT_BUFFER: usize = 256;

/// How a node describes itself to clients and to the other nodes.
#[derive(Debug, Clone)]
pub struct Node {
    /// Name of the node, unique among the nodes serving one database.
    pub name: String,
    /// Host name clients are told to connect to.
    pub host_name: String,
    /// Port the gRPC services listen on.
    pub grpc_port: i32,
    /// Port the HTTP endpoints listen on.
    pub http_port: i32,
}

/// Storage plus change notification for open streams.
#[derive(Debug)]
pub struct EventStore {
    store: Store,
    /// The store as streams of events read it: from the replica, if there is one.
    reader: Store,
    /// One change counter per context that has, or had, a stream watching it.
    changes: Mutex<HashMap<String, watch::Sender<u64>>>,
    /// The same for the streams that read from the replica: counted once the replica shows
    /// the change. Unused without a replica.
    read_changes: Mutex<HashMap<String, watch::Sender<u64>>>,
    /// The contexts appended to since the replica was last seen to show all of them.
    behind: Mutex<HashSet<String>>,
    /// Told when `behind` gains a context.
    lagging: Notify,
    /// One change counter per persistent stream, keyed by `context/stream`.
    stream_changes: Mutex<HashMap<String, watch::Sender<u64>>>,
    /// Identifiers of the platform connections an instruction waits for, as they are announced.
    instructions: broadcast::Sender<Arc<str>>,
    /// Identifiers of the instructions a client answered, as they are announced.
    instruction_results: broadcast::Sender<Arc<str>>,
    /// Names of the contexts that were created or deleted, or whose leader changed, as they
    /// are announced.
    context_changes: broadcast::Sender<Arc<str>>,
    /// Changes when the handlers connected to a node may have.
    handler_changes: watch::Sender<()>,
    /// Times the subscription to other nodes' changes was lost since this node started.
    interruptions: AtomicU64,
    /// How the subscription to other nodes' changes stands.
    subscription: Mutex<SubscriptionState>,
    /// When this node last refreshed its registration.
    registered_at: Mutex<Option<Instant>>,
    /// Told when a context is deleted, here or on another node, for the reclaimer.
    deletions: Notify,
}

/// What this node knows of its subscription to the changes made on other nodes.
#[derive(Debug, Default)]
struct SubscriptionState {
    /// Whether there is a subscription.
    listening: bool,
    /// When it was last interrupted, unless a change has been heard since.
    interrupted_at: Option<Instant>,
}

/// How this node's subscription to the changes made on other nodes stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Subscription {
    /// There is none: it could not be set up, or [`EventStore::run`] is not running.
    Absent,
    /// It was interrupted this long ago, and no change has been heard since. It reconnects on
    /// its own; while the database cannot be reached it is interrupted again and again.
    Interrupted(Duration),
    /// It hears the changes.
    Listening,
}

impl EventStore {
    /// Creates an event store on top of `store`.
    #[must_use]
    pub fn new(store: Store) -> Self {
        Self {
            reader: store.reader(),
            store,
            changes: Mutex::new(HashMap::new()),
            read_changes: Mutex::new(HashMap::new()),
            behind: Mutex::new(HashSet::new()),
            lagging: Notify::new(),
            stream_changes: Mutex::new(HashMap::new()),
            instructions: broadcast::channel(ANNOUNCEMENT_BUFFER).0,
            instruction_results: broadcast::channel(ANNOUNCEMENT_BUFFER).0,
            context_changes: broadcast::channel(ANNOUNCEMENT_BUFFER).0,
            handler_changes: watch::Sender::new(()),
            interruptions: AtomicU64::new(0),
            subscription: Mutex::new(SubscriptionState::default()),
            registered_at: Mutex::new(None),
            deletions: Notify::new(),
        }
    }

    /// Returns the storage layer, for reads and for writes no stream needs to hear about.
    #[must_use]
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Returns the storage layer to read stored events from: the database itself if the
    /// reader must see everything written so far, as `from_leader` says, and else the
    /// replica, if there is one.
    ///
    /// A stream that tails what it reads here watches the context with
    /// [`EventStore::watch_reads`].
    #[must_use]
    pub fn reads(&self, from_leader: bool) -> &Store {
        if from_leader { &self.store } else { &self.reader }
    }

    /// Returns how often this node lost its subscription to other nodes' changes.
    ///
    /// Each loss is recovered from by waking every stream, so a rising count means streams
    /// on this node may briefly lag behind writes made on other nodes.
    #[must_use]
    pub fn subscription_interruptions(&self) -> u64 {
        self.interruptions.load(Ordering::Relaxed)
    }

    /// Returns how this node's subscription to the changes made on other nodes stands.
    #[must_use]
    pub fn subscription(&self) -> Subscription {
        let state = self.subscription.lock().unwrap_or_else(PoisonError::into_inner);
        match (state.listening, state.interrupted_at) {
            (false, _) => Subscription::Absent,
            (true, Some(at)) => Subscription::Interrupted(at.elapsed()),
            (true, None) => Subscription::Listening,
        }
    }

    /// Returns how long ago this node last refreshed its registration, or `None` if it has
    /// not yet.
    #[must_use]
    pub fn since_registered(&self) -> Option<Duration> {
        self.registered_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .map(|at| at.elapsed())
    }

    /// Records how the subscription to other nodes' changes stands.
    fn subscribed(&self, change: impl FnOnce(&mut SubscriptionState)) {
        change(&mut self.subscription.lock().unwrap_or_else(PoisonError::into_inner));
    }

    /// Returns a receiver that changes whenever something is appended to `context`.
    ///
    /// The receiver reports its channel as closed when the context is deleted.
    #[must_use]
    pub fn watch(&self, context: &str) -> watch::Receiver<u64> {
        let mut changes = self.changes.lock().unwrap_or_else(PoisonError::into_inner);
        changes
            .entry(context.to_owned())
            .or_insert_with(|| watch::channel(0).0)
            .subscribe()
    }

    /// Returns a receiver that changes whenever [`EventStore::reads`] shows something newly
    /// appended to `context`: at once if it reads the database itself, and once the replica
    /// shows the append if it reads the replica.
    ///
    /// The receiver reports its channel as closed when the context is deleted.
    #[must_use]
    pub fn watch_reads(&self, context: &str, from_leader: bool) -> watch::Receiver<u64> {
        if from_leader || !self.store.replicated() {
            return self.watch(context);
        }
        let mut changes = self.read_changes.lock().unwrap_or_else(PoisonError::into_inner);
        changes
            .entry(context.to_owned())
            .or_insert_with(|| watch::channel(0).0)
            .subscribe()
    }

    /// Returns a receiver that changes whenever a persistent stream is redefined, reset, or
    /// deleted, or a connection to it comes or goes, on any node.
    #[must_use]
    pub fn watch_stream(&self, context: &str, stream_id: &str) -> watch::Receiver<u64> {
        let mut changes = self.stream_changes.lock().unwrap_or_else(PoisonError::into_inner);
        changes
            .entry(format!("{context}/{stream_id}"))
            .or_insert_with(|| watch::channel(0).0)
            .subscribe()
    }

    /// Returns a receiver of the identifiers of the platform connections an instruction
    /// waits for, on any node.
    ///
    /// An empty identifier, or a receiver that lagged, means announcements may have been
    /// missed and every connection should look.
    #[must_use]
    pub fn instructions(&self) -> broadcast::Receiver<Arc<str>> {
        self.instructions.subscribe()
    }

    /// Returns a receiver that hears when the handlers connected to any node may have
    /// changed: when a node announced it, and when announcements may have been missed.
    #[must_use]
    pub fn handler_changes(&self) -> watch::Receiver<()> {
        self.handler_changes.subscribe()
    }

    /// Returns a receiver of the identifiers of the instructions a client answered, or left
    /// without answering, on any node.
    ///
    /// An empty identifier, or a receiver that lagged, means announcements may have been
    /// missed and everyone waiting should look.
    #[must_use]
    pub fn instruction_results(&self) -> broadcast::Receiver<Arc<str>> {
        self.instruction_results.subscribe()
    }

    /// Returns a receiver of the names of the contexts that were created or deleted, or whose
    /// leader changed, on any node.
    ///
    /// An empty name, or a receiver that lagged, means announcements may have been missed
    /// and every context should be looked at.
    #[must_use]
    pub fn context_changes(&self) -> broadcast::Receiver<Arc<str>> {
        self.context_changes.subscribe()
    }

    fn stream_changed(&self, key: &str) {
        let changes = self.stream_changes.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(sender) = changes.get(key) {
            sender.send_modify(|count| *count += 1);
        }
    }

    /// Wakes every stream and everything waiting on an instruction on this node, for when
    /// changes may have gone unnoticed.
    fn changed_everywhere(&self) {
        for map in [&self.changes, &self.stream_changes] {
            let changes = map.lock().unwrap_or_else(PoisonError::into_inner);
            for sender in changes.values() {
                sender.send_modify(|count| *count += 1);
            }
        }
        let watched: Vec<String> = {
            let changes = self.read_changes.lock().unwrap_or_else(PoisonError::into_inner);
            changes.keys().cloned().collect()
        };
        self.await_replica(watched);
        // Nobody listening is not a failure.
        let _ignored = self.instructions.send(Arc::from(""));
        let _ignored = self.instruction_results.send(Arc::from(""));
        let _ignored = self.context_changes.send(Arc::from(""));
        self.handler_changes.send_replace(());
    }

    /// Ends the streams on this node that watch `context`.
    fn removed(&self, context: &str) {
        for map in [&self.changes, &self.read_changes] {
            map.lock().unwrap_or_else(PoisonError::into_inner).remove(context);
        }
        // Kept for the reclaimer if it is busy, so that it looks again when it is done.
        self.deletions.notify_one();
    }

    /// Has the streams that read `contexts` from the replica woken once the replica shows
    /// what the database holds of them now.
    fn await_replica(&self, contexts: impl IntoIterator<Item = String>) {
        if !self.store.replicated() {
            return;
        }
        let mut behind = self.behind.lock().unwrap_or_else(PoisonError::into_inner);
        let before = behind.len();
        behind.extend(contexts);
        if behind.len() > before {
            self.lagging.notify_one();
        }
    }

    /// Wakes the streams that read from the replica, each once the replica shows what the
    /// database held of its context when the node heard of an append to it. Never returns.
    ///
    /// Every context appended to is followed, watched or not: a stream that starts while
    /// the replica is behind reads less than there is, and must hear of the rest.
    async fn follow_replica(&self) {
        if !self.store.replicated() {
            return std::future::pending().await;
        }
        // The position the replica must show of each context before its streams are woken.
        let mut awaited: HashMap<String, i64> = HashMap::new();
        // The contexts appended to again while they were awaited: followed anew afterwards,
        // so that a context written to without pause still wakes its streams.
        let mut again: HashSet<String> = HashSet::new();
        loop {
            if awaited.is_empty() {
                self.lagging.notified().await;
            }
            let heard: Vec<String> = {
                let mut behind = self.behind.lock().unwrap_or_else(PoisonError::into_inner);
                behind.drain().collect()
            };
            let (known, fresh): (Vec<String>, Vec<String>) =
                heard.into_iter().partition(|context| awaited.contains_key(context));
            again.extend(known);
            if !fresh.is_empty() {
                match self.store.next_positions(&fresh).await {
                    Ok(heads) => awaited.extend(heads),
                    Err(error) => {
                        tracing::warn!(name: "eventstore.replica.head.failed", error = %error, "cannot read the positions the replica is to show");
                        self.await_replica(fresh);
                        tokio::time::sleep(RESUBSCRIBE_DELAY).await;
                    }
                }
            }
            if awaited.is_empty() {
                continue;
            }
            let contexts: Vec<String> = awaited.keys().cloned().collect();
            let shown: HashMap<String, i64> = match self.reader.next_positions(&contexts).await {
                Ok(shown) => shown.into_iter().collect(),
                Err(error) => {
                    tracing::warn!(name: "eventstore.replica.failed", error = %error, "cannot read the replica");
                    tokio::time::sleep(RESUBSCRIBE_DELAY).await;
                    continue;
                }
            };
            // A context the replica does not show may be one that was deleted since.
            let missing: Vec<String> = contexts
                .iter()
                .filter(|context| !shown.contains_key(*context))
                .cloned()
                .collect();
            if !missing.is_empty()
                && let Ok(existing) = self.store.next_positions(&missing).await
            {
                let existing: HashSet<String> = existing.into_iter().map(|(context, _)| context).collect();
                awaited.retain(|context, _| shown.contains_key(context) || existing.contains(context));
            }
            let mut caught_up = Vec::new();
            awaited.retain(|context, head| {
                let reached = shown.get(context).is_some_and(|position| position >= head);
                if reached {
                    caught_up.push(context.clone());
                }
                !reached
            });
            {
                let changes = self.read_changes.lock().unwrap_or_else(PoisonError::into_inner);
                for context in &caught_up {
                    if let Some(sender) = changes.get(context) {
                        sender.send_modify(|count| *count += 1);
                    }
                }
            }
            self.await_replica(caught_up.into_iter().filter(|context| again.remove(context)));
            if !awaited.is_empty() {
                tokio::time::sleep(REPLICA_POLL).await;
            }
        }
    }

    /// Runs this node's background work until `shutdown` completes.
    ///
    /// Relays changes made on other nodes to this node's streams, wakes the streams that
    /// read from the replica as it catches up, and refreshes the registration of `node`. The registration is removed on the way out.
    pub async fn run(&self, node: &Node, shutdown: impl Future<Output = ()>) {
        tokio::pin!(shutdown);
        let follow = self.follow_replica();
        tokio::pin!(follow);
        let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
        let mut subscription = None;
        loop {
            if subscription.is_none() {
                match self.store.changes().await {
                    Ok(changes) => {
                        subscription = Some(changes);
                        self.subscribed(|state| {
                            *state = SubscriptionState {
                                listening: true,
                                interrupted_at: None,
                            }
                        });
                        // Anything appended while there was no subscription went unannounced.
                        self.changed_everywhere();
                    }
                    Err(error) => {
                        self.subscribed(|state| state.listening = false);
                        tracing::warn!(name: "eventstore.subscribe.failed", error = %error, "cannot subscribe to changes");
                    }
                }
            }
            let next_change = async {
                if let Some(changes) = subscription.as_mut() {
                    Some(changes.next().await)
                } else {
                    tokio::time::sleep(RESUBSCRIBE_DELAY).await;
                    None
                }
            };
            tokio::select! {
                change = next_change => match change {
                    Some(Change::Interrupted) => {
                        self.interruptions.fetch_add(1, Ordering::Relaxed);
                        self.subscribed(|state| state.interrupted_at = Some(Instant::now()));
                        tracing::warn!(name: "eventstore.subscription.interrupted", "lost the change subscription; waking every stream");
                        self.changed_everywhere();
                    }
                    Some(change) => {
                        self.subscribed(|state| state.interrupted_at = None);
                        self.relay(change);
                    }
                    None => {}
                },
                _ = heartbeat.tick() => {
                    let registered =
                        self.store.register_node(&node.name, &node.host_name, node.grpc_port, node.http_port).await;
                    match registered {
                        Ok(()) => *self.registered_at.lock().unwrap_or_else(PoisonError::into_inner) = Some(Instant::now()),
                        Err(error) => {
                            tracing::warn!(name: "eventstore.heartbeat.failed", error = %error, "cannot refresh the node registration");
                        }
                    }
                }
                () = &mut follow => {}
                () = &mut shutdown => break,
            }
        }
        if let Err(error) = self.store.remove_node(&node.name).await {
            tracing::warn!(name: "eventstore.deregister.failed", error = %error, "cannot remove the node registration");
        }
    }

    /// Passes a change made on another node on to those on this node it concerns.
    fn relay(&self, change: Change) {
        match change {
            Change::Appended(context) => self.changed(&context),
            Change::Deleted(context) => {
                self.removed(&context);
                let _ignored = self.context_changes.send(Arc::from(context));
            }
            Change::Created(context) | Change::Leader(context) => {
                let _ignored = self.context_changes.send(Arc::from(context));
            }
            Change::Stream(key) => self.stream_changed(&key),
            Change::Instruction(stream_id) => {
                let _ignored = self.instructions.send(Arc::from(stream_id));
            }
            Change::InstructionResult(instruction_id) => {
                let _ignored = self.instruction_results.send(Arc::from(instruction_id));
            }
            Change::Handlers(_) => {
                self.handler_changes.send_replace(());
            }
            // Handled where the subscription is.
            Change::Interrupted => {}
        }
    }

    fn changed(&self, context: &str) {
        {
            let changes = self.changes.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(sender) = changes.get(context) {
                sender.send_modify(|count| *count += 1);
            }
        }
        self.await_replica([context.to_owned()]);
    }

    /// Removes what deleted contexts stored, here and wherever they were deleted, until
    /// `stop` completes: a batch at a time as `settings` say, whenever a context is
    /// deleted, and every interval. Every node runs it.
    pub async fn reclaim_deleted(&self, settings: ReclaimSettings, stop: impl Future<Output = ()>) {
        reclaim::run(&self.store, settings, &self.deletions, stop).await;
    }

    /// Deletes a context and ends the streams watching it. Returns `false` if it did not
    /// exist. What it stored is removed afterwards, by [`EventStore::reclaim_deleted`].
    ///
    /// # Errors
    ///
    /// Returns an error if the storage layer fails.
    pub async fn delete_context(&self, context: &str) -> Result<bool> {
        let deleted = self.store.delete_context(context).await?;
        self.removed(context);
        Ok(deleted)
    }

    /// Appends tagged events, subject to an optional consistency condition, as the leader of
    /// the context in the term with `epoch`.
    ///
    /// An append made again under the same `receipt` is not written again; it is answered
    /// as the first time. With `command`, the identifier of the command whose handling made
    /// the events, the command is recorded with them, and the append is refused if the
    /// command has a record already.
    ///
    /// # Errors
    ///
    /// Returns the storage layer's error, such as a violated consistency condition, a term
    /// that has ended, or a command that has a record already.
    pub async fn append_dcb_events(
        &self,
        context: &str,
        epoch: i64,
        receipt: Option<&str>,
        command: Option<&str>,
        condition: Option<(i64, Vec<Criterion>)>,
        events: Vec<NewDcbEvent>,
    ) -> Result<DcbAppend> {
        let appended = match command {
            Some(command) => {
                self.store
                    .append_dcb_events_of(context, Some(epoch), receipt, command, condition, events)
                    .await?
            }
            None => {
                self.store
                    .append_dcb_events(context, Some(epoch), receipt, condition, events)
                    .await?
            }
        };
        self.changed(context);
        Ok(appended)
    }
}

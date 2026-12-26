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
//! A node reads the new events of a context once for all its streams, if there are two or more of
//! them (`sharing`). They are woken once the events are in memory, and take them from there with
//! [`Store::following`].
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
//! What a consumer of a subscription gets, and when a segment moves from one to another, is
//! [`delivery`].
//!
//! What the body of a stored event or snapshot holds is [`record`]: every frontend writes
//! and reads bodies in that form.

pub mod delivery;
mod followed;
pub mod health;
mod leaders;
mod reclaim;
pub mod record;
mod sharing;
mod watches;

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use lamport_persistence::{Change, Criterion, DcbAppend, NewDcbEvent, Result, Store};
use tokio::sync::{Notify, broadcast, watch};
use tokio::time::MissedTickBehavior;

use crate::followed::{Awaited, without};
pub use crate::leaders::{LeaderSettings, Leaders, Located, SessionFailure, claim_name};
pub use crate::reclaim::ReclaimSettings;
pub use crate::sharing::Watch;
use crate::sharing::{Followed, News};
use crate::watches::Watches;

/// How often a node refreshes its registration.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);

/// How long passes at least between two attempts to subscribe to changes, and before the
/// replica is asked again after it failed.
const RESUBSCRIBE_DELAY: Duration = Duration::from_secs(1);

/// How long passes before a connection that could not leave its persistent stream is removed again.
const LEAVE_AGAIN: Duration = Duration::from_secs(1);

/// How long is waited for that at most.
const LEAVE_PATIENCE: Duration = Duration::from_secs(2);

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

/// Whose the name of this node is, as far as it knows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Name {
    /// Nobody can say: this node has no leader session.
    Unsure,
    /// Its own: the leader session answered a question asked at this instant.
    Held(tokio::time::Instant),
    /// Another node's.
    Taken,
}

/// Storage plus change notification for open streams.
#[derive(Debug)]
pub struct EventStore {
    store: Store,
    /// The store as streams of events read it: from the replica, if there is one.
    reader: Store,
    /// One change counter per context a stream watches.
    changes: Arc<Watches>,
    /// How much the streams of each context read, which decides whether its new events are read once.
    followed: Arc<Followed>,
    /// Tells those that read the contexts for all their streams of news.
    news: News,
    /// The same for the streams that read from the replica: counted once the replica shows
    /// the change. Unused without a replica.
    read_changes: Watches,
    /// The contexts appended to since the replica was last seen to show all of them.
    behind: Mutex<HashSet<String>>,
    /// Told when `behind` gains a context.
    lagging: Notify,
    /// Whether what the replica is still to show may be gone from the database.
    start_over: AtomicBool,
    /// Told when there is a subscription to other nodes' changes again.
    subscribed: Notify,
    /// One change counter per persistent stream, keyed by `context/stream`.
    stream_changes: Watches,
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
    /// Since when there is a subscription to other nodes' changes, if there is one.
    listening: Mutex<Option<Instant>>,
    /// When this node last refreshed its registration.
    registered_at: Mutex<Option<Instant>>,
    /// Told when a context is deleted, here or on another node, for the reclaimer.
    deletions: Notify,
    /// Whose the name of this node is, as far as it knows.
    name: watch::Sender<Name>,
    /// When the first part of this node that has to know heard that the node stops.
    stopped_at: OnceLock<tokio::time::Instant>,
    /// Set as soon as this node stops: until when the clients of streams and subscriptions have
    /// time to finish what they are at.
    stopping: watch::Sender<Option<tokio::time::Instant>>,
}

impl EventStore {
    /// Creates an event store on top of `store`.
    #[must_use]
    pub fn new(store: Store) -> Self {
        Self {
            reader: store.reader(),
            store,
            changes: Arc::new(Watches::new()),
            followed: Arc::default(),
            news: News::default(),
            read_changes: Watches::new(),
            behind: Mutex::new(HashSet::new()),
            lagging: Notify::new(),
            start_over: AtomicBool::new(false),
            subscribed: Notify::new(),
            stream_changes: Watches::new(),
            instructions: broadcast::channel(ANNOUNCEMENT_BUFFER).0,
            instruction_results: broadcast::channel(ANNOUNCEMENT_BUFFER).0,
            context_changes: broadcast::channel(ANNOUNCEMENT_BUFFER).0,
            handler_changes: watch::Sender::new(()),
            interruptions: AtomicU64::new(0),
            listening: Mutex::new(None),
            registered_at: Mutex::new(None),
            deletions: Notify::new(),
            name: watch::Sender::new(Name::Unsure),
            stopped_at: OnceLock::new(),
            stopping: watch::Sender::new(None),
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

    /// Returns whether this node hears the changes made on other nodes.
    #[must_use]
    pub fn listening(&self) -> bool {
        self.listening_since().is_some()
    }

    /// Returns since when this node has heard the changes made on other nodes without a gap, or
    /// `None` if it does not hear them now.
    #[must_use]
    pub fn listening_since(&self) -> Option<Instant> {
        *self.listening.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn set_listening(&self, since: Option<Instant>) {
        *self.listening.lock().unwrap_or_else(PoisonError::into_inner) = since;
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

    /// Returns a watch that changes whenever something is appended to `context`, for a stream
    /// that reads the database itself.
    ///
    /// The watch reports an error once the context is deleted. The stream reads with
    /// [`Store::following`]: if others follow the context too, what is new is in memory by the time
    /// they are woken.
    #[must_use]
    pub fn watch(&self, context: &str) -> Watch {
        self.watch_costing(context, 1)
    }

    /// Returns what [`EventStore::watch`] does, for a stream that makes so many `reads` for each
    /// append until it says otherwise ([`Watch::costs`]).
    pub(crate) fn watch_costing(&self, context: &str, reads: usize) -> Watch {
        let changes = self.changes.subscribe(context.to_owned());
        Watch::new(changes, self.followed.follower(context, reads))
    }

    /// Returns a watch that changes whenever [`EventStore::reads`] shows something newly
    /// appended to `context`: at once if it reads the database itself, and once the replica
    /// shows the append if it reads the replica.
    ///
    /// The watch reports an error once the context is deleted. The stream reads with
    /// [`Store::following`], as for [`EventStore::watch`].
    ///
    /// The replica is followed for the context each time: while it is behind, the stream reads
    /// less than there is, and if the append was never announced here nothing else would tell it
    /// of the rest.
    #[must_use]
    pub fn watch_reads(&self, context: &str, from_leader: bool) -> Watch {
        if from_leader || !self.store.replicated() {
            return self.watch(context);
        }
        let reads = self.read_changes.subscribe(context.to_owned());
        self.await_replica([context.to_owned()]);
        reads.into()
    }

    /// Returns what is set as soon as this node stops: until when a client that is at work on
    /// events has time to finish.
    pub fn stopping(&self) -> watch::Receiver<Option<tokio::time::Instant>> {
        self.stopping.subscribe()
    }

    /// Returns a receiver that changes whenever a persistent stream is redefined, reset, or
    /// deleted, or a connection to it comes or goes, on any node.
    #[must_use]
    pub fn watch_stream(&self, context: &str, stream_id: &str) -> watch::Receiver<u64> {
        self.stream_changes.subscribe(format!("{context}/{stream_id}"))
    }

    /// Removes the connection named `connection` from a persistent stream, which leaves its
    /// segments to others. It must not use them any more.
    ///
    /// A removal that fails is made again until it works or this node is gone, because nobody
    /// else can tell that the connection has ended: they take it for gone only after 10 seconds,
    /// counted from when the database is back. This waits a moment for it, and returns before it
    /// is done if the database is away.
    pub async fn leave_stream(self: &Arc<Self>, context: &str, stream_id: &str, connection: &str) {
        let events = Arc::downgrade(self);
        let (context, stream_id, connection) = (context.to_owned(), stream_id.to_owned(), connection.to_owned());
        let leaving = tokio::spawn(async move {
            let mut told = false;
            while let Some(events) = events.upgrade() {
                let left = events
                    .store
                    .disconnect_from_stream(&context, &stream_id, &connection)
                    .await;
                drop(events);
                let Err(error) = left else { return };
                if !std::mem::replace(&mut told, true) {
                    tracing::warn!(
                        name: "eventstore.stream.leave.failed",
                        stream = %stream_id,
                        context = %context,
                        error = %error,
                        "cannot remove a connection of {{stream}} in {{context}}; trying again until it is gone",
                    );
                }
                tokio::time::sleep(LEAVE_AGAIN).await;
            }
        });
        // It goes on if the time is up.
        let _done_or_late = tokio::time::timeout(LEAVE_PATIENCE, leaving).await;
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
        self.stream_changes.changed(key);
    }

    /// Wakes every stream and everything waiting on an instruction on this node, for when
    /// changes may have gone unnoticed.
    fn changed_everywhere(&self) {
        self.changes.changed_everywhere();
        self.stream_changes.changed_everywhere();
        // A database that failed ends the subscription, and may have lost its last commits.
        self.start_over.store(true, Ordering::Relaxed);
        self.await_replica(self.read_changes.names());
        // Nobody listening is not a failure.
        let _ignored = self.instructions.send(Arc::from(""));
        let _ignored = self.instruction_results.send(Arc::from(""));
        let _ignored = self.context_changes.send(Arc::from(""));
        self.handler_changes.send_replace(());
    }

    /// Ends the streams on this node that watch `context`.
    fn removed(&self, context: &str) {
        self.changes.remove(context);
        self.read_changes.remove(context);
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
        let mut awaited = Awaited::default();
        loop {
            if awaited.is_empty() {
                self.lagging.notified().await;
            }
            let mut heard: HashSet<String> = {
                let mut behind = self.behind.lock().unwrap_or_else(PoisonError::into_inner);
                behind.drain().collect()
            };
            if self.start_over.swap(false, Ordering::Relaxed) {
                heard.extend(awaited.start_over());
            }
            let fresh = awaited.appended(heard);
            if !fresh.is_empty() {
                match self.store.heads(&fresh).await {
                    Ok(heads) => {
                        // Its deletion was announced while nobody here heard it.
                        for deleted in without(fresh, &heads) {
                            self.read_changes.remove(&deleted);
                        }
                        awaited.follow(heads);
                    }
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
            let contexts = awaited.names();
            let shown = match self.reader.heads(&contexts).await {
                Ok(shown) => shown,
                Err(error) => {
                    tracing::warn!(name: "eventstore.replica.failed", error = %error, "cannot read the replica");
                    tokio::time::sleep(RESUBSCRIBE_DELAY).await;
                    continue;
                }
            };
            // A context the replica does not show may be one that was deleted since.
            let missing = without(contexts, &shown);
            if !missing.is_empty()
                && let Ok(existing) = self.store.heads(&missing).await
            {
                for deleted in without(missing, &existing) {
                    awaited.forget(&deleted);
                    self.read_changes.remove(&deleted);
                }
            }
            let caught_up = awaited.shown(&shown);
            for context in &caught_up {
                self.read_changes.changed(context);
            }
            self.await_replica(awaited.again(&caught_up));
            if !awaited.is_empty() {
                tokio::time::sleep(REPLICA_POLL).await;
            }
        }
    }

    /// Returns whether this node has its name, as far as it knows: its leader session
    /// answered when it was last asked.
    #[must_use]
    pub fn has_name(&self) -> bool {
        matches!(*self.name.borrow(), Name::Held(_))
    }

    /// Returns whether this node had its name at `instant`, as soon as that is certain.
    ///
    /// [`EventStore::has_name`] says what the node last heard. It goes on saying so for a moment
    /// when another node took the name, of a process that stood still for one. This waits until
    /// the leader session answers a question asked later than `instant`: it had the name all the
    /// while then.
    pub async fn had_name_at(&self, instant: tokio::time::Instant) -> bool {
        let mut name = self.name.subscribe();
        // The sender lives as long as this does.
        let known = name.wait_for(|name| !matches!(name, Name::Held(asked) if *asked <= instant));
        matches!(known.await.as_deref(), Ok(Name::Held(_)))
    }

    /// Returns when this node was asked to stop: now, unless somebody asked before.
    pub(crate) fn stopped_at(&self) -> tokio::time::Instant {
        *self.stopped_at.get_or_init(tokio::time::Instant::now)
    }

    /// Returns whether this node, which has been asked to stop, had its name at that time.
    ///
    /// What the database keeps under the name may be another node's otherwise: a node that stops
    /// removes it only if this is so.
    pub async fn had_name_at_stop(&self) -> bool {
        self.had_name_at(self.stopped_at()).await
    }

    /// Completes once another node has the name of this one. There is no place for this one then.
    pub async fn replaced(&self) {
        let mut name = self.name.subscribe();
        // The sender lives as long as this does.
        let _taken = name.wait_for(|name| *name == Name::Taken).await;
    }

    /// Runs this node's background work until `shutdown` completes.
    ///
    /// Relays changes made on other nodes to this node's streams, reads for them what several of them
    /// follow, wakes the streams that read from the replica as it catches up, and refreshes the
    /// registration of `node`. The registration is removed on the way out, unless it may be another
    /// node's by then.
    ///
    /// All of it runs side by side, so that none waits while another waits for the database.
    ///
    /// `drain` is how long the node goes on after `shutdown` for its clients to leave. Those of
    /// streams and subscriptions have most of it to finish what they are at.
    pub async fn run(&self, node: &Node, shutdown: impl Future<Output = ()>, drain: Duration) {
        let mut told = self.stopping.subscribe();
        // Beside the registration, which may wait for the database: the time is counted from now.
        let stopped = async {
            shutdown.await;
            // The rest is for giving the segments back.
            let until = tokio::time::Instant::now() + drain * 3 / 4;
            self.stopping.send_replace(Some(until));
            std::future::pending::<()>().await;
        };
        let registered = self.keep_registered(node, async {
            let _told = told.wait_for(Option::is_some).await;
        });
        tokio::select! {
            () = self.listen() => {}
            () = self.follow_replica() => {}
            () = sharing::run(&self.store, &self.followed, &self.news, &self.changes) => {}
            () = self.end_deleted() => {}
            () = stopped => {}
            () = registered => {}
        }
        if !self.had_name_at_stop().await {
            return;
        }
        if let Err(error) = self.store.remove_node(&node.name).await {
            tracing::warn!(name: "eventstore.deregister.failed", error = %error, "cannot remove the node registration");
        }
    }

    /// Ends the streams of the contexts that were deleted while this node had no subscription
    /// to hear of it, each time there is one again. Never returns.
    ///
    /// Reading finds nothing in a context that is gone, so its streams would wait for ever.
    async fn end_deleted(&self) {
        loop {
            self.subscribed.notified().await;
            let watched = self.changes.names();
            if watched.is_empty() {
                continue;
            }
            match self.store.heads(&watched).await {
                Ok(heads) => {
                    for deleted in without(watched, &heads) {
                        self.removed(&deleted);
                    }
                }
                Err(error) => {
                    tracing::warn!(name: "eventstore.deleted.failed", error = %error, "cannot look for deleted contexts");
                    tokio::time::sleep(RESUBSCRIBE_DELAY).await;
                    self.subscribed.notify_one();
                }
            }
        }
    }

    /// Relays the changes made on other nodes, and subscribes to them again when the
    /// subscription is lost, once every [`RESUBSCRIBE_DELAY`] at most. Never returns.
    ///
    /// What was announced while there was no subscription is lost, so every stream is woken
    /// once there is one again. Not before: the database may be away until then, and a
    /// stream that is sent to read from it ends with an error.
    async fn listen(&self) {
        let mut attempts = tokio::time::interval(RESUBSCRIBE_DELAY);
        attempts.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            attempts.tick().await;
            let mut changes = match self.store.changes().await {
                Ok(changes) => changes,
                Err(error) => {
                    tracing::warn!(name: "eventstore.subscribe.failed", error = %error, "cannot subscribe to changes");
                    continue;
                }
            };
            self.set_listening(Some(Instant::now()));
            self.changed_everywhere();
            self.subscribed.notify_one();
            loop {
                match changes.next().await {
                    Change::Interrupted => break,
                    change => self.relay(change),
                }
            }
            self.set_listening(None);
            self.interruptions.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(name: "eventstore.subscription.interrupted", "lost the change subscription; subscribing again");
        }
    }

    /// Refreshes the registration of `node` every [`HEARTBEAT_INTERVAL`] until `shutdown`
    /// completes.
    ///
    /// A refresh under way is waited for: one that reached the database after the
    /// registration was removed would bring it back.
    async fn keep_registered(&self, node: &Node, shutdown: impl Future<Output = ()>) {
        tokio::pin!(shutdown);
        let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = heartbeat.tick() => {}
                () = &mut shutdown => return,
            }
            let registered = self
                .store
                .register_node(&node.name, &node.host_name, node.grpc_port, node.http_port)
                .await;
            match registered {
                Ok(()) => {
                    *self.registered_at.lock().unwrap_or_else(PoisonError::into_inner) = Some(Instant::now());
                }
                Err(error) => {
                    tracing::warn!(name: "eventstore.heartbeat.failed", error = %error, "cannot refresh the node registration");
                }
            }
        }
    }

    /// Passes a change made on another node on to those on this node it concerns.
    fn relay(&self, change: Change) {
        match change {
            Change::Appended(context) => {
                self.changed(&context);
                // Memory begins with that, and the next append is read for all.
                self.news.of(&context);
            }
            // The streams are woken once it is read for them. Those that read from the replica
            // read for themselves.
            Change::Shared(context) => {
                self.news.of(&context);
                self.await_replica([context]);
            }
            Change::Deleted(context) => {
                self.removed(&context);
                let _ignored = self.context_changes.send(Arc::from(context));
            }
            Change::Created(context) => {
                let _ignored = self.context_changes.send(Arc::from(context));
            }
            Change::Leader(group) => {
                // A leader that died after storing events may not have announced them. The new
                // term waited for its writes, so they can be read by now.
                self.changes.changed_everywhere();
                self.await_replica(self.read_changes.names());
                let _ignored = self.context_changes.send(Arc::from(group));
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
            // The end of the subscription is handled where that is, and no stream waits for a
            // change of tags.
            Change::Interrupted | Change::Tagged(..) => {}
        }
    }

    fn changed(&self, context: &str) {
        self.changes.changed(context);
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

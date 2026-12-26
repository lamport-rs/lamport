//! Storage for Lamport.
//!
//! [`Store`] is the single entry point. Every context holds tagged events and keyed
//! snapshots. Their bodies are opaque bytes here; the store only knows the columns it
//! indexes (sequences, timestamps, names, and tags). Appends to a context are written while
//! it is locked, so sequences are gap-free and become visible in order.
//!
//! The data is kept by one of two database engines, which implement the traits of
//! `engine`: PostgreSQL, which every deployment and every cluster runs on, and Turso, in
//! process, for development. [`Database`] says which one a store opens, with what that
//! engine needs to reach its data; that is the only place an engine shows. Once a store is
//! open, callers cannot tell which one they have.
//!
//! One node at a time leads a context and appends to it; see [`LeaderSession`]. The events
//! a node appended last stay in its memory, and reads of them are served from there while
//! the node listens to the changes ([`Store::changes`]); see `tail`. What other nodes append
//! can be read once for all streams of the node ([`Store::share`]); see `shared`.

mod append;
mod cluster;
mod dcb;
mod engine;
mod following;
mod histories;
mod known;
mod leadership;
mod postgres;
mod processors;
mod ring;
mod shared;
mod streams;
mod tail;
mod turso;

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::append::Write;
use crate::engine::Engine;

pub use crate::append::Durability;
pub use crate::cluster::{Change, Changes, HandlerElsewhere, HandlerKind, HandlerRecord, NodeRecord};
pub use crate::dcb::{Criterion, DcbAppend, NewDcbEvent, Tag};
pub use crate::following::Following;
pub use crate::leadership::{ContextLeader, LeaderSession};
pub use crate::processors::{
    ApplicationLoad, BalancingStrategy, DueBalance, Instruction, NewInstruction, NodeLoad, Outcome, PlatformClient,
    ProcessorInstance, ProcessorReport, Refreshed,
};
pub use crate::shared::FollowerReads;
pub use crate::streams::{
    Assignment, CLOSE_TIMEOUT, Claimed, ReadTo, SegmentStatus, SelectionChange, StreamDefinition,
};

/// A failure inside the database engine, as the engine described it.
#[derive(Debug)]
pub struct DatabaseError(Box<dyn std::error::Error + Send + Sync>);

impl DatabaseError {
    /// Wraps an engine's error.
    pub(crate) fn new(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self(Box::new(error))
    }

    /// A failure the store describes itself.
    pub(crate) fn message(message: &str) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for DatabaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for DatabaseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

/// What is recorded of a command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandRecord {
    /// The command was answered with success, with this answer.
    Answered(Vec<u8>),
    /// The events the command's handling made were appended, and no answer is recorded:
    /// its handler has not answered yet, or stopped before it did.
    Appended,
}

/// What a command is to be handled by: what is recorded of it, and whether its context
/// accepts commands before they are handled.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CommandLookup {
    /// What is recorded of the command, if anything is.
    pub record: Option<CommandRecord>,
    /// How long after it was accepted a command of the context is still given to a handler;
    /// none if the context accepts no commands, or does not exist.
    pub deadline: Option<Duration>,
}

/// What became of a command a node wanted to accept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Accepted {
    /// The node has the command, and is the one to see it through.
    Here {
        /// The number of this hold on the command: see [`AcceptedCommand::hold`].
        hold: i64,
        /// The time left until the command's deadline.
        remaining: Duration,
    },
    /// Another node that lives has it.
    Elsewhere,
}

/// What the holder of an accepted command finds of it, before it gives the command to a
/// handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AcceptedState {
    /// The hold stands, and nothing is recorded of the command.
    Held,
    /// The command was handled, and this is what is recorded of it.
    Recorded(CommandRecord),
    /// The hold stands no longer, and nothing is recorded of the command: it ended, it was
    /// given back, another took it, or its context is gone.
    Gone,
}

/// An accepted command as the node that has it is found to hold it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldCommand {
    /// The context of the command.
    pub context: String,
    /// The identifier of the command.
    pub id: String,
    /// The hold the node has it under.
    pub hold: i64,
}

/// The accepted commands of one name in a context that have not ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcceptedCount {
    /// The context of the commands.
    pub context: String,
    /// The name their handlers subscribe to.
    pub name: String,
    /// How many there are.
    pub commands: i64,
}

/// The accepted commands of a context that have not ended, as those who look after the system
/// see them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenCommands {
    /// How long an accepted command is given to handlers, or `None` if the context accepts
    /// none any more.
    pub deadline: Option<Duration>,
    /// How many there are of each name, in the order of the names.
    pub names: Vec<AcceptedCount>,
    /// The oldest of them, oldest first.
    pub oldest: Vec<OpenCommand>,
}

/// An accepted command that has not ended, as those who look after the system see it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenCommand {
    /// The identifier that names it.
    pub id: String,
    /// The name its handlers subscribe to.
    pub name: String,
    /// The living node that sees it through, or `None` while it waits to be claimed.
    pub node: Option<String>,
    /// The time since it was accepted.
    pub age: Duration,
    /// The time left until its deadline, zero once that has passed.
    pub remaining: Duration,
}

/// A command that was accepted by a node that is gone, claimed by another.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcceptedCommand {
    /// The context the command was sent in.
    pub context: String,
    /// The identifier that names it.
    pub id: String,
    /// The name its handlers subscribe to.
    pub name: String,
    /// The command, in the form of the protocol that accepted it.
    pub body: Vec<u8>,
    /// The number of this hold on the command. A command gets a new one each time a node
    /// accepts or claims it, and whoever has it names it when it asks for the command's
    /// state, gives it back, or ends it: what an earlier holder still does changes nothing.
    pub hold: i64,
    /// The time left until its deadline.
    pub remaining: Duration,
}

/// Failure of a storage operation.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The named context does not exist.
    #[error("context {0} does not exist")]
    UnknownContext(String),
    /// Events matching the append's criteria were stored at or after its consistency marker.
    #[error("consistency condition is not met")]
    ConditionNotMet,
    /// The consistency marker of an append lies beyond the head of the context.
    #[error("consistency marker {marker} is after the head {head}")]
    MarkerAhead {
        /// Marker the append carried.
        marker: i64,
        /// Sequence the next event would have got.
        head: i64,
    },
    /// The append belongs to a command that has a record already: its events were appended
    /// before, or it was answered. Nothing was stored.
    #[error("the command {id} has a record already, so its events are not appended again")]
    CommandRecorded {
        /// Identifier of the command.
        id: String,
    },
    /// The appends that wait to be written take as much memory as they may. Nothing was stored.
    #[error("too many appends wait for the database")]
    TooManyAppends,
    /// The write was accepted under a term of leadership that has ended. Nothing was stored.
    #[error("the term with epoch {epoch} of the leader of context {context} has ended")]
    NotLeader {
        /// Name of the context.
        context: String,
        /// Epoch the write carried.
        epoch: i64,
    },
    /// Another node of the database holds the name of this one: only one at a time may.
    #[error("another node of this database has the name {0}")]
    NameTaken(String),
    /// The leader session this node had before is still there. The database ends it soon.
    #[error("the last leader session of this node has not ended yet")]
    EarlierSession,
    /// The named persistent stream, given as `context/stream`, does not exist.
    #[error("cannot find stream: {0}")]
    UnknownStream(String),
    /// A persistent stream exists with another sequencing policy than the one asked for.
    #[error("the stream already exists with sequencing policy {expected_policy}")]
    StreamConflict {
        /// The policy the existing stream has.
        expected_policy: String,
    },
    /// A stream with a selection would start after an event that there is not, and pass over
    /// every event up to there.
    #[error("the stream would start at {next}, beyond the head {head}")]
    StartAhead {
        /// The first position it would deliver.
        next: i64,
        /// Position the next event of the context gets.
        head: i64,
    },
    /// The database rejected or failed the operation.
    #[error(transparent)]
    Database(DatabaseError),
    /// The database failed the transaction this write shared with other writes.
    #[error("the transaction shared with other writes failed: {0}")]
    SharedTransaction(Arc<Error>),
    /// The schema could not be brought up to date.
    #[error(transparent)]
    Migration(DatabaseError),
    /// The replica cannot be used: which one it is, and why.
    #[error("cannot use the replica{0}. Without a replica the node starts, and reads everything from the database")]
    Replica(String),
}

impl Error {
    /// Whether the database answered that it refuses the operation, so nothing of it was stored.
    ///
    /// Any other failure of the database leaves that open: the answer may have been lost, and
    /// not the operation.
    #[must_use]
    pub fn is_refusal(&self) -> bool {
        match self {
            Self::Database(error) => error.0.downcast_ref().is_some_and(postgres::is_refusal),
            Self::SharedTransaction(error) => error.is_refusal(),
            Self::Migration(_) | Self::Replica(_) => false,
            _ => true,
        }
    }
}

/// Result of a storage operation.
pub type Result<T> = std::result::Result<T, Error>;

/// What one step of reclaiming deleted contexts did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reclaimed {
    /// This many rows of a deleted context were removed.
    Rows(u64),
    /// A deleted context had nothing left, and is gone for good.
    Context,
    /// No deleted context is left to reclaim, or every one is being reclaimed elsewhere.
    Nothing,
}

/// Where a context stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextHead {
    /// The name of the context.
    pub name: String,
    /// What tells it from one that had its name before, whose identifier is lower. Always 0 on
    /// the engine of development servers.
    pub id: i64,
    /// The position the next event appended gets.
    pub position: i64,
}

/// A context with the number of events and snapshots it holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextSummary {
    /// Name of the context.
    pub name: String,
    /// Name of the replication group the context belongs to.
    pub group: String,
    /// Number of events appended so far, which is also the next sequence.
    pub events: i64,
    /// Number of snapshots stored.
    pub snapshots: i64,
    /// How long an accepted command of the context is given to handlers; none if it
    /// accepts none.
    pub command_deadline: Option<Duration>,
}

/// A stored body together with its position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stored {
    /// Sequence of the body within its context.
    pub position: i64,
    /// The opaque body.
    pub body: Vec<u8>,
    /// The tags of a tagged event, in the order they were given, if they were read with it.
    pub tags: Option<Vec<Tag>>,
}

/// The events one read returned, in the order it reads them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EventPage {
    /// The events, up to as many as were asked for.
    pub events: Vec<Stored>,
    /// Whether there may be more behind the last of [`EventPage::events`]. Without it, there was
    /// nothing else to read.
    pub more: bool,
}

impl EventPage {
    /// The page of `events` that a read of up to `limit` found.
    pub(crate) fn of(events: Vec<Stored>, limit: i64) -> Self {
        let more = i64::try_from(events.len()).unwrap_or(i64::MAX) >= limit;
        Self { events, more }
    }
}

/// How a node's cache of event bodies was used since the node started, and what it holds.
///
/// A read of tagged events gets the bodies it returns in one of three ways, and each body
/// is counted under one of them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EventCacheUsage {
    /// Bodies answered from memory.
    pub held: u64,
    /// Bodies the database sent with the positions of a read.
    pub read: u64,
    /// Bodies expected in memory that had to be read by their position after all.
    pub missed: u64,
    /// Bytes the cache holds now.
    pub bytes: u64,
}

/// How a node's transactions of appends were written since the node started.
///
/// A transaction holds the appends to one context that waited together, and is counted once
/// it is answered, whether its appends were stored or refused.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AppendPaths {
    /// Written from where the node's last append left the context, in one statement.
    pub statement: u64,
    /// Written under a lock taken first, which costs several statements.
    pub locked: u64,
}

/// Handle to the database. Cloning is cheap and shares the engine's connections.
///
/// A store may have a replica: a hot standby of the database that reads of stored events
/// can be taken to, so that they do not load the database that takes the writes. A handle
/// reads from the database itself; [`Store::reader`] returns one that reads events from the
/// replica. A replica shows what was written a moment later, never anything else.
#[derive(Debug, Clone)]
pub struct Store {
    engine: Arc<dyn Engine>,
}

/// Where a store keeps its data, with what its engine needs to reach it.
///
/// This is the configuration of the engine; what a store does once it is open is the same
/// on every engine.
#[derive(Clone, PartialEq, Eq)]
pub enum Database {
    /// PostgreSQL, which every deployment and every cluster runs on.
    Postgres {
        /// Connection URL.
        url: String,
        /// Connection URL of a replica of the database that events are read from, if there
        /// is one: a single hot standby, not several behind one address. What one of its
        /// connections shows, all of them must show.
        replica_url: Option<String>,
        /// Most connections the node reads and writes through at once, besides those of the
        /// appends and of the read of new events for all streams; `None` for
        /// [`Database::DEFAULT_CONNECTIONS`].
        connections: Option<u32>,
        /// Bytes of memory for the bodies of events the node has read, which it answers
        /// later reads of the same tagged events with; `None` for
        /// [`Database::DEFAULT_EVENT_CACHE`], zero to keep none.
        event_cache: Option<usize>,
    },
    /// Turso, in this process, for development: one node, its data in the file at `path`, or
    /// in memory and gone with the process. No other process may open the file while the
    /// store has it open; one that tries is refused.
    Embedded {
        /// The database file, or `None` to keep the data in memory.
        path: Option<PathBuf>,
    },
}

impl Database {
    /// Most connections a node reads and writes through at once, besides those of the
    /// appends and of the read of new events for all streams, unless configured otherwise.
    ///
    /// Few: a statement that waits for a connection waits in this process, while one more
    /// statement running in the database shares the database's cores with the others. With
    /// many readers at once, the appends that every writer waits for run late behind them.
    pub const DEFAULT_CONNECTIONS: u32 = 12;

    /// Bytes of memory for the bodies of events a node has read, unless configured
    /// otherwise: 256 MiB.
    ///
    /// The database still decides which events a read returns; see
    /// [`Store::read_dcb_head_and_events`].
    pub const DEFAULT_EVENT_CACHE: usize = 256 << 20;
}

impl fmt::Debug for Database {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // A URL may carry a password; only say whether there is one.
        let set = |url: &Option<String>| url.as_ref().map(|_| "<set>");
        match self {
            Self::Postgres { replica_url, .. } => f
                .debug_struct("Postgres")
                .field("url", &"<set>")
                .field("replica_url", &set(replica_url))
                .finish(),
            Self::Embedded { path } => f.debug_struct("Embedded").field("path", path).finish(),
        }
    }
}

/// Contexts and their positions.
impl Store {
    /// Opens the store that `database` describes and brings its schema up to date.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Replica`] if there is to be a replica and it cannot be reached, or is
    /// one of another database than this. Returns an error if the database is unreachable, its
    /// URL is not a connection URL, the file cannot be opened or is open in another process, or
    /// the schema cannot be brought up to date.
    pub async fn open(database: &Database) -> Result<Self> {
        let engine: Arc<dyn Engine> = match database {
            Database::Postgres {
                url,
                replica_url,
                connections,
                event_cache,
            } => Arc::new(
                postgres::Postgres::connect(
                    url,
                    replica_url.as_deref(),
                    connections.unwrap_or(Database::DEFAULT_CONNECTIONS),
                    event_cache.unwrap_or(Database::DEFAULT_EVENT_CACHE),
                )
                .await?,
            ),
            Database::Embedded { path } => Arc::new(turso::Turso::open(path.as_deref()).await?),
        };
        Ok(Self { engine })
    }

    /// Connects to the PostgreSQL database at `url`, without a replica, and brings the schema
    /// up to date.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is unreachable or a migration fails.
    pub async fn connect(url: &str) -> Result<Self> {
        Self::open(&Database::Postgres {
            url: url.to_owned(),
            replica_url: None,
            connections: None,
            event_cache: None,
        })
        .await
    }

    /// Opens the Turso database in the file at `path`, or in memory if there is none, and
    /// brings the schema up to date; see [`Database::Embedded`].
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be opened or the schema cannot be created.
    pub async fn embedded(path: Option<&Path>) -> Result<Self> {
        Self::open(&Database::Embedded {
            path: path.map(Path::to_path_buf),
        })
        .await
    }

    /// Returns this store with appends of events confirmed as `durability` says.
    ///
    /// Every other write is confirmed once it is on disk, unless the engine confirms all its
    /// writes alike, as one in this process does.
    #[must_use]
    pub fn with_durability(self, durability: Durability) -> Self {
        Self {
            engine: self.engine.with_durability(durability),
        }
    }

    /// Returns this store with an append refused if the appends of the node that wait to be
    /// written would take more than `bytes` of memory with it.
    ///
    /// An append is taken whatever its size when no other waits. Without a call to this, any
    /// number may wait.
    #[must_use]
    pub fn with_waiting_appends(self, bytes: usize) -> Self {
        self.engine.room().limit_to(bytes);
        self
    }

    /// Returns whether the store has a replica to read events from.
    #[must_use]
    pub fn replicated(&self) -> bool {
        self.engine.replicated()
    }

    /// Returns a handle that reads stored events, their tags, and the position of a context
    /// from the replica. Without a replica it reads where this handle does.
    ///
    /// Everything else the returned handle does, it does on the database itself.
    #[must_use]
    pub fn reader(&self) -> Self {
        Self {
            engine: self.engine.reader(),
        }
    }

    /// Creates a context in a replication group of its own name. Returns `false` if a
    /// context with that name already exists.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn create_context(&self, name: &str) -> Result<bool> {
        self.create_context_in(name, name).await
    }

    /// Creates a context in the replication group `group`, which is created with it if no
    /// context belongs to it yet. Returns `false` if a context with that name already
    /// exists, in whichever group.
    ///
    /// The context is led by whoever leads the group, from the moment it exists.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn create_context_in(&self, name: &str, group: &str) -> Result<bool> {
        self.engine.create_context_in(name, group).await
    }

    /// Deletes a context, and its replication group with it if it was the group's last
    /// context. Returns `false` if it did not exist.
    ///
    /// The context is gone when this returns: nothing reads or writes it any more, its name
    /// is free for a new context, which starts empty, and what refers to it by name (its
    /// persistent streams, processor strategies, append receipts) is gone with it. What it
    /// stored (events, tags, snapshots) is removed afterwards, a batch at a time, by
    /// [`Store::reclaim`], so that deleting a large context is not one long transaction.
    /// The records of its commands are found no more, and go when they are old enough for
    /// [`Store::prune_commands`].
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn delete_context(&self, name: &str) -> Result<bool> {
        self.engine.tail().forget(name);
        let deleted = self.engine.delete_context(name).await;
        self.engine.tail().forget(name);
        deleted
    }

    /// Removes at most `rows` rows of what one deleted context stored, in a transaction of
    /// their own, or the context itself once nothing of it is left.
    ///
    /// Nodes call it until it reports [`Reclaimed::Nothing`]; nodes that call it at the same
    /// time work on different contexts. What it has removed stays removed, so it can be cut
    /// short at any point.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn reclaim(&self, rows: i64) -> Result<Reclaimed> {
        self.engine.reclaim(rows).await
    }

    /// Lists the names of all contexts, in order.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn contexts(&self) -> Result<Vec<String>> {
        self.engine.contexts().await
    }

    /// Lists all contexts with their sizes, ordered by name.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn context_summaries(&self) -> Result<Vec<ContextSummary>> {
        self.engine.context_summaries().await
    }

    /// Checks that the database answers.
    ///
    /// # Errors
    ///
    /// Returns the error the database answered with, or failed to answer with.
    pub async fn ping(&self) -> Result<()> {
        self.engine.ping().await
    }

    /// Checks that the replica answers, if the store has one; `None` if it has none. A replica
    /// that has not received the schema yet fails this check.
    pub async fn ping_replica(&self) -> Option<Result<()>> {
        self.engine.ping_replica().await
    }

    /// Returns how many of this node's database connections are in use and how many are idle.
    #[must_use]
    pub fn pool_usage(&self) -> (u32, u32) {
        self.engine.pool_usage()
    }

    /// Returns how this node's cache of event bodies was used since the node started, and
    /// what it holds; all zero where the engine keeps none.
    #[must_use]
    pub fn event_cache_usage(&self) -> EventCacheUsage {
        self.engine.event_cache_usage()
    }

    /// Returns how this node's transactions of appends were written since the node started;
    /// all zero where the engine writes them in one way only.
    #[must_use]
    pub fn append_paths(&self) -> AppendPaths {
        self.engine.append_paths()
    }

    /// Returns the positions of the events of `context` that this node holds in memory and
    /// serves reads of, if it holds any: the last it appended, while a subscription to the
    /// changes ([`Store::changes`]) is open.
    #[must_use]
    pub fn in_memory(&self, context: &str) -> Option<std::ops::Range<i64>> {
        self.engine.tail().held(context)
    }

    /// Returns the position the next event appended to `context` will get.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownContext`] if the context does not exist.
    pub async fn next_position(&self, context: &str) -> Result<i64> {
        self.engine.next_position(context).await
    }

    /// Returns where each of `contexts` stands. A context that does not exist is left out.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn heads(&self, contexts: &[String]) -> Result<Vec<ContextHead>> {
        self.engine.heads(contexts).await
    }
}

/// Tagged events and snapshots.
impl Store {
    /// Appends tagged events atomically.
    ///
    /// When `condition` is given as `(marker, criteria)` with at least one criterion, the
    /// append is rejected if any event at or after `marker` matches the criteria.
    ///
    /// Appends made to one context at the same time share a transaction; each one is
    /// still accepted or rejected on its own.
    ///
    /// With `receipt`, the append is written at most once however often it is made under
    /// that identifier: a repetition is answered with the positions of the first time. That
    /// is for an append whose first answer may have been lost on the way. One without events
    /// writes nothing to answer from, so its condition is judged anew each time.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConditionNotMet`] if the condition is violated,
    /// [`Error::UnknownContext`] if the context does not exist, and [`Error::NotLeader`] if
    /// `epoch` is given and is not the epoch of the context's current term of leadership.
    /// A refused append stores nothing.
    #[tracing::instrument(name = "store.append_tagged_events", skip_all, fields(context, events = events.len()))]
    pub async fn append_dcb_events(
        &self,
        context: &str,
        epoch: Option<i64>,
        receipt: Option<&str>,
        condition: Option<(i64, Vec<Criterion>)>,
        events: Vec<NewDcbEvent>,
    ) -> Result<DcbAppend> {
        let write = Write {
            epoch,
            receipt: receipt.map(str::to_owned),
            command: None,
            condition,
            events,
        };
        self.append(context, write).await
    }

    /// Appends the tagged events that handling the command `command` made, as
    /// [`Store::append_dcb_events`] does, and records the command with them, in the same
    /// transaction.
    ///
    /// A command appends once: the append is refused if the command has a record already,
    /// because its events were appended before or because it was answered. So a command
    /// that is handled twice stores its events once. An append made again under its
    /// `receipt` is still answered as the first time. One without events records neither.
    ///
    /// # Errors
    ///
    /// Returns [`Error::CommandRecorded`] if the command has a record already, and what
    /// [`Store::append_dcb_events`] returns. A refused append stores nothing.
    #[tracing::instrument(name = "store.append_command_events", skip_all, fields(context, events = events.len()))]
    pub async fn append_dcb_events_of(
        &self,
        context: &str,
        epoch: Option<i64>,
        receipt: Option<&str>,
        command: &str,
        condition: Option<(i64, Vec<Criterion>)>,
        events: Vec<NewDcbEvent>,
    ) -> Result<DcbAppend> {
        let write = Write {
            epoch,
            receipt: receipt.map(str::to_owned),
            command: Some(command.to_owned()),
            condition,
            events,
        };
        self.append(context, write).await
    }

    async fn append(&self, context: &str, write: Write) -> Result<DcbAppend> {
        let appended = self.engine.append(context, write).await?;
        Ok(DcbAppend {
            first_sequence: appended.first,
            head: appended.next,
        })
    }

    /// Reads up to `limit` tagged events in `from..before` that match `criteria`, in order.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn read_dcb_events(
        &self,
        context: &str,
        from: i64,
        before: i64,
        criteria: &[Criterion],
        limit: i64,
    ) -> Result<EventPage> {
        if let Some(read) = self.engine.tail().read(context, from, before, criteria, limit, false) {
            return Ok(read);
        }
        self.engine
            .read_dcb_events(context, from, before, criteria, limit, false)
            .await
    }

    /// Reads what [`Store::read_dcb_events`] reads, with the tags of every event, in the
    /// same query when `criteria` select some events or the events' rows hold their tags.
    ///
    /// A read of every event in a range, as streams make, reads as many events as its limit
    /// allows. Where the engine would look up the tags of each, doing so in the same query
    /// costs more than a second query for all of them: its events come without their tags.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn read_dcb_events_tagged(
        &self,
        context: &str,
        from: i64,
        before: i64,
        criteria: &[Criterion],
        limit: i64,
    ) -> Result<EventPage> {
        let tags = self.engine.rows_hold_tags() || !dcb::selects_everything(criteria);
        if let Some(read) = self.engine.tail().read(context, from, before, criteria, limit, tags) {
            return Ok(read);
        }
        self.engine
            .read_dcb_events(context, from, before, criteria, limit, tags)
            .await
    }

    /// Reads the position `context` hands out next, and up to `limit` tagged events from
    /// `from` that match `criteria`, in order, with their tags if `tags` is set.
    ///
    /// The events are exactly those below the position returned, as if the position had
    /// been read first and then the events below it.
    ///
    /// On PostgreSQL a read without tags takes the bodies of events that an earlier read
    /// of the same criteria returned from the node's memory, within the budget of
    /// [`Database::Postgres`]. The database is still asked which events match, on every
    /// read, so the answer is the one it would give whole.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownContext`] if the context does not exist.
    pub async fn read_dcb_head_and_events(
        &self,
        context: &str,
        from: i64,
        criteria: &[Criterion],
        limit: i64,
        tags: bool,
    ) -> Result<(i64, EventPage)> {
        if let Some(read) = self.engine.tail().read_with_head(context, from, criteria, limit, tags) {
            return Ok(read);
        }
        self.engine
            .read_dcb_head_and_events(context, from, criteria, limit, tags)
            .await
    }

    /// Reads up to `limit` tagged events below `before` that match `criteria`, newest first,
    /// with their tags if `tags` is set.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn read_dcb_events_backward(
        &self,
        context: &str,
        before: i64,
        criteria: &[Criterion],
        limit: i64,
        tags: bool,
    ) -> Result<EventPage> {
        if let Some(read) = self.engine.tail().read_backward(context, before, criteria, limit, tags) {
            return Ok(read);
        }
        self.engine
            .read_dcb_events_backward(context, before, criteria, limit, tags)
            .await
    }

    /// Reads up to `limit` tagged events with a sequence below `before`, newest first,
    /// without their tags, for the reason given at [`Store::read_dcb_events_tagged`].
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn read_dcb_newest(&self, context: &str, before: i64, limit: i64) -> Result<EventPage> {
        self.engine.read_dcb_newest(context, before, limit).await
    }

    /// Returns the tags of the events at `sequences`, as `(sequence, tag)` pairs.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn dcb_tags_of(&self, context: &str, sequences: &[i64]) -> Result<Vec<(i64, Tag)>> {
        if let Some(tags) = self.engine.tail().tags_of(context, sequences) {
            return Ok(tags);
        }
        self.engine.dcb_tags_of(context, sequences).await
    }

    /// Returns the sequence of the tagged event in effect at `timestamp`.
    ///
    /// That is the last event whose timestamp is not after `timestamp`. A time before every
    /// event gives 0, and a time at or after the newest timestamp gives the head.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownContext`] if the context does not exist.
    pub async fn dcb_sequence_at(&self, context: &str, timestamp: i64) -> Result<i64> {
        self.engine.dcb_sequence_at(context, timestamp).await
    }

    /// Returns the tags of the event at `sequence`, most recently added first.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn dcb_tags(&self, context: &str, sequence: i64) -> Result<Vec<Tag>> {
        self.engine.dcb_tags(context, sequence).await
    }

    /// Adds `tags` to the event at `sequence`. Tags the event already carries are kept once.
    ///
    /// With `epoch`, the tags are added as the leader of the context in that term.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownContext`] if the context does not exist, [`Error::NotLeader`]
    /// if `epoch` is not the epoch of the context's current term, in which case nothing was
    /// stored, and an error if the event does not exist or the database fails.
    pub async fn add_dcb_tags(&self, context: &str, epoch: Option<i64>, sequence: i64, tags: &[Tag]) -> Result<()> {
        // Forgotten before, so that no read returns the event with tags the database does
        // not hold, whether the write goes through or not.
        self.engine.tail().retag(context, sequence);
        self.engine.add_dcb_tags(context, epoch, sequence, tags).await
    }

    /// Removes `tags` from the event at `sequence`. Tags the event does not carry are ignored.
    ///
    /// With `epoch`, the tags are removed as the leader of the context in that term.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownContext`] if the context does not exist, [`Error::NotLeader`]
    /// if `epoch` is not the epoch of the context's current term, in which case nothing was
    /// removed, and an error if the database fails.
    pub async fn remove_dcb_tags(&self, context: &str, epoch: Option<i64>, sequence: i64, tags: &[Tag]) -> Result<()> {
        self.engine.tail().retag(context, sequence);
        self.engine.remove_dcb_tags(context, epoch, sequence, tags).await
    }

    /// Stores a snapshot under `key` at `sequence`, replacing one already stored there.
    ///
    /// With `prune`, snapshots of the same key at lower sequences are removed. With `epoch`,
    /// the snapshot is stored as the leader of the context in that term.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownContext`] if the context does not exist, [`Error::NotLeader`]
    /// if `epoch` is not the epoch of the context's current term, in which case nothing was
    /// stored or removed, and an error if the database fails.
    pub async fn add_dcb_snapshot(
        &self,
        context: &str,
        epoch: Option<i64>,
        key: &[u8],
        sequence: i64,
        prune: bool,
        body: &[u8],
    ) -> Result<()> {
        self.engine
            .add_dcb_snapshot(context, epoch, key, sequence, prune, body)
            .await
    }

    /// Removes the snapshots of `key` with a sequence below `before`.
    ///
    /// With `epoch`, the snapshots are removed as the leader of the context in that term.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownContext`] if the context does not exist, [`Error::NotLeader`]
    /// if `epoch` is not the epoch of the context's current term, in which case nothing was
    /// removed, and an error if the database fails.
    pub async fn delete_dcb_snapshots(&self, context: &str, epoch: Option<i64>, key: &[u8], before: i64) -> Result<()> {
        self.engine.delete_dcb_snapshots(context, epoch, key, before).await
    }

    /// Lists the snapshots of `key` with a sequence in `from..before`, newest first, `limit` at
    /// most.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn dcb_snapshots(
        &self,
        context: &str,
        key: &[u8],
        from: i64,
        before: i64,
        limit: i64,
    ) -> Result<Vec<Stored>> {
        self.engine.dcb_snapshots(context, key, from, before, limit).await
    }

    /// Lists every snapshot of the context as `(key, snapshot)`, by key and sequence, both
    /// descending, starting after the snapshot at `after` if one is given.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn all_dcb_snapshots(
        &self,
        context: &str,
        after: Option<(&[u8], i64)>,
        limit: i64,
    ) -> Result<Vec<(Vec<u8>, Stored)>> {
        self.engine.all_dcb_snapshots(context, after, limit).await
    }

    /// Returns the snapshot of `key` with the highest sequence, if there is one.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn last_dcb_snapshot(&self, context: &str, key: &[u8]) -> Result<Option<Stored>> {
        self.engine.last_dcb_snapshot(context, key).await
    }
}

/// Persistent streams.
impl Store {
    /// Creates a persistent stream whose segments all start after `position`.
    ///
    /// Returns `false` if a stream with that identifier and the same policy already exists.
    ///
    /// # Errors
    ///
    /// Returns [`Error::StreamConflict`] if the stream exists with a different policy, and
    /// [`Error::StartAhead`] if one with a selection would start after an event there is not.
    pub async fn create_stream(&self, context: &str, definition: &StreamDefinition, position: i64) -> Result<bool> {
        self.engine.create_stream(context, definition, position).await
    }

    /// Returns the definition of a stream, if it exists.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn stream(&self, context: &str, stream_id: &str) -> Result<Option<StreamDefinition>> {
        Ok(self
            .streams(context)
            .await?
            .into_iter()
            .map(|(definition, _)| definition)
            .find(|d| d.stream_id == stream_id))
    }

    /// Lists the streams of `context` with the progress of each segment.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn streams(&self, context: &str) -> Result<Vec<(StreamDefinition, Vec<SegmentStatus>)>> {
        self.engine.streams(context).await
    }

    /// Deletes a stream and tells its connections. Deleting an unknown stream is not an error.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn delete_stream(&self, context: &str, stream_id: &str) -> Result<()> {
        self.engine.delete_stream(context, stream_id).await
    }

    /// Changes the name and, when `segments` is given, the number of segments of a stream.
    ///
    /// Changing the number of segments redistributes events, so every segment restarts from
    /// the lowest confirmed position; events past it are delivered again.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownStream`] if the stream does not exist.
    pub async fn update_stream(
        &self,
        context: &str,
        stream_id: &str,
        segments: Option<i32>,
        name: Option<&str>,
    ) -> Result<()> {
        self.engine.update_stream(context, stream_id, segments, name).await
    }

    /// Changes the selection of a stream, and its number of segments, if the stream still has
    /// the selection the change was decided on.
    ///
    /// The new selection counts from what is confirmed of each segment. Confirmations that are
    /// under way are ignored from here on, as they are of events of the old one: taken, they
    /// could pass over an event that only the new one selects. Connections that serve the old one
    /// give up their segments when they next look at them. Another number of segments has them start again as in
    /// [`update_stream`](Self::update_stream).
    ///
    /// Returns `false`, and changes nothing, if the stream has another selection, or none.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownStream`] if the stream does not exist.
    pub async fn change_selection(&self, context: &str, stream_id: &str, change: SelectionChange<'_>) -> Result<bool> {
        self.engine.change_selection(context, stream_id, change).await
    }

    /// Moves every segment of a stream to `position` and takes the segments from their owners.
    ///
    /// Events up to the highest position confirmed so far are marked as replays when they are
    /// delivered again.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownStream`] if the stream does not exist, and [`Error::StartAhead`]
    /// if one with a selection would start after an event there is not.
    pub async fn reset_stream(&self, context: &str, stream_id: &str, position: i64) -> Result<()> {
        self.engine.reset_stream(context, stream_id, position).await
    }

    /// Registers a connection to a stream and tells the other connections.
    ///
    /// `selection` is the one the connection serves ([`StreamDefinition::selection`]).
    ///
    /// # Errors
    ///
    /// Returns an error if the stream does not exist or the database fails.
    pub async fn connect_to_stream(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        client_id: &str,
        selection: Option<&[u8]>,
    ) -> Result<()> {
        self.engine
            .connect_to_stream(context, stream_id, connection, client_id, selection)
            .await
    }

    /// Removes a connection, freeing its segments, and tells the other connections.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn disconnect_from_stream(&self, context: &str, stream_id: &str, connection: &str) -> Result<()> {
        self.engine.disconnect_from_stream(context, stream_id, connection).await
    }

    /// Refreshes a connection and nothing else, for one that cannot look at its segments yet.
    ///
    /// Returns `false` if the connection no longer exists.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn renew_stream_connection(&self, connection: &str) -> Result<bool> {
        self.engine.renew_stream_connection(connection).await
    }

    /// Refreshes a connection and recomputes which segments it holds.
    ///
    /// Connections that stopped refreshing are removed first, by one that did not stop itself:
    /// what kept it from the database may have kept them. The live connections, ordered
    /// by identifier, each get an equal share of the segments, the first ones taking the
    /// remainder. A connection above its share gives up its highest segments; one below it
    /// takes free segments. One that serves another selection than the stream has by now counts
    /// for nothing in this and gives up all it has.
    ///
    /// `unconfirmed` are the segments of which the connection's client was sent events that it
    /// did not confirm. One of those that is given up stays the connection's, though no longer
    /// among what it holds, until [`release_stream_segment`](Self::release_stream_segment) or
    /// [`CLOSE_TIMEOUT`] later, so that two clients are not at the same events.
    ///
    /// `read` says how far the connection read the segments whose client may still confirm what
    /// it was sent. The database went back if it has no such event any more: it lost its last
    /// commits in a failure, and other events come to their positions. The segment then begins
    /// anew after what is confirmed of it, under a later epoch than the one it was read for:
    /// the database may have lost the claim, or a reset, as well.
    ///
    /// Returns `None` if the stream or the connection no longer exists.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    #[tracing::instrument(
        name = "store.rebalance_stream",
        level = "debug",
        skip_all,
        fields(context, stream_id)
    )]
    pub async fn rebalance_stream(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        unconfirmed: &[i32],
        read: &[ReadTo],
    ) -> Result<Option<Assignment>> {
        self.engine
            .rebalance_stream(context, stream_id, connection, unconfirmed, read)
            .await
    }

    /// Frees a segment the connection was told to give up, once its client is done with it.
    ///
    /// Does nothing if the segment is not the connection's to give up any more.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn release_stream_segment(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        segment: i32,
    ) -> Result<()> {
        self.engine
            .release_stream_segment(context, stream_id, connection, segment)
            .await
    }

    /// Stores the position a connection confirmed for a segment it holds or is giving up.
    ///
    /// A confirmation is ignored if the segment is no longer the connection's, if it is of an
    /// earlier delivery than the one of `epoch` ([`Claimed::epoch`]), or if there is no event
    /// at `position`, as when the database lost it in a failure. Returns whether it was stored.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn confirm_stream_position(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        segment: i32,
        epoch: i64,
        position: i64,
    ) -> Result<bool> {
        self.engine
            .confirm_stream_position(context, stream_id, connection, segment, epoch, position)
            .await
    }

    /// Stores an error a connection reported for a segment, under the conditions of
    /// [`confirm_stream_position`](Self::confirm_stream_position).
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn report_stream_error(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        segment: i32,
        epoch: i64,
        error: &str,
    ) -> Result<()> {
        self.engine
            .report_stream_error(context, stream_id, connection, segment, epoch, error)
            .await
    }
}

/// What clients report over the platform channel.
impl Store {
    /// Registers a platform connection, or refreshes its registration.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn register_platform_client(&self, client: &PlatformClient<'_>) -> Result<()> {
        self.engine.register_platform_client(client).await
    }

    /// Refreshes a platform connection and stores the statuses it reports.
    ///
    /// Nothing is stored if the connection is not registered: it was taken for gone, or the
    /// table was emptied by a database failover.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn report_processors(&self, stream_id: &str, reports: &[ProcessorReport<'_>]) -> Result<Refreshed> {
        self.engine.report_processors(stream_id, reports).await
    }

    /// Removes a platform connection and everything it reported, tells those waiting for its
    /// client's answer to an instruction, and sets the processors it ran that have a load
    /// balancing strategy to be rebalanced in `balance_delay_seconds`.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn remove_platform_client(&self, stream_id: &str, balance_delay_seconds: f64) -> Result<()> {
        self.engine
            .remove_platform_client(stream_id, balance_delay_seconds)
            .await
    }

    /// Removes the platform connections that stopped refreshing, as those of a node that
    /// crashed do, with everything [`Store::remove_platform_client`] does for each.
    /// Instructions older than `instruction_retention_seconds`, which nobody waits for any
    /// more, go as well.
    ///
    /// Returns how many connections were removed.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn reap_platform_clients(
        &self,
        balance_delay_seconds: f64,
        instruction_retention_seconds: f64,
    ) -> Result<u64> {
        self.engine
            .reap_platform_clients(balance_delay_seconds, instruction_retention_seconds)
            .await
    }

    /// Returns how many clients of the application `component` in `context` each node
    /// holds, ordered by node. Every node that refreshes its registration is listed, also
    /// one without such a client.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn client_load(&self, context: &str, component: &str) -> Result<Vec<NodeLoad>> {
        self.engine.client_load(context, component).await
    }

    /// Returns, for every application with a client on `node`, how many of its clients
    /// each node holds, ordered by context, application, and node. Every node that
    /// refreshes its registration is listed for each, also one without such a client.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn application_loads(&self, node: &str) -> Result<Vec<ApplicationLoad>> {
        self.engine.application_loads(node).await
    }

    /// Returns the platform connection of one client of the application `component` in
    /// `context` that `node` holds, if it holds any.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn client_of(&self, node: &str, context: &str, component: &str) -> Result<Option<String>> {
        self.engine.client_of(node, context, component).await
    }

    /// Lists the event processors of the connected clients, of one context or of all,
    /// ordered by context, client, connection, and processor.
    ///
    /// Connections that stopped refreshing and statuses that are no longer repeated are left
    /// out.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn processor_instances(&self, context: Option<&str>) -> Result<Vec<ProcessorInstance>> {
        self.engine.processor_instances(context).await
    }

    /// Queues instructions for the clients of platform connections and announces them to
    /// the nodes holding those connections.
    ///
    /// An instruction for a connection that no longer exists is dropped.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn send_instructions(&self, instructions: &[NewInstruction]) -> Result<()> {
        self.engine.send_instructions(instructions).await
    }

    /// Takes the instructions waiting for a platform connection, in the order they were
    /// queued. Each is taken once; one whose answer nobody waits for is forgotten.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn take_instructions(&self, stream_id: &str) -> Result<Vec<Instruction>> {
        self.engine.take_instructions(stream_id).await
    }

    /// Records a client's answer to an instruction and announces it. Only the first answer
    /// of a connection counts.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn record_instruction_outcome(
        &self,
        instruction_id: &str,
        stream_id: &str,
        outcome: &Outcome,
    ) -> Result<()> {
        self.engine
            .record_instruction_outcome(instruction_id, stream_id, outcome)
            .await
    }

    /// Returns, for each platform connection whose answer to an instruction is waited for,
    /// its identifier and its answer if it gave one. A connection that ended is not among
    /// them.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn instruction_outcomes(&self, instruction_id: &str) -> Result<Vec<(String, Option<Outcome>)>> {
        self.engine.instruction_outcomes(instruction_id).await
    }

    /// Removes the rows of an instruction, once nobody waits for it any more.
    ///
    /// Those that their connection has not taken yet stay, and it still takes them: an operation
    /// ends with the first failure, and does not wait for every client it instructs.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn forget_instruction(&self, instruction_id: &str) -> Result<()> {
        self.engine.forget_instruction(instruction_id).await
    }

    /// Gives an event processor a load balancing strategy, replacing the one it had.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownContext`] if the context does not exist.
    pub async fn set_balancing_strategy(
        &self,
        context: &str,
        processor: &str,
        token_store: &str,
        strategy: &str,
    ) -> Result<()> {
        self.engine
            .set_balancing_strategy(context, processor, token_store, strategy)
            .await
    }

    /// Lists the load balancing strategies of the event processors of one context, or of all.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn balancing_strategies(&self, context: Option<&str>) -> Result<Vec<BalancingStrategy>> {
        self.engine.balancing_strategies(context).await
    }

    /// Sets event processors of `context`, given as `(processor, token store)`, to be
    /// rebalanced in `delay_seconds`, unless a run is due sooner. Those without a load
    /// balancing strategy are left alone.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn schedule_balances(
        &self,
        context: &str,
        processors: &[(String, String)],
        delay_seconds: f64,
    ) -> Result<()> {
        self.engine.schedule_balances(context, processors, delay_seconds).await
    }

    /// Takes the rebalancing runs that are due, each for `lease_seconds`, and by one node only.
    ///
    /// The runs of a processor follow one another: while one is under way, no other is due.
    /// A run that is not finished with [`Store::finish_balance`] by the end of its lease is
    /// due again, as the node that took it may be gone.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn claim_due_balances(&self, lease_seconds: f64) -> Result<Vec<DueBalance>> {
        self.engine.claim_due_balances(lease_seconds).await
    }

    /// Records that a rebalancing run is over. A change of the processor's instances that
    /// came meanwhile is due then.
    ///
    /// Does nothing if the run was taken again since, because it was not finished in time.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn finish_balance(&self, run: &DueBalance) -> Result<()> {
        self.engine.finish_balance(run).await
    }
}

/// What nodes sharing the database need from it.
impl Store {
    /// Subscribes to the changes made through any connection to the database.
    ///
    /// While a subscription is open, reads of the events this node appended last are served
    /// from its memory: what the subscription hears of other nodes' appends and of changes
    /// of leader tells the store when they are no longer the last. A node that serves reads
    /// keeps one open and takes every change from it as it comes.
    ///
    /// # Errors
    ///
    /// Returns an error if the subscription cannot be set up.
    pub async fn changes(&self) -> Result<Changes> {
        Ok(Changes::new(
            self.engine.changes().await?,
            Arc::clone(self.engine.tail()),
        ))
    }

    /// Registers a node, or refreshes its registration.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn register_node(&self, name: &str, host_name: &str, grpc_port: i32, http_port: i32) -> Result<()> {
        self.engine.register_node(name, host_name, grpc_port, http_port).await
    }

    /// Removes a node's registration.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn remove_node(&self, name: &str) -> Result<()> {
        self.engine.remove_node(name).await
    }

    /// Lists the registered nodes ordered by name.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn nodes(&self) -> Result<Vec<NodeRecord>> {
        self.engine.nodes().await
    }

    /// Removes the nodes that did not refresh their registration for `age`, with their
    /// handlers, and the handlers of nodes that are not registered. Returns how many nodes
    /// there were.
    ///
    /// A node that lives after all registers again, and publishes its handlers again.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn forget_nodes(&self, age: Duration) -> Result<u64> {
        self.engine.forget_nodes(age).await
    }

    /// Makes `handlers` the handlers connected to `node`, which other nodes reach at
    /// `endpoint`, and announces it if that changes anything.
    ///
    /// They replace what the node published before, so publishing the same again is safe,
    /// and restores what a database failover lost. No two of them have the same
    /// connection, kind, and name.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn publish_handlers(&self, node: &str, endpoint: &str, handlers: &[HandlerRecord]) -> Result<()> {
        self.engine.publish_handlers(node, endpoint, handlers).await
    }

    /// Returns the handlers connected to the nodes other than `node`, ordered by node,
    /// connection, kind, and name. Those of a node that stopped refreshing its registration
    /// are left out.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn handlers_elsewhere(&self, node: &str) -> Result<Vec<HandlerElsewhere>> {
        self.engine.handlers_elsewhere(node).await
    }

    /// Returns the handlers of `context` connected to any node, ordered by kind, name, and
    /// client. Those of a node that stopped refreshing its registration are left out.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn handlers(&self, context: &str) -> Result<Vec<HandlerElsewhere>> {
        self.engine.handlers(context).await
    }

    /// Returns the leadership of every context, ordered by name.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn context_leaders(&self) -> Result<Vec<ContextLeader>> {
        self.engine.context_leaders().await
    }

    /// Returns the leadership of `context`, or `None` if the context does not exist.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn context_leader(&self, context: &str) -> Result<Option<ContextLeader>> {
        self.engine.context_leader(context).await
    }

    /// Returns the leadership of the context named `name` and of every context of the
    /// replication group named `name`, ordered by context.
    ///
    /// This is what to read after an announcement, which names a context that was created
    /// or deleted, or a group whose leader changed.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn leaders_named(&self, name: &str) -> Result<Vec<ContextLeader>> {
        self.engine.leaders_named(name).await
    }

    /// Removes the records of appends sent on between nodes that are older than `age`, and
    /// returns how many there were.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn prune_append_receipts(&self, age: Duration) -> Result<u64> {
        self.engine.prune_append_receipts(age).await
    }

    /// Returns what is recorded of the command `id` of `context`, and whether the context
    /// accepts commands.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn command(&self, context: &str, id: &str) -> Result<CommandLookup> {
        self.engine.command(context, id).await
    }

    /// Records `answer` as what the command `id` of `context`, a command named `name`, was
    /// answered with. Returns `false`, and records nothing, if the command has an answer
    /// already or the context does not exist: the first answer under an identifier stays.
    /// A record made by the command's append gets its answer.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn record_command(&self, context: &str, id: &str, name: &str, answer: &[u8]) -> Result<bool> {
        self.engine.record_command(context, id, name, answer).await
    }

    /// Removes at most `rows` of the command records that are older than `age`, oldest
    /// first, and returns how many it removed. The record of a command that is still
    /// accepted stays: it is what keeps the command from being handled again.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn prune_commands(&self, age: Duration, rows: i64) -> Result<u64> {
        self.engine.prune_commands(age, rows).await
    }

    /// Has `context` accept commands before they are handled, and give them to handlers
    /// until `deadline` after that; with none, it accepts no more. Returns `false` if the
    /// context does not exist. Commands accepted already keep their deadline.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn set_command_deadline(&self, context: &str, deadline: Option<Duration>) -> Result<bool> {
        self.engine.set_command_deadline(context, deadline).await
    }

    /// Accepts the command `id` of `context`, a command named `name`, for `node`: it is
    /// stored until it ends, and `node` is the one to see it through, under a new hold.
    ///
    /// A command another node has is taken over if that node gave it back or `node` takes it
    /// for gone (see [`Store::claim_commands`]), with what is left of its deadline, or with
    /// `deadline` anew once that has passed. Whether
    /// the command was handled before is not looked at: see [`Store::accepted_command`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownContext`] if the context does not exist, and an error if the
    /// database fails.
    pub async fn accept_command(
        &self,
        node: &str,
        context: &str,
        id: &str,
        name: &str,
        body: &[u8],
        deadline: Duration,
    ) -> Result<Accepted> {
        let accepted = self
            .engine
            .accept_command(node, context, id, name, body, deadline)
            .await?;
        Ok(
            accepted.map_or(Accepted::Elsewhere, |(hold, remaining)| Accepted::Here {
                hold,
                remaining,
            }),
        )
    }

    /// Returns what the holder under `hold` finds of the command `id` of `context`: what is
    /// recorded of it, or else whether the hold stands.
    ///
    /// A node asks before it gives the command to a handler, and only after it accepted or
    /// claimed the command: whoever had it before may have recorded it until then.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn accepted_command(&self, context: &str, id: &str, hold: i64) -> Result<AcceptedState> {
        self.engine.accepted_command(context, id, hold).await
    }

    /// Records `answer` as what the accepted command `id` of `context`, a command named
    /// `name`, was answered with, as [`Store::record_command`] does, and ends the command,
    /// whoever has it. Both or neither: the command is never neither accepted nor recorded.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn finish_command(&self, context: &str, id: &str, name: &str, answer: &[u8]) -> Result<()> {
        self.engine.finish_command(context, id, name, answer).await
    }

    /// Ends the accepted command `id` of `context` without a record, if `hold` stands or
    /// was given back and not taken since. The command may be accepted anew.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn end_command(&self, context: &str, id: &str, hold: i64) -> Result<()> {
        self.engine.end_command(context, id, hold).await
    }

    /// Returns the accepted commands `node` has, each with the hold it has it under.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn held_commands(&self, node: &str) -> Result<Vec<HeldCommand>> {
        self.engine.held_commands(node).await
    }

    /// Counts the accepted commands that have not ended, by context and name, in that order.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn accepted_command_counts(&self) -> Result<Vec<AcceptedCount>> {
        self.engine.accepted_command_counts().await
    }

    /// Returns the accepted commands of `context` that have not ended: how many there are of
    /// each name, and the `limit` oldest.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownContext`] if the context does not exist, or an error if the
    /// database fails.
    pub async fn open_commands(&self, context: &str, limit: i64) -> Result<OpenCommands> {
        self.engine.open_commands(context, limit).await
    }

    /// Gives back every accepted command `node` has, for another node to claim.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn release_commands(&self, node: &str) -> Result<()> {
        self.engine.release_commands(node).await
    }

    /// Gives back the accepted command `id` of `context` if `hold` stands.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn release_command(&self, context: &str, id: &str, hold: i64) -> Result<()> {
        self.engine.release_command(context, id, hold).await
    }

    /// Gives `node` at most `limit` of the accepted commands that no living node has, are
    /// not past their deadline, and are for one of `handlers`, each a context and the name
    /// of a command, each under a new hold. Oldest first.
    ///
    /// A node lives while its registration is refreshed, and `node` can tell only once it
    /// refreshed its own for 10 seconds without a gap: when the database was away, every
    /// registration is old, and the others are still at their commands.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn claim_commands(
        &self,
        node: &str,
        handlers: &[(String, String)],
        limit: i64,
    ) -> Result<Vec<AcceptedCommand>> {
        self.engine.claim_commands(node, handlers, limit).await
    }

    /// Removes at most `rows` of the accepted commands that are past their deadline and that
    /// no living node has, as `node` can tell (see [`Store::claim_commands`]), and returns how
    /// many it removed. What a living node has is its
    /// own to end: a handler may still be at it.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn prune_accepted_commands(&self, node: &str, rows: i64) -> Result<u64> {
        self.engine.prune_accepted_commands(node, rows).await
    }

    /// Opens the session `node` takes its group locks on, and with it takes the name: while the
    /// session is open, no other node gets one under that name.
    ///
    /// `timeout` is how long the session may go unanswered before the database ends it and
    /// releases its locks: a node that vanished without closing its session is replaced
    /// that much later. It is rounded up to whole seconds. An engine in this process, which
    /// is the only one using the database, cannot lose the session that way, and needs no
    /// timeout.
    ///
    /// # Errors
    ///
    /// Returns [`Error::NameTaken`] if another node has the name, or had it and the database has
    /// not ended its session yet, [`Error::EarlierSession`] if that session is one this store
    /// opened, and another error if the database is unreachable.
    pub async fn leader_session(&self, node: &str, timeout: Duration) -> Result<LeaderSession> {
        let locks = self.engine.leader_session(node, timeout).await?;
        Ok(LeaderSession::new(locks, node))
    }
}

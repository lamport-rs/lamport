//! The storage of a Lamport node.
//!
//! [`Store`] is the single entry point. It holds the contexts with their events, snapshots and subscriptions, in one
//! of two database engines: PostgreSQL for every deployment, and Turso, inside the process, for development.
//! [`Database`] selects the engine. Once a store is open, both engines behave the same.

mod append;
mod changes;
mod database;
mod engine;
mod events;
mod histories;
mod memory;
mod page;
mod postgres;
mod snapshots;
mod subscriptions;
mod tail;
mod turso;

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use lamport_telemetry::trace::Span;
use lamport_telemetry::{Timer, names};

use crate::engine::Engine;

pub use crate::append::AppendListener;
pub use crate::changes::{Change, Changes};
pub use crate::database::{Database, Password, PostgresServer, Tls, TlsMode};
pub use crate::events::{
    Append, Appended, Condition, Criterion, Durability, EventPage, NewEvent, PageQuery, Reclaimed, StoreSettings,
    StoredEvent, Tag,
};
pub use crate::postgres::schema::Schema;
pub use crate::snapshots::{FoundSnapshot, Snapshot};
pub use crate::subscriptions::{
    Behind, Generation, NewSubscription, Progress, Segment, Subscription, SubscriptionChange,
};

/// A failure inside the database engine, as the engine described it.
#[derive(Debug)]
pub struct DatabaseError(Box<dyn std::error::Error + Send + Sync>);

impl DatabaseError {
    /// Wraps an engine's error.
    pub(crate) fn new(error: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self(Box::new(error))
    }

    /// A failure that the store describes itself.
    pub(crate) fn message(message: impl Into<String>) -> Self {
        Self(message.into().into())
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

/// Failure of a storage operation.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The database rejected or failed the operation.
    #[error(transparent)]
    Database(DatabaseError),
    /// The schema is missing, too old or a different one, or could not be updated.
    #[error(transparent)]
    Schema(DatabaseError),
    /// Another server uses the database.
    #[error("another Lamport server uses the database")]
    DatabaseTaken,
    /// The context doesn't exist, or was deleted.
    #[error("the context {0} doesn't exist")]
    ContextMissing(String),
    /// An event violates the condition of the append. Nothing was stored.
    #[error("an event violates the condition of the append")]
    ConditionNotMet,
    /// The condition starts beyond the head of the context. Nothing was stored.
    #[error("the condition starts at {position}, beyond the head {head} of the context")]
    ConditionBeyondHead {
        /// Position of the condition.
        position: i64,
        /// Head of the context.
        head: i64,
    },
    /// The position of a snapshot or a subscription is beyond the head of the context. Nothing was stored.
    #[error("the position {position} is beyond the head {head} of the context")]
    PositionBeyondHead {
        /// The position.
        position: i64,
        /// Head of the context.
        head: i64,
    },
    /// Too many appends and snapshots wait for the database. Nothing was stored.
    #[error("too many appends and snapshots wait for the database")]
    TooManyWaiting,
    /// The transaction of the append failed, which can have contained other appends.
    #[error(transparent)]
    SharedTransaction(Arc<Error>),
}

impl Error {
    /// Whether the database was unreachable, or went away during the operation.
    ///
    /// The operation may have been carried out, and is worth another try. Never true for Turso, which runs in
    /// this process.
    #[must_use]
    pub fn is_database_away(&self) -> bool {
        match self {
            Self::Database(error) => error.0.downcast_ref().is_some_and(postgres::is_away),
            Self::SharedTransaction(error) => error.is_database_away(),
            Self::Schema(_)
            | Self::DatabaseTaken
            | Self::ContextMissing(_)
            | Self::ConditionNotMet
            | Self::ConditionBeyondHead { .. }
            | Self::PositionBeyondHead { .. }
            | Self::TooManyWaiting => false,
        }
    }
}

/// Result of a storage operation.
pub type Result<T> = std::result::Result<T, Error>;

/// Measures an operation on the database until the result is dropped, also as a part of the current call.
fn measure(operation: &'static str) -> (Timer, Option<Span>) {
    (time(operation), Span::begin(DATABASE, operation))
}

/// The kind of the spans of operations on the database.
const DATABASE: &str = "database";

fn time(operation: &'static str) -> Timer {
    Timer::start(metrics::histogram!(names::DATABASE_OPERATION_DURATION, "operation" => operation))
}

/// Handle to the database. Cloning is cheap and shares the connections.
#[derive(Debug, Clone)]
pub struct Store {
    engine: Arc<dyn Engine>,
}

impl Store {
    /// Opens the store, which works with `settings`.
    ///
    /// A new database has no context. On PostgreSQL, [`Schema::update`] has to create its schema first. Only one server
    /// can use a database at a time. On PostgreSQL, this waits up to 20 seconds for another one to end.
    ///
    /// # Errors
    ///
    /// Returns [`Error::DatabaseTaken`] if another server uses the PostgreSQL database, and [`Error::Schema`] if this
    /// version can't use the schema. Also returns an error if the database is unreachable or refuses the user, its
    /// password command fails, or its file can't be opened or is open in another process.
    pub async fn open(database: &Database, settings: StoreSettings) -> Result<Self> {
        let engine: Arc<dyn Engine> = match database {
            Database::Postgres(server) => {
                Arc::new(postgres::Postgres::connect(server, settings, postgres::sign_in::RENEWAL).await?)
            }
            Database::Embedded { path } => Arc::new(turso::Turso::open(path.as_deref(), settings).await?),
        };
        Ok(Self { engine })
    }

    /// Waits until another server has taken the database, and doesn't return before.
    ///
    /// This happens only after this server lost its connection to PostgreSQL. What both store in the meantime is correct.
    pub async fn replaced(&self) {
        self.engine.replaced().await;
    }

    /// Creates a context. Returns `false` if it exists already.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn create_context(&self, name: &str) -> Result<bool> {
        let _timer = measure("create_context");
        self.engine.create_context(name).await
    }

    /// Deletes a context. Returns `false` if it did not exist.
    ///
    /// Every subscription to the changes receives [`Change::Deleted`]. The name can be used for a new context at
    /// once. On PostgreSQL, everything that it stored stays until [`Self::reclaim`] removes it, but no call
    /// returns it.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn delete_context(&self, name: &str) -> Result<bool> {
        let _timer = measure("delete_context");
        let deleted = self.engine.delete_context(name).await;
        self.engine.memory().forget(name);
        deleted
    }

    /// Returns whether a context exists.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn has_context(&self, name: &str) -> Result<bool> {
        let _timer = measure("has_context");
        self.engine.has_context(name).await
    }

    /// Lists the names of all contexts, in the order of their bytes.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn contexts(&self) -> Result<Vec<String>> {
        let _timer = measure("contexts");
        self.engine.contexts().await
    }

    /// Removes up to `rows` rows that deleted contexts stored, in one transaction.
    ///
    /// Call it until it returns [`Reclaimed::Nothing`]. Several nodes can call it at once, and work on different
    /// contexts. On Turso, a deletion removes everything by itself.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn reclaim(&self, rows: i64) -> Result<Reclaimed> {
        let _timer = measure("reclaim");
        self.engine.reclaim(rows).await
    }

    /// Records as metrics how many bytes of events are in memory.
    pub fn report_memory(&self) {
        self.engine.memory().report();
    }

    /// Calls `listener` whenever events are stored. Only the first listener of a store is called.
    pub fn listen(&self, listener: Arc<dyn AppendListener>) {
        self.engine.listen(listener);
    }

    /// Appends events to a context, and returns their positions.
    ///
    /// Concurrent appends to a context share a transaction, and each passes or fails by itself. An append whose caller
    /// stops waiting is stored or not.
    ///
    /// # Errors
    ///
    /// Returns an error, and stores nothing, if the context doesn't exist, the condition doesn't hold, or too many
    /// appends and snapshots wait. If the database fails, the events can be stored.
    pub async fn append(&self, context: &str, append: Append) -> Result<Appended> {
        self.engine.append(context, append).await
    }

    /// Removes the receipts of appends that were stored at least `age` ago, and returns their number.
    ///
    /// A later append with the write identifier of one of them is stored again.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn remove_receipts(&self, age: Duration) -> Result<u64> {
        let _timer = measure("remove_receipts");
        self.engine.remove_receipts(age).await
    }

    /// Reads a page of events.
    ///
    /// A page ends at the limit of `query` or at 4 MiB, whichever comes first. A larger event is a page of its own.
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist, was deleted since the page that `query` continues, or the
    /// database fails.
    pub async fn read(&self, context: &str, query: PageQuery<'_>) -> Result<EventPage> {
        let _timer = measure("read");
        self.engine.read(context, query).await
    }

    /// Reads a page as [`Self::read`] does, for someone who can read the same criteria again.
    ///
    /// On PostgreSQL, events that an earlier call returned for one of the criteria can come from memory. The database
    /// then returns only later events, and a checksum that shows that it has not lost the others. Events are kept while
    /// a subscription to the [changes](Self::changes) is open, if each criterion has a tag, for pages with the oldest
    /// event first.
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist, was deleted since the page that `query` continues, or the
    /// database fails.
    pub async fn read_cached(&self, context: &str, query: PageQuery<'_>) -> Result<EventPage> {
        let _timer = measure("read_cached");
        self.engine.read_cached(context, query).await
    }

    /// Reads a page as [`Self::read`] does, for someone who follows the context and continues from another page.
    ///
    /// New events can come from memory. They are there while the listener of this store says that the context is
    /// followed, and a subscription to the [changes](Self::changes) is open. The page then has every event of which the
    /// listener was told, and can lack one that was stored just now.
    ///
    /// After the database lost commits, the page can have lost events until the subscription ends.
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist, was deleted since the page that `query` continues, or the
    /// database fails.
    pub async fn read_next(&self, context: &str, query: PageQuery<'_>) -> Result<EventPage> {
        let page = self.engine.memory().tail.read(context, query);
        // The first page always comes from the database.
        if query.context_id.is_some() {
            memory::looked_up("new_events", page.is_some());
        }
        if let Some(page) = page {
            return Ok(page);
        }
        let page = self.read(context, query).await?;
        if query.context_id.is_some() && page.head < query.from {
            // The page before this one ended above the head, so the database has lost commits.
            self.engine.memory().forget(context);
        }
        Ok(page)
    }

    /// Returns the position that the next event of a context receives.
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist or the database fails.
    pub async fn head(&self, context: &str) -> Result<i64> {
        let _timer = measure("head");
        self.engine.head(context).await
    }

    /// Returns the position of the last event that is not after `timestamp`, in milliseconds since the Unix epoch.
    ///
    /// Of these events, it is the one with the latest timestamp, and the highest position among equal timestamps. If no
    /// event is after `timestamp`, returns the head. If every event is, returns 0.
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist or the database fails.
    pub async fn position_at(&self, context: &str, timestamp: i64) -> Result<i64> {
        let _timer = measure("position_at");
        self.engine.position_at(context, timestamp).await
    }

    /// Stores the snapshot of `key`, in place of the one that is there. Returns `false`, and stores nothing, if that one
    /// has a higher position.
    ///
    /// # Errors
    ///
    /// Returns an error, and stores nothing, if the context doesn't exist, the position is beyond its head, or too many
    /// appends and snapshots wait. If the database fails, the snapshot can be stored.
    pub async fn store_snapshot(&self, context: &str, key: &[u8], snapshot: Snapshot) -> Result<bool> {
        let _timer = measure("store_snapshot");
        self.engine.store_snapshot(context, key, snapshot).await
    }

    /// Deletes the snapshot of `key`, if there is one.
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist or the database fails.
    pub async fn delete_snapshot(&self, context: &str, key: &[u8]) -> Result<()> {
        let _timer = measure("delete_snapshot");
        self.engine.delete_snapshot(context, key).await
    }

    /// Finds the snapshot of `key`, if it has this `version` and its position is at most `last`.
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist or the database fails.
    pub async fn snapshot(&self, context: &str, key: &[u8], version: &str, last: i64) -> Result<FoundSnapshot> {
        let _timer = measure("snapshot");
        self.engine.snapshot(context, key, version, last).await
    }

    /// Creates a subscription, unless the name exists. Returns whether it did, and the subscription as it is stored.
    ///
    /// # Errors
    ///
    /// Returns an error, and stores nothing, if the context doesn't exist, or if the name doesn't exist and the
    /// position is beyond the head. If the database fails, the subscription can be stored.
    pub async fn create_subscription(&self, context: &str, new: NewSubscription<'_>) -> Result<(bool, Subscription)> {
        let _timer = measure("create_subscription");
        self.engine.create_subscription(context, new).await
    }

    /// Lists the names of the subscriptions of a context, in the order of their bytes.
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist or the database fails.
    pub async fn subscriptions(&self, context: &str) -> Result<Vec<String>> {
        let _timer = measure("subscriptions");
        self.engine.subscriptions(context).await
    }

    /// Returns how far each segment of every subscription is behind.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn subscriptions_behind(&self) -> Result<Vec<Behind>> {
        let _timer = measure("subscriptions_behind");
        self.engine.subscriptions_behind().await
    }

    /// Returns the subscription `name`, if it exists.
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist or the database fails.
    pub async fn subscription(&self, context: &str, name: &str) -> Result<Option<Subscription>> {
        let _timer = measure("subscription");
        self.engine.subscription(context, name).await
    }

    /// Changes the subscription `name` if its selection is the expected one. Returns whether it is, and the
    /// subscription as it is stored then. Returns `None` if it doesn't exist.
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist or the database fails.
    pub async fn change_subscription(
        &self,
        context: &str,
        name: &str,
        change: SubscriptionChange<'_>,
    ) -> Result<Option<(bool, Subscription)>> {
        let _timer = measure("change_subscription");
        self.engine.change_subscription(context, name, change).await
    }

    /// Sets all segments of the subscription `name` to `position`, without a failure. Returns `false` if it
    /// doesn't exist.
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist, the position is beyond its head, or the database fails.
    pub async fn reset_subscription(&self, context: &str, name: &str, position: i64) -> Result<bool> {
        let _timer = measure("reset_subscription");
        self.engine.reset_subscription(context, name, position).await
    }

    /// Pauses the subscription `name`, or resumes it. Returns `false` if it doesn't exist.
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist or the database fails.
    pub async fn pause_subscription(&self, context: &str, name: &str, paused: bool) -> Result<bool> {
        let _timer = measure("pause_subscription");
        self.engine.pause_subscription(context, name, paused).await
    }

    /// Deletes the subscription `name` with its segments. Returns `false` if it didn't exist.
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist or the database fails.
    pub async fn delete_subscription(&self, context: &str, name: &str) -> Result<bool> {
        let _timer = measure("delete_subscription");
        self.engine.delete_subscription(context, name).await
    }

    /// Returns what the delivery of the subscription `name` depends on, if it exists.
    ///
    /// Waits for a change of the subscription that is under way, also if its caller is gone, and then returns what it
    /// has changed.
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist or the database fails.
    pub async fn progress(&self, context: &str, name: &str) -> Result<Option<Progress>> {
        let _timer = measure("progress");
        self.engine.progress(context, name).await
    }

    /// Stores that every event of a segment below a position is done, for each of `positions`, and removes the failures
    /// of these segments. A position that isn't higher than the stored one changes nothing.
    ///
    /// `read` is how far the events of these segments were read, and no position is above it. Returns `false`, and
    /// stores nothing, if the subscription `name` isn't of `generation` any more, or `read` is beyond the head: the
    /// database has lost commits then, and other events can get the positions of those that were read.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails. The positions can be stored then.
    pub async fn confirm(
        &self,
        context: &str,
        name: &str,
        generation: Generation,
        read: i64,
        positions: &[(i32, i64)],
    ) -> Result<bool> {
        let _timer = measure("confirm");
        let stored = self.engine.confirm(context, name, generation, read, positions).await?;
        if !stored {
            self.engine.memory().forget(context);
        }
        Ok(stored)
    }

    /// Stores why a consumer can't handle the next event of `segment`. Returns `false`, and stores nothing, if the
    /// subscription `name` isn't of `generation` any more.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails. The failure can be stored then.
    pub async fn report_failure(
        &self,
        context: &str,
        name: &str,
        generation: Generation,
        segment: i32,
        failure: &str,
    ) -> Result<bool> {
        let _timer = measure("report_failure");
        self.engine
            .report_failure(context, name, generation, segment, failure)
            .await
    }

    /// Subscribes to the deletions of contexts, by any node that shares the database.
    ///
    /// On PostgreSQL, the subscription also detects that the host of the database vanished. Statements that wait
    /// for that host then fail, and later ones use new connections. Without an open subscription, they can wait
    /// without end.
    ///
    /// # Errors
    ///
    /// Returns an error if the database doesn't accept the subscription within 10 seconds, or within 45 seconds if it
    /// refuses the password and the password command runs.
    pub async fn changes(&self) -> Result<Changes> {
        let changes = self.engine.changes().await?;
        Ok(changes.with(self.engine.memory().listen()))
    }
}

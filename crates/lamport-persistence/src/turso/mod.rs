//! The Turso engine: the database of a development environment, in the process.
//!
//! One node uses it, and one connection: every operation takes the connection, and a
//! transaction keeps it until it ends, so transactions run one at a time. That is what
//! orders appends, as the lock of the context row does on PostgreSQL. Notifications are a
//! channel, delivered when the transaction that made them commits, and the leader locks
//! are a set the process holds.

mod cluster;
mod commands;
mod dcb;
mod leadership;
mod processors;
mod sql;
mod streams;

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex as SyncMutex};
use std::time::{SystemTime, UNIX_EPOCH};

use ::turso::Connection;
use async_trait::async_trait;
use tokio::sync::{Mutex, MutexGuard, broadcast};

use crate::append::{self, Appends, Batch, Durability, Failure, Locked, Room, Write, Written};
use crate::cluster::Heard;
use crate::engine::{Contexts, Engine, Health, from_millis};
use crate::tail::Tail;
use crate::turso::sql::{Rows, Sql};
use crate::{Change, ContextHead, ContextSummary, DatabaseError, Error, Reclaimed, Result};

impl From<::turso::Error> for Error {
    fn from(error: ::turso::Error) -> Self {
        Self::Database(DatabaseError::new(error))
    }
}

/// Version of the schema in `schema.sql`.
const SCHEMA_VERSION: i64 = 1;

/// Changes sent but not yet received after which a subscriber is told it missed some.
const CHANGE_BUFFER: usize = 4096;

/// The database and what the process keeps beside it.
#[derive(Debug)]
pub(crate) struct Db {
    connection: Mutex<Connection>,
    /// Set when a transaction ended without commit or rollback, which a cancelled caller
    /// brings about; the next user of the connection rolls it back first.
    abandoned: AtomicBool,
    /// Whether commits are to be confirmed before they are on disk, and whether the
    /// connection was last set accordingly; see [`Db::connection`].
    deferred: AtomicBool,
    deferred_applied: AtomicBool,
    changes: broadcast::Sender<Heard>,
    /// The number the next hold on an accepted command gets. It starts at the time the
    /// database was opened, so that no number of an earlier run comes again.
    holds: AtomicI64,
    /// The replication groups whose lock a leader session of this process holds.
    locks: SyncMutex<std::collections::HashSet<String>>,
    /// The file whose exclusive lock keeps every other process away from a database in a
    /// file, for as long as this one has it open.
    _owner: Option<std::fs::File>,
}

impl Db {
    /// Returns the number of a new hold on an accepted command.
    fn hold(&self) -> i64 {
        self.holds.fetch_add(1, Ordering::Relaxed)
    }

    /// Takes the connection, once whatever an abandoned transaction left is rolled back.
    async fn connection(&self) -> Result<MutexGuard<'_, Connection>> {
        let connection = self.connection.lock().await;
        if self.abandoned.swap(false, Ordering::AcqRel) && !connection.is_autocommit()? {
            connection.execute("ROLLBACK", ()).await?;
        }
        // Set on the connection when asked for, and only outside a transaction: the setting
        // holds for the connection, and so for every write of the process.
        let deferred = self.deferred.load(Ordering::Acquire);
        if deferred != self.deferred_applied.load(Ordering::Acquire) && connection.is_autocommit()? {
            let mode = if deferred { "NORMAL" } else { "FULL" };
            connection.execute(&format!("PRAGMA synchronous = {mode}"), ()).await?;
            self.deferred_applied.store(deferred, Ordering::Release);
        }
        Ok(connection)
    }

    /// Runs a statement on its own and returns how many rows it changed.
    async fn execute(&self, sql: &Sql) -> Result<u64> {
        let connection = self.connection().await?;
        sql::execute(&connection, sql).await
    }

    /// Runs a query on its own and returns its rows.
    async fn query(&self, sql: &Sql) -> Result<Rows> {
        let connection = self.connection().await?;
        sql::query(&connection, sql).await
    }

    /// Begins a transaction, which holds the connection until it ends.
    async fn begin(&self) -> Result<Tx<'_>> {
        let connection = self.connection().await?;
        sql::run(&connection, "BEGIN IMMEDIATE").await?;
        Ok(Tx {
            db: self,
            connection,
            changes: Vec::new(),
            open: true,
        })
    }

    /// Takes the next `count` values of the counter `name` and returns the first.
    async fn take(tx: &Tx<'_>, name: &str, count: i64) -> Result<i64> {
        let rows = tx
            .query(
                Sql::new("UPDATE counters SET value = value + ")
                    .bind(count)
                    .push(" WHERE name = ")
                    .bind(name)
                    .push(" RETURNING value"),
            )
            .await?;
        Ok(rows.one()?.int(0)? - count + 1)
    }
}

/// A transaction. It must end with [`Tx::commit`] or [`Tx::rollback`]; one that is dropped
/// is rolled back by the next user of the connection.
pub(crate) struct Tx<'a> {
    db: &'a Db,
    connection: MutexGuard<'a, Connection>,
    /// What the transaction announces once it commits.
    changes: Vec<Heard>,
    open: bool,
}

impl Tx<'_> {
    async fn execute(&self, sql: &Sql) -> Result<u64> {
        sql::execute(&self.connection, sql).await
    }

    async fn query(&self, sql: &Sql) -> Result<Rows> {
        sql::query(&self.connection, sql).await
    }

    /// Announces `change` when the transaction commits.
    fn notify(&mut self, change: Change) {
        self.changes.push(change.into());
    }

    /// Announces when the transaction commits that it appended to `context`, leaving it at
    /// `head`.
    fn appended(&mut self, context: &str, head: i64) {
        self.changes.push(Heard {
            change: Change::Appended(context.to_owned()),
            head: Some(head),
        });
    }

    async fn commit(mut self) -> Result<()> {
        sql::run(&self.connection, "COMMIT").await?;
        self.open = false;
        for change in std::mem::take(&mut self.changes) {
            // Nobody listening is nobody to tell.
            let _ignored = self.db.changes.send(change);
        }
        Ok(())
    }

    async fn rollback(mut self) -> Result<()> {
        sql::run(&self.connection, "ROLLBACK").await?;
        self.open = false;
        Ok(())
    }
}

impl Drop for Tx<'_> {
    fn drop(&mut self) {
        if self.open {
            self.db.abandoned.store(true, Ordering::Release);
        }
    }
}

/// Seconds since the Unix epoch, as the schema keeps times.
fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_secs_f64())
}

/// The Turso engine. Cloning is cheap and shares the database.
#[derive(Debug, Clone)]
pub(crate) struct Turso {
    db: Arc<Db>,
    appends: Appends<Writer>,
    /// The last events appended to each context.
    tail: Arc<Tail>,
    /// What the appends that wait may take.
    room: Arc<Room>,
}

impl Turso {
    /// Opens the database in the file at `path`, or in memory, and brings the schema up to
    /// date.
    pub(crate) async fn open(path: Option<&Path>) -> Result<Self> {
        let location = match path {
            Some(path) => path
                .to_str()
                .ok_or_else(|| Error::Database(DatabaseError::message("the database path is not UTF-8")))?,
            None => ":memory:",
        };
        let owner = path.map(own).transpose()?;
        let database = ::turso::Builder::new_local(location).build().await?;
        let connection = database.connect()?;
        migrate(&connection).await?;
        let db = Arc::new(Db {
            connection: Mutex::new(connection),
            abandoned: AtomicBool::new(false),
            deferred: AtomicBool::new(false),
            deferred_applied: AtomicBool::new(false),
            changes: broadcast::channel(CHANGE_BUFFER).0,
            #[expect(clippy::cast_possible_truncation, reason = "microseconds since the epoch fit")]
            holds: AtomicI64::new((now() * 1e6) as i64),
            locks: SyncMutex::default(),
            _owner: owner,
        });
        let tail = Arc::new(Tail::default());
        let room = Arc::new(Room::default());
        Ok(Self {
            appends: Appends::new(Writer { db: Arc::clone(&db) }, Arc::clone(&tail), Arc::clone(&room)),
            tail,
            room,
            db,
        })
    }
}

/// Takes the exclusive lock of the file beside the database at `path`, which every process
/// that opens the database takes first. A development server is one process: a second one on
/// the same database would be a second node, which this engine does not have.
fn own(path: &Path) -> Result<std::fs::File> {
    let mut name = path.as_os_str().to_owned();
    name.push(".lock");
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&name)
        .map_err(|error| Error::Database(DatabaseError::new(error)))?;
    file.try_lock().map_err(|error| {
        Error::Database(DatabaseError::message(&format!(
            "the database {} is open in another process ({error}); a development server shares it with none",
            path.display()
        )))
    })?;
    Ok(file)
}

/// Creates the schema in a database that has none. The schema is the one in `schema.sql`,
/// as it is: there are no steps from earlier schemas.
async fn migrate(connection: &Connection) -> Result<()> {
    connection
        .execute(
            "CREATE TABLE IF NOT EXISTS lamport_schema (version INTEGER NOT NULL)",
            (),
        )
        .await?;
    let version = sql::query(connection, &Sql::new("SELECT MAX(version) FROM lamport_schema"))
        .await?
        .one()?
        .opt_int(0)?
        .unwrap_or(0);
    if version < SCHEMA_VERSION {
        connection.execute("BEGIN IMMEDIATE", ()).await?;
        connection.execute_batch(include_str!("schema.sql")).await?;
        connection
            .execute("INSERT INTO lamport_schema (version) VALUES (?1)", [SCHEMA_VERSION])
            .await?;
        connection.execute("COMMIT", ()).await?;
    }
    Ok(())
}

impl Engine for Turso {
    /// The setting is the database's, as one process holds it: with `Deferred`, every
    /// commit is confirmed once it is in the write-ahead log (`PRAGMA synchronous = NORMAL`),
    /// and a crash of the machine, not of the process, can lose the last ones.
    fn with_durability(&self, durability: Durability) -> Arc<dyn Engine> {
        self.db
            .deferred
            .store(durability == Durability::Deferred, Ordering::Release);
        Arc::new(self.clone())
    }

    fn replicated(&self) -> bool {
        false
    }

    fn reader(&self) -> Arc<dyn Engine> {
        Arc::new(self.clone())
    }

    fn tail(&self) -> &Arc<Tail> {
        &self.tail
    }

    fn room(&self) -> &Arc<Room> {
        &self.room
    }

    fn pool_usage(&self) -> (u32, u32) {
        if self.db.connection.try_lock().is_ok() {
            (0, 1)
        } else {
            (1, 0)
        }
    }
}

#[async_trait]
impl Health for Turso {
    async fn ping(&self) -> Result<()> {
        // The database is in this process: it answers whenever the process does.
        Ok(())
    }

    async fn ping_replica(&self) -> Option<Result<()>> {
        None
    }
}

#[async_trait]
impl Contexts for Turso {
    async fn create_context_in(&self, name: &str, group: &str) -> Result<bool> {
        let mut tx = self.db.begin().await?;
        let new = Db::take(&tx, "epoch", 1).await?;
        tx.execute(
            Sql::new("INSERT INTO replication_groups (name, epoch) VALUES (")
                .bind(group)
                .push(", ")
                .bind(new)
                .push(") ON CONFLICT DO NOTHING"),
        )
        .await?;
        let epoch = tx
            .query(Sql::new("SELECT epoch FROM replication_groups WHERE name = ").bind(group))
            .await?
            .one()?
            .int(0)?;
        let created = tx
            .execute(
                Sql::new("INSERT INTO contexts (name, replication_group, leader_epoch) VALUES (")
                    .bind(name)
                    .push(", ")
                    .bind(group)
                    .push(", ")
                    .bind(epoch)
                    .push(") ON CONFLICT DO NOTHING"),
            )
            .await?;
        if created == 0 {
            // Nothing is kept, a group made for the context included.
            tx.rollback().await?;
            return Ok(false);
        }
        tx.notify(Change::Created(name.to_owned()));
        tx.commit().await?;
        Ok(true)
    }

    async fn delete_context(&self, name: &str) -> Result<bool> {
        let mut tx = self.db.begin().await?;
        let group = tx
            .query(Sql::new("SELECT replication_group FROM contexts WHERE name = ").bind(name))
            .await?
            .first()
            .map(|row| row.text(0))
            .transpose()?;
        // What belongs to the context goes with it.
        for table in [
            "dcb_tags",
            "dcb_events",
            "dcb_snapshots",
            "append_receipts",
            "commands",
            "accepted_commands",
            "persistent_streams",
            "persistent_stream_connections",
            "persistent_stream_segments",
            "processor_balancing",
        ] {
            tx.execute(Sql::new(&format!("DELETE FROM {table} WHERE context = ")).bind(name))
                .await?;
        }
        let deleted = tx
            .execute(Sql::new("DELETE FROM contexts WHERE name = ").bind(name))
            .await?;
        if let Some(group) = group {
            tx.execute(
                Sql::new("DELETE FROM replication_groups WHERE name = ")
                    .bind(group.as_str())
                    .push(" AND NOT EXISTS (SELECT 1 FROM contexts WHERE replication_group = ")
                    .bind(group.as_str())
                    .push(")"),
            )
            .await?;
        }
        tx.notify(Change::Deleted(name.to_owned()));
        tx.commit().await?;
        Ok(deleted == 1)
    }

    /// A development server's contexts are small and its database is its own, so what a
    /// context stored goes in the transaction that deletes it, and there is never anything
    /// left to reclaim.
    async fn reclaim(&self, _rows: i64) -> Result<Reclaimed> {
        Ok(Reclaimed::Nothing)
    }

    async fn contexts(&self) -> Result<Vec<String>> {
        self.db
            .query(&Sql::new("SELECT name FROM contexts ORDER BY name"))
            .await?
            .iter()
            .map(|row| row.text(0))
            .collect()
    }

    async fn context_summaries(&self) -> Result<Vec<ContextSummary>> {
        self.db
            .query(&Sql::new(
                "SELECT c.name, c.replication_group, c.next_token, \
                 (SELECT COUNT(*) FROM dcb_snapshots s WHERE s.context = c.name), c.command_deadline_ms \
                 FROM contexts c ORDER BY c.name",
            ))
            .await?
            .iter()
            .map(|row| {
                Ok(ContextSummary {
                    name: row.text(0)?,
                    group: row.text(1)?,
                    events: row.int(2)?,
                    snapshots: row.int(3)?,
                    command_deadline: row.opt_int(4)?.map(from_millis),
                })
            })
            .collect()
    }

    async fn next_position(&self, context: &str) -> Result<i64> {
        self.db
            .query(Sql::new("SELECT next_token FROM contexts WHERE name = ").bind(context))
            .await?
            .first()
            .ok_or_else(|| Error::UnknownContext(context.to_owned()))?
            .int(0)
    }

    async fn heads(&self, contexts: &[String]) -> Result<Vec<ContextHead>> {
        if contexts.is_empty() {
            return Ok(Vec::new());
        }
        self.db
            .query(
                Sql::new("SELECT name, next_token FROM contexts WHERE name IN (")
                    .bind_all(contexts.iter().map(String::as_str))
                    .push(")"),
            )
            .await?
            .iter()
            .map(|row| {
                Ok(ContextHead {
                    name: row.text(0)?,
                    id: 0,
                    position: row.int(1)?,
                })
            })
            .collect()
    }
}

/// Writes appends to the Turso database.
#[derive(Debug)]
pub(crate) struct Writer {
    db: Arc<Db>,
}

#[async_trait]
impl Batch for Writer {
    const IN_PROCESS: bool = true;

    #[tracing::instrument(name = "store.append_together", skip_all, fields(context, writes = writes.len()))]
    async fn write_together<'a>(
        &self,
        context: &str,
        writes: &[&'a Write],
    ) -> std::result::Result<Written<'a>, Failure> {
        let before = Failure::BeforeCommit;
        let mut tx = self.db.begin().await.map_err(before)?;
        let locked = tx
            .query(Sql::new("SELECT next_token, leader_epoch FROM contexts WHERE name = ").bind(context))
            .await
            .map_err(before)?;
        let Some(locked) = locked.first() else {
            tx.rollback().await.map_err(before)?;
            return Ok(Written::outcomes(
                writes
                    .iter()
                    .map(|_| Err(Error::UnknownContext(context.to_owned())))
                    .collect(),
            ));
        };
        let locked = Locked {
            // As `heads` says.
            id: 0,
            next_token: locked.int(0).map_err(before)?,
            leader_epoch: locked.int(1).map_err(before)?,
            // The database is this process's, and goes back with what it remembers.
            revision: 0,
        };
        let receipts = dcb::written_before(&tx, context, writes).await.map_err(before)?;
        let answers = dcb::conditions_violated(&tx, context, &append::conditions(writes))
            .await
            .map_err(before)?;
        let violated = append::stored_violations(writes, answers);
        let held = append::Before {
            receipts,
            commands: dcb::recorded_commands(&tx, context, writes).await.map_err(before)?,
        };
        let decision = append::decide(context, locked, held, &violated, writes);
        if !decision.stores {
            tx.rollback().await.map_err(before)?;
            return Ok(Written::outcomes(decision.outcomes));
        }
        dcb::store(&tx, context, &decision).await.map_err(before)?;
        tx.appended(context, decision.next);
        tx.commit().await.map_err(Failure::Commit)?;
        Ok(Written::stored(locked, decision))
    }
}

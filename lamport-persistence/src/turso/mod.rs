//! The Turso engine: the database of a development server, inside the process.
//!
//! One node uses it, over one connection that runs one statement at a time. Notifications are a channel of the
//! process.

mod events;
mod snapshots;
mod sql;
mod subscriptions;

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use ::turso::Connection;
use async_trait::async_trait;
use tokio::sync::broadcast::{self, error::RecvError};
use tokio::sync::{Mutex, MutexGuard};

use crate::append::Appends;
use crate::changes::ChangeFeed;
use crate::engine::{Contexts, Notifications, Ownership};
use crate::turso::sql::Sql;
use crate::{AppendSettings, Change, Changes, DatabaseError, Durability, Error, Reclaimed, Result};

impl From<::turso::Error> for Error {
    fn from(error: ::turso::Error) -> Self {
        Self::Database(DatabaseError::new(error))
    }
}

/// Version of the schema in `schema.sql`. Databases with lower versions exist, from before the first release.
const SCHEMA_VERSION: i64 = 6;

/// Number of changes that a subscriber can be behind before its subscription ends.
const CHANGE_BUFFER: usize = 4096;

/// The database, with its one connection.
#[derive(Debug)]
struct Db {
    connection: Mutex<Connection>,
    /// Holds the exclusive lock of a database file for as long as the database is open.
    _owner: Option<File>,
}

impl Db {
    /// Waits for the connection, and rolls back a transaction that its last user left open, because it failed or its
    /// caller left.
    async fn connection(&self) -> Result<MutexGuard<'_, Connection>> {
        let connection = self.connection.lock().await;
        if !connection.is_autocommit()? {
            sql::run(&connection, "ROLLBACK").await?;
        }
        Ok(connection)
    }

    /// Starts a transaction, which has to end with `COMMIT`. Otherwise it is rolled back.
    async fn begin(&self) -> Result<MutexGuard<'_, Connection>> {
        let connection = self.connection().await?;
        sql::run(&connection, "BEGIN IMMEDIATE").await?;
        Ok(connection)
    }
}

/// The Turso engine.
#[derive(Debug)]
pub(crate) struct Turso {
    db: Arc<Db>,
    appends: Appends<events::Writer>,
    changes: broadcast::Sender<Change>,
}

impl Turso {
    /// Opens the database in the file at `path`, or in memory, and brings its schema up to date.
    pub(crate) async fn open(path: Option<&Path>, appends: AppendSettings) -> Result<Self> {
        let location = match path {
            Some(path) => path
                .to_str()
                .ok_or_else(|| Error::Database(DatabaseError::message("the path of the database is not UTF-8")))?,
            None => ":memory:",
        };
        let owner = path.map(own).transpose()?;
        let connection = ::turso::Builder::new_local(location).build().await?.connect()?;
        migrate(&connection).await?;
        if appends.durability == Durability::Deferred {
            connection.execute("PRAGMA synchronous = NORMAL", ()).await?;
        }
        let db = Arc::new(Db {
            connection: Mutex::new(connection),
            _owner: owner,
        });
        Ok(Self {
            appends: Appends::new(events::Writer(Arc::clone(&db)), appends.waiting_bytes),
            db,
            changes: broadcast::channel(CHANGE_BUFFER).0,
        })
    }
}

/// Takes the exclusive lock of the file beside the database at `path`.
///
/// Every process that opens the database takes the lock first. Two processes would be two nodes, which this engine
/// doesn't support.
fn own(path: &Path) -> Result<File> {
    let mut name = path.as_os_str().to_owned();
    name.push(".lock");
    let failed = |reason: &dyn std::fmt::Display| {
        let message = format!("can't lock the database {}: {reason}", path.display());
        Error::Database(DatabaseError::message(message))
    };
    let file = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&name)
        .map_err(|error| failed(&error))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => Err(failed(&"another process has it open")),
        Err(std::fs::TryLockError::Error(error)) => Err(failed(&error)),
    }
}

/// Creates the schema in an empty database, and refuses one with the schema of another version.
async fn migrate(connection: &Connection) -> Result<()> {
    sql::run(
        connection,
        "CREATE TABLE IF NOT EXISTS lamport_schema (version INTEGER NOT NULL)",
    )
    .await?;
    let found = sql::query(connection, &Sql::new("SELECT version FROM lamport_schema")).await?;
    if let Some(row) = found.first() {
        let version = row.int(0)?;
        if version == SCHEMA_VERSION {
            return Ok(());
        }
        return Err(Error::Migration(DatabaseError::message(format!(
            "the database has the schema version {version}, and this version of Lamport requires {SCHEMA_VERSION}. \
             Use a new database file"
        ))));
    }
    sql::run(connection, "BEGIN IMMEDIATE").await?;
    connection.execute_batch(include_str!("schema.sql")).await?;
    let version = "INSERT INTO lamport_schema (version) VALUES (";
    sql::execute(connection, Sql::new(version).bind(SCHEMA_VERSION).push(")")).await?;
    sql::run(connection, "COMMIT").await
}

#[async_trait]
impl Ownership for Turso {
    /// The lock of the file lasts as long as the process.
    async fn replaced(&self) {
        std::future::pending::<()>().await;
    }
}

#[async_trait]
impl Contexts for Turso {
    async fn create_context(&self, name: &str) -> Result<bool> {
        let connection = self.db.connection().await?;
        let mut insert = Sql::new("INSERT INTO contexts (name) VALUES (");
        let created = sql::execute(&connection, insert.bind(name).push(") ON CONFLICT DO NOTHING")).await?;
        Ok(created == 1)
    }

    async fn delete_context(&self, name: &str) -> Result<bool> {
        let tx = self.db.begin().await?;
        let found = sql::query(&tx, Sql::new("SELECT id FROM contexts WHERE name = ").bind(name)).await?;
        let Some(row) = found.first() else {
            return Ok(false);
        };
        let id = row.int(0)?;
        for table in [
            "event_tags",
            "events",
            "snapshots",
            "subscription_segments",
            "subscriptions",
            "append_receipts",
        ] {
            let mut delete = Sql::new(&format!("DELETE FROM {table} WHERE context_id = "));
            sql::execute(&tx, delete.bind(id)).await?;
        }
        sql::execute(&tx, Sql::new("DELETE FROM contexts WHERE id = ").bind(id)).await?;
        sql::run(&tx, "COMMIT").await?;
        // Under the lock of the connection, so changes are announced in their order. Fails only without a subscriber.
        let _no_subscriber = self.changes.send(Change::Deleted(name.to_owned()));
        Ok(true)
    }

    async fn reclaim(&self, _rows: i64) -> Result<Reclaimed> {
        Ok(Reclaimed::Nothing)
    }

    async fn has_context(&self, name: &str) -> Result<bool> {
        let connection = self.db.connection().await?;
        let found = sql::query(&connection, Sql::new("SELECT 1 FROM contexts WHERE name = ").bind(name)).await?;
        Ok(found.first().is_some())
    }

    async fn contexts(&self) -> Result<Vec<String>> {
        let connection = self.db.connection().await?;
        let rows = sql::query(&connection, &Sql::new("SELECT name FROM contexts ORDER BY name")).await?;
        rows.iter().map(|row| row.text(0)).collect()
    }
}

/// A subscription to the channel of changes.
#[derive(Debug)]
struct Subscription(broadcast::Receiver<Change>);

#[async_trait]
impl ChangeFeed for Subscription {
    async fn next(&mut self) -> Change {
        match self.0.recv().await {
            Ok(change) => change,
            Err(RecvError::Lagged(_) | RecvError::Closed) => Change::Interrupted,
        }
    }
}

#[async_trait]
impl Notifications for Turso {
    async fn changes(&self) -> Result<Changes> {
        Ok(Changes::new(Subscription(self.changes.subscribe())))
    }
}

#[cfg(test)]
mod tests {
    use super::{SCHEMA_VERSION, Turso};
    use crate::turso::sql::{self, Sql};
    use crate::{AppendSettings, Error};

    #[tokio::test]
    async fn a_database_with_the_schema_of_another_version_is_refused() {
        let turso = Turso::open(None, AppendSettings::default()).await.unwrap();
        let connection = turso.db.connection.lock().await;
        super::migrate(&connection).await.unwrap();
        for other in [SCHEMA_VERSION - 1, SCHEMA_VERSION + 1] {
            sql::execute(
                &connection,
                Sql::new("UPDATE lamport_schema SET version = ").bind(other),
            )
            .await
            .unwrap();
            let refused = super::migrate(&connection).await.unwrap_err();
            assert!(matches!(refused, Error::Migration(_)), "{refused}");
            assert!(refused.to_string().contains(&format!("version {other},")), "{refused}");
        }
    }
}

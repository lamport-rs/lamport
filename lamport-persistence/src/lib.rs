//! The storage of a Lamport node.
//!
//! [`Store`] is the single entry point. It holds the contexts, in one of two database engines:
//! PostgreSQL for every deployment, and Turso, inside the process, for development. [`Database`] selects the
//! engine. Once a store is open, both engines behave the same.

mod changes;
mod engine;
mod postgres;
mod turso;

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use crate::engine::Engine;

pub use crate::changes::{Change, Changes};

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
    /// The schema could not be brought up to date.
    #[error(transparent)]
    Migration(DatabaseError),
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
            Self::Migration(_) => false,
        }
    }
}

/// Result of a storage operation.
pub type Result<T> = std::result::Result<T, Error>;

/// Where a store keeps its data, with what the engine needs to reach it.
#[derive(Clone, PartialEq, Eq)]
pub enum Database {
    /// PostgreSQL, for every deployment.
    Postgres {
        /// Connection URL.
        url: String,
        /// Maximum number of connections in the pool. `None` for [`Database::DEFAULT_CONNECTIONS`].
        connections: Option<u32>,
    },
    /// Turso, inside this process, for development.
    Embedded {
        /// The database file, which no other process can open at the same time. `None` keeps the data in memory.
        path: Option<PathBuf>,
    },
}

impl Database {
    /// Maximum number of connections in the pool, unless configured otherwise.
    ///
    /// Few on purpose: excess statements wait in this process instead of competing for the CPU of the database.
    pub const DEFAULT_CONNECTIONS: u32 = 12;
}

impl fmt::Debug for Database {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            // The URL can contain a password.
            Self::Postgres { connections, .. } => f
                .debug_struct("Postgres")
                .field("url", &"<redacted>")
                .field("connections", connections)
                .finish(),
            Self::Embedded { path } => f.debug_struct("Embedded").field("path", path).finish(),
        }
    }
}

/// Handle to the database. Cloning is cheap and shares the connections.
#[derive(Debug, Clone)]
pub struct Store {
    engine: Arc<dyn Engine>,
}

impl Store {
    /// Opens the store and brings its schema up to date.
    ///
    /// A new database has no context.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is unreachable, its URL is invalid, its file can't be opened or is open
    /// in another process, or its schema is not the one of this version.
    pub async fn open(database: &Database) -> Result<Self> {
        let engine: Arc<dyn Engine> = match database {
            Database::Postgres { url, connections } => {
                let connections = connections.unwrap_or(Database::DEFAULT_CONNECTIONS);
                Arc::new(postgres::Postgres::connect(url, connections).await?)
            }
            Database::Embedded { path } => Arc::new(turso::Turso::open(path.as_deref()).await?),
        };
        Ok(Self { engine })
    }

    /// Creates a context. Returns `false` if it exists already.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn create_context(&self, name: &str) -> Result<bool> {
        self.engine.create_context(name).await
    }

    /// Deletes a context. Returns `false` if it did not exist.
    ///
    /// Every subscription to the changes receives [`Change::Deleted`]. The name can be used for a new context at
    /// once.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn delete_context(&self, name: &str) -> Result<bool> {
        self.engine.delete_context(name).await
    }

    /// Lists the names of all contexts, in the order of their bytes.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn contexts(&self) -> Result<Vec<String>> {
        self.engine.contexts().await
    }

    /// Subscribes to the changes made through any connection to the database, by any node.
    ///
    /// On PostgreSQL, the subscription also detects that the host of the database vanished. Statements that wait
    /// for that host then fail, and later ones use new connections. Without an open subscription, they can wait
    /// without end.
    ///
    /// # Errors
    ///
    /// Returns an error if the database doesn't accept the subscription within 10 seconds.
    pub async fn changes(&self) -> Result<Changes> {
        self.engine.changes().await
    }
}

#[cfg(test)]
mod tests {
    use super::Database;

    #[test]
    fn the_url_of_a_database_is_redacted() {
        let database = Database::Postgres {
            url: "postgres://lamport:secret@db/lamport".to_owned(),
            connections: None,
        };
        assert_eq!(
            format!("{database:?}"),
            r#"Postgres { url: "<redacted>", connections: None }"#
        );
    }
}

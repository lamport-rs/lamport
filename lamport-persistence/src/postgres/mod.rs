//! The PostgreSQL engine, for every deployment.
//!
//! Nodes learn of each other's writes through notifications.

mod connections;
mod notifications;

use std::time::Duration;

use async_trait::async_trait;
use sqlx::Executor as _;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPoolOptions};

use crate::engine::Contexts;
use crate::postgres::connections::Connections;
use crate::{DatabaseError, Error, Result};

impl From<sqlx::Error> for Error {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(DatabaseError::new(error))
    }
}

impl From<sqlx::migrate::MigrateError> for Error {
    fn from(error: sqlx::migrate::MigrateError) -> Self {
        Self::Migration(DatabaseError::new(error))
    }
}

/// Whether no PostgreSQL accepted the statement, or it left before its answer.
pub(crate) fn is_away(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed | sqlx::Error::Io(_) | sqlx::Error::Tls(_) => true,
        sqlx::Error::Database(refused) => refused.code().as_deref().is_some_and(is_leaving),
        // A load balancer without a database behind it closes the connection during the request for TLS.
        sqlx::Error::Protocol(unknown) => unknown.starts_with("unexpected response from SSLRequest: 0x00"),
        _ => false,
    }
}

/// Whether PostgreSQL says with `code` that it has no session for the node, or ends the current one.
///
/// Connection failures, a stop, a crash, a start, no connections left, and a standby, which the old primary can
/// be after a failover.
fn is_leaving(code: &str) -> bool {
    code.starts_with("08") || matches!(code, "57P01" | "57P02" | "57P03" | "53300" | "25006")
}

/// How long a pooled connection can be idle and still be used without a check that it is alive.
const TRUSTED_IDLE: Duration = Duration::from_secs(1);

/// How long a connection can take to answer that check.
const ALIVE_TIMEOUT: Duration = Duration::from_secs(2);

/// Pings the database on `connection`, and waits at most `patience` for the answer.
///
/// Nothing else ends the wait for a host that vanished: the connection stays open on this side, and TCP doesn't
/// give up a request that was acknowledged.
async fn alive(connection: &mut PgConnection, patience: Duration) -> sqlx::Result<()> {
    answered_within(patience, sqlx::Connection::ping(connection)).await
}

/// Waits at most `patience` for the `answer` of the database.
async fn answered_within<T>(patience: Duration, answer: impl Future<Output = sqlx::Result<T>>) -> sqlx::Result<T> {
    tokio::time::timeout(patience, answer).await.unwrap_or_else(|_elapsed| {
        let silent = std::io::Error::new(std::io::ErrorKind::TimedOut, "the database does not answer");
        Err(sqlx::Error::Io(silent))
    })
}

/// The settings of every session, so that PostgreSQL ends the session of a node that is gone.
///
/// Without them, a node that vanished or stalled in a transaction keeps its row locks, and its idle sessions use
/// up the connections of the database. PostgreSQL ends a transaction that is idle for 5 seconds, and a session
/// whose node doesn't answer for 40 seconds. That is longer than a node waits for the database, so no session ends
/// while its node still counts on it.
///
/// Set with a statement, because connection poolers drop connection options without an error.
const SESSION_SETTINGS: &str = "\
    SET tcp_keepalives_idle = '10'; \
    SET tcp_keepalives_interval = '10'; \
    SET tcp_keepalives_count = '3'; \
    SET tcp_user_timeout = '30000'; \
    SET idle_in_transaction_session_timeout = '5000'";

/// Configures a pool of at most `connections`.
///
/// A connection is checked before use only if it was idle for longer than [`TRUSTED_IDLE`], because the check
/// costs a round trip. One that doesn't answer is replaced.
fn pool_options(connections: u32) -> PgPoolOptions {
    PgPoolOptions::new()
        .max_connections(connections.max(1))
        .after_connect(|connection, _metadata| {
            Box::pin(async move {
                connection.execute(sqlx::raw_sql(SESSION_SETTINGS)).await?;
                Ok(())
            })
        })
        .test_before_acquire(false)
        .before_acquire(|connection, metadata| {
            Box::pin(async move {
                if metadata.idle_for > TRUSTED_IDLE {
                    alive(connection, ALIVE_TIMEOUT).await?;
                }
                Ok(true)
            })
        })
}

/// The PostgreSQL engine.
#[derive(Debug)]
pub(crate) struct Postgres {
    pool: Connections,
}

impl Postgres {
    /// Connects to the database at `url` and brings its schema up to date.
    pub(crate) async fn connect(url: &str, connections: u32) -> Result<Self> {
        let options: PgConnectOptions = url.parse()?;
        let pool = pool_options(connections).connect_with(options).await?;
        sqlx::migrate!("./migrations").run(&pool).await?;
        Ok(Self {
            pool: Connections::new(pool),
        })
    }
}

#[async_trait]
impl Contexts for Postgres {
    async fn create_context(&self, name: &str) -> Result<bool> {
        let created = sqlx::query("INSERT INTO contexts (name) VALUES ($1) ON CONFLICT DO NOTHING")
            .bind(name)
            .execute(&self.pool)
            .await?;
        Ok(created.rows_affected() == 1)
    }

    async fn delete_context(&self, name: &str) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let deleted = sqlx::query("DELETE FROM contexts WHERE name = $1")
            .bind(name)
            .execute(&mut tx)
            .await?;
        if deleted.rows_affected() == 0 {
            tx.rollback().await?;
            return Ok(false);
        }
        // Delivered to every node when the transaction commits.
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(notifications::DELETED_CHANNEL)
            .bind(name)
            .execute(&mut tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn contexts(&self) -> Result<Vec<String>> {
        // The collation of the database can differ from the order of the bytes, which Turso sorts by.
        let names = sqlx::query_scalar("SELECT name FROM contexts ORDER BY name COLLATE \"C\"")
            .fetch_all(&self.pool)
            .await?;
        Ok(names)
    }
}

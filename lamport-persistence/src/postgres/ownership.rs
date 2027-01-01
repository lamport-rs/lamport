//! The lock that only one server at a time has on a database.
//!
//! It is an advisory lock, which belongs to the session that took it. PostgreSQL releases it when that session ends,
//! however it ends. So the session has a connection of its own outside the pools, whose connections come and go.

use std::time::Duration;

use async_trait::async_trait;
use sqlx::postgres::{PgAdvisoryLock, PgAdvisoryLockGuard, PgConnectOptions, PgConnection};
use sqlx::{Connection as _, Either, Executor as _};
use tokio::time::{Instant, sleep};

use crate::engine::Ownership;
use crate::postgres::connections::Connections;
use crate::postgres::{Postgres, SESSION_SETTINGS, alive, answered_within};

/// The text from which the key of the lock is derived.
const LOCK: &str = "lamport/server";

/// The pause between two uses of the session.
const QUIET: Duration = Duration::from_secs(5);

/// How long the database can take to answer on the session.
const ANSWER: Duration = Duration::from_secs(5);

/// More settings of the session, besides [`SESSION_SETTINGS`].
///
/// PostgreSQL ends the session after 15 seconds without use, which a server that runs never reaches. Otherwise the host
/// of a server that stalled would keep the connection, and the lock, without end. A server waits longer than that for
/// the lock, so it gets the one of a server that is gone, and its own after it lost the connection.
const LOCK_SETTINGS: &str = "SET idle_session_timeout = '15000'; SET lock_timeout = '20000'";

/// How long a server waits for the lock: `lock_timeout` in [`LOCK_SETTINGS`], and the answer.
const PATIENCE: Duration = Duration::from_secs(25);

/// The pause after a failed attempt to open the session again.
const RETRY: Duration = Duration::from_secs(1);

/// The session that has the lock.
#[derive(Debug)]
pub(super) struct Owner(PgConnection);

impl Owner {
    /// Takes the lock. Returns `None` if another server still has it after 20 seconds.
    pub(super) async fn take(options: &PgConnectOptions) -> sqlx::Result<Option<Self>> {
        let settings = format!("{SESSION_SETTINGS}; {LOCK_SETTINGS}");
        let mut connection = answered_within(ANSWER, async {
            let mut connection = PgConnection::connect_with(options).await?;
            connection.execute(sqlx::raw_sql(&settings)).await?;
            Ok(connection)
        })
        .await?;
        let lock = PgAdvisoryLock::new(LOCK);
        // The lock lasts as long as the session, and not only as long as the guard.
        let free = match answered_within(ANSWER, lock.try_acquire(&mut connection)).await? {
            Either::Left(guard) => {
                guard.leak();
                true
            }
            Either::Right(_) => false,
        };
        if free {
            return Ok(Some(Self(connection)));
        }
        tracing::info!(
            name: "store.lock.taken",
            "another server has the lock on the database, waiting up to 20 seconds for it to end",
        );
        let waited = answered_within(PATIENCE, lock.acquire(&mut connection)).await;
        match waited.map(PgAdvisoryLockGuard::leak) {
            Ok(_) => {}
            Err(sqlx::Error::Database(refused)) if refused.code().as_deref() == Some("55P03") => return Ok(None),
            Err(error) => return Err(error),
        }
        Ok(Some(Self(connection)))
    }

    /// Keeps the lock, and takes it again whenever the session was lost. Returns once another server has it.
    pub(super) async fn keep(mut self, pool: Connections) {
        loop {
            let error = self.lost().await;
            tracing::warn!(
                name: "store.lock.lost",
                error = %error,
                "lost the lock on the database with its connection, taking it again",
            );
            self = loop {
                let began = Instant::now();
                match Self::take(&pool.options()).await {
                    Ok(Some(owner)) => break owner,
                    Ok(None) => return,
                    Err(error) if pool.renewed_after(&error, began).await => {}
                    Err(_) => sleep(RETRY).await,
                }
            };
            tracing::info!(name: "store.lock.kept", "took the lock on the database again");
        }
    }

    /// Uses the session until it fails, and returns the failure.
    async fn lost(&mut self) -> sqlx::Error {
        loop {
            sleep(QUIET).await;
            if let Err(error) = alive(&mut self.0, ANSWER).await {
                return error;
            }
        }
    }
}

#[async_trait]
impl Ownership for Postgres {
    async fn replaced(&self) {
        let mut owned = self.owned.clone();
        while owned.changed().await.is_ok() {}
    }
}

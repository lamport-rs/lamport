//! Notifications on PostgreSQL. A transaction sends them with its changes, and PostgreSQL delivers them to every
//! node when it commits.

use std::io::ErrorKind;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgListener, PgPool};
use sqlx::{Acquire as _, Connection as _};
use tokio::time::Instant;

use crate::changes::ChangeFeed;
use crate::engine::Notifications;
use crate::postgres::connections::Connections;
use crate::postgres::{Postgres, alive, answered_within, pool_options};
use crate::{Change, Changes, Result};

/// The channel for deleted contexts. The payload is the name of the context.
pub(super) const DELETED_CHANNEL: &str = "lamport_deleted";

/// How long the subscription receives nothing before it pings the database.
const QUIET: Duration = Duration::from_secs(5);

/// How long the database can take to answer that ping, and to accept a connection.
const ANSWER: Duration = Duration::from_secs(5);

/// The notifications, on a connection of their own.
///
/// The connection only reads, so it wouldn't detect that the host of the database vanished. It pings the database
/// after [`QUIET`], and ends without an answer. The other connections to the same host are given up with it.
#[derive(Debug)]
struct Listener {
    notifications: PgListener,
    /// The other connections to the same host.
    host: Connections,
}

impl Listener {
    /// Waits for the next change.
    async fn received(&mut self) -> sqlx::Result<Change> {
        loop {
            let Ok(received) = tokio::time::timeout(QUIET, self.notifications.try_recv()).await else {
                // A notification that arrives before the answer is kept, and received next.
                alive(self.notifications.acquire().await?, ANSWER).await?;
                continue;
            };
            match received? {
                Some(notification) if notification.channel() == DELETED_CHANNEL => {
                    return Ok(Change::Deleted(notification.payload().to_owned()));
                }
                Some(_) => {}
                // The database closed the connection.
                None => return Ok(Change::Interrupted),
            }
        }
    }
}

#[async_trait]
impl ChangeFeed for Listener {
    async fn next(&mut self) -> Change {
        self.received().await.unwrap_or_else(|error| {
            if is_host_gone(&error) {
                self.host.give_up();
            }
            Change::Interrupted
        })
    }
}

/// Whether `error`, on one connection to a host, means that no other connection to it may ever be answered.
///
/// A host that closes or refuses a connection still runs, and closes the others itself if the database stops.
fn is_host_gone(error: &sqlx::Error) -> bool {
    use ErrorKind::{ConnectionRefused, UnexpectedEof};

    matches!(error, sqlx::Error::Io(error) if !matches!(error.kind(), ConnectionRefused | UnexpectedEof))
}

/// Subscribes to the notifications, on a connection of `pool`.
async fn listen(pool: &PgPool) -> sqlx::Result<PgListener> {
    let mut listener = PgListener::connect_with(pool).await?;
    // With a reconnect of its own, the listener can lose the fact that it was interrupted.
    listener.eager_reconnect(false);
    listener.listen(DELETED_CHANNEL).await?;
    Ok(listener)
}

/// Connects to the database once, and fails with its refusal if it refuses.
///
/// A pool retries until its timeout, less and less often, so it reports no refusal and is slow to detect that the
/// database is back.
pub(super) async fn admitted(options: &PgConnectOptions) -> sqlx::Result<()> {
    match PgConnection::connect_with(options).await {
        Ok(connection) => connection.close().await,
        // A database that stops refuses this way the connections that it had not accepted yet.
        Err(sqlx::Error::Io(error)) if error.kind() == ErrorKind::ConnectionReset => {
            Err(sqlx::Error::Io(ErrorKind::ConnectionRefused.into()))
        }
        Err(error) => Err(error),
    }
}

#[async_trait]
impl Notifications for Postgres {
    async fn changes(&self) -> Result<Changes> {
        let options = loop {
            let began = Instant::now();
            let options = self.pool.options();
            match answered_within(ANSWER, admitted(&options)).await {
                Ok(()) => break options,
                Err(error) if self.pool.renewed_after(&error, began).await => {}
                Err(error) => {
                    // Without a subscription, nothing else detects a host that vanished.
                    if is_host_gone(&error) {
                        self.pool.give_up();
                    }
                    return Err(error.into());
                }
            }
        };
        // A pool of its own: after the host vanished, a listener returns its connection only when TCP gives up.
        let pool = pool_options(1, "")
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_lazy_with(options);
        // The host accepted a connection just now, so a failure here doesn't mean that it is gone.
        let notifications = answered_within(ANSWER, listen(&pool)).await?;
        self.pool.start_over();
        Ok(Changes::new(Listener {
            notifications,
            host: self.pool.clone(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::io::ErrorKind;

    use super::is_host_gone;

    #[test]
    fn a_host_that_closes_or_refuses_a_connection_still_runs() {
        for (kind, gone) in [
            (ErrorKind::UnexpectedEof, false),
            (ErrorKind::ConnectionRefused, false),
            (ErrorKind::TimedOut, true),
            (ErrorKind::ConnectionReset, true),
            (ErrorKind::BrokenPipe, true),
            (ErrorKind::HostUnreachable, true),
        ] {
            assert_eq!(is_host_gone(&sqlx::Error::Io(kind.into())), gone, "{kind}");
        }
        assert!(!is_host_gone(&sqlx::Error::PoolClosed));
    }
}

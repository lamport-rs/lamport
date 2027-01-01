//! The PostgreSQL engine, for every deployment.
//!
//! Nodes learn of contexts that another node deleted through notifications.

mod connections;
mod notifications;
pub(crate) mod sign_in;

use std::time::Duration;

use async_trait::async_trait;
use sqlx::Executor as _;
use sqlx::postgres::{PgConnection, PgPoolOptions};
use tokio::task::JoinSet;

use crate::engine::Contexts;
use crate::postgres::connections::Connections;
use crate::postgres::sign_in::PasswordCommand;
use crate::{DatabaseError, Error, PostgresServer, Result};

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

/// Whether PostgreSQL refused the sign-in.
fn is_refused(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Database(refused) if refused.code().is_some_and(|code| code.starts_with("28")))
}

/// Whether PostgreSQL says with `code` that it has no session for the node, or ends the current one.
///
/// Connection failures, a refused sign-in, which a renewed password can end, a stop, a crash, a start,
/// no connections left, and a standby, which the old primary can be after a failover.
fn is_leaving(code: &str) -> bool {
    code.starts_with("08") || code.starts_with("28") || matches!(code, "57P01" | "57P02" | "57P03" | "53300" | "25006")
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
/// whose node doesn't answer for 30 seconds. That is longer than a node waits for the database, so no session ends
/// while its node still counts on it.
///
/// Set with a statement, because connection poolers drop connection options without an error.
const SESSION_SETTINGS: &str = "\
    SET tcp_keepalives_idle = '10'; \
    SET tcp_keepalives_interval = '10'; \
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
    /// Renews the password, and ends with this.
    _renewal: JoinSet<()>,
}

impl Postgres {
    /// Connects to the database of `server` and brings its schema up to date. A password command runs again every
    /// `renewal`.
    pub(crate) async fn connect(server: &PostgresServer, renewal: Duration) -> Result<Self> {
        let options = sign_in::options(server).await?;
        tracing::info!(
            name: "store.database.opening",
            host = server.host,
            port = server.port,
            "opening the database",
        );
        let pool = match pool_options(server.connections).connect_with(options.clone()).await {
            // The pool retried until its timeout, and doesn't report why it got no connection.
            Err(sqlx::Error::PoolTimedOut) => {
                answered_within(ALIVE_TIMEOUT, notifications::admitted(&options)).await?;
                return Err(sqlx::Error::PoolTimedOut.into());
            }
            pool => pool?,
        };
        sqlx::migrate!("./migrations").run(&pool).await?;
        let pool = Connections::new(pool, PasswordCommand::of(&server.password));
        let mut tasks = JoinSet::new();
        let renewing = pool.clone();
        tasks.spawn(async move { renewing.renew_every(renewal).await });
        Ok(Self { pool, _renewal: tasks })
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

#[cfg(test)]
mod tests {
    use std::io::ErrorKind;
    use std::time::Duration;

    use sqlx::postgres::{PgConnectOptions, PgSslMode};
    use sqlx::{ConnectOptions as _, PgConnection};
    use tokio::io::AsyncReadExt as _;
    use tokio::net::TcpListener;
    use tokio::time::timeout;

    use super::{Postgres, is_away, is_leaving, sign_in};
    use crate::engine::Notifications as _;
    use crate::{Password, PostgresServer};

    #[test]
    fn a_database_that_is_away_is_told_from_one_that_answers() {
        for code in ["08006", "28P01", "28000", "57P01", "57P02", "57P03", "53300", "25006"] {
            assert!(is_leaving(code), "{code}");
        }
        // Invalid data, a full disk, a canceled statement, a deadlock.
        for code in ["22021", "53100", "57014", "40P01"] {
            assert!(!is_leaving(code), "{code}");
        }
        assert!(is_away(&sqlx::Error::PoolTimedOut));
        assert!(is_away(&sqlx::Error::Io(ErrorKind::TimedOut.into())));
        assert!(!is_away(&sqlx::Error::RowNotFound));
        // The server answers, and asks for what the driver doesn't have.
        let unknown = "unknown authentication method: 7".to_owned();
        assert!(!is_away(&sqlx::Error::Protocol(unknown)));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_open_store_renews_its_password_until_it_is_dropped() {
        let postgres = lamport_testing::Postgres::start().await;
        let file = std::env::temp_dir().join(format!("lamport-runs-{}", std::process::id()));
        let server = PostgresServer {
            host: "127.0.0.1".to_owned(),
            port: postgres.port(),
            password: Password::Command {
                program: "sh".to_owned(),
                args: [
                    "-c",
                    "echo run >> \"$0\"; echo \"$1\"",
                    file.to_str().unwrap(),
                    lamport_testing::PASSWORD,
                ]
                .map(str::to_owned)
                .to_vec(),
            },
            ..PostgresServer::default()
        };
        let runs = || std::fs::read_to_string(&file).unwrap().lines().count();
        let store = Postgres::connect(&server, Duration::from_millis(50)).await.unwrap();
        let renewed = async {
            while runs() < 3 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        timeout(Duration::from_secs(10), renewed)
            .await
            .expect("the command runs again");

        drop(store);
        // One run can be under way.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let last = runs();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(runs(), last);
        std::fs::remove_file(&file).unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_store_signs_in_again_after_its_password_was_changed() {
        let postgres = lamport_testing::Postgres::start().await;
        let file = std::env::temp_dir().join(format!("lamport-changed-{}", std::process::id()));
        std::fs::write(&file, lamport_testing::PASSWORD).unwrap();
        let server = PostgresServer {
            host: "127.0.0.1".to_owned(),
            port: postgres.port(),
            password: Password::Command {
                program: "cat".to_owned(),
                args: vec![file.to_str().unwrap().to_owned()],
            },
            ..PostgresServer::default()
        };
        let store = Postgres::connect(&server, sign_in::RENEWAL).await.unwrap();
        let change = "ALTER USER lamport PASSWORD 'changed'";
        sqlx::query(change).execute(&store.pool).await.unwrap();

        // The notifications have a connection of their own, which is a new one.
        let refused = store.changes().await.expect_err("the command prints the old password");
        assert!(refused.is_database_away(), "{refused:?}");
        std::fs::write(&file, "changed").unwrap();
        let subscribed = async {
            while store.changes().await.is_err() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        let subscribed = timeout(Duration::from_secs(20), subscribed).await;
        subscribed.expect("the command runs again");
        std::fs::remove_file(&file).unwrap();
    }

    /// The error has no kind of its own, only a text of the driver, which an update can change.
    #[tokio::test]
    async fn a_load_balancer_without_a_database_is_a_database_that_is_away() {
        let balancer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = balancer.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut client, _)) = balancer.accept().await {
                // Reads the whole request, because closing before that would reset the connection.
                client.read_exact(&mut [0; 8]).await.unwrap();
            }
        });
        let options = PgConnectOptions::new_without_pgpass()
            .host("127.0.0.1")
            .port(port)
            .username("lamport")
            .ssl_mode(PgSslMode::Prefer);

        let closed: sqlx::Result<PgConnection> = options.connect().await;
        let closed = closed.expect_err("no database answers");
        assert!(is_away(&closed), "{closed:?}");
    }
}

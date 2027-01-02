//! The PostgreSQL engine, for every deployment.
//!
//! Nodes learn of contexts that another node deleted through notifications.

mod append;
mod connections;
mod events;
mod notifications;
mod ownership;
pub(crate) mod schema;
pub(crate) mod sign_in;
mod snapshots;
mod subscriptions;

use std::time::Duration;

use async_trait::async_trait;
use sqlx::Executor as _;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPool, PgPoolOptions};
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::append::Appends;
use crate::engine::Contexts;
use crate::postgres::connections::{Connections, Pools};
use crate::postgres::ownership::Owner;
use crate::postgres::schema::Schema;
use crate::postgres::sign_in::PasswordCommand;
use crate::{DatabaseError, Error, PostgresServer, Reclaimed, Result, StoreSettings};

impl From<sqlx::Error> for Error {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(DatabaseError::new(error))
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

/// Whether `error`, from a new connection, is a refused sign-in. `PgBouncer` refuses it as a violation of the protocol.
fn is_refused(error: &sqlx::Error) -> bool {
    let sqlx::Error::Database(refused) = error else {
        return false;
    };
    refused
        .code()
        .is_some_and(|code| code.starts_with("28") || code == "08P01")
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

/// Number of connections for appends at most: one per context that receives appends at the same time.
const APPEND_CONNECTIONS: u32 = 12;

/// More settings of the sessions for appends, so that PostgreSQL plans each statement once, by key.
///
/// The statement that stores events has arrays of their fields. PostgreSQL otherwise plans it again for the lengths of
/// each array, which takes longer than storing them. It makes the plan when the session first runs the statement, and
/// for a table that is still empty, it would prefer to read the whole table.
const APPEND_SETTINGS: &str = "\
    SET plan_cache_mode = 'force_generic_plan'; \
    SET enable_seqscan = off; \
    SET enable_bitmapscan = off; \
    SET enable_hashjoin = off; \
    SET enable_mergejoin = off; \
    SET jit = off";

/// Configures a pool of at most `connections`, whose sessions get `settings` besides [`SESSION_SETTINGS`].
///
/// A connection is checked before use only if it was idle for longer than [`TRUSTED_IDLE`], because the check
/// costs a round trip. One that doesn't answer is replaced.
fn pool_options(connections: u32, settings: &'static str) -> PgPoolOptions {
    PgPoolOptions::new()
        .max_connections(connections.max(1))
        .after_connect(move |connection, _metadata| {
            Box::pin(async move {
                let settings = format!("{SESSION_SETTINGS}; {settings}");
                connection.execute(sqlx::raw_sql(&settings)).await?;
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

/// Opens a pool like [`pool_options`], with the sign-in of `options`, and waits for a database that is starting.
async fn open(
    server: &PostgresServer,
    options: &PgConnectOptions,
    connections: u32,
    settings: &'static str,
) -> Result<PgPool> {
    tracing::info!(
        name: "store.database.opening",
        host = server.host,
        port = server.port,
        "opening the database",
    );
    match pool_options(connections, settings).connect_with(options.clone()).await {
        // The pool retried until its timeout, and doesn't report why it got no connection.
        Err(sqlx::Error::PoolTimedOut) => {
            answered_within(ALIVE_TIMEOUT, notifications::admitted(options)).await?;
            Err(sqlx::Error::PoolTimedOut.into())
        }
        pool => Ok(pool?),
    }
}

/// The PostgreSQL engine.
#[derive(Debug)]
pub(crate) struct Postgres {
    pool: Connections,
    appends: Appends<append::Writer>,
    /// Closed once another server has the lock on the database.
    owned: watch::Receiver<()>,
    /// Renew the password and keep the lock on the database, and end with this.
    _tasks: JoinSet<()>,
}

impl Postgres {
    /// Connects to the database of `server`, checks its schema, and takes the lock on it. A password command runs again
    /// every `renewal`.
    pub(crate) async fn connect(server: &PostgresServer, appends: StoreSettings, renewal: Duration) -> Result<Self> {
        let options = sign_in::options(server).await?;
        let pool = open(server, &options, server.connections, "").await?;
        Schema::of(&mut *pool.acquire().await?).await?.check()?;
        let owner = Owner::take(&options).await?.ok_or(Error::DatabaseTaken)?;
        let pools = Pools {
            main: pool,
            appends: pool_options(APPEND_CONNECTIONS, APPEND_SETTINGS).connect_lazy_with(options),
        };
        let pool = Connections::new(pools, PasswordCommand::of(&server.password));
        let writer = append::Writer {
            pool: pool.for_appends(),
            durability: appends.durability,
        };
        let mut tasks = JoinSet::new();
        let renewing = pool.clone();
        tasks.spawn(async move { renewing.renew_every(renewal).await });
        let (owning, owned) = watch::channel(());
        let keeping = pool.clone();
        tasks.spawn(async move {
            owner.keep(keeping).await;
            drop(owning);
        });
        Ok(Self {
            pool,
            appends: Appends::new(writer, appends),
            owned,
            _tasks: tasks,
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
        // The row stays until `reclaim` has removed what the context stored. An append under way has locked the row, and
        // commits first.
        let deleted =
            sqlx::query("UPDATE contexts SET former_name = name, name = NULL, deleted_at = now() WHERE name = $1")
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

    async fn has_context(&self, name: &str) -> Result<bool> {
        let found = sqlx::query_scalar("SELECT EXISTS (SELECT FROM contexts WHERE name = $1)")
            .bind(name)
            .fetch_one(&self.pool)
            .await?;
        Ok(found)
    }

    async fn contexts(&self) -> Result<Vec<String>> {
        // The collation of the database can differ from the order of the bytes, which Turso sorts by.
        let names = sqlx::query_scalar("SELECT name FROM contexts WHERE name IS NOT NULL ORDER BY name COLLATE \"C\"")
            .fetch_all(&self.pool)
            .await?;
        Ok(names)
    }

    async fn reclaim(&self, rows: i64) -> Result<Reclaimed> {
        let mut tx = self.pool.begin().await?;
        // Each node works on a deleted context of its own.
        let deleted: Option<i64> =
            sqlx::query_scalar("SELECT id FROM contexts WHERE name IS NULL ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED")
                .fetch_optional(&mut tx)
                .await?;
        let Some(id) = deleted else {
            tx.rollback().await?;
            return Ok(Reclaimed::Nothing);
        };
        // In the order of the primary key, so that PostgreSQL uses its index. Otherwise it can read the whole table for
        // each batch, with the rows of all other contexts.
        for (table, order) in [
            ("event_tags", "key, value, position"),
            ("events", "position"),
            ("snapshots", "key"),
            ("subscription_segments", "subscription_id, segment"),
            ("subscriptions", "name"),
        ] {
            let removed = sqlx::query(&format!(
                "DELETE FROM {table} WHERE ctid = ANY(ARRAY( \
                     SELECT ctid FROM {table} WHERE context_id = $1 ORDER BY {order} LIMIT $2 \
                 ))"
            ))
            .bind(id)
            .bind(rows)
            .execute(&mut tx)
            .await?;
            if removed.rows_affected() > 0 {
                tx.commit().await?;
                return Ok(Reclaimed::Rows(removed.rows_affected()));
            }
        }
        sqlx::query("DELETE FROM contexts WHERE id = $1")
            .bind(id)
            .execute(&mut tx)
            .await?;
        tx.commit().await?;
        Ok(Reclaimed::Context)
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

    use super::{Postgres, Schema, is_away, is_leaving, sign_in};
    use crate::engine::Notifications as _;
    use crate::{Password, PostgresServer, StoreSettings};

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
        Schema::update(&server).await.unwrap();
        let store = Postgres::connect(&server, StoreSettings::default(), Duration::from_millis(50))
            .await
            .unwrap();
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
        Schema::update(&server).await.unwrap();
        let store = Postgres::connect(&server, StoreSettings::default(), sign_in::RENEWAL)
            .await
            .unwrap();
        let change = "ALTER USER lamport PASSWORD 'changed'";
        sqlx::query(change).execute(&store.pool).await.unwrap();

        std::fs::write(&file, "changed").unwrap();

        // The notifications have a connection of their own, which is a new one.
        store.changes().await.unwrap();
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

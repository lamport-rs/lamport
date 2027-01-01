//! The database that a test runs against.

use std::net::{Ipv4Addr, TcpListener};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use lamport_persistence::{Change, Changes, Database, Store};
use sqlx::{Connection as _, Executor as _, PgConnection};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::core::IntoContainerPort as _;
use testcontainers_modules::testcontainers::runners::AsyncRunner as _;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt as _};
use tokio::time::timeout;

/// Runs each of the named tests on every engine, as `turso::<test>` and `postgres::<test>`.
macro_rules! on_every_engine {
    ($($test:ident),* $(,)?) => {
        mod turso {
            $(
                #[tokio::test]
                async fn $test() {
                    super::$test(crate::subject::Subject::turso()).await;
                }
            )*
        }

        mod postgres {
            $(
                #[tokio::test]
                async fn $test() {
                    super::$test(crate::subject::Subject::postgres().await).await;
                }
            )*
        }
    };
}
pub(crate) use on_every_engine;

/// A database on one engine, which no other test uses.
pub(crate) struct Subject {
    database: Database,
    /// The container of PostgreSQL, which is removed when the test ends, and its port.
    postgres: Option<(ContainerAsync<Postgres>, u16)>,
}

impl Subject {
    /// A Turso database in memory.
    pub(crate) fn turso() -> Self {
        Self {
            database: Database::Embedded { path: None },
            postgres: None,
        }
    }

    /// A PostgreSQL database in a container of its own.
    pub(crate) async fn postgres() -> Self {
        let port = free_port();
        let container = Postgres::default()
            .with_tag("18.7")
            .with_mapped_port(port, 5432.tcp())
            .start()
            .await
            .expect("PostgreSQL starts");
        Self {
            database: Database::Postgres {
                url: postgres_url(port),
                connections: None,
            },
            postgres: Some((container, port)),
        }
    }

    /// Opens a store on the database. A Turso database in memory belongs to one store.
    pub(crate) async fn open(&self) -> Store {
        Store::open(&self.database).await.expect("the store opens")
    }

    fn container(&self) -> &ContainerAsync<Postgres> {
        &self.postgres.as_ref().expect("a PostgreSQL database").0
    }

    /// The port of PostgreSQL, also after it was started again.
    pub(crate) fn port(&self) -> u16 {
        self.postgres.as_ref().expect("a PostgreSQL database").1
    }

    /// Stops PostgreSQL, which closes its connections.
    pub(crate) async fn stop(&self) {
        self.container().stop().await.expect("PostgreSQL stops");
    }

    /// Starts PostgreSQL again.
    pub(crate) async fn start(&self) {
        self.container().start().await.expect("PostgreSQL starts again");
    }

    /// Opens a connection of its own to PostgreSQL.
    pub(crate) async fn connection(&self) -> PgConnection {
        PgConnection::connect(&postgres_url(self.port())).await.unwrap()
    }
}

/// The URL of the PostgreSQL that is reached on `port`.
pub(crate) fn postgres_url(port: u16) -> String {
    format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres")
}

/// Returns a free port that the system doesn't assign by itself.
///
/// Docker can publish a container on a port that another program uses on 127.0.0.1, if the system assigned both. The
/// test would then reach the other program.
pub(crate) fn free_port() -> u16 {
    static TAKEN: AtomicU32 = AtomicU32::new(0);

    loop {
        // Tests that run at the same time in processes of their own get different ports.
        let port = 20_000 + (std::process::id() * 8 + TAKEN.fetch_add(1, Ordering::Relaxed)) % 10_000;
        let port = u16::try_from(port).expect("below 30,000");
        let free = |address| TcpListener::bind((address, port)).is_ok();
        if free(Ipv4Addr::LOCALHOST) && free(Ipv4Addr::UNSPECIFIED) {
            return port;
        }
    }
}

/// Returns the next change, which has to arrive within `patience`.
pub(crate) async fn next_change(changes: &mut Changes, patience: Duration) -> Change {
    timeout(patience, changes.next()).await.expect("a change arrives")
}

/// A lock on the table of the contexts, which makes every statement on it wait.
pub(crate) struct Lock(PgConnection);

impl Lock {
    pub(crate) async fn on(subject: &Subject) -> Self {
        let mut connection = subject.connection().await;
        connection
            .execute("BEGIN; LOCK TABLE contexts IN ACCESS EXCLUSIVE MODE")
            .await
            .unwrap();
        Self(connection)
    }

    /// Returns once `statements` wait for the lock.
    pub(crate) async fn holds_up(&mut self, statements: i64) {
        let waiting = async {
            loop {
                let waiting: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_locks WHERE NOT granted")
                    .fetch_one(&mut self.0)
                    .await
                    .unwrap();
                if waiting == statements {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        timeout(Duration::from_secs(10), waiting)
            .await
            .expect("the statements wait for the lock");
    }

    pub(crate) async fn release(mut self) {
        self.0.execute("ROLLBACK").await.unwrap();
    }
}

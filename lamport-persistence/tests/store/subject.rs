//! The database that a test runs against.

use std::time::Duration;

use lamport_persistence::{Change, Changes, Database, Store};
use lamport_testing::Postgres;
use sqlx::{Connection as _, Executor as _, PgConnection};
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
    postgres: Option<Postgres>,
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
        let postgres = Postgres::start().await;
        Self {
            database: Database::Postgres {
                url: postgres.url(),
                connections: None,
            },
            postgres: Some(postgres),
        }
    }

    /// Opens a store on the database. A Turso database in memory belongs to one store.
    pub(crate) async fn open(&self) -> Store {
        Store::open(&self.database).await.expect("the store opens")
    }

    /// The container of PostgreSQL.
    pub(crate) fn server(&self) -> &Postgres {
        self.postgres.as_ref().expect("a PostgreSQL database")
    }

    /// Opens a connection of its own to PostgreSQL.
    pub(crate) async fn connection(&self) -> PgConnection {
        PgConnection::connect(&self.server().url()).await.unwrap()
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

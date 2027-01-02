//! The database that a test runs against.

use std::time::Duration;

use lamport_persistence::{
    Append, Appended, Change, Changes, Condition, Criterion, Database, EventPage, NewEvent, PageQuery, Password,
    PostgresServer, Schema, Store, StoreSettings, Tag,
};
use lamport_testing::{PASSWORD, Postgres};
use sqlx::postgres::PgConnectOptions;
use sqlx::{Connection as _, Executor as _, PgConnection};
use tokio::time::{sleep, timeout};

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
        let subject = Self::without_schema().await;
        Schema::update(subject.postgres_server()).await.unwrap();
        subject
    }

    /// Like [`Self::postgres`], without a schema.
    pub(crate) async fn without_schema() -> Self {
        let postgres = Postgres::start().await;
        Self {
            database: Database::Postgres(server_on(postgres.port())),
            postgres: Some(postgres),
        }
    }

    /// The same database, for stores that sign in as `user` with the same password.
    pub(crate) fn signed_in_as(mut self, user: &str) -> Self {
        if let Database::Postgres(server) = &mut self.database {
            user.clone_into(&mut server.user);
        }
        self
    }

    /// How stores connect to PostgreSQL.
    pub(crate) fn postgres_server(&self) -> &PostgresServer {
        match &self.database {
            Database::Postgres(server) => server,
            Database::Embedded { .. } => panic!("a PostgreSQL database"),
        }
    }

    /// Opens a store on the database. A Turso database in memory belongs to one store.
    pub(crate) async fn open(&self) -> Store {
        self.open_with(StoreSettings::default()).await
    }

    /// Opens a store that works with `settings`.
    pub(crate) async fn open_with(&self, settings: StoreSettings) -> Store {
        self.try_open(settings).await.expect("the store opens")
    }

    pub(crate) async fn try_open(&self, settings: StoreSettings) -> lamport_persistence::Result<Store> {
        Store::open(&self.database, settings).await
    }

    /// Opens a store while another one is open, which loses its lock on the database. Both can be used.
    pub(crate) async fn take_over(&self) -> Store {
        let opened = async {
            self.waits_for_a_lock().await;
            self.end_lock_session().await;
        };
        tokio::join!(self.open(), opened).0
    }

    /// Ends the session that has the lock on the database.
    pub(crate) async fn end_lock_session(&self) {
        let end = "SELECT pg_terminate_backend(pid, 5000) FROM pg_locks WHERE locktype = 'advisory' AND granted";
        let ended: bool = sqlx::query_scalar(end)
            .fetch_one(&mut self.connection().await)
            .await
            .unwrap();
        assert!(ended, "the session ends");
    }

    /// Opens a store, and creates the context `c`.
    pub(crate) async fn store(&self) -> Store {
        let store = self.open().await;
        assert!(store.create_context("c").await.unwrap());
        store
    }

    pub(crate) fn is_postgres(&self) -> bool {
        self.postgres.is_some()
    }

    /// The container of PostgreSQL.
    pub(crate) fn server(&self) -> &Postgres {
        self.postgres.as_ref().expect("a PostgreSQL database")
    }

    /// Opens a connection of its own to PostgreSQL.
    pub(crate) async fn connection(&self) -> PgConnection {
        self.connection_to("lamport").await
    }

    /// Waits until a session waits for a lock.
    pub(crate) async fn waits_for_a_lock(&self) {
        let mut watching = self.connection().await;
        let waiting = timeout(Duration::from_secs(10), async {
            while sqlx::query_scalar::<_, i64>("SELECT count(*) FROM pg_locks WHERE NOT granted")
                .fetch_one(&mut watching)
                .await
                .unwrap()
                == 0
            {
                sleep(Duration::from_millis(5)).await;
            }
        });
        waiting.await.expect("a session waits for a lock");
    }

    /// Opens a connection to another database on the same server.
    pub(crate) async fn connection_to(&self, database: &str) -> PgConnection {
        self.try_connection_to(database).await.unwrap()
    }

    async fn try_connection_to(&self, database: &str) -> sqlx::Result<PgConnection> {
        let options = PgConnectOptions::new_without_pgpass()
            .host("127.0.0.1")
            .port(self.server().port())
            .username("lamport")
            .password(PASSWORD)
            .database(database);
        PgConnection::connect_with(&options).await
    }

    /// Restarts PostgreSQL as a standby, which only reads, and returns a connection to it.
    pub(crate) async fn restart_as_standby(&self) -> PgConnection {
        let signal = "DO $$ BEGIN EXECUTE format('COPY (SELECT 1) TO %L', \
                      current_setting('data_directory') || '/standby.signal'); END $$";
        self.connection().await.execute(signal).await.unwrap();
        self.server().stop().await;
        self.server().start_again().await;
        let connected = async {
            loop {
                if let Ok(connection) = self.try_connection_to("lamport").await {
                    return connection;
                }
                sleep(Duration::from_millis(100)).await;
            }
        };
        timeout(Duration::from_secs(20), connected)
            .await
            .expect("PostgreSQL is back")
    }
}

/// A container of PostgreSQL that is reached on `port` of 127.0.0.1.
pub(crate) fn server_on(port: u16) -> PostgresServer {
    PostgresServer {
        host: "127.0.0.1".to_owned(),
        port,
        password: Password::Fixed(PASSWORD.to_owned()),
        ..PostgresServer::default()
    }
}

/// Counts the rows of what a context stores that PostgreSQL has read so far, in the database that `database` is
/// connected to.
///
/// Ends all other sessions in the database, because a session reports what it read when it ends.
pub(crate) async fn rows_read(database: &mut PgConnection) -> i64 {
    let end = "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity \
               WHERE datname = current_database() AND pid <> pg_backend_pid()";
    database.execute(end).await.unwrap();
    let read = "SELECT (sum(seq_tup_read) + sum(idx_tup_fetch))::bigint FROM pg_stat_user_tables \
                WHERE relname IN ('events', 'event_tags', 'snapshots', 'subscriptions', 'subscription_segments')";
    sqlx::query_scalar(read).fetch_one(database).await.unwrap()
}

pub(crate) fn tag(key: &str, value: &str) -> Tag {
    Tag {
        key: key.as_bytes().to_vec(),
        value: value.as_bytes().to_vec(),
    }
}

/// An event with its name as the body.
pub(crate) fn event(name: &str, tags: &[Tag]) -> NewEvent {
    NewEvent {
        timestamp: 1000,
        name: name.to_owned(),
        tags: tags.to_vec(),
        body: name.as_bytes().to_vec(),
    }
}

pub(crate) fn criterion(names: &[&str], tags: &[Tag]) -> Criterion {
    Criterion {
        names: names.iter().map(|name| (*name).to_owned()).collect(),
        tags: tags.to_vec(),
    }
}

/// An append of `events` without a condition.
pub(crate) fn plain(events: Vec<NewEvent>) -> Append {
    Append {
        events,
        ..Append::default()
    }
}

/// An append of `events`, unless an event from `position` on matches one of `criteria`.
pub(crate) fn unless(position: i64, criteria: &[Criterion], events: Vec<NewEvent>) -> Append {
    Append {
        condition: Some(Condition {
            position,
            criteria: criteria.to_vec(),
        }),
        ..plain(events)
    }
}

/// Appends `events` to the context `c`.
pub(crate) async fn append(store: &Store, events: Vec<NewEvent>) -> Appended {
    store.append("c", plain(events)).await.unwrap()
}

/// A page of up to 100 events from the start.
pub(crate) fn page(criteria: &[Criterion]) -> PageQuery<'_> {
    PageQuery {
        context_id: None,
        criteria,
        from: 0,
        before: None,
        limit: 100,
        newest_first: false,
    }
}

pub(crate) fn positions(page: &EventPage) -> Vec<i64> {
    page.events.iter().map(|event| event.position).collect()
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

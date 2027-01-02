//! The connections of a node to one database host, and how they are replaced when that host is gone.
//!
//! Nothing else ends the wait for a host that vanished in the middle of a statement: the connection stays open on
//! this side, and TCP doesn't give up a request that was acknowledged. So only [`Connections`] holds the pools. When
//! the node detects that the host is gone, [`Connections::give_up`] replaces the pools and ends every wait on the
//! old ones with an error. A statement has no time limit of its own: a slow one on a database that answers
//! continues.
//!
//! While the database refuses connections, the pool retries less and less often, and its next attempt can come 6
//! seconds after the database is back. [`Connections::start_over`] makes every wait retry at once.
//!
//! A single statement runs on `&Connections`, and several on one connection run on a [`Session`]. Both are
//! [`Executor`]s, so no statement can bypass this.

use std::fmt;
use std::future::pending;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::{Stream, StreamExt as _};
use lamport_telemetry::{Timer, names};
use metrics::Gauge;
use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPool, PgQueryResult, PgRow, PgStatement, PgTypeInfo};
use sqlx::{Describe, Either, Execute, Executor, Postgres, Transaction};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;

use crate::postgres::is_refused;
use crate::postgres::sign_in::PasswordCommand;

type Waiting<'e, T> = Pin<Box<dyn Future<Output = sqlx::Result<T>> + Send + 'e>>;
type Rows<'e> = Pin<Box<dyn Stream<Item = sqlx::Result<Either<PgQueryResult, PgRow>>> + Send + 'e>>;

/// The pools of connections to a database host, which are replaced when the host is gone. Cloning is cheap and
/// shares them. Statements run on one of the pools.
#[derive(Clone)]
pub(super) struct Connections {
    shared: Arc<Shared>,
    /// The pool that statements run on.
    pool: fn(&Pools) -> &PgPool,
    /// Its name in the metrics.
    name: &'static str,
}

/// The pools of a node. All connect to the same host in the same way.
#[derive(Debug, Clone)]
pub(super) struct Pools {
    pub(super) main: PgPool,
    /// For appends, so that reads, which can take all connections of the main pool, don't hold them up.
    pub(super) appends: PgPool,
}

impl Pools {
    fn each(&self) -> [&PgPool; 2] {
        [&self.main, &self.appends]
    }

    /// Creates empty pools with the same options.
    fn renewed(&self) -> Self {
        // The connection options as they are now, so that no new password is lost.
        let renewed = |pool: &PgPool| {
            let options = (*pool.connect_options()).clone();
            pool.options().clone().connect_lazy_with(options)
        };
        Self {
            main: renewed(&self.main),
            appends: renewed(&self.appends),
        }
    }
}

struct Shared {
    pools: watch::Sender<Pools>,
    /// Notified when the database is back, for those that wait for a connection.
    back: Notify,
    /// Whether anybody got a connection since they were last given up.
    used: AtomicBool,
    /// Renews the password, if a program prints it.
    password: Option<Arc<PasswordCommand>>,
}

impl fmt::Debug for Connections {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let pools = self.shared.pools.borrow();
        f.debug_tuple("Connections").field((self.pool)(&pools)).finish()
    }
}

impl Connections {
    /// The connections of `pools`, with statements on the main pool.
    pub(super) fn new(pools: Pools, password: Option<PasswordCommand>) -> Self {
        Self {
            shared: Arc::new(Shared {
                pools: watch::Sender::new(pools),
                back: Notify::new(),
                used: AtomicBool::new(false),
                password: password.map(Arc::new),
            }),
            pool: |pools| &pools.main,
            name: "main",
        }
    }

    /// The same connections, with statements on the pool for appends.
    pub(super) fn for_appends(&self) -> Self {
        Self {
            pool: |pools| &pools.appends,
            name: "appends",
            ..self.clone()
        }
    }

    /// How the connections are made.
    pub(super) fn options(&self) -> PgConnectOptions {
        (*self.shared.pools.borrow().main.connect_options()).clone()
    }

    /// Gives up every connection, and ends each wait on one or for one with an error. Later statements use new
    /// connections.
    pub(super) fn give_up(&self) {
        // While the host stays away, this runs again with every attempt to reach it.
        if self.shared.used.swap(false, Ordering::Relaxed) {
            let options = self.options();
            tracing::warn!(
                name: "store.database.given_up",
                host = options.get_host(),
                port = options.get_port(),
                "the database stopped responding, so its connections are replaced",
            );
        }
        self.shared.pools.send_modify(|pools| {
            let renewed = pools.renewed();
            let gone = std::mem::replace(pools, renewed);
            // Closing says goodbye to a host that may not answer. It ends when TCP gives up.
            tokio::spawn(async move { tokio::join!(gone.main.close(), gone.appends.close()) });
        });
    }

    /// Uses `password` for new connections. Open ones stay.
    pub(super) fn sign_in_with(&self, password: &str) {
        // Borrowed until the end, so that the pools aren't replaced in between.
        let pools = self.shared.pools.borrow();
        for pool in pools.each() {
            pool.set_connect_options((*pool.connect_options()).clone().password(password));
        }
    }

    /// Runs the password command every `interval`. Returns only if there is none.
    pub(super) async fn renew_every(&self, interval: Duration) {
        if let Some(password) = &self.shared.password {
            password.repeat(self, interval).await;
        }
    }

    /// Whether a sign-in that began at `began` and ended with `error` can succeed now, because the database refused a
    /// password that has been renewed since. Runs the password command if nobody else did.
    pub(super) async fn renewed_after(&self, error: &sqlx::Error, began: Instant) -> bool {
        let Some(password) = self.shared.password.clone().filter(|_| is_refused(error)) else {
            return false;
        };
        let connections = self.clone();
        // In a task of its own, which continues if the caller leaves. Otherwise clients that wait less long than the
        // command takes would end each run.
        let renewed = tokio::spawn(async move { password.renewed_since(began, &connections).await });
        renewed.await.unwrap_or(false)
    }

    /// Starts every wait for a connection again, because the database is known to accept connections. Those that
    /// wait lose their places in the queue.
    pub(super) fn start_over(&self) {
        self.shared.back.notify_waiters();
    }

    /// Starts a transaction.
    pub(super) async fn begin(&self) -> sqlx::Result<Session> {
        let (connection, mut host, used) = self.connection().await?;
        // In a task of its own, which continues if the caller leaves. The driver knows of a transaction only after
        // the answer. Before that, it would return the connection to the pool with the transaction open, and the
        // next statements on it would never be committed.
        let begun = tokio::spawn(async move {
            let on = unless_lost(&mut host, Transaction::begin(connection, None)).await?;
            Ok(Session {
                on: On::Transaction(on),
                host,
                _used: used,
            })
        });
        begun.await.unwrap_or(Err(sqlx::Error::WorkerCrashed))
    }

    /// Takes a connection, for statements that each commit by themselves.
    pub(super) async fn acquire(&self) -> sqlx::Result<Session> {
        let (connection, host, used) = self.connection().await?;
        Ok(Session {
            on: On::Connection(connection),
            host,
            _used: used,
        })
    }

    /// Waits for a connection, for at most the timeout of the pool, however often the wait starts again.
    async fn connection(&self) -> sqlx::Result<(PoolConnection<Postgres>, Host, Used)> {
        let _timer = Timer::start(metrics::histogram!(names::DATABASE_CONNECTION_WAIT, "pool" => self.name));
        let patience = self.current().1.options().get_acquire_timeout();
        let taken = tokio::time::timeout(patience, async {
            loop {
                // Before the pool is asked, so that no notification is missed in between.
                let back = self.shared.back.notified();
                let began = Instant::now();
                let (mut host, pool) = self.current();
                tokio::select! {
                    biased;
                    connection = unless_lost(&mut host, pool.acquire()) => match connection {
                        Err(error) if self.renewed_after(&error, began).await => {}
                        connection => return Ok((connection?, host)),
                    },
                    () = back => {}
                }
            }
        });
        let (connection, host) = taken.await.unwrap_or(Err(sqlx::Error::PoolTimedOut))?;
        self.shared.used.store(true, Ordering::Relaxed);
        Ok((connection, host, Used::of(self.name)))
    }

    /// Returns the pool and what tells that it was given up, both as of one moment.
    fn current(&self) -> (Host, PgPool) {
        let mut host = self.shared.pools.subscribe();
        let pool = (self.pool)(&host.borrow_and_update()).clone();
        (Host(host), pool)
    }
}

/// Counts a connection in the metrics, until this is dropped.
struct Used(Gauge);

impl Used {
    fn of(pool: &'static str) -> Self {
        let used = metrics::gauge!(names::DATABASE_CONNECTIONS, "pool" => pool);
        used.increment(1);
        Self(used)
    }
}

impl fmt::Debug for Used {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Used")
    }
}

impl Drop for Used {
    fn drop(&mut self) {
        self.0.decrement(1);
    }
}

/// The host as of the moment a pool of connections to it was taken.
#[derive(Debug)]
struct Host(watch::Receiver<Pools>);

impl Host {
    /// Returns once the connections to it are given up, at once if they were.
    async fn lost(&mut self) {
        if self.0.changed().await.is_err() {
            // Nobody is left who could give them up.
            pending::<()>().await;
        }
        // The next statement on the same connection has to fail as well.
        self.0.mark_changed();
    }
}

/// The failure of a statement whose host was lost.
fn lost() -> sqlx::Error {
    let kind = std::io::ErrorKind::ConnectionAborted;
    sqlx::Error::Io(std::io::Error::new(kind, "the database stopped answering"))
}

/// Waits for `answer`, unless `host` is lost.
async fn unless_lost<T>(host: &mut Host, answer: impl Future<Output = sqlx::Result<T>>) -> sqlx::Result<T> {
    tokio::select! {
        biased;
        () = host.lost() => Err(lost()),
        answer = answer => answer,
    }
}

/// The rows a statement returns, which end with an error if the host is lost.
struct RowsUnlessLost<'e> {
    lost: Pin<Box<dyn Future<Output = ()> + Send + 'e>>,
    /// `None` after the host was lost.
    rows: Option<Rows<'e>>,
}

impl Stream for RowsUnlessLost<'_> {
    type Item = sqlx::Result<Either<PgQueryResult, PgRow>>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        let Some(rows) = &mut this.rows else {
            return Poll::Ready(None);
        };
        if this.lost.as_mut().poll(cx).is_ready() {
            this.rows = None;
            return Poll::Ready(Some(Err(lost())));
        }
        rows.as_mut().poll_next(cx)
    }
}

/// Each statement on a connection of its own.
impl<'c> Executor<'c> for &'c Connections {
    type Database = Postgres;

    fn fetch_many<'e, 'q: 'e, E>(self, query: E) -> Rows<'e>
    where
        'c: 'e,
        E: 'q + Execute<'q, Postgres>,
    {
        Box::pin(async_stream::try_stream! {
            let mut session = self.acquire().await?;
            let mut rows = (&mut session).fetch_many(query);
            while let Some(row) = rows.next().await {
                yield row?;
            }
        })
    }

    fn fetch_optional<'e, 'q: 'e, E>(self, query: E) -> Waiting<'e, Option<PgRow>>
    where
        'c: 'e,
        E: 'q + Execute<'q, Postgres>,
    {
        Box::pin(async move { (&mut self.acquire().await?).fetch_optional(query).await })
    }

    fn prepare_with<'e, 'q: 'e>(self, sql: &'q str, parameters: &'e [PgTypeInfo]) -> Waiting<'e, PgStatement<'q>>
    where
        'c: 'e,
    {
        Box::pin(async move { (&mut self.acquire().await?).prepare_with(sql, parameters).await })
    }

    fn describe<'e, 'q: 'e>(self, sql: &'q str) -> Waiting<'e, Describe<Postgres>>
    where
        'c: 'e,
    {
        Box::pin(async move { (&mut self.acquire().await?).describe(sql).await })
    }
}

/// One connection for several statements. Each statement fails when the host is lost.
#[derive(Debug)]
pub(super) struct Session {
    on: On,
    host: Host,
    _used: Used,
}

#[derive(Debug)]
enum On {
    /// A transaction, which is rolled back unless it is committed.
    Transaction(Transaction<'static, Postgres>),
    /// A connection on which each statement commits by itself.
    Connection(PoolConnection<Postgres>),
}

impl On {
    fn connection(&mut self) -> &mut PgConnection {
        match self {
            Self::Transaction(transaction) => transaction,
            Self::Connection(connection) => connection,
        }
    }
}

impl Session {
    /// Commits the transaction, if it is one. If the host is lost during the commit, the outcome is unknown.
    pub(super) async fn commit(mut self) -> sqlx::Result<()> {
        match self.on {
            On::Transaction(transaction) => unless_lost(&mut self.host, transaction.commit()).await,
            On::Connection(_) => Ok(()),
        }
    }

    /// Rolls the transaction back, if it is one.
    pub(super) async fn rollback(mut self) -> sqlx::Result<()> {
        match self.on {
            On::Transaction(transaction) => unless_lost(&mut self.host, transaction.rollback()).await,
            On::Connection(_) => Ok(()),
        }
    }
}

impl<'c> Executor<'c> for &'c mut Session {
    type Database = Postgres;

    fn fetch_many<'e, 'q: 'e, E>(self, query: E) -> Rows<'e>
    where
        'c: 'e,
        E: 'q + Execute<'q, Postgres>,
    {
        let Session { on, host, .. } = self;
        Box::pin(RowsUnlessLost {
            lost: Box::pin(host.lost()),
            rows: Some(on.connection().fetch_many(query)),
        })
    }

    fn fetch_optional<'e, 'q: 'e, E>(self, query: E) -> Waiting<'e, Option<PgRow>>
    where
        'c: 'e,
        E: 'q + Execute<'q, Postgres>,
    {
        let Session { on, host, .. } = self;
        Box::pin(unless_lost(host, on.connection().fetch_optional(query)))
    }

    fn prepare_with<'e, 'q: 'e>(self, sql: &'q str, parameters: &'e [PgTypeInfo]) -> Waiting<'e, PgStatement<'q>>
    where
        'c: 'e,
    {
        let Session { on, host, .. } = self;
        Box::pin(unless_lost(host, on.connection().prepare_with(sql, parameters)))
    }

    fn describe<'e, 'q: 'e>(self, sql: &'q str) -> Waiting<'e, Describe<Postgres>>
    where
        'c: 'e,
    {
        let Session { on, host, .. } = self;
        Box::pin(unless_lost(host, on.connection().describe(sql)))
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, ErrorKind, Read as _};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use sqlx::Executor;
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Semaphore;
    use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

    use super::{Connections, Pools};

    /// Returns a pool of at most one connection to `listener`.
    fn one_connection_to(listener: &TcpListener, patience: Duration) -> Connections {
        let options = PgConnectOptions::new_without_pgpass()
            .host("127.0.0.1")
            .port(listener.local_addr().unwrap().port())
            .username("lamport")
            .ssl_mode(PgSslMode::Disable);
        let pool = PgPoolOptions::new().max_connections(1).acquire_timeout(patience);
        let pools = Pools {
            main: pool.clone().connect_lazy_with(options.clone()),
            appends: pool.connect_lazy_with(options),
        };
        Connections::new(pools, None)
    }

    /// Plays PostgreSQL to one client. Every statement succeeds, and `BEGIN` waits for a permit of `begins`.
    async fn play(mut client: TcpStream, heard: UnboundedSender<String>, begins: Arc<Semaphore>) -> io::Result<()> {
        let rest = client.read_u32().await? - 4;
        client.read_exact(&mut vec![0; rest as usize]).await?;
        client.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I").await?;
        let mut status = b'I';
        loop {
            let kind = client.read_u8().await?;
            let rest = client.read_u32().await? - 4;
            let mut body = vec![0; rest as usize];
            client.read_exact(&mut body).await?;
            if kind == b'Q' {
                let statement = String::from_utf8_lossy(&body).trim_end_matches('\0').to_owned();
                let next = match statement.as_str() {
                    "BEGIN" => b'T',
                    "COMMIT" | "ROLLBACK" => b'I',
                    _ => status,
                };
                heard.send(statement).unwrap();
                if (status, next) == (b'I', b'T') {
                    begins.acquire().await.unwrap().forget();
                }
                status = next;
                client.write_all(b"C\0\0\0\x07OK\0").await?;
            }
            client.write_all(&[b'Z', 0, 0, 0, 5, status]).await?;
        }
    }

    /// Returns a pool of one connection to a played database, the statements that it receives, and the permits for
    /// the answers to `BEGIN`.
    async fn played() -> (Connections, UnboundedReceiver<String>, Arc<Semaphore>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let connections = one_connection_to(&listener, Duration::from_secs(10));
        let (hearing, heard) = unbounded_channel();
        let begins = Arc::new(Semaphore::new(0));
        let let_begin = Arc::clone(&begins);
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                tokio::spawn(play(client, hearing.clone(), Arc::clone(&begins)));
            }
        });
        (connections, heard, let_begin)
    }

    /// The driver doesn't know of a transaction before the answer to its start. The next statements on the connection
    /// would be part of it, and never be committed.
    #[tokio::test]
    async fn a_transaction_whose_caller_left_as_it_began_is_rolled_back() {
        let (connections, mut heard, let_begin) = played().await;
        tokio::select! {
            _ = connections.begin() => panic!("the database did not answer"),
            statement = heard.recv() => assert_eq!(statement.unwrap(), "BEGIN"),
        }
        let_begin.add_permits(1);

        let mut next = connections.acquire().await.unwrap();
        (&mut next).execute("SELECT 1").await.unwrap();
        assert_eq!(heard.recv().await.unwrap(), "ROLLBACK");
        assert_eq!(heard.recv().await.unwrap(), "SELECT 1");
    }

    #[tokio::test]
    async fn a_transaction_that_begins_as_the_database_is_back_begins_once() {
        let (connections, mut heard, let_begin) = played().await;
        let beginning = connections.clone();
        let beginning = tokio::spawn(async move { beginning.begin().await });
        assert_eq!(heard.recv().await.unwrap(), "BEGIN");
        connections.start_over();
        let_begin.add_permits(2);

        beginning.await.unwrap().unwrap().commit().await.unwrap();
        assert_eq!(heard.recv().await.unwrap(), "COMMIT");
    }

    #[tokio::test]
    async fn waiting_for_a_connection_has_one_limit_however_often_it_begins_anew() {
        const PATIENCE: Duration = Duration::from_millis(400);
        // Takes connections, and never says a word on them.
        let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let connections = one_connection_to(&silent, PATIENCE);
        let again = connections.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                again.start_over();
            }
        });

        let waited = tokio::time::timeout(Duration::from_secs(3), connections.acquire()).await;
        let refused = waited.expect("the limit holds").expect_err("nobody answers");
        assert!(matches!(refused, sqlx::Error::PoolTimedOut), "{refused}");
    }

    fn is_lost<T>(result: &sqlx::Result<T>) -> bool {
        matches!(result, Err(sqlx::Error::Io(error)) if error.kind() == ErrorKind::ConnectionAborted)
    }

    /// A statement that reached a host the node gave up could be carried out and still be
    /// answered as failed.
    #[tokio::test]
    async fn a_statement_on_a_connection_whose_host_was_given_up_is_not_sent() {
        let (connections, mut heard, _let_begin) = played().await;
        let mut session = connections.acquire().await.unwrap();
        (&mut session).execute("SELECT 1").await.unwrap();
        assert_eq!(heard.recv().await.unwrap(), "SELECT 1");
        connections.give_up();

        for _ in 0..2 {
            assert!(is_lost(&(&mut session).fetch_all("SELECT 2").await));
            assert!(is_lost(&(&mut session).fetch_optional("SELECT 3").await));
            assert!(is_lost(&(&mut session).execute("SELECT 4").await));
        }
        drop(session);
        connections.fetch_all("SELECT 5").await.unwrap();
        assert_eq!(heard.recv().await.unwrap(), "SELECT 5");
    }

    #[tokio::test]
    async fn rows_asked_for_in_one_go_end_when_the_host_is_given_up() {
        // On a connection that is kept for several statements.
        let (connections, mut heard, _let_begin) = played().await;
        let mut session = connections.acquire().await.unwrap();
        let rows = tokio::spawn(async move { (&mut session).fetch_all("BEGIN").await });
        assert_eq!(heard.recv().await.unwrap(), "BEGIN");
        connections.give_up();
        let rows = tokio::time::timeout(Duration::from_secs(1), rows).await;
        assert!(is_lost(&rows.expect("the wait ends").unwrap()));

        // On a connection of the statement's own.
        let (connections, mut heard, _let_begin) = played().await;
        let asking = connections.clone();
        let rows = tokio::spawn(async move { asking.fetch_all("BEGIN").await });
        assert_eq!(heard.recv().await.unwrap(), "BEGIN");
        connections.give_up();
        let rows = tokio::time::timeout(Duration::from_secs(1), rows).await;
        assert!(is_lost(&rows.expect("the wait ends").unwrap()));
    }

    /// While the host stays away, each attempt to reach it gives the connections up again. A warning for each would
    /// hide the others.
    #[tokio::test]
    async fn a_lost_database_is_logged_once_until_it_was_used_again() {
        let (mut log, writer) = io::pipe().unwrap();
        let subscriber = tracing_subscriber::fmt().with_writer(Mutex::new(writer)).finish();
        let logging = tracing::subscriber::set_default(subscriber);
        let (connections, _heard, _let_begin) = played().await;
        for _ in 0..2 {
            connections.acquire().await.unwrap();
            connections.give_up();
            connections.give_up();
        }
        drop(logging);

        let mut logged = String::new();
        log.read_to_string(&mut logged).unwrap();
        assert_eq!(logged.matches("stopped responding").count(), 2, "{logged}");
    }
}

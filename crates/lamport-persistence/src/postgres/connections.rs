//! The connections of a node to one database host, and how it lets go of them when that host
//! is gone.
//!
//! Nothing else ends the wait for a host that vanished in the middle of a statement: the
//! connection stays open on this side, and once the request was acknowledged, not even TCP
//! gives it up. So the pool is held by [`Connections`], and by nothing else. When a node notices
//! that the host is gone, [`Connections::give_up`] puts another pool in its place and ends
//! every wait on the old one, with an error. A statement has no time limit of its own: one that
//! is slow on a database that answers goes on.
//!
//! While the database refuses connections, whatever waits for one tries less and less often. That
//! is the pool's way, and the next try may come 6 seconds after the database is back. So once the
//! node knows that it is, [`Connections::start_over`] has all of them try at once.
//!
//! A statement by itself runs on `&Connections`, several on one connection on a [`Session`].
//! Both are [`Executor`]s, so a statement cannot be written without this.

use std::fmt;
use std::future::pending;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPool, PgQueryResult, PgRow, PgStatement, PgTypeInfo};
use sqlx::{Connection as _, Describe, Either, Execute, Executor, Postgres, Transaction};
use tokio::sync::{Notify, watch};
use tokio_stream::{Stream, StreamExt};

use crate::postgres::{Settings, alive, answered_within};

type Waiting<'e, T> = Pin<Box<dyn Future<Output = sqlx::Result<T>> + Send + 'e>>;
type Rows<'e> = Pin<Box<dyn Stream<Item = sqlx::Result<Either<PgQueryResult, PgRow>>> + Send + 'e>>;

/// The pool of connections to a database host, which another takes the place of when the host is
/// gone. Cloning is cheap and shares it.
#[derive(Clone)]
pub(super) struct Connections(Arc<Shared>);

struct Shared {
    pool: watch::Sender<PgPool>,
    /// Told when the database is there again, for those that wait for a connection.
    back: Notify,
    /// Whether anybody got a connection since they were given up the last time.
    used: AtomicBool,
}

impl fmt::Debug for Connections {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Connections").field(&*self.0.pool.borrow()).finish()
    }
}

impl Connections {
    pub(super) fn new(pool: PgPool) -> Self {
        Self(Arc::new(Shared {
            pool: watch::Sender::new(pool),
            back: Notify::new(),
            used: AtomicBool::new(false),
        }))
    }

    /// How the connections are made.
    pub(super) fn options(&self) -> PgConnectOptions {
        (*self.0.pool.borrow().connect_options()).clone()
    }

    /// How many connections are in use, and how many are idle.
    pub(super) fn usage(&self) -> (u32, u32) {
        let pool = self.0.pool.borrow();
        let idle = u32::try_from(pool.num_idle()).unwrap_or(u32::MAX);
        (pool.size().saturating_sub(idle), idle)
    }

    /// Lets go of every connection there is, and ends what waits on one or for one with an
    /// error. What comes after is made on new connections.
    pub(super) fn give_up(&self) {
        let options = self.options();
        // While it stays away this comes again with every try to reach it.
        if self.0.used.swap(false, Ordering::Relaxed) {
            tracing::warn!(
                name: "store.database.given_up",
                host = options.get_host(),
                port = options.get_port(),
                "the database stopped answering; letting go of the connections to it"
            );
        }
        let next = self.0.pool.borrow().options().clone().connect_lazy_with(options);
        let gone = self.0.pool.send_replace(next);
        // Closing says goodbye to a host that may not answer, and takes until TCP gives up then.
        tokio::spawn(async move { gone.close().await });
    }

    /// Begins every wait for a connection anew, because the database is known to take connections
    /// again. Those that wait lose their places in the queue.
    pub(super) fn start_over(&self) {
        self.0.back.notify_waiters();
    }

    /// Starts a transaction.
    pub(super) async fn begin(&self) -> sqlx::Result<Session> {
        let (connection, mut host) = self.connection().await?;
        // In a task of its own, which goes on if the caller leaves. The driver knows of a
        // transaction only once it has the answer. Before that it would give the connection back
        // with the transaction open, and what comes next on it would never be committed.
        let begun = tokio::spawn(async move {
            let on = unless_lost(&mut host, Transaction::begin(connection, None)).await?;
            Ok(Session {
                on: On::Transaction(on),
                host,
            })
        });
        begun.await.unwrap_or(Err(sqlx::Error::WorkerCrashed))
    }

    /// Takes a connection, for several statements that each commit by themselves.
    pub(super) async fn acquire(&self) -> sqlx::Result<Session> {
        let (connection, host) = self.connection().await?;
        Ok(Session {
            on: On::Connection(connection),
            host,
        })
    }

    /// Waits for a connection, no longer than the pool lets one wait, however often that begins
    /// anew.
    async fn connection(&self) -> sqlx::Result<(PoolConnection<Postgres>, Host)> {
        let patience = self.0.pool.borrow().options().get_acquire_timeout();
        let taken = tokio::time::timeout(patience, async {
            loop {
                // Before the pool is asked, so that nothing is missed in between.
                let back = self.0.back.notified();
                let (mut host, pool) = self.current();
                tokio::select! {
                    biased;
                    connection = unless_lost(&mut host, pool.acquire()) => return Ok((connection?, host)),
                    () = back => {}
                }
            }
        });
        let taken = taken.await.unwrap_or(Err(sqlx::Error::PoolTimedOut));
        if taken.is_ok() {
            self.0.used.store(true, Ordering::Relaxed);
        }
        taken
    }

    /// Returns what refers to the connections and does not keep them.
    pub(super) fn downgrade(&self) -> WeakConnections {
        WeakConnections(Arc::downgrade(&self.0))
    }

    /// Returns the pool with what tells that it was given up, both as of one moment: a pool
    /// that is given up after it was taken is never missed.
    fn current(&self) -> (Host, PgPool) {
        let mut host = self.0.pool.subscribe();
        let pool = host.borrow_and_update().clone();
        (Host(host), pool)
    }
}

/// [`Connections`] that somebody else keeps.
#[derive(Debug)]
pub(super) struct WeakConnections(Weak<Shared>);

impl WeakConnections {
    pub(super) fn upgrade(&self) -> Option<Connections> {
        self.0.upgrade().map(Connections)
    }
}

/// The host as of the moment a pool of connections to it was taken.
#[derive(Debug)]
struct Host(watch::Receiver<PgPool>);

impl Host {
    /// Returns once the connections to it are given up, at once if they were.
    async fn lost(&mut self) {
        if self.0.changed().await.is_err() {
            // Nobody is left who could give them up.
            pending::<()>().await;
        }
        // The next statement on the same connection is to know as well.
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

/// One connection for several statements, each of which ends when the host is lost.
#[derive(Debug)]
pub(super) struct Session {
    on: On,
    host: Host,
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
    /// Commits the transaction, if it is one. If the host is lost meanwhile, it is not known
    /// whether that happened.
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
        let Session { on, host } = self;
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
        let Session { on, host } = self;
        Box::pin(unless_lost(host, on.connection().fetch_optional(query)))
    }

    fn prepare_with<'e, 'q: 'e>(self, sql: &'q str, parameters: &'e [PgTypeInfo]) -> Waiting<'e, PgStatement<'q>>
    where
        'c: 'e,
    {
        let Session { on, host } = self;
        Box::pin(unless_lost(host, on.connection().prepare_with(sql, parameters)))
    }

    fn describe<'e, 'q: 'e>(self, sql: &'q str) -> Waiting<'e, Describe<Postgres>>
    where
        'c: 'e,
    {
        let Session { on, host } = self;
        Box::pin(unless_lost(host, on.connection().describe(sql)))
    }
}

/// How long a connection hears nothing before the database is asked whether it is still there.
pub(super) const QUIET: Duration = Duration::from_secs(5);

/// How long the database may take to answer that, and to take a connection for it.
pub(super) const ANSWER: Duration = Duration::from_secs(5);

/// Whether `error`, on a connection to a host, says that the host is gone, so that nothing on
/// another connection to it may ever be answered.
///
/// A host that closes a connection, or refuses one, is there, and closes the others itself if
/// the database stops on it.
pub(super) fn is_host_gone(error: &sqlx::Error) -> bool {
    use std::io::ErrorKind::{ConnectionRefused, UnexpectedEof};

    matches!(error, sqlx::Error::Io(error) if !matches!(error.kind(), ConnectionRefused | UnexpectedEof))
}

/// Gives up `connections` whenever the host at their other end goes silent. Returns when nobody
/// has the connections any more.
///
/// For a host on which the node has no subscription to changes that would tell.
pub(super) async fn give_up_when_silent(connections: WeakConnections) {
    while let Some(options) = connections.upgrade().map(|host| host.options()) {
        let Err(error) = hear(&options, &connections).await else {
            return;
        };
        if is_host_gone(&error)
            && let Some(connections) = connections.upgrade()
        {
            connections.give_up();
        }
        tokio::time::sleep(AGAIN).await;
    }
}

/// How long [`give_up_when_silent`] waits before it connects again.
const AGAIN: Duration = Duration::from_secs(1);

/// Asks a host for a sign of life from time to time, on a connection of its own. Returns when
/// nobody has `connections` any more, or with what ended the answers.
async fn hear(options: &PgConnectOptions, connections: &WeakConnections) -> sqlx::Result<()> {
    let mut asking = answered_within(ANSWER, async {
        let mut asking = PgConnection::connect_with(options).await?;
        Settings::of_every_session().give(&mut asking).await?;
        Ok(asking)
    })
    .await?;
    while connections.upgrade().is_some() {
        tokio::time::sleep(QUIET).await;
        alive(&mut asking, ANSWER).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::{self, ErrorKind};
    use std::sync::Arc;
    use std::time::Duration;

    use sqlx::Executor;
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Semaphore;
    use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

    use super::{Connections, is_host_gone};

    /// Returns one connection at most to what listens on `listener`.
    fn one_connection_to(listener: &TcpListener, patience: Duration) -> Connections {
        let options = PgConnectOptions::new_without_pgpass()
            .host("127.0.0.1")
            .port(listener.local_addr().unwrap().port())
            .username("lamport")
            .ssl_mode(PgSslMode::Disable);
        let pool = PgPoolOptions::new().max_connections(1).acquire_timeout(patience);
        Connections::new(pool.connect_lazy_with(options))
    }

    /// Plays PostgreSQL to one client: every statement succeeds, and `BEGIN` once it is let.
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

    /// Returns one connection to a played database, with the statements it hears and what lets
    /// it answer `BEGIN`.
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

    /// The driver forgets a transaction whose start it did not hear of. What came next on the
    /// connection would be part of it, and never be committed.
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
        // Takes connections, and never says a word on them.
        let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let connections = one_connection_to(&silent, Duration::from_millis(400));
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

    #[test]
    fn a_host_that_closes_or_refuses_a_connection_is_there() {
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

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
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPool, PgQueryResult, PgRow, PgStatement, PgTypeInfo};
use sqlx::{Connection as _, Describe, Either, Execute, Executor, Postgres, Transaction};
use tokio::sync::{Notify, watch};
use tokio_stream::{Stream, StreamExt};

use crate::postgres::{alive, answered_within};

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
        tracing::warn!(
            name: "store.database.given_up",
            host = options.get_host(),
            port = options.get_port(),
            "the database stopped answering; letting go of the connections to it"
        );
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
        self.session(|pool| async move { pool.begin().await.map(On::Transaction) })
            .await
    }

    /// Takes a connection, for several statements that each commit by themselves.
    pub(super) async fn acquire(&self) -> sqlx::Result<Session> {
        self.session(|pool| async move { pool.acquire().await.map(On::Connection) })
            .await
    }

    /// Waits for what `take` gets of the pool.
    async fn session<T: Future<Output = sqlx::Result<On>>>(&self, take: impl Fn(PgPool) -> T) -> sqlx::Result<Session> {
        loop {
            // Before the pool is asked, so that nothing is missed in between.
            let back = self.0.back.notified();
            let (mut host, pool) = self.current();
            tokio::select! {
                biased;
                on = unless_lost(&mut host, take(pool)) => return Ok(Session { on: on?, host }),
                () = back => {}
            }
        }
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
    let mut asking = answered_within(ANSWER, PgConnection::connect_with(options)).await?;
    while connections.upgrade().is_some() {
        tokio::time::sleep(QUIET).await;
        alive(&mut asking, ANSWER).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::ErrorKind;

    use super::is_host_gone;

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

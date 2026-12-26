//! The PostgreSQL engine: the database of every deployment and every cluster.
//!
//! Every append locks the context row first, so sequences are gap-free and become visible
//! in order. Nodes learn of each other's writes through notifications, and decide who leads
//! a replication group by advisory locks; see the crate's README for what the database must
//! offer.

mod append;
pub(crate) use append::is_refusal;
mod cluster;
mod commands;
mod connections;
mod dcb;
mod leadership;
mod processors;
mod streams;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Executor as _, PgConnection, PgExecutor, Row};
use uuid::Uuid;

use crate::append::{Appends, Durability, Locked, Room};
use crate::engine::{Contexts, Engine, Health, from_millis};
use crate::histories::Histories;
use crate::known::Known;
use crate::postgres::cluster::admitted;
use crate::postgres::connections::{ANSWER, Connections, Session, give_up_when_silent};
use crate::tail::Tail;
use crate::{ContextHead, ContextSummary, DatabaseError, Error, Reclaimed, Result, Stored, Tag};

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

/// How long a pooled connection may sit unused and still be handed out without being asked
/// first whether it is alive.
const TRUSTED_IDLE: Duration = Duration::from_secs(1);

/// How long a connection that is asked whether it is alive may take to answer.
const ALIVE_TIMEOUT: Duration = Duration::from_secs(2);

/// Asks the database for a sign of life on `connection`, and waits `patience` for it at most.
///
/// Nothing else ends the wait for a host that vanished: the connection stays open on this side,
/// and once a request was acknowledged, not even TCP gives it up.
async fn alive(connection: &mut PgConnection, patience: Duration) -> sqlx::Result<()> {
    answered_within(patience, sqlx::Connection::ping(connection)).await
}

/// Waits for `answer` of the database, `patience` at most.
async fn answered_within<T>(patience: Duration, answer: impl Future<Output = sqlx::Result<T>>) -> sqlx::Result<T> {
    tokio::time::timeout(patience, answer).await.unwrap_or_else(|_elapsed| {
        let silent = std::io::Error::new(std::io::ErrorKind::TimedOut, "the database does not answer");
        Err(sqlx::Error::Io(silent))
    })
}

/// How the pools of the engine connect.
///
/// A connection is asked whether it is alive before it is handed out, which is a round trip
/// of its own, only if it was idle for longer than [`TRUSTED_IDLE`]: one that was just used
/// is all but certainly alive, and asking every time would double the round trips of every
/// statement. A connection that broke after all fails the statement it was used for. One that
/// does not answer within [`ALIVE_TIMEOUT`] is replaced by another.
///
/// Every session gets `settings` before anything else uses it.
fn pool_options(connections: u32, settings: Settings) -> PgPoolOptions {
    PgPoolOptions::new()
        .max_connections(connections.max(1))
        .after_connect(move |connection, _metadata| {
            let settings = settings.clone();
            Box::pin(async move { settings.give(connection).await })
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

/// How long a transaction may stand still before the database ends its session.
const TRANSACTION_PATIENCE: Duration = Duration::from_secs(5);

/// How many bytes a second reach the database at least.
const SLOWEST_TRANSFER: usize = 1 << 20;

/// How long the database waits for a sign of life of a node before it ends the session: up to
/// 40 seconds.
///
/// Longer than a node waits for one of the database ([`connections::QUIET`] and
/// [`connections::ANSWER`]), so that no session is ended under a node that counts on it still.
const NODE_PATIENCE: [(&str, &str); 4] = [
    ("tcp_keepalives_idle", "10"),
    ("tcp_keepalives_interval", "10"),
    ("tcp_keepalives_count", "3"),
    ("tcp_user_timeout", "30000"),
];

/// How long a node is cut off before the database ends its idle sessions, by [`NODE_PATIENCE`].
const NODE_CUT_OFF: Duration = Duration::from_secs(30);

/// What a session is told of itself as soon as it is connected. Of a setting that is given twice
/// the last counts.
///
/// It is told by a statement, which costs a round trip, and not among the options a connection
/// starts with: a connection pooler in session mode drops those, `PgBouncer` for one, and the
/// session would have none of its settings without a word.
#[derive(Debug, Clone)]
struct Settings(String);

impl Settings {
    /// Returns what has the database end a session when its node is gone, which every session
    /// is given.
    ///
    /// Otherwise a node that vanished or froze in the middle of a transaction keeps the rows it
    /// locked: until TCP gives up, up to hours later, or for as long as it is frozen. And the
    /// idle sessions of nodes that vanished use up the connections the database has. Any user
    /// may set this for a session, on Amazon RDS too.
    ///
    /// A transaction also stands still while its next statement is on its way: before one that
    /// carries much, call [`allow_transfer`].
    fn of_every_session() -> Self {
        let patience = TRANSACTION_PATIENCE.as_millis().to_string();
        Self(String::new())
            .and(NODE_PATIENCE)
            .and([("idle_in_transaction_session_timeout", patience.as_str())])
    }

    /// Adds `more`, whose values are Lamport's own: they are not escaped.
    fn and<const N: usize>(mut self, more: [(&str, &str); N]) -> Self {
        for (setting, value) in more {
            self.0.extend(["SET ", setting, " = '", value, "';"]);
        }
        self
    }

    /// Gives the settings to the session of `connection`.
    async fn give(&self, connection: &mut PgConnection) -> sqlx::Result<()> {
        connection.execute(sqlx::raw_sql(&self.0)).await?;
        Ok(())
    }
}

/// Gives the rest of the transaction on `connection` the time to send a statement of `bytes`
/// over a slow network. Costs a round trip, unless `bytes` are few.
async fn allow_transfer(connection: &mut Session, bytes: usize) -> sqlx::Result<()> {
    let seconds = bytes / SLOWEST_TRANSFER;
    if seconds == 0 {
        return Ok(());
    }
    let patience = TRANSACTION_PATIENCE.as_millis() + 1000 * seconds as u128;
    sqlx::query("SELECT set_config('idle_in_transaction_session_timeout', $1, true)")
        .bind(patience.to_string())
        .execute(connection)
        .await?;
    Ok(())
}

/// Most connections the appends of a node use at once: one per context being appended to,
/// and one that announces appends. What tells the other nodes of this one takes two at most, for
/// a moment every few seconds: its registration, and the registry of handlers.
///
/// With [`FOLLOW_CONNECTIONS`], those of the main pool, the subscription to the changes and the
/// leader session, a node takes 30 unless it is configured otherwise. Three nodes fit into the 100
/// that PostgreSQL allows by default, and with one more for each kind they would not.
const APPEND_CONNECTIONS: u32 = 12;

/// Most connections on which a node reads new events for all streams of a context at once. The
/// contexts share them, each for a moment: a read brings what was stored since the one before.
const FOLLOW_CONNECTIONS: u32 = 4;

/// Returns the settings of the sessions that run few statements often, for the appends and for the
/// read of new events for all streams: those of every session, with every statement planned once
/// for all its executions, by key.
///
/// The statement that stores appends takes arrays of the events' fields. Planned for each
/// execution, which PostgreSQL does when a plan for the lengths of the arrays at hand looks
/// cheaper than one for any, it spends more on planning than on storing. A plan made once is
/// made when the session first runs the statement, possibly while the tables are still
/// empty, when reading a whole table looks as cheap as looking a row up; these statements find
/// their rows by key, so the session plans nothing else. The registry of handlers is written and
/// read whole, in statements that need no other join than nested loops.
///
/// Such a plan knows neither where a read begins nor how many rows it may return, and expects a
/// share of all there are. So a read of a few events looks the dearer the larger the table is, until
/// PostgreSQL compiles the plan each time it runs it: some milliseconds, for a read that takes a
/// hundredth of one. So nothing is compiled.
///
/// Each setting is one the session may make for itself, as every user may, on Amazon RDS too.
fn planned_once() -> Settings {
    Settings::of_every_session().and([
        ("plan_cache_mode", "force_generic_plan"),
        ("enable_seqscan", "off"),
        ("enable_bitmapscan", "off"),
        ("enable_hashjoin", "off"),
        ("enable_mergejoin", "off"),
        ("jit", "off"),
    ])
}

/// The PostgreSQL engine. Cloning is cheap and shares the connection pools.
#[derive(Debug, Clone)]
pub(crate) struct Postgres {
    /// Tells the leader sessions of this process from those of another under the same name.
    process: Uuid,
    pool: Connections,
    /// Where this handle reads stored events and the position of a context: the pool, or
    /// the replica's.
    reads: Connections,
    /// Whether that is the replica's.
    reads_replica: bool,
    /// The pool of the replica, if there is one.
    replica: Option<Connections>,
    /// The pool that appends are written on, and what tells that this node is there and which
    /// handlers it has, and reads those of the others. Clients that read can hold every
    /// connection of the main pool; the node must not look gone then, nor its handlers. They
    /// still do if appends stand still in as many contexts as this pool has connections.
    append_pool: Connections,
    /// The pool that new events are read on for all streams of a context. Those streams all wait for
    /// that read, so it does not wait for clients; and one that stands still, which nobody ends, takes
    /// no connection from the appends.
    follow_pool: Connections,
    appends: Appends<append::Writer>,
    /// What this node knows of the contexts it appends to, whatever handle appends.
    known: Arc<Known>,
    /// How this node's appends were written, whatever handle appends.
    paths: Arc<append::Paths>,
    /// The last events this node appended to each context, whatever handle appends.
    tail: Arc<Tail>,
    /// What the appends that wait may take, whatever handle appends.
    room: Arc<Room>,
    /// The bodies of the events this node read, by the criteria they were read with,
    /// whatever handle reads: the replica's reader too, as a replica holds the same bodies.
    histories: Arc<Histories>,
}

/// Returns when Lamport's schema was made in the database, in microseconds since 1970, if it is
/// there.
///
/// A replica shows its database's, and so does every copy: a dump that was read into another
/// database, or a backup that was restored. Of databases made on their own it is not the same.
async fn schema_made(database: impl PgExecutor<'_>) -> sqlx::Result<Option<i64>> {
    /// The code of a table that there is not.
    const UNDEFINED_TABLE: &str = "42P01";

    let made =
        "SELECT (extract(epoch FROM installed_on) * 1000000)::bigint FROM _sqlx_migrations ORDER BY version LIMIT 1";
    match sqlx::query_scalar(made).fetch_optional(database).await {
        Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some(UNDEFINED_TABLE) => Ok(None),
        made => made,
    }
}

/// Connects to the replica at `url` of the database that `database` is connected to.
///
/// One that has not received the schema yet is taken: nothing is read there until it has. One of a
/// copy of the database is taken as well, because it says the same as the database does.
async fn connect_replica(url: &str, pool: PgPoolOptions, database: &Connections) -> Result<Connections> {
    let options: PgConnectOptions = url
        .parse()
        .map_err(|error| Error::Replica(format!(": its URL cannot be read: {error}")))?;
    let unusable = |reason: &str| {
        let place = options.get_socket().map_or_else(
            || format!("{}:{}", options.get_host(), options.get_port()),
            |socket| socket.display().to_string(),
        );
        Error::Replica(format!(" at {place}: {reason}"))
    };
    let connected = async {
        let pool = match pool.connect_with(options.clone()).await {
            // The pool tried until its time was up and keeps to itself why it was refused.
            Err(sqlx::Error::PoolTimedOut) => {
                answered_within(ANSWER, admitted(&options)).await?;
                return Err(sqlx::Error::PoolTimedOut);
            }
            pool => pool?,
        };
        let made = schema_made(&pool).await?;
        Ok::<_, sqlx::Error>((pool, made))
    };
    let (replica, shown) = connected.await.map_err(|error| unusable(&error.to_string()))?;
    if shown.is_some() && shown != schema_made(database).await? {
        return Err(unusable(
            "it shows another database than this one, or this one as it was before it was made anew",
        ));
    }
    Ok(Connections::new(replica))
}

impl Postgres {
    /// Connects to the database at `url`, brings the schema up to date, and connects to the
    /// replica at `replica_url`, if one is given. Up to `event_cache` bytes of the bodies of
    /// events it reads are kept in memory.
    pub(crate) async fn connect(
        url: &str,
        replica_url: Option<&str>,
        connections: u32,
        event_cache: usize,
    ) -> Result<Self> {
        let options: PgConnectOptions = url.parse()?;
        let every = Settings::of_every_session();
        let pool = pool_options(connections, every.clone())
            .connect_with(options.clone())
            .await?;
        sqlx::migrate!("./migrations").run(&pool).await?;
        let pool = Connections::new(pool);
        let often = |connections| {
            let pool = pool_options(connections, planned_once()).connect_lazy_with(options.clone());
            Connections::new(pool)
        };
        let (append_pool, follow_pool) = (often(APPEND_CONNECTIONS), often(FOLLOW_CONNECTIONS));
        let replica = match replica_url {
            Some(replica_url) => {
                // Boxed, or whatever starts a node would be that much larger.
                let replica = Box::pin(connect_replica(replica_url, pool_options(connections, every), &pool)).await?;
                tokio::spawn(give_up_when_silent(replica.downgrade()));
                Some(replica)
            }
            None => None,
        };
        let known = Arc::new(Known::default());
        let paths = Arc::new(append::Paths::default());
        let tail = Arc::new(Tail::default());
        let room = Arc::new(Room::default());
        Ok(Self {
            process: Uuid::new_v4(),
            histories: Arc::new(Histories::new(event_cache)),
            reads: pool.clone(),
            reads_replica: false,
            appends: Appends::new(
                append::Writer::new(
                    append_pool.clone(),
                    Durability::default(),
                    Arc::clone(&known),
                    Arc::clone(&paths),
                ),
                Arc::clone(&tail),
                Arc::clone(&room),
            ),
            known,
            paths,
            tail,
            room,
            append_pool,
            follow_pool,
            pool,
            replica,
        })
    }

    /// Every pool of connections to the database itself: what is lost with its host.
    fn pools(&self) -> [Connections; 3] {
        [&self.pool, &self.append_pool, &self.follow_pool].map(Connections::clone)
    }
}

impl Engine for Postgres {
    fn with_durability(&self, durability: Durability) -> Arc<dyn Engine> {
        Arc::new(Self {
            appends: Appends::new(
                append::Writer::new(
                    self.append_pool.clone(),
                    durability,
                    Arc::clone(&self.known),
                    Arc::clone(&self.paths),
                ),
                Arc::clone(&self.tail),
                Arc::clone(&self.room),
            ),
            ..self.clone()
        })
    }

    fn replicated(&self) -> bool {
        self.replica.is_some()
    }

    fn reader(&self) -> Arc<dyn Engine> {
        Arc::new(Self {
            reads: self.replica.clone().unwrap_or_else(|| self.pool.clone()),
            reads_replica: self.replica.is_some(),
            ..self.clone()
        })
    }

    fn reads_replica(&self) -> bool {
        self.reads_replica
    }

    fn tail(&self) -> &Arc<Tail> {
        &self.tail
    }

    fn room(&self) -> &Arc<Room> {
        &self.room
    }

    fn event_cache_usage(&self) -> crate::EventCacheUsage {
        self.histories.usage()
    }

    fn append_paths(&self) -> crate::AppendPaths {
        self.paths.so_far()
    }

    /// Those to the database, without the replica's.
    fn pool_usage(&self) -> (u32, u32) {
        self.pools()
            .iter()
            .map(Connections::usage)
            .fold((0, 0), |(in_use, idle), (more_in_use, more_idle)| {
                (in_use + more_in_use, idle + more_idle)
            })
    }
}

#[async_trait]
impl Health for Postgres {
    async fn ping(&self) -> Result<()> {
        sqlx::query("SELECT 1").execute(&self.append_pool).await?;
        Ok(())
    }

    async fn ping_replica(&self) -> Option<Result<()>> {
        let replica = self.replica.as_ref()?;
        // A replica that has not received the schema yet answers, and no read can use it.
        Some(
            sqlx::query("SELECT 1 FROM contexts LIMIT 1")
                .execute(replica)
                .await
                .map(|_| ())
                .map_err(Into::into),
        )
    }
}

#[async_trait]
impl Contexts for Postgres {
    async fn create_context_in(&self, name: &str, group: &str) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        // Taking the group's row, whether it is new or not, keeps a change of leader out
        // until the context is there: the context starts in the group's current term. A new group
        // has an epoch before its first leader, for a node that still remembers another of its
        // name.
        let epoch: i64 = sqlx::query_scalar(
            "INSERT INTO replication_groups (name, epoch) VALUES ($1, nextval('replication_group_epochs')) \
             ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name RETURNING epoch",
        )
        .bind(group)
        .fetch_one(&mut tx)
        .await?;
        let created = sqlx::query(
            "INSERT INTO contexts (name, replication_group, leader_epoch) VALUES ($1, $2, $3) \
             ON CONFLICT DO NOTHING",
        )
        .bind(name)
        .bind(group)
        .bind(epoch)
        .execute(&mut tx)
        .await?;
        if created.rows_affected() == 0 {
            // Nothing is kept, a group made for the context included.
            tx.rollback().await?;
            return Ok(false);
        }
        // Announced, so that the nodes elect a leader for a new group, and learn of a
        // context that joined one, without waiting for their next look at the contexts.
        notify(&mut tx, cluster::CREATED_CHANNEL, name).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn delete_context(&self, name: &str) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        // The group's row first, as a change of leader takes it, then the context's, which
        // keeps the writes to it out from here on.
        let group: Option<String> = sqlx::query_scalar(
            "SELECT name FROM replication_groups \
             WHERE name = (SELECT replication_group FROM contexts WHERE name = $1) FOR UPDATE",
        )
        .bind(name)
        .fetch_optional(&mut tx)
        .await?;
        let found: Option<i64> = sqlx::query_scalar("SELECT id FROM contexts WHERE name = $1 FOR UPDATE")
            .bind(name)
            .fetch_optional(&mut tx)
            .await?;
        if found.is_none() {
            tx.rollback().await?;
            return Ok(false);
        }
        // What refers to the context by name, which is little, goes now; what grows with it
        // stays for the reclaimer, keyed by its identifier.
        for statement in [
            "DELETE FROM append_receipts WHERE context = $1",
            "DELETE FROM persistent_streams WHERE context = $1",
            "DELETE FROM processor_balancing WHERE context = $1",
        ] {
            sqlx::query(statement).bind(name).execute(&mut tx).await?;
        }
        // The name is free from now on: a context of the same name may be created at once,
        // and is another context.
        sqlx::query(
            "UPDATE contexts SET former_name = name, name = NULL, replication_group = NULL, deleted_at = now() \
             WHERE name = $1",
        )
        .bind(name)
        .execute(&mut tx)
        .await?;
        if let Some(group) = group {
            sqlx::query(
                "DELETE FROM replication_groups g WHERE g.name = $1 \
                 AND NOT EXISTS (SELECT 1 FROM contexts c WHERE c.replication_group = g.name)",
            )
            .bind(group)
            .execute(&mut tx)
            .await?;
        }
        notify(&mut tx, cluster::DELETED_CHANNEL, name).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn reclaim(&self, rows: i64) -> Result<Reclaimed> {
        let mut tx = self.pool.begin().await?;
        // One deleted context at a time per node; another node takes another.
        let claimed: Option<i64> =
            sqlx::query_scalar("SELECT id FROM contexts WHERE name IS NULL ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED")
                .fetch_optional(&mut tx)
                .await?;
        let Some(id) = claimed else {
            tx.rollback().await?;
            return Ok(Reclaimed::Nothing);
        };
        // Each table's primary key begins with the context, so the rows of one context are
        // found by an index range; they go a batch at a time, by their physical address.
        for table in ["dcb_tags", "dcb_events", "dcb_snapshots", "accepted_commands"] {
            let removed = sqlx::query(&format!(
                "DELETE FROM {table} WHERE ctid = ANY(ARRAY(SELECT ctid FROM {table} WHERE context_id = $1 LIMIT $2))"
            ))
            .bind(id)
            .bind(rows)
            .execute(&mut tx)
            .await?
            .rows_affected();
            if removed > 0 {
                tx.commit().await?;
                return Ok(Reclaimed::Rows(removed));
            }
        }
        sqlx::query("DELETE FROM contexts WHERE id = $1")
            .bind(id)
            .execute(&mut tx)
            .await?;
        tx.commit().await?;
        Ok(Reclaimed::Context)
    }

    async fn contexts(&self) -> Result<Vec<String>> {
        Ok(
            sqlx::query_scalar("SELECT name FROM contexts WHERE name IS NOT NULL ORDER BY name")
                .fetch_all(&self.pool)
                .await?,
        )
    }

    async fn context_summaries(&self) -> Result<Vec<ContextSummary>> {
        let rows = sqlx::query(
            "SELECT c.name, c.replication_group, c.next_token, \
             (SELECT COUNT(*) FROM dcb_snapshots s WHERE s.context_id = c.id), c.command_deadline_ms \
             FROM contexts c WHERE c.name IS NOT NULL ORDER BY c.name",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(ContextSummary {
                    name: row.try_get(0)?,
                    group: row.try_get(1)?,
                    events: row.try_get(2)?,
                    snapshots: row.try_get(3)?,
                    command_deadline: row.try_get::<Option<i64>, _>(4)?.map(from_millis),
                })
            })
            .collect()
    }

    async fn next_position(&self, context: &str) -> Result<i64> {
        sqlx::query_scalar("SELECT next_token FROM contexts WHERE name = $1")
            .bind(context)
            .fetch_optional(&self.reads)
            .await?
            .ok_or_else(|| Error::UnknownContext(context.to_owned()))
    }

    async fn heads(&self, contexts: &[String]) -> Result<Vec<ContextHead>> {
        let rows = sqlx::query("SELECT name, id, next_token FROM contexts WHERE name = ANY($1)")
            .bind(contexts)
            .fetch_all(&self.reads)
            .await?;
        rows.iter()
            .map(|row| {
                Ok(ContextHead {
                    name: row.try_get(0)?,
                    id: row.try_get(1)?,
                    position: row.try_get(2)?,
                })
            })
            .collect()
    }
}

/// Locks the context row for the rest of the transaction, against other appends and against
/// a change of leader.
///
/// The lock is the weakest that does both. It leaves the row open to the key-share locks of
/// the writes that only refer to the context, such as storing a snapshot, so those do not
/// wait for appends; a change of leader takes the full row lock and waits for both.
async fn lock_context(connection: &mut Session, context: &str) -> Result<Locked> {
    lock_context_for(connection, context, Durability::Flushed).await
}

/// Locks the context row as [`lock_context`] does, for a transaction whose commit is
/// confirmed as `durability` says.
///
/// The setting is made in the statement that takes the lock, which costs no round trip of
/// its own; `set_config` with `true` holds for the rest of the transaction only.
async fn lock_context_for(connection: &mut Session, context: &str, durability: Durability) -> Result<Locked> {
    let statement = match durability {
        Durability::Flushed => {
            "SELECT id, next_token, leader_epoch, revision FROM contexts WHERE name = $1 FOR NO KEY UPDATE"
        }
        Durability::Deferred => {
            "SELECT id, next_token, leader_epoch, revision, set_config('synchronous_commit', 'off', true) \
             FROM contexts WHERE name = $1 FOR NO KEY UPDATE"
        }
    };
    let row = sqlx::query(statement)
        .bind(context)
        .fetch_optional(connection)
        .await?
        .ok_or_else(|| Error::UnknownContext(context.to_owned()))?;
    Ok(Locked {
        id: row.try_get(0)?,
        next_token: row.try_get(1)?,
        leader_epoch: row.try_get(2)?,
        revision: row.try_get(3)?,
    })
}

/// The start of a statement that writes to `context` as its leader in the term with the
/// epoch bound as `$2`, or as whoever is asked if `$2` is null.
///
/// It defines `term`, which holds the context's identifier and epoch and keeps a change of leader out until
/// the transaction ends, and `fenced`, which has a row only if the write may go ahead. The
/// statement must select `leader_epoch` from `term` at its end, for [`check_term`].
const FENCED: &str = "WITH term AS (SELECT id, leader_epoch FROM contexts WHERE name = $1 FOR KEY SHARE), \
     fenced AS (SELECT 1 FROM term WHERE $2::bigint IS NULL OR leader_epoch = $2)";

/// The identifier of a context, in a query that names it.
///
/// The rows of a context's events, tags, and snapshots are keyed by its identifier, which a
/// context keeps for as long as it exists and which is never given to another, so that a
/// context of the same name made after a deletion is never mistaken for the old one. Queries
/// name the context and look the identifier up in the statement itself, which costs an index
/// lookup on a small table and is always the identifier of the context that has the name now.
pub(crate) trait PushContext {
    /// Pushes the identifier of the context named `name`, or null if there is none.
    fn push_context(&mut self, name: &str) -> &mut Self;
}

impl PushContext for sqlx::QueryBuilder<'_, sqlx::Postgres> {
    fn push_context(&mut self, name: &str) -> &mut Self {
        self.push("(SELECT id FROM contexts WHERE name = ")
            .push_bind(name.to_owned())
            .push(")")
    }
}

/// Tells what a statement that began with [`FENCED`] did, from the row it returned.
fn check_term(term: Option<sqlx::postgres::PgRow>, context: &str, epoch: Option<i64>) -> Result<()> {
    let term = term.ok_or_else(|| Error::UnknownContext(context.to_owned()))?;
    let current: i64 = term.try_get(0)?;
    match epoch {
        Some(epoch) if epoch != current => Err(Error::NotLeader {
            context: context.to_owned(),
            epoch,
        }),
        _ => Ok(()),
    }
}

/// Queues a notification that is delivered to every node when the transaction commits.
async fn notify(connection: &mut Session, channel: &str, context: &str) -> Result<()> {
    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(channel)
        .bind(context)
        .execute(connection)
        .await?;
    Ok(())
}

/// Maps rows of `(position, body)` to [`Stored`] values.
fn stored(rows: &[sqlx::postgres::PgRow]) -> Result<Vec<Stored>> {
    rows.iter()
        .map(|row| {
            Ok(Stored {
                position: row.try_get(0)?,
                body: row.try_get(1)?,
                tags: None,
            })
        })
        .collect()
}

/// Reads stored events whose rows also hold the keys and the values of their tags, in the
/// third and fourth column.
fn stored_with_tags(rows: &[sqlx::postgres::PgRow]) -> Result<Vec<Stored>> {
    rows.iter()
        .map(|row| {
            Ok(Stored {
                position: row.try_get(0)?,
                body: row.try_get(1)?,
                tags: Some(tags_of(row, 2)?),
            })
        })
        .collect()
}

/// Reads the tags of an event from the keys in column `keys` of `row` and the values in the
/// column after it.
fn tags_of(row: &sqlx::postgres::PgRow, keys: usize) -> Result<Vec<Tag>> {
    let names: Vec<Vec<u8>> = row.try_get(keys)?;
    let values: Vec<Vec<u8>> = row.try_get(keys + 1)?;
    Ok(names
        .into_iter()
        .zip(values)
        .map(|(key, value)| Tag { key, value })
        .collect())
}

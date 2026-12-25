//! Leadership on PostgreSQL: a group's lock is a session-level advisory lock, taken on a
//! leader session, a connection the node opens for nothing else and keeps open, because an
//! advisory lock belongs to the database session that took it: it must not go through the
//! pool, whose connections come and go, nor through anything that hands a session to
//! another client between transactions. When the session ends, however it ends, PostgreSQL
//! releases its locks and another node can take over.
//!
//! The session also holds a lock named after its node, a shared one that nobody ever waits
//! for: while it is held, the node can lead. It says so without a row that could go stale.

use std::collections::HashSet;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::postgres::PgAdvisoryLock;
use sqlx::{ConnectOptions as _, Connection as _, Either, PgConnection, Row};

use crate::Result;
use crate::engine::Leadership;
use crate::leadership::{ContextLeader, LeaderLocks, Term};
use crate::postgres::cluster::LEADER_CHANNEL;
use crate::postgres::{Postgres, without_idle_transactions};

/// Prefix of the text an advisory lock key is derived from, followed by the group name.
const LOCK_PREFIX: &str = "lamport/group-leader/";

/// Prefix of the text the key of a node's own lock is derived from, followed by its name.
const NODE_LOCK_PREFIX: &str = "lamport/leader-node/";

/// Prefix of the application name of a leader session, followed by the node name. It is
/// what tells the session apart from the node's other connections in `pg_stat_activity`.
const LEADER_SESSION_PREFIX: &str = "lamport-leader/";

/// Returns the advisory lock of the replication group `group`.
fn lock_of(group: &str) -> PgAdvisoryLock {
    PgAdvisoryLock::new(format!("{LOCK_PREFIX}{group}"))
}

/// Returns the advisory lock that shows that the node `node` has a leader session.
fn lock_of_node(node: &str) -> PgAdvisoryLock {
    PgAdvisoryLock::new(format!("{NODE_LOCK_PREFIX}{node}"))
}

/// Whether `error` says that a lock was not to be had within the session's `lock_timeout`.
fn waited_in_vain(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Database(refused) if refused.code().as_deref() == Some("55P03"))
}

fn context_leader(row: &sqlx::postgres::PgRow) -> Result<ContextLeader> {
    Ok(ContextLeader {
        context: row.try_get(0)?,
        group: row.try_get(1)?,
        epoch: row.try_get(2)?,
        node: row.try_get(3)?,
        endpoint: row.try_get(4)?,
    })
}

/// The registry columns of every context.
const SELECT_LEADERS: &str = "SELECT c.name, g.name, g.epoch, g.node_id, g.endpoint \
     FROM contexts c JOIN replication_groups g ON g.name = c.replication_group";

/// Writes the epoch of a term of `group` that has just begun or ended to the group's
/// contexts and announces the change.
///
/// It waits for the writes in flight to those contexts, and every write still carrying an
/// earlier epoch is refused from then on. It takes the full lock of each context row for
/// that: appends hold a lock that keeps other appends out, the other writes one that keeps
/// nobody out but this. The caller holds the lock of the group's row, which keeps a context
/// from joining the group with the epoch of the term before.
async fn mark_term(connection: &mut PgConnection, group: &str, epoch: i64) -> sqlx::Result<()> {
    sqlx::query(
        "WITH locked AS ( \
             SELECT name FROM contexts WHERE replication_group = $1 ORDER BY name FOR UPDATE \
         ), marked AS ( \
             UPDATE contexts c SET leader_epoch = $2 FROM locked WHERE c.name = locked.name \
         ) \
         SELECT pg_notify($3, $1)",
    )
    .bind(group)
    .bind(epoch)
    .bind(LEADER_CHANNEL)
    .execute(connection)
    .await?;
    Ok(())
}

#[async_trait]
impl Leadership for Postgres {
    async fn context_leaders(&self) -> Result<Vec<ContextLeader>> {
        let rows = sqlx::query(&format!("{SELECT_LEADERS} ORDER BY c.name"))
            .fetch_all(&self.pool)
            .await?;
        rows.iter().map(context_leader).collect()
    }

    async fn context_leader(&self, context: &str) -> Result<Option<ContextLeader>> {
        let row = sqlx::query(&format!("{SELECT_LEADERS} WHERE c.name = $1"))
            .bind(context)
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(context_leader).transpose()
    }

    async fn leaders_named(&self, name: &str) -> Result<Vec<ContextLeader>> {
        let rows = sqlx::query(&format!(
            "{SELECT_LEADERS} WHERE c.name = $1 OR c.replication_group = $1 ORDER BY c.name"
        ))
        .bind(name)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(context_leader).collect()
    }

    async fn prune_append_receipts(&self, age: Duration) -> Result<u64> {
        let removed = sqlx::query("DELETE FROM append_receipts WHERE written_at < now() - make_interval(secs => $1)")
            .bind(age.as_secs_f64())
            .execute(&self.pool)
            .await?;
        Ok(removed.rows_affected())
    }

    async fn leader_session(&self, node: &str, timeout: Duration) -> Result<Box<dyn LeaderLocks>> {
        let options = match &self.session {
            Some(options) => options.0.clone(),
            None => (*self.pool.connect_options()).clone(),
        };
        // The server probes an idle session and gives up on one that does not acknowledge
        // what it was sent, so that a node that vanished without closing its connection
        // loses its locks after `timeout` rather than after hours. Any user may set these
        // for a session. A third of the time idle, then two probes a third apart.
        let seconds = timeout.as_secs().max(1) + u64::from(timeout.subsec_nanos() > 0);
        let third = seconds.div_ceil(3).to_string();
        let mut connection = without_idle_transactions(options)
            .application_name(&format!("{LEADER_SESSION_PREFIX}{node}"))
            .options([
                ("tcp_keepalives_idle", third.as_str()),
                ("tcp_keepalives_interval", third.as_str()),
                ("tcp_keepalives_count", "2"),
                ("tcp_user_timeout", (seconds * 1000).to_string().as_str()),
                // A change of term waits for the group's row and then for the rows of its
                // contexts, which a write in flight may hold for longer than the session may
                // go unanswered. Given up then, the session would hold the locks of all its
                // groups until its wait is over. Zero would be no limit.
                ("lock_timeout", (timeout.as_millis() / 3).max(1).to_string().as_str()),
            ])
            .connect()
            .await?;
        // Shared, so that a node that starts again does not wait for what is left of its
        // last session. SQLx takes a lock by its name in exclusive mode only.
        sqlx::query("SELECT pg_advisory_lock_shared($1)")
            .bind(lock_of_node(node).key().as_bigint())
            .execute(&mut connection)
            .await?;
        Ok(Box::new(Session { connection }))
    }
}

/// The connection a node holds its group locks on.
#[derive(Debug)]
struct Session {
    connection: PgConnection,
}

impl Session {
    /// Returns the keys of the advisory locks that any session of the database holds.
    async fn held(&mut self) -> Result<HashSet<i64>> {
        // An advisory lock taken by one 64-bit key shows as the two halves of the key.
        let held = sqlx::query_scalar(
            "SELECT (classid::bigint << 32) | objid::bigint FROM pg_locks \
             WHERE locktype = 'advisory' AND objsubid = 1 AND granted \
             AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
        )
        .fetch_all(&mut self.connection)
        .await?;
        Ok(held.into_iter().collect())
    }

    /// Starts a term in one transaction, and returns its epoch; `None` if there is no such
    /// group.
    async fn start_term(&mut self, group: &str, node: &str, endpoint: &str) -> sqlx::Result<Option<i64>> {
        // Two statements: the second must see a context that joined the group while the
        // first waited for the group's row.
        let mut term = self.connection.begin().await?;
        let epoch: Option<i64> = sqlx::query_scalar(
            "UPDATE replication_groups SET epoch = nextval('replication_group_epochs'), \
                 node_id = $2, endpoint = $3, elected_at = now() \
             WHERE name = $1 RETURNING epoch",
        )
        .bind(group)
        .bind(node)
        .bind(endpoint)
        .fetch_optional(&mut *term)
        .await?;
        let Some(epoch) = epoch else {
            term.rollback().await?;
            return Ok(None);
        };
        mark_term(&mut term, group, epoch).await?;
        term.commit().await?;
        Ok(Some(epoch))
    }

    /// Ends the term with `epoch` in one transaction, unless another has begun since.
    async fn finish_term(&mut self, group: &str, epoch: i64) -> sqlx::Result<()> {
        let mut term = self.connection.begin().await?;
        let vacated: Option<i64> = sqlx::query_scalar(
            "UPDATE replication_groups SET epoch = nextval('replication_group_epochs'), \
                 node_id = NULL, endpoint = NULL \
             WHERE name = $1 AND epoch = $2 RETURNING epoch",
        )
        .bind(group)
        .bind(epoch)
        .fetch_optional(&mut *term)
        .await?;
        if let Some(vacated) = vacated {
            mark_term(&mut term, group, vacated).await?;
        }
        term.commit().await
    }
}

#[async_trait]
impl LeaderLocks for Session {
    async fn free(&mut self, groups: &[String]) -> Result<Vec<bool>> {
        let held = self.held().await?;
        Ok(groups
            .iter()
            .map(|group| lock_of(group).key().as_bigint().is_none_or(|key| !held.contains(&key)))
            .collect())
    }

    async fn present(&mut self, nodes: &[String]) -> Result<Vec<bool>> {
        let held = self.held().await?;
        Ok(nodes
            .iter()
            .map(|node| {
                lock_of_node(node)
                    .key()
                    .as_bigint()
                    .is_some_and(|key| held.contains(&key))
            })
            .collect())
    }

    async fn check(&mut self) -> Result<()> {
        Ok(self.connection.ping().await?)
    }

    async fn lock(&mut self, group: &str) -> Result<bool> {
        match lock_of(group).try_acquire(&mut self.connection).await? {
            // The lock is to outlive the guard: it is released by name, or with the session.
            Either::Left(guard) => {
                let _connection = guard.leak();
                Ok(true)
            }
            Either::Right(_) => Ok(false),
        }
    }

    async fn unlock(&mut self, group: &str) -> Result<()> {
        lock_of(group).force_release(&mut self.connection).await?;
        Ok(())
    }

    async fn begin_term(&mut self, group: &str, node: &str, endpoint: &str) -> Result<Term> {
        // The commit waits for a lock as well, for the notification in the transaction. A
        // transaction that did not get one is rolled back whole.
        match self.start_term(group, node, endpoint).await {
            Ok(Some(epoch)) => Ok(Term::Begun(epoch)),
            Ok(None) => Ok(Term::NoGroup),
            Err(error) if waited_in_vain(&error) => Ok(Term::Busy),
            Err(error) => Err(error.into()),
        }
    }

    async fn end_term(&mut self, group: &str, epoch: i64) -> Result<bool> {
        match self.finish_term(group, epoch).await {
            Ok(()) => Ok(true),
            Err(error) if waited_in_vain(&error) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    async fn close(self: Box<Self>) -> Result<()> {
        self.connection.close().await?;
        Ok(())
    }
}

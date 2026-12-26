//! Leadership on PostgreSQL: a group's lock is a session-level advisory lock, taken on a
//! leader session, a connection the node opens for nothing else and keeps open, because an
//! advisory lock belongs to the database session that took it: it must not go through the
//! pool, whose connections come and go, nor through anything that hands a session to
//! another client between transactions. When the session ends, however it ends, PostgreSQL
//! releases its locks and another node can take over.
//!
//! The session also holds a lock named after its node. While it is held, the node can lead,
//! which it says without a row that could go stale, and no other node can have its name.

use std::collections::HashSet;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::postgres::{PgAdvisoryLock, PgAdvisoryLockGuard};
use sqlx::{ConnectOptions as _, Connection as _, Either, PgConnection, PgExecutor, Row};

use crate::engine::Leadership;
use crate::leadership::{ContextLeader, LeaderLocks, Term};
use crate::postgres::cluster::{LEADER_CHANNEL, nodes};
use crate::postgres::{NODE_CUT_OFF, Postgres, Settings, TRANSACTION_PATIENCE};
use crate::{Error, NodeRecord, Result};

/// Prefix of the text an advisory lock key is derived from, followed by the group name.
const LOCK_PREFIX: &str = "lamport/group-leader/";

/// Prefix of the text the key of a node's own lock is derived from, followed by its name.
const NODE_LOCK_PREFIX: &str = "lamport/leader-node/";

/// Prefix of the text the key of the lock is derived from that tells which process has a node's
/// name, followed by the process and the name.
const PROCESS_LOCK_PREFIX: &str = "lamport/leader-process/";

/// Prefix of the application name of a leader session, followed by the node name. It is
/// what tells the session apart from the node's other connections in `pg_stat_activity`.
const LEADER_SESSION_PREFIX: &str = "lamport-leader/";

/// Returns the advisory lock of the replication group `group`.
fn lock_of(group: &str) -> PgAdvisoryLock {
    PgAdvisoryLock::new(format!("{LOCK_PREFIX}{group}"))
}

/// Returns the advisory lock that gives the node `node` its name, for as long as its leader
/// session is open.
fn lock_of_node(node: &str) -> PgAdvisoryLock {
    PgAdvisoryLock::new(format!("{NODE_LOCK_PREFIX}{node}"))
}

/// How long, in milliseconds, a change of term waits for the writes in flight, on a session that
/// may go unanswered for `timeout`. Never zero, which would be no limit.
fn term_patience(timeout: Duration) -> u128 {
    (timeout.as_millis() / 3).max(1)
}

/// How long, in milliseconds, a change of term may take in all, on a session that may go
/// unanswered for `timeout`. The node gives up one that does, and with it all its groups, so
/// this ends before, with time left for the commit.
fn term_limit(timeout: Duration) -> i64 {
    // More than fits the setting is as good as no limit.
    i32::try_from(timeout.as_millis() * 3 / 4)
        .unwrap_or(i32::MAX)
        .max(1)
        .into()
}

/// Returns the settings of a leader session, which may go unanswered for `timeout`.
fn leader_settings(timeout: Duration) -> Settings {
    let cut_off = timeout.max(NODE_CUT_OFF).as_millis().to_string();
    let patience = timeout.min(TRANSACTION_PATIENCE).as_millis().max(1).to_string();
    Settings::of_every_session().and([
        // The limit on an idle session leaves out one whose transaction stands still.
        ("idle_in_transaction_session_timeout", patience.as_str()),
        // The node may be cut off for as long as it may leave the session unused.
        ("tcp_user_timeout", cut_off.as_str()),
        // The server ends a session that nobody used for `timeout`, and with it the
        // locks: the node vanished, or its process stands still, and its host may
        // still answer for the connection. A node that runs uses its session more
        // often than that. Any user may set this for a session.
        ("idle_session_timeout", timeout.as_millis().max(1).to_string().as_str()),
        // A change of term waits for the group's row and then for the rows of its
        // contexts, which a write in flight may hold for longer than the session may
        // go unanswered. Given up then, the session would hold the locks of all its
        // groups until its wait is over.
        ("lock_timeout", term_patience(timeout).to_string().as_str()),
    ])
}

/// Whether `error` says that a lock was not to be had within the session's `lock_timeout`, or
/// all of them within the `statement_timeout` of the transaction.
fn waited_in_vain(error: &sqlx::Error) -> bool {
    matches!(error, sqlx::Error::Database(refused) if matches!(refused.code().as_deref(), Some("55P03" | "57014")))
}

/// Reads the registry: what it says of every context, or of the context `name` and those of
/// the group `name`.
async fn registry(connection: impl PgExecutor<'_>, name: Option<&str>) -> Result<Vec<ContextLeader>> {
    let which = name.map_or("", |_| "WHERE c.name = $1 OR c.replication_group = $1");
    let statement = format!("{SELECT_LEADERS} {which} ORDER BY c.name");
    let mut query = sqlx::query(&statement);
    if let Some(name) = name {
        query = query.bind(name);
    }
    let rows = query.fetch_all(connection).await?;
    rows.iter().map(context_leader).collect()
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
///
/// The transaction's `statement_timeout` is for the wait. A group may have more contexts than
/// are marked in that time, so marking them has what is left of `limit` milliseconds since the
/// transaction began.
async fn mark_term(connection: &mut PgConnection, group: &str, epoch: i64, limit: i64) -> sqlx::Result<()> {
    sqlx::query(
        "WITH locked AS ( \
             SELECT name FROM contexts WHERE replication_group = $1 ORDER BY name FOR UPDATE \
         ) \
         SELECT count(*), set_config('statement_timeout', GREATEST(1, \
             $2 - (EXTRACT(EPOCH FROM clock_timestamp() - transaction_timestamp()) * 1000)::bigint)::text, true) \
         FROM locked",
    )
    .bind(group)
    .bind(limit)
    .execute(&mut *connection)
    .await?;
    sqlx::query(
        "WITH marked AS ( \
             UPDATE contexts SET leader_epoch = $2 WHERE replication_group = $1 \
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
        registry(&self.pool, None).await
    }

    async fn context_leader(&self, context: &str) -> Result<Option<ContextLeader>> {
        let row = sqlx::query(&format!("{SELECT_LEADERS} WHERE c.name = $1"))
            .bind(context)
            .fetch_optional(&self.pool)
            .await?;
        row.as_ref().map(context_leader).transpose()
    }

    async fn leaders_named(&self, name: &str) -> Result<Vec<ContextLeader>> {
        registry(&self.pool, Some(name)).await
    }

    async fn prune_append_receipts(&self, age: Duration) -> Result<u64> {
        let removed = sqlx::query("DELETE FROM append_receipts WHERE written_at < now() - make_interval(secs => $1)")
            .bind(age.as_secs_f64())
            .execute(&self.pool)
            .await?;
        Ok(removed.rows_affected())
    }

    async fn leader_session(&self, node: &str, timeout: Duration) -> Result<Box<dyn LeaderLocks>> {
        let name = format!("{LEADER_SESSION_PREFIX}{node}");
        let options = self.pool.options().application_name(&name);
        let mut connection = options.connect().await?;
        // Before it takes a lock: without them nothing ends the session of a node that froze.
        leader_settings(timeout).give(&mut connection).await?;
        let mut session = Session {
            connection,
            patience: term_patience(timeout).to_string(),
            limit: term_limit(timeout),
        };
        // The lock of the process first: every session of this process that has the name has that
        // one too, so whoever has the name once it is taken is another process.
        let process = PgAdvisoryLock::new(format!("{PROCESS_LOCK_PREFIX}{}/{node}", self.process));
        if !session.take(&process).await? {
            return Err(Error::EarlierSession);
        }
        // Waited for, as long as the session's `lock_timeout` allows: a session that ends, this
        // process's own among them, lets go of its locks one after the other.
        let name = lock_of_node(node);
        let taken = name.acquire(&mut session.connection).await;
        // The lock is to outlive the guard.
        match taken.map(PgAdvisoryLockGuard::leak) {
            Ok(_) => Ok(Box::new(session)),
            Err(error) if waited_in_vain(&error) => {
                // Not left to the end of the session, which comes a moment later: this process
                // may have asked again by then, and would take what is left of this for its own.
                process.force_release(&mut session.connection).await?;
                Err(Error::NameTaken(node.to_owned()))
            }
            Err(error) => Err(error.into()),
        }
    }
}

/// Selects the keys of the advisory locks that any session of the database holds. A lock taken by
/// one 64-bit key shows as the two halves of the key.
const HELD_LOCKS: &str = "SELECT (classid::bigint << 32) | objid::bigint FROM pg_locks \
     WHERE locktype = 'advisory' AND objsubid = 1 AND granted \
     AND database = (SELECT oid FROM pg_database WHERE datname = current_database())";

/// The connection a node holds its group locks on.
#[derive(Debug)]
struct Session {
    connection: PgConnection,
    /// How long a change of term waits for all the contexts of its group, in milliseconds.
    patience: String,
    /// How long a change of term may take in all, in milliseconds.
    limit: i64,
}

impl Session {
    /// Returns the keys of the advisory locks that any session of the database holds.
    async fn held(&mut self) -> Result<HashSet<i64>> {
        let held = sqlx::query_scalar(HELD_LOCKS).fetch_all(&mut self.connection).await?;
        Ok(held.into_iter().collect())
    }

    /// Takes `lock` for as long as the session lasts, or until it is released by its key, if no
    /// session has it, and tells whether it did.
    async fn take(&mut self, lock: &PgAdvisoryLock) -> Result<bool> {
        match lock.try_acquire(&mut self.connection).await? {
            // The lock is to outlive the guard.
            Either::Left(guard) => {
                let _connection = guard.leak();
                Ok(true)
            }
            Either::Right(_) => Ok(false),
        }
    }

    /// Starts a term in one transaction, and returns its epoch; `None` if there is no such
    /// group.
    async fn start_term(&mut self, group: &str, node: &str, endpoint: &str) -> sqlx::Result<Option<i64>> {
        // Two statements: the second must see a context that joined the group while the
        // first waited for the group's row. `lock_timeout` holds for each row the second waits
        // for, so it gets a limit for all of them.
        let mut term = self.connection.begin().await?;
        let epoch: Option<i64> = sqlx::query_scalar(
            "UPDATE replication_groups SET epoch = nextval('replication_group_epochs'), \
                 node_id = $2, endpoint = $3, elected_at = now() \
             WHERE name = $1 RETURNING epoch, set_config('statement_timeout', $4, true)",
        )
        .bind(group)
        .bind(node)
        .bind(endpoint)
        .bind(&self.patience)
        .fetch_optional(&mut *term)
        .await?;
        let Some(epoch) = epoch else {
            term.rollback().await?;
            return Ok(None);
        };
        mark_term(&mut term, group, epoch, self.limit).await?;
        term.commit().await?;
        Ok(Some(epoch))
    }

    /// Ends the term with `epoch` in one transaction, unless another has begun since.
    async fn finish_term(&mut self, group: &str, epoch: i64) -> sqlx::Result<()> {
        let mut term = self.connection.begin().await?;
        let vacated: Option<i64> = sqlx::query_scalar(
            "UPDATE replication_groups SET epoch = nextval('replication_group_epochs'), \
                 node_id = NULL, endpoint = NULL \
             WHERE name = $1 AND epoch = $2 RETURNING epoch, set_config('statement_timeout', $3, true)",
        )
        .bind(group)
        .bind(epoch)
        .bind(&self.patience)
        .fetch_optional(&mut *term)
        .await?;
        if let Some(vacated) = vacated {
            mark_term(&mut term, group, vacated, self.limit).await?;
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

    async fn registry(&mut self, name: Option<&str>) -> Result<Vec<ContextLeader>> {
        registry(&mut self.connection, name).await
    }

    async fn nodes(&mut self) -> Result<Vec<NodeRecord>> {
        nodes(&mut self.connection).await
    }

    async fn check(&mut self) -> Result<()> {
        Ok(self.connection.ping().await?)
    }

    async fn lock(&mut self, group: &str) -> Result<bool> {
        self.take(&lock_of(group)).await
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
            Err(error) if waited_in_vain(&error) => {
                // Has the transaction rolled back now, and not with the next statement: the
                // database ends a session whose transaction stands still.
                self.connection.ping().await?;
                Ok(false)
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn close(self: Box<Self>) -> Result<()> {
        self.connection.close().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Returns what a session with `settings` has for `setting`: the last value given.
    fn value(settings: &Settings, setting: &str) -> u128 {
        let last = settings.0.rsplit_once(&format!("SET {setting} = '")).unwrap().1;
        last.split('\'').next().unwrap().parse().unwrap()
    }

    #[test]
    fn the_database_keeps_a_leader_session_for_as_long_as_its_node_counts_on_it() {
        for seconds in [2, 5, 30, 31, 90] {
            let timeout = Duration::from_secs(seconds);
            let settings = leader_settings(timeout);
            assert_eq!(value(&settings, "idle_session_timeout"), timeout.as_millis());
            let cut_off = value(&settings, "tcp_user_timeout");
            assert!(cut_off >= timeout.as_millis(), "{seconds} s: {cut_off} ms");
            // Not longer in the middle of a transaction, and no longer than any other session.
            let patience = value(&settings, "idle_in_transaction_session_timeout");
            assert_eq!(patience, timeout.min(TRANSACTION_PATIENCE).as_millis());
        }
    }
}

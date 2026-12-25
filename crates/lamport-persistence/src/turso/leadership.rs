//! Leadership on Turso. One process uses the database, so a group's lock is an entry in a
//! set the process holds, and a leader session is a handle on that set. A term is started
//! and ended in the database as on PostgreSQL, so writes are fenced the same way.

use std::collections::HashSet;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use async_trait::async_trait;

use crate::engine::Leadership;
use crate::leadership::{ContextLeader, LeaderLocks, Term};
use crate::turso::cluster::nodes;
use crate::turso::sql::{Row, Sql};
use crate::turso::{Db, Turso, Tx, now};
use crate::{Change, NodeRecord, Result};

/// The registry columns of every context.
const SELECT_LEADERS: &str = "SELECT c.name, g.name, g.epoch, g.node_id, g.endpoint \
     FROM contexts c JOIN replication_groups g ON g.name = c.replication_group";

fn context_leader(row: &Row) -> Result<ContextLeader> {
    Ok(ContextLeader {
        context: row.text(0)?,
        group: row.text(1)?,
        epoch: row.int(2)?,
        node: row.opt_text(3)?,
        endpoint: row.opt_text(4)?,
    })
}

/// Writes the epoch of a term of `group` that has just begun or ended to the group's
/// contexts and announces the change. The transaction holds the connection, so no write is
/// in flight to those contexts.
async fn mark_term(tx: &mut Tx<'_>, group: &str, epoch: i64) -> Result<()> {
    tx.execute(
        Sql::new("UPDATE contexts SET leader_epoch = ")
            .bind(epoch)
            .push(" WHERE replication_group = ")
            .bind(group),
    )
    .await?;
    tx.notify(Change::Leader(group.to_owned()));
    Ok(())
}

/// Reads the registry: what it says of every context, or of the context `name` and those of
/// the group `name`.
async fn registry(db: &Db, name: Option<&str>) -> Result<Vec<ContextLeader>> {
    let mut query = Sql::new(SELECT_LEADERS);
    if let Some(name) = name {
        query
            .push(" WHERE c.name = ")
            .bind(name)
            .push(" OR c.replication_group = ")
            .bind(name);
    }
    db.query(query.push(" ORDER BY c.name"))
        .await?
        .iter()
        .map(context_leader)
        .collect()
}

#[async_trait]
impl Leadership for Turso {
    async fn context_leaders(&self) -> Result<Vec<ContextLeader>> {
        registry(&self.db, None).await
    }

    async fn context_leader(&self, context: &str) -> Result<Option<ContextLeader>> {
        self.db
            .query(Sql::new(&format!("{SELECT_LEADERS} WHERE c.name = ")).bind(context))
            .await?
            .first()
            .map(context_leader)
            .transpose()
    }

    async fn leaders_named(&self, name: &str) -> Result<Vec<ContextLeader>> {
        registry(&self.db, Some(name)).await
    }

    async fn prune_append_receipts(&self, age: Duration) -> Result<u64> {
        self.db
            .execute(Sql::new("DELETE FROM append_receipts WHERE written_at < ").bind(now() - age.as_secs_f64()))
            .await
    }

    async fn leader_session(&self, _node: &str, _timeout: Duration) -> Result<Box<dyn LeaderLocks>> {
        Ok(Box::new(Session {
            db: Arc::clone(&self.db),
            held: HashSet::new(),
        }))
    }
}

/// A leader session: the locks it took from the process's set.
#[derive(Debug)]
struct Session {
    db: Arc<Db>,
    held: HashSet<String>,
}

impl Session {
    fn locks(&self) -> std::sync::MutexGuard<'_, HashSet<String>> {
        self.db.locks.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn change_term(&self, group: &str, update: &Sql) -> Result<Option<i64>> {
        let mut tx = self.db.begin().await?;
        let epoch = Db::take(&tx, "epoch", 1).await?;
        let changed = tx
            .execute(
                Sql::new("UPDATE replication_groups SET epoch = ")
                    .bind(epoch)
                    .push_sql(update),
            )
            .await?;
        if changed == 0 {
            tx.rollback().await?;
            return Ok(None);
        }
        mark_term(&mut tx, group, epoch).await?;
        tx.commit().await?;
        Ok(Some(epoch))
    }
}

#[async_trait]
impl LeaderLocks for Session {
    async fn free(&mut self, groups: &[String]) -> Result<Vec<bool>> {
        let locks = self.locks();
        Ok(groups.iter().map(|group| !locks.contains(group)).collect())
    }

    async fn present(&mut self, nodes: &[String]) -> Result<Vec<bool>> {
        // The process that has the database is the only node, and leads in it.
        Ok(vec![true; nodes.len()])
    }

    async fn registry(&mut self, name: Option<&str>) -> Result<Vec<ContextLeader>> {
        registry(&self.db, name).await
    }

    async fn nodes(&mut self) -> Result<Vec<NodeRecord>> {
        nodes(&self.db).await
    }

    async fn check(&mut self) -> Result<()> {
        Ok(())
    }

    async fn lock(&mut self, group: &str) -> Result<bool> {
        let taken = self.locks().insert(group.to_owned());
        if taken {
            self.held.insert(group.to_owned());
        }
        Ok(taken)
    }

    async fn unlock(&mut self, group: &str) -> Result<()> {
        if self.held.remove(group) {
            self.locks().remove(group);
        }
        Ok(())
    }

    async fn begin_term(&mut self, group: &str, node: &str, endpoint: &str) -> Result<Term> {
        let mut update = Sql::new(", node_id = ");
        update
            .bind(node)
            .push(", endpoint = ")
            .bind(endpoint)
            .push(" WHERE name = ")
            .bind(group);
        let epoch = self.change_term(group, &update).await?;
        Ok(epoch.map_or(Term::NoGroup, Term::Begun))
    }

    async fn end_term(&mut self, group: &str, epoch: i64) -> Result<bool> {
        let mut update = Sql::new(", node_id = NULL, endpoint = NULL WHERE name = ");
        update.bind(group).push(" AND epoch = ").bind(epoch);
        self.change_term(group, &update).await?;
        Ok(true)
    }

    async fn close(self: Box<Self>) -> Result<()> {
        // Dropping the session releases its locks.
        Ok(())
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        let held = std::mem::take(&mut self.held);
        let mut locks = self.locks();
        for group in held {
            locks.remove(&group);
        }
    }
}

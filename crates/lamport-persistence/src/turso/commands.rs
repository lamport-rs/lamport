//! The records of answered commands on Turso, keyed by the name of their context and
//! removed with it.

use std::time::Duration;

use async_trait::async_trait;

use crate::Result;
use crate::engine::Commands;
use crate::turso::sql::Sql;
use crate::turso::{Turso, now};

#[async_trait]
impl Commands for Turso {
    async fn command_answer(&self, context: &str, id: &str) -> Result<Option<Vec<u8>>> {
        self.db
            .query(
                Sql::new("SELECT answer FROM commands WHERE context = ")
                    .bind(context)
                    .push(" AND id = ")
                    .bind(id),
            )
            .await?
            .first()
            .map(|row| row.blob(0))
            .transpose()
    }

    async fn record_command(&self, context: &str, id: &str, name: &str, answer: &[u8]) -> Result<bool> {
        let tx = self.db.begin().await?;
        let known = tx
            .query(Sql::new("SELECT 1 FROM contexts WHERE name = ").bind(context))
            .await?;
        if known.is_empty() {
            tx.rollback().await?;
            return Ok(false);
        }
        let recorded = tx
            .execute(
                Sql::new("INSERT INTO commands (context, id, name, answer, written_at) VALUES (")
                    .bind(context)
                    .push(", ")
                    .bind(id)
                    .push(", ")
                    .bind(name)
                    .push(", ")
                    .bind(answer)
                    .push(", ")
                    .bind(now())
                    .push(") ON CONFLICT DO NOTHING"),
            )
            .await?;
        tx.commit().await?;
        Ok(recorded == 1)
    }

    async fn prune_commands(&self, age: Duration, rows: i64) -> Result<u64> {
        self.db
            .execute(
                Sql::new("DELETE FROM commands WHERE rowid IN (SELECT rowid FROM commands WHERE written_at < ")
                    .bind(now() - age.as_secs_f64())
                    .push(" ORDER BY written_at LIMIT ")
                    .bind(rows)
                    .push(")"),
            )
            .await
    }
}

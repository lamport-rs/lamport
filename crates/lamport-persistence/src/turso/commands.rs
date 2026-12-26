//! The records of answered commands on Turso, keyed by the name of their context and removed
//! with it.

use std::time::Duration;

use async_trait::async_trait;

use crate::engine::Commands;
use crate::turso::sql::Sql;
use crate::turso::{Turso, now};
use crate::{CommandRecord, Result};

#[async_trait]
impl Commands for Turso {
    async fn command(&self, context: &str, id: &str) -> Result<Option<CommandRecord>> {
        let rows = self
            .db
            .query(
                Sql::new("SELECT answer IS NOT NULL, COALESCE(answer, x''), name FROM commands WHERE context = ")
                    .bind(context)
                    .push(" AND id = ")
                    .bind(id),
            )
            .await?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        Ok(Some(if row.bool(0)? {
            CommandRecord::Answered {
                name: row.text(2)?,
                answer: row.blob(1)?,
            }
        } else {
            CommandRecord::Appended
        }))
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
                    .push(
                        ") ON CONFLICT (context, id) DO UPDATE SET name = excluded.name, answer = excluded.answer \
                         WHERE commands.answer IS NULL",
                    ),
            )
            .await?;
        tx.commit().await?;
        Ok(recorded == 1)
    }

    async fn prune_commands(&self, age: Duration, rows: i64) -> Result<u64> {
        self.db
            .execute(
                Sql::new("DELETE FROM commands WHERE rowid IN (SELECT m.rowid FROM commands m WHERE m.written_at < ")
                    .bind(now() - age.as_secs_f64())
                    .push(" ORDER BY m.written_at LIMIT ")
                    .bind(rows)
                    .push(")"),
            )
            .await
    }
}

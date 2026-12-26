//! The records of answered commands on PostgreSQL. They are keyed by the identifier of their
//! context, which every statement looks up by the context's name, so a context made anew under a
//! name finds none of the records of the one before.

use std::time::Duration;

use async_trait::async_trait;
use sqlx::Row as _;

use crate::engine::Commands;
use crate::postgres::Postgres;
use crate::{CommandRecord, Result};

#[async_trait]
impl Commands for Postgres {
    async fn command(&self, context: &str, id: &str) -> Result<Option<CommandRecord>> {
        let row = sqlx::query(
            "SELECT answer, name FROM commands WHERE context_id = (SELECT id FROM contexts WHERE name = $1) AND id = $2",
        )
        .bind(context)
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let answer: Option<Vec<u8>> = row.try_get(0)?;
        let name = row.try_get(1)?;
        Ok(Some(answer.map_or(CommandRecord::Appended, |answer| {
            CommandRecord::Answered { name, answer }
        })))
    }

    async fn record_command(&self, context: &str, id: &str, name: &str, answer: &[u8]) -> Result<bool> {
        let recorded = sqlx::query(
            "INSERT INTO commands (context_id, id, name, answer) \
             SELECT c.id, $2, $3, $4 FROM contexts c WHERE c.name = $1 \
             ON CONFLICT (context_id, id) DO UPDATE SET name = EXCLUDED.name, answer = EXCLUDED.answer \
             WHERE commands.answer IS NULL",
        )
        .bind(context)
        .bind(id)
        .bind(name)
        .bind(answer)
        .execute(&self.pool)
        .await?;
        Ok(recorded.rows_affected() == 1)
    }

    async fn prune_commands(&self, age: Duration, rows: i64) -> Result<u64> {
        let removed = sqlx::query(
            "DELETE FROM commands WHERE (context_id, id) IN \
             (SELECT m.context_id, m.id FROM commands m WHERE m.written_at < now() - make_interval(secs => $1) \
              ORDER BY m.written_at LIMIT $2 FOR UPDATE SKIP LOCKED)",
        )
        .bind(age.as_secs_f64())
        .bind(rows)
        .execute(&self.pool)
        .await?;
        Ok(removed.rows_affected())
    }
}

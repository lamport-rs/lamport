//! The records of answered commands on PostgreSQL. A record is keyed by the identifier of
//! its context, which every statement looks up by the context's name, so a context made
//! anew under a name finds none of the records of the one before.

use std::time::Duration;

use async_trait::async_trait;

use crate::engine::Commands;
use crate::postgres::Postgres;
use crate::{CommandRecord, Result};

#[async_trait]
impl Commands for Postgres {
    async fn command(&self, context: &str, id: &str) -> Result<Option<CommandRecord>> {
        let answer: Option<Option<Vec<u8>>> = sqlx::query_scalar(
            "SELECT answer FROM commands \
             WHERE context_id = (SELECT id FROM contexts WHERE name = $1) AND id = $2",
        )
        .bind(context)
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(answer.map(|answer| answer.map_or(CommandRecord::Appended, CommandRecord::Answered)))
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
             (SELECT context_id, id FROM commands WHERE written_at < now() - make_interval(secs => $1) \
              ORDER BY written_at LIMIT $2 FOR UPDATE SKIP LOCKED)",
        )
        .bind(age.as_secs_f64())
        .bind(rows)
        .execute(&self.pool)
        .await?;
        Ok(removed.rows_affected())
    }
}

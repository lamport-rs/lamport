//! The records of answered commands, and the accepted ones, on PostgreSQL. Both are keyed by
//! the identifier of their context, which every statement looks up by the context's name, so a context made
//! anew under a name finds none of the records of the one before.

use std::time::Duration;

use async_trait::async_trait;
use sqlx::Row as _;

use crate::cluster::{NODE_GAP_SECONDS, NODE_TIMEOUT_SECONDS};
use crate::engine::{Commands, as_millis, counted, from_millis, from_seconds};
use crate::postgres::Postgres;
use crate::{
    AcceptedCommand, AcceptedCount, AcceptedState, CommandLookup, CommandRecord, Error, HeldCommand, OpenCommand,
    OpenCommands, Result,
};

/// SQL that is true if the node `a.node` is taken for gone by the one named `judge`, a
/// parameter: its registration is old, and that of the judge is not and has been refreshed
/// without a gap for as long as makes a node gone. `gap` and `timeout` are the parameters for
/// [`NODE_GAP_SECONDS`] and [`NODE_TIMEOUT_SECONDS`].
///
/// The judge's own row is read in the same statement, because one that was sent before the
/// database went away may be the first to reach it after.
macro_rules! gone {
    ($judge:literal, $gap:literal, $timeout:literal) => {
        concat!(
            "(NOT EXISTS (SELECT 1 FROM nodes n WHERE n.name = a.node AND n.seen_at > now() - make_interval(secs => ",
            $timeout,
            ")) ",
            "AND EXISTS (SELECT 1 FROM nodes j WHERE j.name = ",
            $judge,
            " AND j.seen_at > now() - make_interval(secs => ",
            $gap,
            ") AND j.steady_since < now() - make_interval(secs => ",
            $timeout,
            ")))"
        )
    };
}

#[async_trait]
impl Commands for Postgres {
    async fn command(&self, context: &str, id: &str) -> Result<CommandLookup> {
        let row = sqlx::query(
            "SELECT c.command_deadline_ms, m.id IS NOT NULL, m.answer \
             FROM contexts c LEFT JOIN commands m ON m.context_id = c.id AND m.id = $2 WHERE c.name = $1",
        )
        .bind(context)
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(CommandLookup::default());
        };
        let answer: Option<Vec<u8>> = row.try_get(2)?;
        Ok(CommandLookup {
            record: row
                .try_get::<bool, _>(1)?
                .then(|| answer.map_or(CommandRecord::Appended, CommandRecord::Answered)),
            deadline: row.try_get::<Option<i64>, _>(0)?.map(from_millis),
        })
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
              AND NOT EXISTS (SELECT 1 FROM accepted_commands a WHERE a.context_id = m.context_id AND a.id = m.id) \
              ORDER BY m.written_at LIMIT $2 FOR UPDATE SKIP LOCKED)",
        )
        .bind(age.as_secs_f64())
        .bind(rows)
        .execute(&self.pool)
        .await?;
        Ok(removed.rows_affected())
    }

    async fn set_command_deadline(&self, context: &str, deadline: Option<Duration>) -> Result<bool> {
        let set = sqlx::query("UPDATE contexts SET command_deadline_ms = $2 WHERE name = $1")
            .bind(context)
            .bind(deadline.map(as_millis))
            .execute(&self.pool)
            .await?;
        Ok(set.rows_affected() == 1)
    }

    async fn accept_command(
        &self,
        node: &str,
        context: &str,
        id: &str,
        name: &str,
        body: &[u8],
        deadline: Duration,
    ) -> Result<Option<(i64, Duration)>> {
        let row = sqlx::query(concat!(
            "WITH c AS (SELECT id FROM contexts WHERE name = $1), taken AS ( \
               INSERT INTO accepted_commands AS a (context_id, id, name, body, node, hold, deadline_at) \
               SELECT c.id, $2, $3, $4, $5, nextval('accepted_command_holds'), now() + make_interval(secs => $6) \
               FROM c \
               ON CONFLICT (context_id, id) DO UPDATE SET node = EXCLUDED.node, hold = EXCLUDED.hold, deadline_at = \
                 CASE WHEN a.deadline_at > now() THEN a.deadline_at ELSE EXCLUDED.deadline_at END \
               WHERE a.node IS NULL OR a.node = EXCLUDED.node OR ",
            gone!("$5", "$8", "$7"),
            " \
               RETURNING a.hold, a.deadline_at \
             ) \
             SELECT (SELECT hold FROM taken), \
               extract(epoch FROM (SELECT deadline_at FROM taken) - now())::float8 FROM c"
        ))
        .bind(context)
        .bind(id)
        .bind(name)
        .bind(body)
        .bind(node)
        .bind(deadline.as_secs_f64())
        .bind(NODE_TIMEOUT_SECONDS)
        .bind(NODE_GAP_SECONDS)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| Error::UnknownContext(context.to_owned()))?;
        let hold: Option<i64> = row.try_get(0)?;
        let remaining: Option<f64> = row.try_get(1)?;
        Ok(hold.zip(remaining.map(from_seconds)))
    }

    async fn accepted_command(&self, context: &str, id: &str, hold: i64) -> Result<AcceptedState> {
        let row = sqlx::query(
            "SELECT m.id IS NOT NULL, m.answer, COALESCE(a.hold = $3 AND a.node IS NOT NULL, false) \
             FROM contexts c LEFT JOIN commands m ON m.context_id = c.id AND m.id = $2 \
             LEFT JOIN accepted_commands a ON a.context_id = c.id AND a.id = $2 WHERE c.name = $1",
        )
        .bind(context)
        .bind(id)
        .bind(hold)
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(AcceptedState::Gone);
        };
        if row.try_get(0)? {
            let answer: Option<Vec<u8>> = row.try_get(1)?;
            let record = answer.map_or(CommandRecord::Appended, CommandRecord::Answered);
            return Ok(AcceptedState::Recorded(record));
        }
        Ok(if row.try_get(2)? {
            AcceptedState::Held
        } else {
            AcceptedState::Gone
        })
    }

    async fn finish_command(&self, context: &str, id: &str, name: &str, answer: &[u8]) -> Result<()> {
        // One statement, so that the command is never neither accepted nor recorded.
        sqlx::query(
            "WITH c AS (SELECT id FROM contexts WHERE name = $1), ended AS ( \
               DELETE FROM accepted_commands a USING c WHERE a.context_id = c.id AND a.id = $2 \
             ) \
             INSERT INTO commands (context_id, id, name, answer) SELECT c.id, $2, $3, $4 FROM c \
             ON CONFLICT (context_id, id) DO UPDATE SET name = EXCLUDED.name, answer = EXCLUDED.answer \
             WHERE commands.answer IS NULL",
        )
        .bind(context)
        .bind(id)
        .bind(name)
        .bind(answer)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn end_command(&self, context: &str, id: &str, hold: i64) -> Result<()> {
        sqlx::query(
            "DELETE FROM accepted_commands \
             WHERE context_id = (SELECT id FROM contexts WHERE name = $1) AND id = $2 AND hold = $3",
        )
        .bind(context)
        .bind(id)
        .bind(hold)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn held_commands(&self, node: &str) -> Result<Vec<HeldCommand>> {
        let rows = sqlx::query(
            "SELECT c.name, a.id, a.hold FROM accepted_commands a JOIN contexts c ON c.id = a.context_id \
             WHERE a.node = $1 AND c.name IS NOT NULL",
        )
        .bind(node)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(HeldCommand {
                    context: row.try_get(0)?,
                    id: row.try_get(1)?,
                    hold: row.try_get(2)?,
                })
            })
            .collect()
    }

    async fn accepted_command_counts(&self) -> Result<Vec<AcceptedCount>> {
        // Counted by the identifier first, which the index on it is in the order of.
        let rows = sqlx::query(
            "SELECT c.name, a.name, a.commands FROM \
             (SELECT context_id, name, count(*) AS commands FROM accepted_commands GROUP BY context_id, name) a \
             JOIN contexts c ON c.id = a.context_id WHERE c.name IS NOT NULL ORDER BY 1, 2",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(AcceptedCount {
                    context: row.try_get(0)?,
                    name: row.try_get(1)?,
                    commands: row.try_get(2)?,
                })
            })
            .collect()
    }

    async fn open_commands(&self, context: &str, limit: i64) -> Result<OpenCommands> {
        // Looked up once for the statements below. If the context is deleted meanwhile, they
        // still find its commands until the reclaimer removes them, and never another
        // context's: an identifier is not used again.
        let found = sqlx::query("SELECT id, command_deadline_ms FROM contexts WHERE name = $1")
            .bind(context)
            .fetch_optional(&self.pool)
            .await?
            .ok_or_else(|| Error::UnknownContext(context.to_owned()))?;
        let (id, deadline): (i64, Option<i64>) = (found.try_get(0)?, found.try_get(1)?);
        let names: Vec<(String, i64)> = sqlx::query_as(
            "SELECT name, count(*) FROM accepted_commands WHERE context_id = $1 GROUP BY name ORDER BY name",
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await?;
        // The oldest are looked for among the oldest of each name, which the index is in the
        // order of: a context may have a great many while a handler is away.
        let rows = sqlx::query(
            "SELECT a.id, a.name, n.name, extract(epoch FROM now() - a.accepted_at)::float8, \
             extract(epoch FROM a.deadline_at - now())::float8 \
             FROM unnest($2::text[]) AS named (name) CROSS JOIN LATERAL ( \
               SELECT o.id, o.name, o.node, o.accepted_at, o.deadline_at FROM accepted_commands o \
               WHERE o.context_id = $1 AND o.name = named.name ORDER BY o.accepted_at, o.id LIMIT $3 \
             ) a LEFT JOIN nodes n ON n.name = a.node AND n.seen_at > now() - make_interval(secs => $4) \
             ORDER BY a.accepted_at, a.id LIMIT $3",
        )
        .bind(id)
        .bind(names.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>())
        .bind(limit)
        .bind(NODE_TIMEOUT_SECONDS)
        .fetch_all(&self.pool)
        .await?;
        let oldest = rows
            .iter()
            .map(|row| {
                Ok(OpenCommand {
                    id: row.try_get(0)?,
                    name: row.try_get(1)?,
                    node: row.try_get(2)?,
                    age: from_seconds(row.try_get(3)?),
                    remaining: from_seconds(row.try_get(4)?),
                })
            })
            .collect::<Result<_>>()?;
        Ok(OpenCommands {
            deadline: deadline.map(from_millis),
            names: counted(context, names),
            oldest,
        })
    }

    async fn release_commands(&self, node: &str) -> Result<()> {
        sqlx::query("UPDATE accepted_commands SET node = NULL WHERE node = $1")
            .bind(node)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn release_command(&self, context: &str, id: &str, hold: i64) -> Result<()> {
        sqlx::query(
            "UPDATE accepted_commands SET node = NULL \
             WHERE context_id = (SELECT id FROM contexts WHERE name = $1) AND id = $2 AND hold = $3",
        )
        .bind(context)
        .bind(id)
        .bind(hold)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn claim_commands(
        &self,
        node: &str,
        handlers: &[(String, String)],
        limit: i64,
    ) -> Result<Vec<AcceptedCommand>> {
        let rows = sqlx::query(concat!(
            "WITH free AS ( \
               SELECT a.context_id, a.id, c.name AS context FROM accepted_commands a \
                 JOIN contexts c ON c.id = a.context_id \
               WHERE (c.name, a.name) IN (SELECT * FROM unnest($2::text[], $3::text[])) AND a.deadline_at > now() \
                 AND (a.node IS NULL OR a.node <> $1 AND ",
            gone!("$1", "$6", "$5"),
            ") \
               ORDER BY a.accepted_at LIMIT $4 FOR UPDATE OF a SKIP LOCKED \
             ), claimed AS ( \
               UPDATE accepted_commands a SET node = $1, hold = nextval('accepted_command_holds') FROM free f \
               WHERE a.context_id = f.context_id AND a.id = f.id \
               RETURNING f.context, a.id, a.name, a.body, a.deadline_at, a.accepted_at, a.hold \
             ) \
             SELECT context, id, name, body, extract(epoch FROM deadline_at - now())::float8, hold \
             FROM claimed ORDER BY accepted_at"
        ))
        .bind(node)
        .bind(handlers.iter().map(|(context, _)| context.as_str()).collect::<Vec<_>>())
        .bind(handlers.iter().map(|(_, name)| name.as_str()).collect::<Vec<_>>())
        .bind(limit)
        .bind(NODE_TIMEOUT_SECONDS)
        .bind(NODE_GAP_SECONDS)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(AcceptedCommand {
                    context: row.try_get(0)?,
                    id: row.try_get(1)?,
                    name: row.try_get(2)?,
                    body: row.try_get(3)?,
                    hold: row.try_get(5)?,
                    remaining: from_seconds(row.try_get(4)?),
                })
            })
            .collect()
    }

    async fn prune_accepted_commands(&self, node: &str, rows: i64) -> Result<u64> {
        let removed = sqlx::query(concat!(
            "DELETE FROM accepted_commands WHERE (context_id, id) IN \
             (SELECT a.context_id, a.id FROM accepted_commands a WHERE a.deadline_at <= now() \
              AND (a.node IS NULL OR ",
            gone!("$3", "$4", "$2"),
            ") \
              ORDER BY a.deadline_at LIMIT $1 FOR UPDATE SKIP LOCKED)"
        ))
        .bind(rows)
        .bind(NODE_TIMEOUT_SECONDS)
        .bind(node)
        .bind(NODE_GAP_SECONDS)
        .execute(&self.pool)
        .await?;
        Ok(removed.rows_affected())
    }
}

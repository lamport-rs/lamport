//! The records of answered commands, and the accepted ones, on Turso, keyed by the name of their context and
//! removed with it.

use std::time::Duration;

use async_trait::async_trait;

use crate::cluster::{NODE_GAP_SECONDS, NODE_TIMEOUT_SECONDS};
use crate::engine::{Commands, as_millis, counted, from_millis, from_seconds};
use crate::turso::sql::Sql;
use crate::turso::{Turso, now};
use crate::{
    AcceptedCommand, AcceptedCount, AcceptedState, CommandLookup, CommandRecord, Error, HeldCommand, OpenCommand,
    OpenCommands, Result,
};

/// Goes on with `sql` after the name of a node: true if the node named `judge` takes it for
/// gone at `at`. Its registration is old, and that of the judge is not and has been refreshed
/// without a gap for as long as makes a node gone.
fn push_gone(sql: &mut Sql, judge: &str, at: f64) {
    sql.push(" NOT IN (SELECT name FROM nodes WHERE seen_at > ")
        .bind(at - NODE_TIMEOUT_SECONDS)
        .push(") AND EXISTS (SELECT 1 FROM nodes WHERE name = ")
        .bind(judge)
        .push(" AND seen_at > ")
        .bind(at - NODE_GAP_SECONDS)
        .push(" AND steady_since < ")
        .bind(at - NODE_TIMEOUT_SECONDS)
        .push(")");
}

#[async_trait]
impl Commands for Turso {
    async fn command(&self, context: &str, id: &str) -> Result<CommandLookup> {
        let rows = self
            .db
            .query(
                Sql::new(
                    "SELECT c.command_deadline_ms, m.id IS NOT NULL, m.answer IS NOT NULL, COALESCE(m.answer, x'') \
                     FROM contexts c LEFT JOIN commands m ON m.context = c.name AND m.id = ",
                )
                .bind(id)
                .push(" WHERE c.name = ")
                .bind(context),
            )
            .await?;
        let Some(row) = rows.first() else {
            return Ok(CommandLookup::default());
        };
        let record = match (row.bool(1)?, row.bool(2)?) {
            (false, _) => None,
            (true, false) => Some(CommandRecord::Appended),
            (true, true) => Some(CommandRecord::Answered(row.blob(3)?)),
        };
        Ok(CommandLookup {
            record,
            deadline: row.opt_int(0)?.map(from_millis),
        })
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
                    .push(
                        " AND NOT EXISTS (SELECT 1 FROM accepted_commands a \
                         WHERE a.context = m.context AND a.id = m.id) ORDER BY m.written_at LIMIT ",
                    )
                    .bind(rows)
                    .push(")"),
            )
            .await
    }

    async fn set_command_deadline(&self, context: &str, deadline: Option<Duration>) -> Result<bool> {
        let set = self
            .db
            .execute(
                Sql::new("UPDATE contexts SET command_deadline_ms = ")
                    .bind(deadline.map(as_millis))
                    .push(" WHERE name = ")
                    .bind(context),
            )
            .await?;
        Ok(set == 1)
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
        let at = now();
        let tx = self.db.begin().await?;
        let known = tx
            .query(Sql::new("SELECT 1 FROM contexts WHERE name = ").bind(context))
            .await?;
        if known.is_empty() {
            tx.rollback().await?;
            return Err(Error::UnknownContext(context.to_owned()));
        }
        let mut free = Sql::new("SELECT node IS NULL OR node = ");
        free.bind(node).push(" OR (node");
        push_gone(&mut free, node, at);
        free.push("), deadline_at FROM accepted_commands WHERE context = ")
            .bind(context)
            .push(" AND id = ")
            .bind(id);
        let accepted = tx.query(&free).await?;
        let mut deadline_at = at + deadline.as_secs_f64();
        if let Some(row) = accepted.first() {
            if !row.bool(0)? {
                tx.rollback().await?;
                return Ok(None);
            }
            let first = row.real(1)?;
            if first > at {
                deadline_at = first;
            }
        }
        let hold = self.db.hold();
        tx.execute(
            Sql::new(
                "INSERT INTO accepted_commands (context, id, name, body, node, hold, accepted_at, deadline_at) \
                 VALUES (",
            )
            .bind(context)
            .push(", ")
            .bind(id)
            .push(", ")
            .bind(name)
            .push(", ")
            .bind(body)
            .push(", ")
            .bind(node)
            .push(", ")
            .bind(hold)
            .push(", ")
            .bind(at)
            .push(", ")
            .bind(deadline_at)
            .push(
                ") ON CONFLICT (context, id) DO UPDATE SET node = excluded.node, hold = excluded.hold, \
                     deadline_at = excluded.deadline_at",
            ),
        )
        .await?;
        tx.commit().await?;
        Ok(Some((hold, from_seconds(deadline_at - at))))
    }

    async fn accepted_command(&self, context: &str, id: &str, hold: i64) -> Result<AcceptedState> {
        if let Some(record) = self.command(context, id).await?.record {
            return Ok(AcceptedState::Recorded(record));
        }
        let held = self
            .db
            .query(
                Sql::new(
                    "SELECT 1 FROM accepted_commands a JOIN contexts c ON c.name = a.context \
                     WHERE a.node IS NOT NULL AND a.context = ",
                )
                .bind(context)
                .push(" AND a.id = ")
                .bind(id)
                .push(" AND a.hold = ")
                .bind(hold),
            )
            .await?;
        Ok(if held.is_empty() {
            AcceptedState::Gone
        } else {
            AcceptedState::Held
        })
    }

    async fn finish_command(&self, context: &str, id: &str, name: &str, answer: &[u8]) -> Result<()> {
        // Recorded first: found neither accepted nor recorded, the command would run again.
        self.record_command(context, id, name, answer).await?;
        self.db
            .execute(
                Sql::new("DELETE FROM accepted_commands WHERE context = ")
                    .bind(context)
                    .push(" AND id = ")
                    .bind(id),
            )
            .await?;
        Ok(())
    }

    async fn end_command(&self, context: &str, id: &str, hold: i64) -> Result<()> {
        self.db
            .execute(
                Sql::new("DELETE FROM accepted_commands WHERE context = ")
                    .bind(context)
                    .push(" AND id = ")
                    .bind(id)
                    .push(" AND hold = ")
                    .bind(hold),
            )
            .await?;
        Ok(())
    }

    async fn held_commands(&self, node: &str) -> Result<Vec<HeldCommand>> {
        let rows = self
            .db
            .query(Sql::new("SELECT context, id, hold FROM accepted_commands WHERE node = ").bind(node))
            .await?;
        rows.iter()
            .map(|row| {
                Ok(HeldCommand {
                    context: row.text(0)?,
                    id: row.text(1)?,
                    hold: row.int(2)?,
                })
            })
            .collect()
    }

    async fn accepted_command_counts(&self) -> Result<Vec<AcceptedCount>> {
        let rows = self
            .db
            .query(&Sql::new(
                "SELECT context, name, count(*) FROM accepted_commands GROUP BY context, name ORDER BY context, name",
            ))
            .await?;
        rows.iter()
            .map(|row| {
                Ok(AcceptedCount {
                    context: row.text(0)?,
                    name: row.text(1)?,
                    commands: row.int(2)?,
                })
            })
            .collect()
    }

    async fn open_commands(&self, context: &str, limit: i64) -> Result<OpenCommands> {
        let rows = self
            .db
            .query(Sql::new("SELECT command_deadline_ms FROM contexts WHERE name = ").bind(context))
            .await?;
        let deadline = rows
            .first()
            .ok_or_else(|| Error::UnknownContext(context.to_owned()))?
            .opt_int(0)?;
        let rows = self
            .db
            .query(
                Sql::new("SELECT name, count(*) FROM accepted_commands WHERE context = ")
                    .bind(context)
                    .push(" GROUP BY name ORDER BY name"),
            )
            .await?;
        let names = rows
            .iter()
            .map(|row| Ok((row.text(0)?, row.int(1)?)))
            .collect::<Result<_>>()?;
        let at = now();
        let rows = self
            .db
            .query(
                Sql::new(
                    "SELECT a.id, a.name, n.name, a.accepted_at, a.deadline_at \
                     FROM accepted_commands a LEFT JOIN nodes n ON n.name = a.node AND n.seen_at > ",
                )
                .bind(at - NODE_TIMEOUT_SECONDS)
                .push(" WHERE a.context = ")
                .bind(context)
                .push(" ORDER BY a.accepted_at, a.id LIMIT ")
                .bind(limit),
            )
            .await?;
        let oldest = rows
            .iter()
            .map(|row| {
                Ok(OpenCommand {
                    id: row.text(0)?,
                    name: row.text(1)?,
                    node: row.opt_text(2)?,
                    age: from_seconds(at - row.real(3)?),
                    remaining: from_seconds(row.real(4)? - at),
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
        self.db
            .execute(Sql::new("UPDATE accepted_commands SET node = NULL WHERE node = ").bind(node))
            .await?;
        Ok(())
    }

    async fn release_command(&self, context: &str, id: &str, hold: i64) -> Result<()> {
        self.db
            .execute(
                Sql::new("UPDATE accepted_commands SET node = NULL WHERE context = ")
                    .bind(context)
                    .push(" AND id = ")
                    .bind(id)
                    .push(" AND hold = ")
                    .bind(hold),
            )
            .await?;
        Ok(())
    }

    async fn claim_commands(
        &self,
        node: &str,
        handlers: &[(String, String)],
        limit: i64,
    ) -> Result<Vec<AcceptedCommand>> {
        let at = now();
        let tx = self.db.begin().await?;
        let mut free =
            Sql::new("SELECT context, id, name, body, deadline_at FROM accepted_commands WHERE deadline_at > ");
        free.bind(at)
            .push(" AND (node IS NULL OR node <> ")
            .bind(node)
            .push(" AND node");
        push_gone(&mut free, node, at);
        free.push(") AND (0");
        for (context, name) in handlers {
            free.push(" OR context = ")
                .bind(context.as_str())
                .push(" AND name = ")
                .bind(name.as_str());
        }
        free.push(") ORDER BY accepted_at LIMIT ").bind(limit);
        let mut claimed = Vec::new();
        for row in tx.query(&free).await?.iter() {
            let command = AcceptedCommand {
                context: row.text(0)?,
                id: row.text(1)?,
                name: row.text(2)?,
                body: row.blob(3)?,
                hold: self.db.hold(),
                remaining: from_seconds(row.real(4)? - at),
            };
            tx.execute(
                Sql::new("UPDATE accepted_commands SET node = ")
                    .bind(node)
                    .push(", hold = ")
                    .bind(command.hold)
                    .push(" WHERE context = ")
                    .bind(command.context.as_str())
                    .push(" AND id = ")
                    .bind(command.id.as_str()),
            )
            .await?;
            claimed.push(command);
        }
        tx.commit().await?;
        Ok(claimed)
    }

    async fn prune_accepted_commands(&self, node: &str, rows: i64) -> Result<u64> {
        let at = now();
        let mut past = Sql::new(
            "DELETE FROM accepted_commands WHERE rowid IN (SELECT rowid FROM accepted_commands WHERE deadline_at <= ",
        );
        past.bind(at).push(" AND (node IS NULL OR node");
        push_gone(&mut past, node, at);
        past.push(") ORDER BY deadline_at LIMIT ").bind(rows).push(")");
        self.db.execute(&past).await
    }
}

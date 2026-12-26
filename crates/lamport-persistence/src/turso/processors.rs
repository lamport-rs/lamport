//! What clients report about their event processors, on Turso. Instructions and their
//! answers are announced on the process's channel when the transaction that wrote them
//! commits.

use async_trait::async_trait;

use crate::cluster::NODE_SERVING_SECONDS;
use crate::engine::Platform;
use crate::processors::{
    ApplicationLoad, BalancingStrategy, CLIENT_TIMEOUT_SECONDS, DueBalance, Instruction, NewInstruction, NodeLoad,
    Outcome, PlatformClient, ProcessorInstance, ProcessorReport, Refreshed, STATUS_STALE_SECONDS,
};
use crate::turso::sql::{Row, Sql};
use crate::turso::{Turso, Tx, now};
use crate::{Change, Error, Result};

/// Removes the platform connection `id` of `context` and everything it reported, tells
/// those waiting for its client's answer to an instruction, and sets the processors it ran
/// that have a load balancing strategy to be rebalanced at `due`, unless a run is due sooner.
async fn remove_client(tx: &mut Tx<'_>, id: &str, context: &str, due: f64) -> Result<()> {
    let waiting = tx
        .query(
            Sql::new("SELECT instruction_id FROM processor_instructions WHERE stream_id = ")
                .bind(id)
                .push(" AND awaited AND outcome IS NULL"),
        )
        .await?;
    for row in waiting.iter() {
        tx.notify(Change::InstructionResult(row.text(0)?));
    }
    tx.execute(
        Sql::new("UPDATE processor_balancing SET balance_due_at = COALESCE(balance_due_at, ")
            .bind(due)
            .push(") WHERE context = ")
            .bind(context)
            .push(" AND EXISTS (SELECT 1 FROM processor_instances i WHERE i.stream_id = ")
            .bind(id)
            .push(
                " AND i.processor = processor_balancing.processor \
                 AND i.token_store = processor_balancing.token_store)",
            ),
    )
    .await?;
    for table in ["processor_instances", "processor_instructions"] {
        tx.execute(Sql::new(&format!("DELETE FROM {table} WHERE stream_id = ")).bind(id))
            .await?;
    }
    tx.execute(Sql::new("DELETE FROM platform_clients WHERE id = ").bind(id))
        .await?;
    Ok(())
}

fn balancing_strategy(row: &Row) -> Result<BalancingStrategy> {
    Ok(BalancingStrategy {
        context: row.text(0)?,
        processor: row.text(1)?,
        token_store: row.text(2)?,
        strategy: row.text(3)?,
    })
}

#[async_trait]
impl Platform for Turso {
    async fn register_platform_client(&self, client: &PlatformClient<'_>) -> Result<()> {
        self.db
            .execute(
                Sql::new(
                    "INSERT INTO platform_clients (id, context, client_id, component, version, node, seen_at) VALUES (",
                )
                .bind(client.id)
                .push(", ")
                .bind(client.context)
                .push(", ")
                .bind(client.client_id)
                .push(", ")
                .bind(client.component)
                .push(", ")
                .bind(client.version)
                .push(", ")
                .bind(client.node)
                .push(", ")
                .bind(now())
                .push(
                    ") ON CONFLICT (id) DO UPDATE SET client_id = excluded.client_id, \
                         component = excluded.component, version = excluded.version, node = excluded.node, \
                         seen_at = excluded.seen_at",
                ),
            )
            .await?;
        Ok(())
    }

    async fn report_processors(&self, stream_id: &str, reports: &[ProcessorReport<'_>]) -> Result<Refreshed> {
        let tx = self.db.begin().await?;
        let at = now();
        let alive = tx
            .execute(
                Sql::new("UPDATE platform_clients SET seen_at = ")
                    .bind(at)
                    .push(" WHERE id = ")
                    .bind(stream_id),
            )
            .await?
            > 0;
        if alive {
            for report in reports {
                tx.execute(
                    Sql::new(
                        "INSERT INTO processor_instances (stream_id, processor, token_store, info, reported_at) VALUES (",
                    )
                    .bind(stream_id)
                    .push(", ")
                    .bind(report.processor)
                    .push(", ")
                    .bind(report.token_store)
                    .push(", ")
                    .bind(report.info)
                    .push(", ")
                    .bind(at)
                    .push(
                        ") ON CONFLICT (stream_id, processor) DO UPDATE SET token_store = excluded.token_store, \
                         info = excluded.info, reported_at = excluded.reported_at",
                    ),
                )
                .await?;
            }
        }
        let waiting = tx
            .query(
                Sql::new("SELECT 1 FROM processor_instructions WHERE stream_id = ")
                    .bind(stream_id)
                    .push(" AND NOT sent LIMIT 1"),
            )
            .await?;
        tx.commit().await?;
        Ok(Refreshed {
            registered: alive,
            instructions_waiting: !waiting.is_empty(),
        })
    }

    async fn remove_platform_client(&self, stream_id: &str, balance_delay_seconds: f64) -> Result<()> {
        let mut tx = self.db.begin().await?;
        let context = tx
            .query(Sql::new("SELECT context FROM platform_clients WHERE id = ").bind(stream_id))
            .await?
            .first()
            .map(|row| row.text(0))
            .transpose()?;
        if let Some(context) = context {
            remove_client(&mut tx, stream_id, &context, now() + balance_delay_seconds).await?;
        }
        tx.commit().await
    }

    async fn reap_platform_clients(
        &self,
        balance_delay_seconds: f64,
        instruction_retention_seconds: f64,
    ) -> Result<u64> {
        let mut tx = self.db.begin().await?;
        let at = now();
        let gone = tx
            .query(
                Sql::new("SELECT id, context FROM platform_clients WHERE seen_at < ").bind(at - CLIENT_TIMEOUT_SECONDS),
            )
            .await?;
        let mut reaped = 0;
        for row in gone.iter() {
            remove_client(&mut tx, &row.text(0)?, &row.text(1)?, at + balance_delay_seconds).await?;
            reaped += 1;
        }
        tx.execute(
            Sql::new("DELETE FROM processor_instructions WHERE created_at < ").bind(at - instruction_retention_seconds),
        )
        .await?;
        tx.commit().await?;
        Ok(reaped)
    }

    async fn client_load(&self, context: &str, component: &str) -> Result<Vec<NodeLoad>> {
        self.db
            .query(
                Sql::new(
                    "SELECT n.name, n.host_name, n.grpc_port, n.http_port, COUNT(c.id) \
                     FROM nodes n LEFT JOIN platform_clients c ON c.node = n.name AND c.context = ",
                )
                .bind(context)
                .push(" AND c.component = ")
                .bind(component)
                .push(" WHERE n.seen_at >= ")
                .bind(now() - NODE_SERVING_SECONDS)
                .push(" GROUP BY n.name, n.host_name, n.grpc_port, n.http_port ORDER BY n.name"),
            )
            .await?
            .iter()
            .map(|row| {
                Ok(NodeLoad {
                    node: row.text(0)?,
                    host_name: row.text(1)?,
                    grpc_port: row.int32(2)?,
                    http_port: row.int32(3)?,
                    clients: row.int(4)?,
                })
            })
            .collect()
    }

    async fn application_loads(&self, node: &str) -> Result<Vec<ApplicationLoad>> {
        self.db
            .query(
                Sql::new(
                    "SELECT a.context, a.component, n.name, COUNT(c.id) \
                     FROM (SELECT DISTINCT context, component FROM platform_clients WHERE node = ",
                )
                .bind(node)
                .push(
                    ") a CROSS JOIN nodes n \
                     LEFT JOIN platform_clients c \
                     ON c.node = n.name AND c.context = a.context AND c.component = a.component \
                     WHERE n.seen_at >= ",
                )
                .bind(now() - NODE_SERVING_SECONDS)
                .push(" GROUP BY a.context, a.component, n.name ORDER BY a.context, a.component, n.name"),
            )
            .await?
            .iter()
            .map(|row| {
                Ok(ApplicationLoad {
                    context: row.text(0)?,
                    component: row.text(1)?,
                    node: row.text(2)?,
                    clients: row.int(3)?,
                })
            })
            .collect()
    }

    async fn client_of(&self, node: &str, context: &str, component: &str) -> Result<Option<String>> {
        self.db
            .query(
                Sql::new("SELECT id FROM platform_clients WHERE node = ")
                    .bind(node)
                    .push(" AND context = ")
                    .bind(context)
                    .push(" AND component = ")
                    .bind(component)
                    .push(" ORDER BY id LIMIT 1"),
            )
            .await?
            .first()
            .map(|row| row.text(0))
            .transpose()
    }

    async fn processor_instances(&self, context: Option<&str>) -> Result<Vec<ProcessorInstance>> {
        let at = now();
        let mut sql = Sql::new(
            "SELECT c.id, c.context, c.client_id, c.component, c.version, i.info, i.reported_at \
             FROM processor_instances i JOIN platform_clients c ON c.id = i.stream_id WHERE c.seen_at >= ",
        );
        sql.bind(at - CLIENT_TIMEOUT_SECONDS)
            .push(" AND i.reported_at >= ")
            .bind(at - STATUS_STALE_SECONDS);
        if let Some(context) = context {
            sql.push(" AND c.context = ").bind(context);
        }
        sql.push(" ORDER BY c.context, c.client_id, c.id, i.processor");
        self.db
            .query(&sql)
            .await?
            .iter()
            .map(|row| {
                Ok(ProcessorInstance {
                    stream_id: row.text(0)?,
                    context: row.text(1)?,
                    client_id: row.text(2)?,
                    component: row.text(3)?,
                    version: row.text(4)?,
                    info: row.blob(5)?,
                    seconds_since_report: (now() - row.real(6)?).max(0.0),
                })
            })
            .collect()
    }

    async fn send_instructions(&self, instructions: &[NewInstruction]) -> Result<()> {
        let mut tx = self.db.begin().await?;
        let at = now();
        for instruction in instructions {
            tx.execute(
                Sql::new(
                    "INSERT INTO processor_instructions (instruction_id, stream_id, body, awaited, created_at) \
                     SELECT ",
                )
                .bind(instruction.instruction_id.as_str())
                .push(", id, ")
                .bind(instruction.body.as_slice())
                .push(", ")
                .bind(instruction.awaited)
                .push(", ")
                .bind(at)
                .push(" FROM platform_clients WHERE id = ")
                .bind(instruction.stream_id.as_str()),
            )
            .await?;
        }
        let mut streams: Vec<&str> = instructions
            .iter()
            .map(|instruction| instruction.stream_id.as_str())
            .collect();
        streams.sort_unstable();
        streams.dedup();
        for stream_id in streams {
            tx.notify(Change::Instruction(stream_id.to_owned()));
        }
        tx.commit().await
    }

    async fn take_instructions(&self, stream_id: &str) -> Result<Vec<Instruction>> {
        let tx = self.db.begin().await?;
        let taken = tx
            .query(
                Sql::new("SELECT instruction_id, body, awaited FROM processor_instructions WHERE stream_id = ")
                    .bind(stream_id)
                    .push(" AND NOT sent ORDER BY id"),
            )
            .await?;
        // One whose answer nobody waits for is forgotten; the others are marked as sent.
        tx.execute(
            Sql::new("DELETE FROM processor_instructions WHERE stream_id = ")
                .bind(stream_id)
                .push(" AND NOT awaited AND NOT sent"),
        )
        .await?;
        tx.execute(
            Sql::new("UPDATE processor_instructions SET sent = 1 WHERE stream_id = ")
                .bind(stream_id)
                .push(" AND awaited AND NOT sent"),
        )
        .await?;
        tx.commit().await?;
        taken
            .iter()
            .map(|row| {
                Ok(Instruction {
                    instruction_id: row.text(0)?,
                    body: row.blob(1)?,
                    awaited: row.bool(2)?,
                })
            })
            .collect()
    }

    async fn record_instruction_outcome(&self, instruction_id: &str, stream_id: &str, outcome: &Outcome) -> Result<()> {
        let (name, code, message) = outcome.columns();
        let mut tx = self.db.begin().await?;
        let answered = tx
            .execute(
                Sql::new("UPDATE processor_instructions SET outcome = ")
                    .bind(name)
                    .push(", error_code = ")
                    .bind(code)
                    .push(", error_message = ")
                    .bind(message)
                    .push(" WHERE instruction_id = ")
                    .bind(instruction_id)
                    .push(" AND stream_id = ")
                    .bind(stream_id)
                    .push(" AND awaited AND outcome IS NULL"),
            )
            .await?;
        if answered > 0 {
            tx.notify(Change::InstructionResult(instruction_id.to_owned()));
        }
        tx.commit().await
    }

    async fn instruction_outcomes(&self, instruction_id: &str) -> Result<Vec<(String, Option<Outcome>)>> {
        self.db
            .query(
                Sql::new(
                    "SELECT stream_id, outcome, error_code, error_message FROM processor_instructions \
                     WHERE instruction_id = ",
                )
                .bind(instruction_id)
                .push(" AND awaited"),
            )
            .await?
            .iter()
            .map(|row| {
                let outcome = Outcome::from_columns(row.opt_text(1)?.as_deref(), row.text(2)?, row.text(3)?);
                Ok((row.text(0)?, outcome))
            })
            .collect()
    }

    async fn forget_instruction(&self, instruction_id: &str) -> Result<()> {
        self.db
            .execute(
                Sql::new("DELETE FROM processor_instructions WHERE sent AND instruction_id = ").bind(instruction_id),
            )
            .await?;
        Ok(())
    }

    async fn set_balancing_strategy(
        &self,
        context: &str,
        processor: &str,
        token_store: &str,
        strategy: &str,
    ) -> Result<()> {
        let set = self
            .db
            .execute(
                Sql::new("INSERT INTO processor_balancing (context, processor, token_store, strategy) SELECT name, ")
                    .bind(processor)
                    .push(", ")
                    .bind(token_store)
                    .push(", ")
                    .bind(strategy)
                    .push(" FROM contexts WHERE name = ")
                    .bind(context)
                    .push(" ON CONFLICT (context, processor, token_store) DO UPDATE SET strategy = excluded.strategy"),
            )
            .await?;
        if set == 0 {
            return Err(Error::UnknownContext(context.to_owned()));
        }
        Ok(())
    }

    async fn balancing_strategies(&self, context: Option<&str>) -> Result<Vec<BalancingStrategy>> {
        let mut sql = Sql::new("SELECT context, processor, token_store, strategy FROM processor_balancing");
        if let Some(context) = context {
            sql.push(" WHERE context = ").bind(context);
        }
        sql.push(" ORDER BY context, processor, token_store");
        self.db.query(&sql).await?.iter().map(balancing_strategy).collect()
    }

    async fn schedule_balances(
        &self,
        context: &str,
        processors: &[(String, String)],
        delay_seconds: f64,
    ) -> Result<()> {
        let tx = self.db.begin().await?;
        let due = now() + delay_seconds;
        for (processor, token_store) in processors {
            tx.execute(
                Sql::new("UPDATE processor_balancing SET balance_due_at = COALESCE(balance_due_at, ")
                    .bind(due)
                    .push(") WHERE context = ")
                    .bind(context)
                    .push(" AND processor = ")
                    .bind(processor.as_str())
                    .push(" AND token_store = ")
                    .bind(token_store.as_str()),
            )
            .await?;
        }
        tx.commit().await
    }

    async fn claim_due_balances(&self, lease_seconds: f64) -> Result<Vec<DueBalance>> {
        let tx = self.db.begin().await?;
        let now = now();
        let due = tx
            .query(
                Sql::new(
                    "SELECT context, processor, token_store, strategy, run + 1 FROM processor_balancing \
                     WHERE (balance_due_at <= ",
                )
                .bind(now)
                .push(" AND run_until IS NULL) OR run_until <= ")
                .bind(now)
                .push(" ORDER BY COALESCE(run_until, balance_due_at) LIMIT 16"),
            )
            .await?;
        let claimed: Vec<DueBalance> = due
            .iter()
            .map(|row| {
                Ok(DueBalance {
                    strategy: balancing_strategy(row)?,
                    run: row.int(4)?,
                })
            })
            .collect::<Result<_>>()?;
        for DueBalance { strategy, .. } in &claimed {
            tx.execute(
                Sql::new("UPDATE processor_balancing SET run = run + 1, run_until = ")
                    .bind(now + lease_seconds)
                    .push(", balance_due_at = CASE WHEN balance_due_at > ")
                    .bind(now)
                    .push(" THEN balance_due_at END WHERE context = ")
                    .bind(strategy.context.as_str())
                    .push(" AND processor = ")
                    .bind(strategy.processor.as_str())
                    .push(" AND token_store = ")
                    .bind(strategy.token_store.as_str()),
            )
            .await?;
        }
        tx.commit().await?;
        Ok(claimed)
    }

    async fn finish_balance(&self, run: &DueBalance) -> Result<()> {
        self.db
            .execute(
                Sql::new("UPDATE processor_balancing SET run_until = NULL WHERE context = ")
                    .bind(run.strategy.context.as_str())
                    .push(" AND processor = ")
                    .bind(run.strategy.processor.as_str())
                    .push(" AND token_store = ")
                    .bind(run.strategy.token_store.as_str())
                    .push(" AND run = ")
                    .bind(run.run),
            )
            .await?;
        Ok(())
    }
}

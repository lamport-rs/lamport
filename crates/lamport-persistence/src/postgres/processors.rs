//! What clients report about their event processors, on PostgreSQL. The instructions and
//! their answers are announced by notification.

use async_trait::async_trait;
use sqlx::Row;

use crate::cluster::NODE_SERVING_SECONDS;
use crate::engine::Platform;
use crate::postgres::cluster::{INSTRUCTION_CHANNEL, INSTRUCTION_RESULT_CHANNEL};
use crate::postgres::{Postgres, notify};
use crate::processors::{
    ApplicationLoad, BalancingStrategy, CLIENT_TIMEOUT_SECONDS, DueBalance, Instruction, NewInstruction, NodeLoad,
    Outcome, PlatformClient, ProcessorInstance, ProcessorReport, Refreshed, STATUS_STALE_SECONDS,
};
use crate::{Error, Result};

/// Sets the processors a departing connection ran to be rebalanced, in a statement that
/// names the departing connections `gone (id, context)` and takes the delay as `$3`.
const SCHEDULE_FOR_GONE: &str = "UPDATE processor_balancing b \
     SET balance_due_at = COALESCE(b.balance_due_at, now() + make_interval(secs => $3)) \
     FROM processor_instances i JOIN gone ON gone.id = i.stream_id \
     WHERE b.context = gone.context AND b.processor = i.processor AND b.token_store = i.token_store";

#[async_trait]
impl Platform for Postgres {
    async fn register_platform_client(&self, client: &PlatformClient<'_>) -> Result<()> {
        sqlx::query(
            "INSERT INTO platform_clients (id, context, client_id, component, version, node) \
             VALUES ($1, $2, $3, $4, $5, $6) \
             ON CONFLICT (id) DO UPDATE SET client_id = EXCLUDED.client_id, component = EXCLUDED.component, \
             version = EXCLUDED.version, node = EXCLUDED.node, seen_at = now()",
        )
        .bind(client.id)
        .bind(client.context)
        .bind(client.client_id)
        .bind(client.component)
        .bind(client.version)
        .bind(client.node)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn report_processors(&self, stream_id: &str, reports: &[ProcessorReport<'_>]) -> Result<Refreshed> {
        let processors: Vec<&str> = reports.iter().map(|report| report.processor).collect();
        let token_stores: Vec<&str> = reports.iter().map(|report| report.token_store).collect();
        let infos: Vec<&[u8]> = reports.iter().map(|report| report.info).collect();
        let row = sqlx::query(
            "WITH alive AS (UPDATE platform_clients SET seen_at = now() WHERE id = $1 RETURNING id), \
             written AS ( \
               INSERT INTO processor_instances (stream_id, processor, token_store, info, reported_at) \
               SELECT alive.id, report.processor, report.token_store, report.info, now() \
               FROM alive, UNNEST($2::text[], $3::text[], $4::bytea[]) AS report (processor, token_store, info) \
               ON CONFLICT (stream_id, processor) DO UPDATE SET token_store = EXCLUDED.token_store, \
               info = EXCLUDED.info, reported_at = now()) \
             SELECT EXISTS (SELECT 1 FROM alive), \
             EXISTS (SELECT 1 FROM processor_instructions WHERE stream_id = $1 AND NOT sent)",
        )
        .bind(stream_id)
        .bind(processors)
        .bind(token_stores)
        .bind(infos)
        .fetch_one(&self.pool)
        .await?;
        Ok(Refreshed {
            registered: row.try_get(0)?,
            instructions_waiting: row.try_get(1)?,
        })
    }

    async fn remove_platform_client(&self, stream_id: &str, balance_delay_seconds: f64) -> Result<()> {
        sqlx::query(&format!(
            "WITH gone AS (DELETE FROM platform_clients WHERE id = $1 RETURNING id, context), \
             due AS ({SCHEDULE_FOR_GONE}) \
             SELECT pg_notify($2, i.instruction_id) FROM processor_instructions i JOIN gone ON gone.id = i.stream_id \
             WHERE i.awaited AND i.outcome IS NULL"
        ))
        .bind(stream_id)
        .bind(INSTRUCTION_RESULT_CHANNEL)
        .bind(balance_delay_seconds)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn reap_platform_clients(
        &self,
        balance_delay_seconds: f64,
        instruction_retention_seconds: f64,
    ) -> Result<u64> {
        // Counting what was told is what makes the database tell it.
        let reaped: i64 = sqlx::query_scalar(&format!(
            "WITH gone AS ( \
               DELETE FROM platform_clients WHERE seen_at < now() - make_interval(secs => $1) \
               RETURNING id, context), \
             due AS ({SCHEDULE_FOR_GONE}), \
             told AS ( \
               SELECT pg_notify($2, i.instruction_id) FROM processor_instructions i \
               JOIN gone ON gone.id = i.stream_id WHERE i.awaited AND i.outcome IS NULL), \
             expired AS ( \
               DELETE FROM processor_instructions WHERE created_at < now() - make_interval(secs => $4)) \
             SELECT (SELECT count(*) FROM gone), (SELECT count(*) FROM told)"
        ))
        .bind(CLIENT_TIMEOUT_SECONDS)
        .bind(INSTRUCTION_RESULT_CHANNEL)
        .bind(balance_delay_seconds)
        .bind(instruction_retention_seconds)
        .fetch_one(&self.pool)
        .await?;
        Ok(u64::try_from(reaped).unwrap_or_default())
    }

    async fn client_load(&self, context: &str, component: &str) -> Result<Vec<NodeLoad>> {
        let rows = sqlx::query(
            "SELECT n.name, n.host_name, n.grpc_port, n.http_port, count(c.id) \
             FROM nodes n LEFT JOIN platform_clients c \
             ON c.node = n.name AND c.context = $1 AND c.component = $2 \
             WHERE n.seen_at >= now() - make_interval(secs => $3) \
             GROUP BY n.name ORDER BY n.name",
        )
        .bind(context)
        .bind(component)
        .bind(NODE_SERVING_SECONDS)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(NodeLoad {
                    node: row.try_get(0)?,
                    host_name: row.try_get(1)?,
                    grpc_port: row.try_get(2)?,
                    http_port: row.try_get(3)?,
                    clients: row.try_get(4)?,
                })
            })
            .collect()
    }

    async fn application_loads(&self, node: &str) -> Result<Vec<ApplicationLoad>> {
        let rows = sqlx::query(
            "SELECT a.context, a.component, n.name, count(c.id) \
             FROM (SELECT DISTINCT context, component FROM platform_clients WHERE node = $1) a \
             CROSS JOIN nodes n \
             LEFT JOIN platform_clients c \
             ON c.node = n.name AND c.context = a.context AND c.component = a.component \
             WHERE n.seen_at >= now() - make_interval(secs => $2) \
             GROUP BY a.context, a.component, n.name ORDER BY a.context, a.component, n.name",
        )
        .bind(node)
        .bind(NODE_SERVING_SECONDS)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(ApplicationLoad {
                    context: row.try_get(0)?,
                    component: row.try_get(1)?,
                    node: row.try_get(2)?,
                    clients: row.try_get(3)?,
                })
            })
            .collect()
    }

    async fn client_of(&self, node: &str, context: &str, component: &str) -> Result<Option<String>> {
        Ok(sqlx::query_scalar(
            "SELECT id FROM platform_clients WHERE node = $1 AND context = $2 AND component = $3 \
             ORDER BY id LIMIT 1",
        )
        .bind(node)
        .bind(context)
        .bind(component)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn processor_instances(&self, context: Option<&str>) -> Result<Vec<ProcessorInstance>> {
        let rows = sqlx::query(
            "SELECT c.id, c.context, c.client_id, c.component, c.version, i.info, \
             EXTRACT(EPOCH FROM clock_timestamp() - i.reported_at)::float8 \
             FROM processor_instances i JOIN platform_clients c ON c.id = i.stream_id \
             WHERE c.seen_at >= now() - make_interval(secs => $1) \
             AND i.reported_at >= now() - make_interval(secs => $2) \
             AND ($3::text IS NULL OR c.context = $3) \
             ORDER BY c.context, c.client_id, c.id, i.processor",
        )
        .bind(CLIENT_TIMEOUT_SECONDS)
        .bind(STATUS_STALE_SECONDS)
        .bind(context)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(ProcessorInstance {
                    stream_id: row.try_get(0)?,
                    context: row.try_get(1)?,
                    client_id: row.try_get(2)?,
                    component: row.try_get(3)?,
                    version: row.try_get(4)?,
                    info: row.try_get(5)?,
                    seconds_since_report: row.try_get(6)?,
                })
            })
            .collect()
    }

    async fn send_instructions(&self, instructions: &[NewInstruction]) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        for instruction in instructions {
            sqlx::query(
                "INSERT INTO processor_instructions (instruction_id, stream_id, body, awaited) \
                 SELECT $1, id, $3, $4 FROM platform_clients WHERE id = $2",
            )
            .bind(&instruction.instruction_id)
            .bind(&instruction.stream_id)
            .bind(&instruction.body)
            .bind(instruction.awaited)
            .execute(&mut tx)
            .await?;
        }
        let mut streams: Vec<&str> = instructions
            .iter()
            .map(|instruction| instruction.stream_id.as_str())
            .collect();
        streams.sort_unstable();
        streams.dedup();
        for stream_id in streams {
            notify(&mut tx, INSTRUCTION_CHANNEL, stream_id).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn take_instructions(&self, stream_id: &str) -> Result<Vec<Instruction>> {
        let rows = sqlx::query(
            "WITH dropped AS ( \
               DELETE FROM processor_instructions WHERE stream_id = $1 AND NOT awaited AND NOT sent \
               RETURNING id, instruction_id, body, awaited), \
             marked AS ( \
               UPDATE processor_instructions SET sent = true WHERE stream_id = $1 AND awaited AND NOT sent \
               RETURNING id, instruction_id, body, awaited) \
             SELECT instruction_id, body, awaited FROM (SELECT * FROM dropped UNION ALL SELECT * FROM marked) taken \
             ORDER BY id",
        )
        .bind(stream_id)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(Instruction {
                    instruction_id: row.try_get(0)?,
                    body: row.try_get(1)?,
                    awaited: row.try_get(2)?,
                })
            })
            .collect()
    }

    async fn record_instruction_outcome(&self, instruction_id: &str, stream_id: &str, outcome: &Outcome) -> Result<()> {
        let (name, code, message) = outcome.columns();
        sqlx::query(
            "WITH answered AS ( \
               UPDATE processor_instructions SET outcome = $3, error_code = $4, error_message = $5 \
               WHERE instruction_id = $1 AND stream_id = $2 AND awaited AND outcome IS NULL RETURNING instruction_id) \
             SELECT pg_notify($6, instruction_id) FROM answered",
        )
        .bind(instruction_id)
        .bind(stream_id)
        .bind(name)
        .bind(code)
        .bind(message)
        .bind(INSTRUCTION_RESULT_CHANNEL)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn instruction_outcomes(&self, instruction_id: &str) -> Result<Vec<(String, Option<Outcome>)>> {
        let rows = sqlx::query(
            "SELECT stream_id, outcome, error_code, error_message FROM processor_instructions \
             WHERE instruction_id = $1 AND awaited",
        )
        .bind(instruction_id)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                let name: Option<String> = row.try_get(1)?;
                let outcome = Outcome::from_columns(name.as_deref(), row.try_get(2)?, row.try_get(3)?);
                Ok((row.try_get(0)?, outcome))
            })
            .collect()
    }

    async fn forget_instruction(&self, instruction_id: &str) -> Result<()> {
        sqlx::query("DELETE FROM processor_instructions WHERE instruction_id = $1 AND sent")
            .bind(instruction_id)
            .execute(&self.pool)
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
        let set = sqlx::query(
            "INSERT INTO processor_balancing (context, processor, token_store, strategy) \
             SELECT name, $2, $3, $4 FROM contexts WHERE name = $1 \
             ON CONFLICT (context, processor, token_store) DO UPDATE SET strategy = EXCLUDED.strategy",
        )
        .bind(context)
        .bind(processor)
        .bind(token_store)
        .bind(strategy)
        .execute(&self.pool)
        .await?;
        if set.rows_affected() == 0 {
            return Err(Error::UnknownContext(context.to_owned()));
        }
        Ok(())
    }

    async fn balancing_strategies(&self, context: Option<&str>) -> Result<Vec<BalancingStrategy>> {
        let rows = sqlx::query(
            "SELECT context, processor, token_store, strategy FROM processor_balancing \
             WHERE $1::text IS NULL OR context = $1 ORDER BY context, processor, token_store",
        )
        .bind(context)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(balancing_strategy).collect()
    }

    async fn schedule_balances(
        &self,
        context: &str,
        processors: &[(String, String)],
        delay_seconds: f64,
    ) -> Result<()> {
        let names: Vec<&str> = processors.iter().map(|(processor, _)| processor.as_str()).collect();
        let token_stores: Vec<&str> = processors.iter().map(|(_, token_store)| token_store.as_str()).collect();
        sqlx::query(
            "UPDATE processor_balancing b \
             SET balance_due_at = COALESCE(b.balance_due_at, now() + make_interval(secs => $4)) \
             FROM UNNEST($2::text[], $3::text[]) AS changed (processor, token_store) \
             WHERE b.context = $1 AND b.processor = changed.processor AND b.token_store = changed.token_store",
        )
        .bind(context)
        .bind(names)
        .bind(token_stores)
        .bind(delay_seconds)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn claim_due_balances(&self, lease_seconds: f64) -> Result<Vec<DueBalance>> {
        let rows = sqlx::query(
            "UPDATE processor_balancing \
             SET run_until = now() + make_interval(secs => $1), run = run + 1, \
                 balance_due_at = CASE WHEN balance_due_at > now() THEN balance_due_at END \
             WHERE (context, processor, token_store) IN ( \
               SELECT context, processor, token_store FROM processor_balancing \
               WHERE (balance_due_at <= now() AND run_until IS NULL) OR run_until <= now() \
               ORDER BY COALESCE(run_until, balance_due_at) FOR UPDATE SKIP LOCKED LIMIT 16) \
             RETURNING context, processor, token_store, strategy, run",
        )
        .bind(lease_seconds)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(DueBalance {
                    strategy: balancing_strategy(row)?,
                    run: row.try_get(4)?,
                })
            })
            .collect()
    }

    async fn finish_balance(&self, run: &DueBalance) -> Result<()> {
        sqlx::query(
            "UPDATE processor_balancing SET run_until = NULL \
             WHERE context = $1 AND processor = $2 AND token_store = $3 AND run = $4",
        )
        .bind(&run.strategy.context)
        .bind(&run.strategy.processor)
        .bind(&run.strategy.token_store)
        .bind(run.run)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

fn balancing_strategy(row: &sqlx::postgres::PgRow) -> Result<BalancingStrategy> {
    Ok(BalancingStrategy {
        context: row.try_get(0)?,
        processor: row.try_get(1)?,
        token_store: row.try_get(2)?,
        strategy: row.try_get(3)?,
    })
}

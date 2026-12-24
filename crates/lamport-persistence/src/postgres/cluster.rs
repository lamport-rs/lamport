//! Change notifications and the node registry on PostgreSQL. A change is a notification on
//! one of the channels below, sent in the transaction that made it and delivered to every
//! node when it commits.

use async_trait::async_trait;
use sqlx::Row;
use sqlx::postgres::PgListener;

use crate::cluster::{ChangeFeed, Heard, NodeRecord};
use crate::engine::Cluster;
use crate::postgres::Postgres;
use crate::{Change, Result};

/// Notification channel for appends. The payload is the position the appends left the
/// context at, if it is known, then a colon, then the context name.
pub(crate) const APPENDED_CHANNEL: &str = "lamport_appended";

/// Notification channel for context deletions. The payload is the context name.
pub(crate) const DELETED_CHANNEL: &str = "lamport_deleted";

/// Notification channel for persistent stream changes. The payload is `context/stream`.
pub(crate) const STREAM_CHANNEL: &str = "lamport_streams";

/// Notification channel for instructions to clients. The payload is the identifier of the
/// platform connection an instruction waits for.
pub(crate) const INSTRUCTION_CHANNEL: &str = "lamport_instructions";

/// Notification channel for answers to instructions. The payload is the instruction
/// identifier.
pub(crate) const INSTRUCTION_RESULT_CHANNEL: &str = "lamport_instruction_results";

/// Notification channel for contexts that were created. The payload is the context name.
pub(crate) const CREATED_CHANNEL: &str = "lamport_created";

/// Notification channel for changes of a replication group's leader. The payload is the
/// group name.
pub(crate) const LEADER_CHANNEL: &str = "lamport_leaders";

/// The notifications of every channel, on a connection of their own.
#[derive(Debug)]
struct Listener(PgListener);

#[async_trait]
impl ChangeFeed for Listener {
    async fn next(&mut self) -> Heard {
        loop {
            match self.0.try_recv().await {
                Ok(Some(notification)) => {
                    let payload = notification.payload().to_owned();
                    let change = match notification.channel() {
                        APPENDED_CHANNEL => return appended(&payload),
                        DELETED_CHANNEL => Change::Deleted(payload),
                        CREATED_CHANNEL => Change::Created(payload),
                        LEADER_CHANNEL => Change::Leader(payload),
                        STREAM_CHANNEL => Change::Stream(payload),
                        INSTRUCTION_CHANNEL => Change::Instruction(payload),
                        INSTRUCTION_RESULT_CHANNEL => Change::InstructionResult(payload),
                        _ => continue,
                    };
                    return change.into();
                }
                Ok(None) | Err(_) => return Change::Interrupted.into(),
            }
        }
    }
}

/// Reads the payload of a notification on [`APPENDED_CHANNEL`].
fn appended(payload: &str) -> Heard {
    match payload.split_once(':') {
        Some((head, context)) => Heard {
            change: Change::Appended(context.to_owned()),
            head: head.parse().ok(),
        },
        None => Change::Appended(payload.to_owned()).into(),
    }
}

#[async_trait]
impl Cluster for Postgres {
    async fn changes(&self) -> Result<Box<dyn ChangeFeed>> {
        let mut listener = PgListener::connect_with(&self.pool).await?;
        listener
            .listen_all([
                APPENDED_CHANNEL,
                DELETED_CHANNEL,
                CREATED_CHANNEL,
                LEADER_CHANNEL,
                STREAM_CHANNEL,
                INSTRUCTION_CHANNEL,
                INSTRUCTION_RESULT_CHANNEL,
            ])
            .await?;
        Ok(Box::new(Listener(listener)))
    }

    async fn register_node(&self, name: &str, host_name: &str, grpc_port: i32, http_port: i32) -> Result<()> {
        sqlx::query(
            "INSERT INTO nodes (name, host_name, grpc_port, http_port) VALUES ($1, $2, $3, $4) \
             ON CONFLICT (name) DO UPDATE SET host_name = EXCLUDED.host_name, grpc_port = EXCLUDED.grpc_port, \
             http_port = EXCLUDED.http_port, seen_at = now()",
        )
        .bind(name)
        .bind(host_name)
        .bind(grpc_port)
        .bind(http_port)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn remove_node(&self, name: &str) -> Result<()> {
        sqlx::query("DELETE FROM nodes WHERE name = $1")
            .bind(name)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn nodes(&self) -> Result<Vec<NodeRecord>> {
        let rows = sqlx::query(
            "SELECT name, host_name, grpc_port, http_port, \
             EXTRACT(EPOCH FROM now() - seen_at)::bigint FROM nodes ORDER BY name",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(NodeRecord {
                    name: row.try_get(0)?,
                    host_name: row.try_get(1)?,
                    grpc_port: row.try_get(2)?,
                    http_port: row.try_get(3)?,
                    seconds_since_seen: row.try_get(4)?,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::appended;
    use crate::Change;

    #[test]
    fn an_append_is_announced_with_the_position_it_left_its_context_at() {
        let heard = appended("12:orders:eu");
        assert_eq!(heard.change, Change::Appended("orders:eu".to_owned()));
        assert_eq!(heard.head, Some(12));
        // Where the appends may have gone is not known.
        assert_eq!(appended(":orders").head, None);
        assert_eq!(appended(":orders").change, Change::Appended("orders".to_owned()));
    }
}

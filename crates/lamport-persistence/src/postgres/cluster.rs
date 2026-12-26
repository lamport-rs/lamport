//! Change notifications and the node registry on PostgreSQL. A change is a notification on
//! one of the channels below, sent in the transaction that made it and delivered to every
//! node when it commits.

use std::io::ErrorKind;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgListener, PgPool, PgRow};
use sqlx::{Acquire, Connection as _, PgExecutor, Row};

use crate::cluster::{
    ChangeFeed, HandlerElsewhere, HandlerKind, HandlerRecord, Heard, NODE_GAP_SECONDS, NODE_TIMEOUT_SECONDS, NodeRecord,
};
use crate::engine::Cluster;
use crate::postgres::connections::{ANSWER, Connections, QUIET, is_host_gone};
use crate::postgres::{Postgres, Settings, alive, answered_within, pool_options};
use crate::{Change, Result};

/// Notification channel for appends. The payload is the position the appends left the
/// context at, if it is known, then a colon, then the context name.
pub(crate) const APPENDED_CHANNEL: &str = "lamport_appended";

/// Notification channel for context deletions. The payload is the context name.
pub(crate) const DELETED_CHANNEL: &str = "lamport_deleted";

/// Notification channel for changes of an event's tags. The payload is the position of the
/// event, then a colon, then the context name.
pub(crate) const TAGGED_CHANNEL: &str = "lamport_tagged";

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

/// Notification channel for changes of the handlers connected to a node. The payload is the
/// node's name.
pub(crate) const HANDLERS_CHANNEL: &str = "lamport_handlers";

/// The notifications of every channel, on a connection of their own.
///
/// It only reads, so it would never learn that the database's host vanished. It asks for a
/// sign of life when it heard nothing for [`QUIET`], and ends without one. It ends for the whole
/// node then: whatever else waits for the same host is given up with it.
#[derive(Debug)]
struct Listener {
    notifications: PgListener,
    /// The other connections to the same host.
    host: [Connections; 3],
}

impl Listener {
    /// Ends the feed for `error`.
    fn interrupted(&self, error: &sqlx::Error) -> Heard {
        if is_host_gone(error) {
            give_up(&self.host);
        }
        Change::Interrupted.into()
    }
}

/// Lets go of every connection to a host.
fn give_up(host: &[Connections]) {
    host.iter().for_each(Connections::give_up);
}

#[async_trait]
impl ChangeFeed for Listener {
    async fn next(&mut self) -> Heard {
        loop {
            let Ok(received) = tokio::time::timeout(QUIET, self.notifications.try_recv()).await else {
                // What arrives while it waits for the answer is kept, and received next.
                let answered = match self.notifications.acquire().await {
                    Ok(connection) => alive(connection, ANSWER).await,
                    Err(error) => Err(error),
                };
                if let Err(error) = answered {
                    return self.interrupted(&error);
                }
                continue;
            };
            match received {
                Ok(Some(notification)) => {
                    let payload = notification.payload().to_owned();
                    let change = match notification.channel() {
                        APPENDED_CHANNEL => return appended(&payload),
                        TAGGED_CHANNEL => match tagged(&payload) {
                            Some(change) => change,
                            None => continue,
                        },
                        DELETED_CHANNEL => Change::Deleted(payload),
                        CREATED_CHANNEL => Change::Created(payload),
                        LEADER_CHANNEL => Change::Leader(payload),
                        STREAM_CHANNEL => Change::Stream(payload),
                        INSTRUCTION_CHANNEL => Change::Instruction(payload),
                        INSTRUCTION_RESULT_CHANNEL => Change::InstructionResult(payload),
                        HANDLERS_CHANNEL => Change::Handlers(payload),
                        _ => continue,
                    };
                    return change.into();
                }
                // The database closed the connection.
                Ok(None) => return Change::Interrupted.into(),
                Err(error) => return self.interrupted(&error),
            }
        }
    }
}

/// Subscribes to the notifications of every channel, on a connection of `pool`.
async fn listen(pool: &PgPool) -> sqlx::Result<PgListener> {
    let mut listener = PgListener::connect_with(pool).await?;
    // A listener that connects again by itself can be stopped halfway, and then forgets
    // that it was interrupted.
    listener.eager_reconnect(false);
    listener
        .listen_all([
            APPENDED_CHANNEL,
            TAGGED_CHANNEL,
            DELETED_CHANNEL,
            CREATED_CHANNEL,
            LEADER_CHANNEL,
            STREAM_CHANNEL,
            INSTRUCTION_CHANNEL,
            INSTRUCTION_RESULT_CHANNEL,
            HANDLERS_CHANNEL,
        ])
        .await?;
    Ok(listener)
}

/// Connects to the database at `options` once, and fails with its refusal if it refuses, as one
/// that starts or has no connection left does.
///
/// A pool doesn't tell: it tries again until its time is up, less and less often, and so
/// misses a database that is there again.
pub(super) async fn admitted(options: &PgConnectOptions) -> sqlx::Result<()> {
    match PgConnection::connect_with(options).await {
        Ok(connection) => connection.close().await,
        // How a database that stops refuses the connections it had not accepted yet.
        Err(sqlx::Error::Io(error)) if error.kind() == ErrorKind::ConnectionReset => {
            Err(sqlx::Error::Io(ErrorKind::ConnectionRefused.into()))
        }
        Err(error) => Err(error),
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

/// Reads the payload of a notification on [`TAGGED_CHANNEL`], if it is one.
fn tagged(payload: &str) -> Option<Change> {
    let (position, context) = payload.split_once(':')?;
    Some(Change::Tagged(context.to_owned(), position.parse().ok()?))
}

/// One column of `handlers`, as a statement takes it.
fn column<'a, T>(handlers: &'a [HandlerRecord], of: impl Fn(&'a HandlerRecord) -> T) -> Vec<T> {
    handlers.iter().map(of).collect()
}

/// Reads a handler from a row that holds its node, the node's endpoint, and what it is.
fn connected(row: &PgRow) -> Result<HandlerElsewhere> {
    Ok(HandlerElsewhere {
        node: row.try_get(0)?,
        endpoint: row.try_get(1)?,
        handler: HandlerRecord {
            connection: row.try_get(2)?,
            kind: HandlerKind::parse(row.try_get(3)?),
            name: row.try_get(4)?,
            context: row.try_get(5)?,
            client_id: row.try_get(6)?,
            component: row.try_get(7)?,
            load: row.try_get(8)?,
        },
    })
}

/// Reads the nodes that are registered.
pub(super) async fn nodes(connection: impl PgExecutor<'_>) -> Result<Vec<NodeRecord>> {
    let rows = sqlx::query(
        "SELECT name, host_name, grpc_port, http_port, \
         EXTRACT(EPOCH FROM now() - seen_at)::bigint FROM nodes ORDER BY name",
    )
    .fetch_all(connection)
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

#[async_trait]
impl Cluster for Postgres {
    async fn changes(&self) -> Result<Box<dyn ChangeFeed>> {
        // On a pool of its own: a listener whose database went silent returns its connection only
        // when TCP gives it up, and would keep one of the main pool until then.
        let options = self.pool.options();
        let pool = pool_options(1, Settings::of_every_session())
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_lazy_with(options.clone());
        let host = self.pools();
        let subscribed = match answered_within(ANSWER, admitted(&options)).await {
            // A host that took a connection a moment ago is there, whatever comes of the next.
            Ok(()) => answered_within(ANSWER, listen(&pool)).await,
            Err(error) => {
                // Nothing would tell of a host that vanished while there is no subscription.
                if is_host_gone(&error) {
                    give_up(&host);
                }
                Err(error)
            }
        };
        let notifications = subscribed?;
        host.iter().for_each(Connections::start_over);
        Ok(Box::new(Listener { notifications, host }))
    }

    async fn register_node(&self, name: &str, host_name: &str, grpc_port: i32, http_port: i32) -> Result<()> {
        sqlx::query(
            "INSERT INTO nodes (name, host_name, grpc_port, http_port) VALUES ($1, $2, $3, $4) \
             ON CONFLICT (name) DO UPDATE SET host_name = EXCLUDED.host_name, grpc_port = EXCLUDED.grpc_port, \
             http_port = EXCLUDED.http_port, seen_at = now(), steady_since = \
             CASE WHEN nodes.seen_at < now() - make_interval(secs => $5) OR nodes.steady_since > now() \
             THEN now() ELSE nodes.steady_since END",
        )
        .bind(name)
        .bind(host_name)
        .bind(grpc_port)
        .bind(http_port)
        .bind(NODE_GAP_SECONDS)
        .execute(&self.append_pool)
        .await?;
        Ok(())
    }

    async fn remove_node(&self, name: &str) -> Result<()> {
        sqlx::query("DELETE FROM nodes WHERE name = $1")
            .bind(name)
            .execute(&self.append_pool)
            .await?;
        Ok(())
    }

    async fn nodes(&self) -> Result<Vec<NodeRecord>> {
        nodes(&self.pool).await
    }

    async fn forget_nodes(&self, age: Duration) -> Result<u64> {
        // The handlers' part still sees the nodes the first part removes.
        let forgotten: i64 = sqlx::query_scalar(
            "WITH gone AS ( \
               DELETE FROM nodes WHERE seen_at < now() - make_interval(secs => $1) RETURNING name \
             ), handlers AS ( \
               DELETE FROM request_handlers h WHERE h.node IN (SELECT name FROM gone) \
                 OR NOT EXISTS (SELECT 1 FROM nodes n WHERE n.name = h.node) \
             ) \
             SELECT count(*) FROM gone",
        )
        .bind(age.as_secs_f64())
        .fetch_one(&self.pool)
        .await?;
        Ok(u64::try_from(forgotten).unwrap_or_default())
    }

    async fn publish_handlers(&self, node: &str, endpoint: &str, handlers: &[HandlerRecord]) -> Result<()> {
        // Only what differs is written, so a node may publish what it has as often as it likes.
        // Sessions of this pool join in nested loops only, which over two lists of handlers would
        // take seconds for a few thousand. `NOT IN` is looked up in a hash there. No column is null.
        sqlx::query(
            "WITH given AS ( \
               SELECT * FROM unnest($3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[], $9::int[]) \
                 AS g (connection, kind, name, context, client_id, component, load) \
             ), gone AS ( \
               DELETE FROM request_handlers h WHERE h.node = $1 \
                 AND (h.connection, h.kind, h.name) NOT IN (SELECT connection, kind, name FROM given) \
               RETURNING 1 \
             ), put AS ( \
               INSERT INTO request_handlers AS h \
                 (connection, kind, name, context, client_id, component, load, node, endpoint) \
               SELECT connection, kind, name, context, client_id, component, load, $1, $2 FROM given \
               ON CONFLICT (connection, kind, name) DO UPDATE SET context = EXCLUDED.context, \
                 client_id = EXCLUDED.client_id, component = EXCLUDED.component, load = EXCLUDED.load, \
                 node = EXCLUDED.node, endpoint = EXCLUDED.endpoint \
               WHERE (h.context, h.client_id, h.component, h.load, h.node, h.endpoint) IS DISTINCT FROM \
                 (EXCLUDED.context, EXCLUDED.client_id, EXCLUDED.component, EXCLUDED.load, EXCLUDED.node, \
                  EXCLUDED.endpoint) \
               RETURNING 1 \
             ) \
             SELECT pg_notify($10, $1) WHERE EXISTS (SELECT 1 FROM gone) OR EXISTS (SELECT 1 FROM put)",
        )
        .bind(node)
        .bind(endpoint)
        .bind(column(handlers, |handler| handler.connection.as_str()))
        .bind(column(handlers, |handler| handler.kind.as_str()))
        .bind(column(handlers, |handler| handler.name.as_str()))
        .bind(column(handlers, |handler| handler.context.as_str()))
        .bind(column(handlers, |handler| handler.client_id.as_str()))
        .bind(column(handlers, |handler| handler.component.as_str()))
        .bind(column(handlers, |handler| handler.load))
        .bind(HANDLERS_CHANNEL)
        .execute(&self.append_pool)
        .await?;
        Ok(())
    }

    async fn handlers(&self, context: &str) -> Result<Vec<HandlerElsewhere>> {
        let rows = sqlx::query(
            "SELECT h.node, h.endpoint, h.connection, h.kind, h.name, h.context, h.client_id, h.component, h.load \
             FROM request_handlers h JOIN nodes n ON n.name = h.node \
             WHERE h.context = $1 AND n.seen_at > now() - make_interval(secs => $2) \
             ORDER BY h.kind, h.name, h.client_id, h.connection",
        )
        .bind(context)
        .bind(NODE_TIMEOUT_SECONDS)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(connected).collect()
    }

    async fn handlers_elsewhere(&self, node: &str) -> Result<Vec<HandlerElsewhere>> {
        let rows = sqlx::query(
            "SELECT h.node, h.endpoint, h.connection, h.kind, h.name, h.context, h.client_id, h.component, h.load \
             FROM request_handlers h JOIN nodes n ON n.name = h.node \
             WHERE h.node <> $1 AND n.seen_at > now() - make_interval(secs => $2) \
             ORDER BY h.node, h.connection, h.kind, h.name",
        )
        .bind(node)
        .bind(NODE_TIMEOUT_SECONDS)
        .fetch_all(&self.append_pool)
        .await?;
        rows.iter().map(connected).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::{appended, tagged};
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

    #[test]
    fn a_change_of_tags_is_announced_with_the_position_of_the_event() {
        assert_eq!(tagged("12:orders:eu"), Some(Change::Tagged("orders:eu".to_owned(), 12)));
        assert_eq!(tagged("orders"), None);
    }
}

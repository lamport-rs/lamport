//! Change notifications and the node registry on Turso. Changes are sent on the process's
//! channel by the transaction that made them, once it commits.

use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::broadcast::{self, error::RecvError};

use crate::cluster::{
    ChangeFeed, HandlerElsewhere, HandlerKind, HandlerRecord, Heard, NODE_GAP_SECONDS, NODE_TIMEOUT_SECONDS, NodeRecord,
};
use crate::engine::Cluster;
use crate::turso::sql::{Row, Sql};
use crate::turso::{Db, Turso, now};
use crate::{Change, Result};

/// A subscription to the process's channel of changes.
#[derive(Debug)]
struct Subscription(broadcast::Receiver<Heard>);

#[async_trait]
impl ChangeFeed for Subscription {
    async fn next(&mut self) -> Heard {
        match self.0.recv().await {
            Ok(heard) => heard,
            Err(RecvError::Lagged(_)) => Change::Interrupted.into(),
            // The engine is gone, and with it every change there would have been.
            Err(RecvError::Closed) => std::future::pending().await,
        }
    }
}

/// Reads a handler from the seven columns of `row` that name it.
fn record(row: &Row) -> Result<HandlerRecord> {
    Ok(HandlerRecord {
        connection: row.text(0)?,
        kind: HandlerKind::parse(&row.text(1)?),
        name: row.text(2)?,
        context: row.text(3)?,
        client_id: row.text(4)?,
        component: row.text(5)?,
        load: row.int32(6)?,
    })
}

/// Reads a handler from the columns of `row` that name it, its node, and the node's endpoint.
fn connected(row: &Row) -> Result<HandlerElsewhere> {
    Ok(HandlerElsewhere {
        node: row.text(7)?,
        endpoint: row.text(8)?,
        handler: record(row)?,
    })
}

/// Reads the nodes that are registered.
pub(super) async fn nodes(db: &Db) -> Result<Vec<NodeRecord>> {
    let at = now();
    db.query(&Sql::new(
        "SELECT name, host_name, grpc_port, http_port, seen_at FROM nodes ORDER BY name",
    ))
    .await?
    .iter()
    .map(|row| {
        #[allow(clippy::cast_possible_truncation, reason = "whole seconds, as PostgreSQL gives them")]
        let seconds_since_seen = (at - row.real(4)?).round() as i64;
        Ok(NodeRecord {
            name: row.text(0)?,
            host_name: row.text(1)?,
            grpc_port: row.int32(2)?,
            http_port: row.int32(3)?,
            seconds_since_seen,
        })
    })
    .collect()
}

#[async_trait]
impl Cluster for Turso {
    async fn changes(&self) -> Result<Box<dyn ChangeFeed>> {
        Ok(Box::new(Subscription(self.db.changes.subscribe())))
    }

    async fn register_node(&self, name: &str, host_name: &str, grpc_port: i32, http_port: i32) -> Result<()> {
        let at = now();
        self.db
            .execute(
                Sql::new("INSERT INTO nodes (name, host_name, grpc_port, http_port, seen_at, steady_since) VALUES (")
                    .bind(name)
                    .push(", ")
                    .bind(host_name)
                    .push(", ")
                    .bind(grpc_port)
                    .push(", ")
                    .bind(http_port)
                    .push(", ")
                    .bind(at)
                    .push(", ")
                    .bind(at)
                    .push(
                        ") ON CONFLICT (name) DO UPDATE SET host_name = excluded.host_name, \
                         grpc_port = excluded.grpc_port, http_port = excluded.http_port, seen_at = excluded.seen_at, \
                         steady_since = CASE WHEN nodes.seen_at < ",
                    )
                    .bind(at - NODE_GAP_SECONDS)
                    .push(
                        " OR nodes.steady_since > excluded.seen_at \
                         THEN excluded.seen_at ELSE nodes.steady_since END",
                    ),
            )
            .await?;
        Ok(())
    }

    async fn remove_node(&self, name: &str) -> Result<()> {
        self.db
            .execute(Sql::new("DELETE FROM nodes WHERE name = ").bind(name))
            .await?;
        Ok(())
    }

    async fn nodes(&self) -> Result<Vec<NodeRecord>> {
        nodes(&self.db).await
    }

    async fn forget_nodes(&self, age: Duration) -> Result<u64> {
        let tx = self.db.begin().await?;
        let forgotten = tx
            .execute(Sql::new("DELETE FROM nodes WHERE seen_at < ").bind(now() - age.as_secs_f64()))
            .await?;
        tx.execute(&Sql::new(
            "DELETE FROM request_handlers WHERE node NOT IN (SELECT name FROM nodes)",
        ))
        .await?;
        tx.commit().await?;
        Ok(forgotten)
    }

    async fn publish_handlers(&self, node: &str, endpoint: &str, handlers: &[HandlerRecord]) -> Result<()> {
        let mut tx = self.db.begin().await?;
        let published = tx
            .query(
                Sql::new(
                    "SELECT connection, kind, name, context, client_id, component, load, endpoint \
                     FROM request_handlers WHERE node = ",
                )
                .bind(node),
            )
            .await?
            .iter()
            .map(|row| Ok((record(row)?, row.text(7)?)))
            .collect::<Result<Vec<_>>>()?;
        let unchanged = published.len() == handlers.len()
            && published
                .iter()
                .all(|(handler, at)| at == endpoint && handlers.contains(handler));
        if !unchanged {
            tx.execute(Sql::new("DELETE FROM request_handlers WHERE node = ").bind(node))
                .await?;
            for handler in handlers {
                tx.execute(
                    Sql::new(
                        "INSERT INTO request_handlers \
                         (connection, kind, name, context, client_id, component, load, node, endpoint) VALUES (",
                    )
                    .bind(handler.connection.as_str())
                    .push(", ")
                    .bind(handler.kind.as_str())
                    .push(", ")
                    .bind(handler.name.as_str())
                    .push(", ")
                    .bind(handler.context.as_str())
                    .push(", ")
                    .bind(handler.client_id.as_str())
                    .push(", ")
                    .bind(handler.component.as_str())
                    .push(", ")
                    .bind(handler.load)
                    .push(", ")
                    .bind(node)
                    .push(", ")
                    .bind(endpoint)
                    .push(")"),
                )
                .await?;
            }
            tx.notify(Change::Handlers(node.to_owned()));
        }
        tx.commit().await
    }

    async fn handlers(&self, context: &str) -> Result<Vec<HandlerElsewhere>> {
        self.db
            .query(
                Sql::new(
                    "SELECT h.connection, h.kind, h.name, h.context, h.client_id, h.component, h.load, h.node, \
                     h.endpoint FROM request_handlers h JOIN nodes n ON n.name = h.node WHERE h.context = ",
                )
                .bind(context)
                .push(" AND n.seen_at > ")
                .bind(now() - NODE_TIMEOUT_SECONDS)
                .push(" ORDER BY h.kind, h.name, h.client_id, h.connection"),
            )
            .await?
            .iter()
            .map(connected)
            .collect()
    }

    async fn handlers_elsewhere(&self, node: &str) -> Result<Vec<HandlerElsewhere>> {
        self.db
            .query(
                Sql::new(
                    "SELECT h.connection, h.kind, h.name, h.context, h.client_id, h.component, h.load, h.node, \
                     h.endpoint FROM request_handlers h JOIN nodes n ON n.name = h.node WHERE h.node <> ",
                )
                .bind(node)
                .push(" AND n.seen_at > ")
                .bind(now() - NODE_TIMEOUT_SECONDS)
                .push(" ORDER BY h.node, h.connection, h.kind, h.name"),
            )
            .await?
            .iter()
            .map(connected)
            .collect()
    }
}

//! Change notifications and the node registry on Turso. Changes are sent on the process's
//! channel by the transaction that made them, once it commits.

use async_trait::async_trait;
use tokio::sync::broadcast::{self, error::RecvError};

use crate::cluster::{ChangeFeed, Heard, NodeRecord};
use crate::engine::Cluster;
use crate::turso::sql::Sql;
use crate::turso::{Turso, now};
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

#[async_trait]
impl Cluster for Turso {
    async fn changes(&self) -> Result<Box<dyn ChangeFeed>> {
        Ok(Box::new(Subscription(self.db.changes.subscribe())))
    }

    async fn register_node(&self, name: &str, host_name: &str, grpc_port: i32, http_port: i32) -> Result<()> {
        self.db
            .execute(
                Sql::new("INSERT INTO nodes (name, host_name, grpc_port, http_port, seen_at) VALUES (")
                    .bind(name)
                    .push(", ")
                    .bind(host_name)
                    .push(", ")
                    .bind(grpc_port)
                    .push(", ")
                    .bind(http_port)
                    .push(", ")
                    .bind(now())
                    .push(
                        ") ON CONFLICT (name) DO UPDATE SET host_name = excluded.host_name, \
                         grpc_port = excluded.grpc_port, http_port = excluded.http_port, seen_at = excluded.seen_at",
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
        let at = now();
        self.db
            .query(&Sql::new(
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
}

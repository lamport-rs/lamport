//! The snapshots on PostgreSQL. Each call is one statement.

use async_trait::async_trait;
use sqlx::Row as _;

use crate::engine::Snapshots;
use crate::postgres::Postgres;
use crate::{Error, FoundSnapshot, Result, Snapshot};

#[async_trait]
impl Snapshots for Postgres {
    /// The lock on the context keeps it from being deleted until the snapshot is stored. Appends don't wait for it.
    async fn store_snapshot(&self, context: &str, key: &[u8], snapshot: Snapshot) -> Result<bool> {
        let _memory = self.appends.reserve(snapshot.cost(key))?;
        let (head, stored): (i64, bool) = sqlx::query_as(
            "WITH context AS ( \
                 SELECT id, next_position FROM contexts WHERE name = $1 FOR KEY SHARE \
             ), stored AS ( \
                 INSERT INTO snapshots (context_id, key, position, version, body) \
                 SELECT id, $2, $3, $4, $5 FROM context WHERE next_position >= $3 \
                 ON CONFLICT (context_id, key) DO UPDATE \
                 SET position = EXCLUDED.position, version = EXCLUDED.version, body = EXCLUDED.body \
                 WHERE snapshots.position <= EXCLUDED.position \
                 RETURNING 1 \
             ) SELECT next_position, EXISTS (SELECT FROM stored) FROM context",
        )
        .bind(context)
        .bind(key)
        .bind(snapshot.position)
        .bind(&snapshot.version)
        .bind(&snapshot.body)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| Error::ContextMissing(context.to_owned()))?;
        if snapshot.position > head {
            return Err(Error::PositionBeyondHead {
                position: snapshot.position,
                head,
            });
        }
        Ok(stored)
    }

    async fn delete_snapshot(&self, context: &str, key: &[u8]) -> Result<()> {
        sqlx::query(
            "WITH context AS ( \
                 SELECT id FROM contexts WHERE name = $1 \
             ), deleted AS ( \
                 DELETE FROM snapshots WHERE context_id = (SELECT id FROM context) AND key = $2 \
             ) SELECT FROM context",
        )
        .bind(context)
        .bind(key)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| Error::ContextMissing(context.to_owned()))?;
        Ok(())
    }

    /// The lookup is lateral with a limit, so that PostgreSQL plans it by key also while the table is empty.
    async fn snapshot(&self, context: &str, key: &[u8], version: &str, last: i64) -> Result<FoundSnapshot> {
        let row = sqlx::query(
            "SELECT c.id, s.position, s.version, s.body FROM contexts c LEFT JOIN LATERAL ( \
                 SELECT s.position, s.version, s.body FROM snapshots s \
                 WHERE s.context_id = c.id AND s.key = $2 AND s.version = $3 AND s.position <= $4 \
                 LIMIT 1 \
             ) s ON true WHERE c.name = $1",
        )
        .bind(context)
        .bind(key)
        .bind(version)
        .bind(last)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| Error::ContextMissing(context.to_owned()))?;
        let snapshot = match row.try_get(1)? {
            Some(position) => Some(Snapshot {
                position,
                version: row.try_get(2)?,
                body: row.try_get(3)?,
            }),
            None => None,
        };
        Ok(FoundSnapshot {
            context_id: row.try_get(0)?,
            snapshot,
        })
    }
}

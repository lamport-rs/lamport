//! The snapshots on Turso.

use async_trait::async_trait;

use crate::engine::Snapshots;
use crate::turso::Turso;
use crate::turso::events::find_context;
use crate::turso::sql::{self, Sql};
use crate::{Error, FoundSnapshot, Result, Snapshot};

#[async_trait]
impl Snapshots for Turso {
    async fn store_snapshot(&self, context: &str, key: &[u8], snapshot: Snapshot) -> Result<bool> {
        let _memory = self.appends.reserve(snapshot.cost(key))?;
        let Snapshot {
            position,
            version,
            body,
        } = snapshot;
        let tx = self.db.begin().await?;
        let (id, head) = find_context(&tx, context, None).await?;
        if position > head {
            return Err(Error::PositionBeyondHead { position, head });
        }
        let mut insert = Sql::new("INSERT INTO snapshots (context_id, key, position, version, body) VALUES (");
        insert.bind(id).push(", ").bind(key.to_vec()).push(", ").bind(position);
        insert.push(", ").bind(version).push(", ").bind(body);
        insert.push(
            ") ON CONFLICT (context_id, key) DO UPDATE \
             SET position = excluded.position, version = excluded.version, body = excluded.body \
             WHERE snapshots.position <= excluded.position",
        );
        let stored = sql::execute(&tx, &insert).await?;
        sql::run(&tx, "COMMIT").await?;
        Ok(stored == 1)
    }

    async fn delete_snapshot(&self, context: &str, key: &[u8]) -> Result<()> {
        let connection = self.db.connection().await?;
        let (id, _head) = find_context(&connection, context, None).await?;
        let mut delete = Sql::new("DELETE FROM snapshots WHERE context_id = ");
        delete.bind(id).push(" AND key = ").bind(key.to_vec());
        sql::execute(&connection, &delete).await?;
        Ok(())
    }

    async fn snapshot(&self, context: &str, key: &[u8], version: &str, last: i64) -> Result<FoundSnapshot> {
        let connection = self.db.connection().await?;
        let (context_id, _head) = find_context(&connection, context, None).await?;
        let mut select = Sql::new("SELECT position, version, body FROM snapshots WHERE context_id = ");
        select.bind(context_id).push(" AND key = ").bind(key.to_vec());
        select.push(" AND version = ").bind(version);
        select.push(" AND position <= ").bind(last);
        let rows = sql::query(&connection, &select).await?;
        let snapshot = match rows.first() {
            Some(row) => Some(Snapshot {
                position: row.int(0)?,
                version: row.text(1)?,
                body: row.blob(2)?,
            }),
            None => None,
        };
        Ok(FoundSnapshot { context_id, snapshot })
    }
}

#[cfg(test)]
mod tests {
    use crate::engine::{Contexts as _, Events as _, Snapshots as _};
    use crate::turso::Turso;
    use crate::{Append, AppendSettings, Error, NewEvent, Snapshot};

    #[tokio::test]
    async fn a_snapshot_is_rejected_while_others_take_the_memory() {
        let settings = AppendSettings {
            waiting_bytes: 1,
            ..AppendSettings::default()
        };
        let turso = Turso::open(None, settings).await.unwrap();
        turso.create_context("c").await.unwrap();
        let event = NewEvent {
            timestamp: 0,
            name: "a".to_owned(),
            tags: Vec::new(),
            body: Vec::new(),
        };
        let append = Append {
            events: vec![event],
            ..Append::default()
        };
        turso.append("c", append).await.unwrap();
        let snapshot = || Snapshot {
            position: 1,
            version: "1".to_owned(),
            body: Vec::new(),
        };

        let connection = turso.db.connection().await.unwrap();
        // One is accepted at any size while nothing else waits.
        let mut first = Box::pin(turso.store_snapshot("c", b"k", snapshot()));
        assert!(futures_util::poll!(&mut first).is_pending());
        let second = turso.store_snapshot("c", b"k", snapshot()).await;
        assert!(matches!(second, Err(Error::TooManyWaiting)), "{second:?}");
        drop(connection);
        assert!(first.await.unwrap());
        assert!(turso.store_snapshot("c", b"k", snapshot()).await.unwrap());
    }
}

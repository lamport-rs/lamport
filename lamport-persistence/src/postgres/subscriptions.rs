//! The subscriptions on PostgreSQL.
//!
//! Each change is a transaction that locks the context and then the row of the subscription. Later statements of the
//! transaction then see every change that was committed before, also of the segments. In the statement that waits for
//! the lock, they could be older.

use async_trait::async_trait;
use sqlx::{Executor, Postgres as Pg, Row as _};

use crate::engine::Subscriptions;
use crate::postgres::Postgres;
use crate::postgres::connections::Session;
use crate::{Error, NewSubscription, Result, Segment, Subscription, SubscriptionChange};

/// A subscription whose row is locked until the transaction ends.
struct Locked {
    context_id: i64,
    id: i64,
    selection: Vec<u8>,
    /// Head of the context.
    head: i64,
}

/// Keeps the context from being deleted until the transaction ends, and returns its identifier and its head.
///
/// Otherwise `reclaim` could pass a row that the transaction is writing, and leave it. Appends don't wait for this
/// lock.
async fn lock_context(tx: &mut Session, context: &str) -> Result<(i64, i64)> {
    sqlx::query_as("SELECT id, next_position FROM contexts WHERE name = $1 FOR KEY SHARE")
        .bind(context)
        .fetch_optional(tx)
        .await?
        .ok_or_else(|| Error::ContextMissing(context.to_owned()))
}

/// Locks the subscription `name`, if it exists.
async fn lock(tx: &mut Session, context: &str, name: &str) -> Result<Option<Locked>> {
    let (context_id, head) = lock_context(tx, context).await?;
    let found: Option<(i64, Vec<u8>)> =
        sqlx::query_as("SELECT id, selection FROM subscriptions WHERE context_id = $1 AND name = $2 FOR UPDATE")
            .bind(context_id)
            .bind(name)
            .fetch_optional(tx)
            .await?;
    Ok(found.map(|(id, selection)| Locked {
        context_id,
        id,
        selection,
        head,
    }))
}

/// Returns the subscription `name`, if it exists. One statement reads all of it, so it is from one point in time.
async fn find<'e>(
    executor: impl Executor<'e, Database = Pg>,
    context: &str,
    name: &str,
) -> Result<Option<Subscription>> {
    let row = sqlx::query(
        "SELECT s.selection, s.paused, \
             ARRAY(SELECT g.next_position FROM subscription_segments g \
                 WHERE g.context_id = s.context_id AND g.subscription_id = s.id ORDER BY g.segment), \
             ARRAY(SELECT g.failure FROM subscription_segments g \
                 WHERE g.context_id = s.context_id AND g.subscription_id = s.id ORDER BY g.segment) \
         FROM contexts c LEFT JOIN subscriptions s ON s.context_id = c.id AND s.name = $2 WHERE c.name = $1",
    )
    .bind(context)
    .bind(name)
    .fetch_optional(executor)
    .await?
    .ok_or_else(|| Error::ContextMissing(context.to_owned()))?;
    let Some(selection) = row.try_get(0)? else {
        return Ok(None);
    };
    let (positions, failures): (Vec<i64>, Vec<String>) = (row.try_get(2)?, row.try_get(3)?);
    let segments = positions.into_iter().zip(failures);
    Ok(Some(Subscription {
        selection,
        paused: row.try_get(1)?,
        segments: segments
            .map(|(position, failure)| Segment { position, failure })
            .collect(),
    }))
}

/// Gives a subscription without segments `count` of them, all at `position`.
async fn add_segments(tx: &mut Session, context_id: i64, id: i64, count: i32, position: i64) -> Result<()> {
    sqlx::query(
        "INSERT INTO subscription_segments (context_id, subscription_id, segment, next_position) \
         SELECT $1, $2, segment, $4 FROM generate_series(0, $3 - 1) segment",
    )
    .bind(context_id)
    .bind(id)
    .bind(count)
    .bind(position)
    .execute(tx)
    .await?;
    Ok(())
}

impl Locked {
    /// Sets another number of segments, which all start at the lowest position. The same number changes nothing.
    async fn divide(&self, tx: &mut Session, count: i32) -> Result<()> {
        let (current, lowest): (i64, i64) = sqlx::query_as(
            "SELECT count(*), COALESCE(min(next_position), 0) FROM subscription_segments \
             WHERE context_id = $1 AND subscription_id = $2",
        )
        .bind(self.context_id)
        .bind(self.id)
        .fetch_one(&mut *tx)
        .await?;
        if current == i64::from(count) {
            return Ok(());
        }
        self.delete_segments(tx).await?;
        add_segments(tx, self.context_id, self.id, count, lowest).await
    }

    async fn delete_segments(&self, tx: &mut Session) -> Result<()> {
        sqlx::query("DELETE FROM subscription_segments WHERE context_id = $1 AND subscription_id = $2")
            .bind(self.context_id)
            .bind(self.id)
            .execute(tx)
            .await?;
        Ok(())
    }
}

#[async_trait]
impl Subscriptions for Postgres {
    async fn create_subscription(&self, context: &str, new: NewSubscription<'_>) -> Result<(bool, Subscription)> {
        let mut tx = self.pool.begin().await?;
        let (context_id, head) = lock_context(&mut tx, context).await?;
        loop {
            if let Some(found) = find(&mut tx, context, new.name).await? {
                return Ok((false, found));
            }
            if new.position > head {
                return Err(Error::PositionBeyondHead {
                    position: new.position,
                    head,
                });
            }
            let id: Option<i64> = sqlx::query_scalar(
                "INSERT INTO subscriptions (context_id, name, selection) VALUES ($1, $2, $3) \
                 ON CONFLICT DO NOTHING RETURNING id",
            )
            .bind(context_id)
            .bind(new.name)
            .bind(new.selection)
            .fetch_optional(&mut tx)
            .await?;
            // Otherwise another call has created it in the meantime.
            if let Some(id) = id {
                add_segments(&mut tx, context_id, id, new.segments, new.position).await?;
                let created = find(&mut tx, context, new.name).await?;
                tx.commit().await?;
                return Ok((true, created.ok_or(sqlx::Error::RowNotFound)?));
            }
        }
    }

    async fn subscriptions(&self, context: &str) -> Result<Vec<String>> {
        sqlx::query_scalar(
            "SELECT ARRAY(SELECT s.name FROM subscriptions s WHERE s.context_id = c.id ORDER BY s.name) \
             FROM contexts c WHERE c.name = $1",
        )
        .bind(context)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| Error::ContextMissing(context.to_owned()))
    }

    async fn subscription(&self, context: &str, name: &str) -> Result<Option<Subscription>> {
        find(&self.pool, context, name).await
    }

    async fn change_subscription(
        &self,
        context: &str,
        name: &str,
        change: SubscriptionChange<'_>,
    ) -> Result<Option<(bool, Subscription)>> {
        let mut tx = self.pool.begin().await?;
        let Some(locked) = lock(&mut tx, context, name).await? else {
            return Ok(None);
        };
        let expected = locked.selection == change.expected;
        if expected {
            sqlx::query("UPDATE subscriptions SET selection = $3 WHERE context_id = $1 AND name = $2")
                .bind(locked.context_id)
                .bind(name)
                .bind(change.selection)
                .execute(&mut tx)
                .await?;
            if let Some(segments) = change.segments {
                locked.divide(&mut tx, segments).await?;
            }
        }
        let stored = find(&mut tx, context, name).await?;
        tx.commit().await?;
        Ok(stored.map(|stored| (expected, stored)))
    }

    async fn reset_subscription(&self, context: &str, name: &str, position: i64) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let Some(locked) = lock(&mut tx, context, name).await? else {
            return Ok(false);
        };
        if position > locked.head {
            return Err(Error::PositionBeyondHead {
                position,
                head: locked.head,
            });
        }
        sqlx::query(
            "UPDATE subscription_segments SET next_position = $3, failure = '' \
                 WHERE context_id = $1 AND subscription_id = $2",
        )
        .bind(locked.context_id)
        .bind(locked.id)
        .bind(position)
        .execute(&mut tx)
        .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn pause_subscription(&self, context: &str, name: &str, paused: bool) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let Some(locked) = lock(&mut tx, context, name).await? else {
            return Ok(false);
        };
        sqlx::query("UPDATE subscriptions SET paused = $3 WHERE context_id = $1 AND name = $2")
            .bind(locked.context_id)
            .bind(name)
            .bind(paused)
            .execute(&mut tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn delete_subscription(&self, context: &str, name: &str) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let Some(locked) = lock(&mut tx, context, name).await? else {
            return Ok(false);
        };
        locked.delete_segments(&mut tx).await?;
        sqlx::query("DELETE FROM subscriptions WHERE context_id = $1 AND name = $2")
            .bind(locked.context_id)
            .bind(name)
            .execute(&mut tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }
}

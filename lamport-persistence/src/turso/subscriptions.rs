//! The subscriptions on Turso.

use ::turso::Connection;
use async_trait::async_trait;

use crate::engine::Subscriptions;
use crate::subscriptions::SELECT_BEHIND;
use crate::turso::Turso;
use crate::turso::events::find_context;
use crate::turso::sql::{self, Sql};
use crate::{
    Behind, DatabaseError, Error, Generation, NewSubscription, Progress, Result, Segment, Subscription,
    SubscriptionChange,
};

/// A subscription, and what its rows are found by.
struct Found {
    context_id: i64,
    generation: Generation,
    resets: i64,
    /// Head of the context.
    head: i64,
    subscription: Subscription,
}

/// Returns the subscription `name`, if it exists.
async fn find(connection: &Connection, context: &str, name: &str) -> Result<Option<Found>> {
    let (context_id, head) = find_context(connection, context, None).await?;
    let mut select = Sql::new("SELECT id, selection, paused, epoch, resets FROM subscriptions WHERE context_id = ");
    select.bind(context_id).push(" AND name = ").bind(name);
    let rows = sql::query(connection, &select).await?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let id = row.int(0)?;
    let mut select = Sql::new("SELECT next_position, failure FROM subscription_segments WHERE context_id = ");
    select.bind(context_id).push(" AND subscription_id = ").bind(id);
    let segments = sql::query(connection, select.push(" ORDER BY segment")).await?;
    let segments = segments.iter().map(|segment| {
        Ok(Segment {
            position: segment.int(0)?,
            failure: segment.text(1)?,
        })
    });
    Ok(Some(Found {
        context_id,
        generation: Generation { id, epoch: row.int(3)? },
        resets: row.int(4)?,
        head,
        subscription: Subscription {
            selection: row.blob(1)?,
            paused: row.int(2)? != 0,
            segments: segments.collect::<Result<_>>()?,
        },
    }))
}

/// Returns the subscription `name` as the transaction has stored it, and commits the transaction.
async fn commit(tx: &Connection, context: &str, name: &str) -> Result<Subscription> {
    let stored = find(tx, context, name).await?;
    sql::run(tx, "COMMIT").await?;
    Ok(stored.ok_or_else(missing)?.subscription)
}

/// Returns the identifier and the head of the context, if the subscription `name` is of `generation`.
async fn find_generation(
    tx: &Connection,
    context: &str,
    name: &str,
    generation: Generation,
) -> Result<Option<(i64, i64)>> {
    let (context_id, head) = match find_context(tx, context, None).await {
        Err(Error::ContextMissing(_)) => return Ok(None),
        found => found?,
    };
    let mut select = Sql::new("SELECT 1 FROM subscriptions WHERE context_id = ");
    select.bind(context_id).push(" AND name = ").bind(name);
    select.push(" AND id = ").bind(generation.id);
    let rows = sql::query(tx, select.push(" AND epoch = ").bind(generation.epoch)).await?;
    Ok(rows.first().map(|_| (context_id, head)))
}

fn missing() -> Error {
    Error::Database(DatabaseError::message("a stored subscription is missing"))
}

/// Gives a subscription without segments `count` of them, all at `position`.
async fn add_segments(tx: &Connection, context_id: i64, id: i64, count: i32, position: i64) -> Result<()> {
    for segment in 0..count {
        let mut insert = Sql::new(
            "INSERT INTO subscription_segments (context_id, subscription_id, segment, next_position) VALUES (",
        );
        insert.bind_all([context_id, id, segment.into(), position]).push(")");
        sql::execute(tx, &insert).await?;
    }
    Ok(())
}

impl Found {
    async fn delete_segments(&self, tx: &Connection) -> Result<()> {
        let mut delete = Sql::new("DELETE FROM subscription_segments WHERE context_id = ");
        delete
            .bind(self.context_id)
            .push(" AND subscription_id = ")
            .bind(self.generation.id);
        sql::execute(tx, &delete).await?;
        Ok(())
    }
}

#[async_trait]
impl Subscriptions for Turso {
    async fn create_subscription(&self, context: &str, new: NewSubscription<'_>) -> Result<(bool, Subscription)> {
        let NewSubscription {
            name,
            selection,
            segments,
            position,
        } = new;
        let tx = self.db.begin().await?;
        if let Some(found) = find(&tx, context, name).await? {
            return Ok((false, found.subscription));
        }
        let (context_id, head) = find_context(&tx, context, None).await?;
        if position > head {
            return Err(Error::PositionBeyondHead { position, head });
        }
        let mut insert = Sql::new("INSERT INTO subscriptions (context_id, name, id, selection) VALUES (");
        insert.bind(context_id).push(", ").bind(name).push(", random(), ");
        insert.bind(selection.to_vec()).push(") RETURNING id");
        let inserted = sql::query(&tx, &insert).await?;
        let id = inserted.first().ok_or_else(missing)?.int(0)?;
        add_segments(&tx, context_id, id, segments, position).await?;
        Ok((true, commit(&tx, context, name).await?))
    }

    async fn subscriptions(&self, context: &str) -> Result<Vec<String>> {
        let connection = self.db.connection().await?;
        let (context_id, _head) = find_context(&connection, context, None).await?;
        let mut select = Sql::new("SELECT name FROM subscriptions WHERE context_id = ");
        let rows = sql::query(&connection, select.bind(context_id).push(" ORDER BY name")).await?;
        rows.iter().map(|row| row.text(0)).collect()
    }

    async fn subscriptions_behind(&self) -> Result<Vec<Behind>> {
        let connection = self.db.connection().await?;
        let rows = sql::query(&connection, &Sql::new(SELECT_BEHIND)).await?;
        let behind = rows.iter().map(|row| {
            Ok(Behind {
                context: row.text(0)?,
                subscription: row.text(1)?,
                segment: row.int(2)?,
                events: row.int(3)?,
            })
        });
        behind.collect()
    }

    async fn subscription(&self, context: &str, name: &str) -> Result<Option<Subscription>> {
        let connection = self.db.connection().await?;
        let found = find(&connection, context, name).await?;
        Ok(found.map(|found| found.subscription))
    }

    async fn change_subscription(
        &self,
        context: &str,
        name: &str,
        change: SubscriptionChange<'_>,
    ) -> Result<Option<(bool, Subscription)>> {
        let tx = self.db.begin().await?;
        let Some(found) = find(&tx, context, name).await? else {
            return Ok(None);
        };
        if found.subscription.selection != change.expected {
            return Ok(Some((false, found.subscription)));
        }
        let segments = &found.subscription.segments;
        let count = change
            .segments
            .filter(|count| usize::try_from(*count) != Ok(segments.len()));
        if let Some(count) = count {
            let lowest = segments.iter().map(|segment| segment.position).min().unwrap_or(0);
            found.delete_segments(&tx).await?;
            add_segments(&tx, found.context_id, found.generation.id, count, lowest).await?;
        }
        if count.is_some() || change.selection != change.expected {
            let mut update = Sql::new("UPDATE subscriptions SET epoch = epoch + 1, selection = ");
            update.bind(change.selection.to_vec());
            update.push(" WHERE context_id = ").bind(found.context_id);
            sql::execute(&tx, update.push(" AND name = ").bind(name)).await?;
        }
        Ok(Some((true, commit(&tx, context, name).await?)))
    }

    async fn reset_subscription(&self, context: &str, name: &str, position: i64) -> Result<bool> {
        let tx = self.db.begin().await?;
        let Some(found) = find(&tx, context, name).await? else {
            return Ok(false);
        };
        let head = found.head;
        if position > head {
            return Err(Error::PositionBeyondHead { position, head });
        }
        let mut update =
            Sql::new("UPDATE subscriptions SET epoch = epoch + 1, resets = resets + 1 WHERE context_id = ");
        update.bind(found.context_id);
        sql::execute(&tx, update.push(" AND name = ").bind(name)).await?;
        let mut update = Sql::new("UPDATE subscription_segments SET next_position = ");
        update
            .bind(position)
            .push(", failure = '' WHERE context_id = ")
            .bind(found.context_id);
        sql::execute(&tx, update.push(" AND subscription_id = ").bind(found.generation.id)).await?;
        sql::run(&tx, "COMMIT").await?;
        Ok(true)
    }

    async fn pause_subscription(&self, context: &str, name: &str, paused: bool) -> Result<bool> {
        let connection = self.db.connection().await?;
        let (context_id, _head) = find_context(&connection, context, None).await?;
        let mut update = Sql::new("UPDATE subscriptions SET paused = ");
        update
            .bind(i64::from(paused))
            .push(" WHERE context_id = ")
            .bind(context_id);
        let updated = sql::execute(&connection, update.push(" AND name = ").bind(name)).await?;
        Ok(updated == 1)
    }

    async fn delete_subscription(&self, context: &str, name: &str) -> Result<bool> {
        let tx = self.db.begin().await?;
        let Some(found) = find(&tx, context, name).await? else {
            return Ok(false);
        };
        found.delete_segments(&tx).await?;
        let mut delete = Sql::new("DELETE FROM subscriptions WHERE context_id = ");
        sql::execute(&tx, delete.bind(found.context_id).push(" AND name = ").bind(name)).await?;
        sql::run(&tx, "COMMIT").await?;
        Ok(true)
    }

    async fn progress(&self, context: &str, name: &str) -> Result<Option<Progress>> {
        // Waits for a change under way, as every transaction here does.
        let tx = self.db.begin().await?;
        let Some(found) = find(&tx, context, name).await? else {
            return Ok(None);
        };
        let Subscription {
            selection,
            paused,
            segments,
        } = found.subscription;
        Ok(Some(Progress {
            context_id: found.context_id,
            head: found.head,
            generation: found.generation,
            resets: found.resets,
            selection,
            paused,
            positions: segments.iter().map(|segment| segment.position).collect(),
        }))
    }

    async fn confirm(
        &self,
        context: &str,
        name: &str,
        generation: Generation,
        read: i64,
        positions: &[(i32, i64)],
    ) -> Result<bool> {
        let tx = self.db.begin().await?;
        let Some((context_id, head)) = find_generation(&tx, context, name, generation).await? else {
            return Ok(false);
        };
        if read > head {
            return Ok(false);
        }
        for (segment, position) in positions {
            let mut update = Sql::new("UPDATE subscription_segments SET failure = '', next_position = ");
            update.bind(*position).push(" WHERE context_id = ").bind(context_id);
            update.push(" AND subscription_id = ").bind(generation.id);
            update.push(" AND segment = ").bind(i64::from(*segment));
            sql::execute(&tx, update.push(" AND next_position < ").bind(*position)).await?;
        }
        sql::run(&tx, "COMMIT").await?;
        Ok(true)
    }

    async fn report_failure(
        &self,
        context: &str,
        name: &str,
        generation: Generation,
        segment: i32,
        failure: &str,
    ) -> Result<bool> {
        let tx = self.db.begin().await?;
        let Some((context_id, _head)) = find_generation(&tx, context, name, generation).await? else {
            return Ok(false);
        };
        let mut update = Sql::new("UPDATE subscription_segments SET failure = ");
        update.bind(failure).push(" WHERE context_id = ").bind(context_id);
        update.push(" AND subscription_id = ").bind(generation.id);
        let updated = sql::execute(&tx, update.push(" AND segment = ").bind(i64::from(segment))).await?;
        sql::run(&tx, "COMMIT").await?;
        Ok(updated == 1)
    }
}

#[cfg(test)]
mod tests {
    use crate::engine::{Contexts as _, Subscriptions as _};
    use crate::turso::Turso;
    use crate::turso::sql;
    use crate::{NewSubscription, Segment, StoreSettings, Subscription, SubscriptionChange};

    /// Consumers have confirmed events of some segments, and failed at others.
    #[tokio::test]
    async fn another_number_of_segments_and_a_reset_remove_the_failures() {
        let turso = Turso::open(None, StoreSettings::default()).await.unwrap();
        turso.create_context("c").await.unwrap();
        let new = NewSubscription {
            name: "s",
            selection: b"one",
            segments: 3,
            position: 0,
        };
        turso.create_subscription("c", new).await.unwrap();
        let progress = "UPDATE subscription_segments SET next_position = 4 - segment, \
                        failure = CASE segment WHEN 1 THEN 'no such order' ELSE '' END";
        sql::run(&turso.db.connection().await.unwrap(), progress).await.unwrap();
        let with = |segments: &[(i64, &str)]| Subscription {
            selection: b"two".to_vec(),
            paused: false,
            segments: segments
                .iter()
                .map(|(position, failure)| Segment {
                    position: *position,
                    failure: (*failure).to_owned(),
                })
                .collect(),
        };

        // The criteria, and the same number again, leave the segments as they are.
        for (expected, segments, left) in [
            (b"one", 3, with(&[(4, ""), (3, "no such order"), (2, "")])),
            (b"two", 2, with(&[(2, ""), (2, "")])),
        ] {
            let change = SubscriptionChange {
                expected,
                selection: b"two",
                segments: Some(segments),
            };
            let changed = turso.change_subscription("c", "s", change).await.unwrap();
            assert_eq!(changed, Some((true, left)));
        }

        // A failure is about the event at the old position.
        let fail = "UPDATE subscription_segments SET failure = 'no such order'";
        sql::run(&turso.db.connection().await.unwrap(), fail).await.unwrap();
        assert!(turso.reset_subscription("c", "s", 0).await.unwrap());
        let reset = turso.subscription("c", "s").await.unwrap();
        assert_eq!(reset, Some(with(&[(0, ""), (0, "")])));
    }
}

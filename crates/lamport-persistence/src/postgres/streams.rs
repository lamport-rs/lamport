//! Persistent streams on PostgreSQL: a stream's row is locked while its segments are
//! divided, and its connections are told of changes by notification.

use async_trait::async_trait;
use sqlx::Row;

use crate::engine::Streams;
use crate::postgres::cluster::STREAM_CHANNEL;
use crate::postgres::connections::Session;
use crate::postgres::{Postgres, lock_context, notify};
use crate::streams::{
    Assignment, CLOSE_TIMEOUT, CONNECTION_GAP_SECONDS, CONNECTION_TIMEOUT_SECONDS, Claimed, ReadTo, SegmentStatus,
    SelectionChange, StreamDefinition, check_start, give_up, new_incarnation, read_past, share, stream_key,
};
use crate::{Error, Result};

/// Locks a stream for the rest of the transaction, and returns what its segments are held under
/// and none of them.
async fn lock_stream(tx: &mut Session, context: &str, stream_id: &str) -> Result<Option<Assignment>> {
    let row = sqlx::query(
        "SELECT segments, selection, incarnation, resets FROM persistent_streams \
         WHERE context = $1 AND stream_id = $2 FOR UPDATE",
    )
    .bind(context)
    .bind(stream_id)
    .fetch_optional(tx)
    .await?;
    row.map(|row| {
        Ok(Assignment {
            segments: row.try_get(0)?,
            selection: row.try_get(1)?,
            incarnation: row.try_get(2)?,
            resets: row.try_get(3)?,
            held: Vec::new(),
        })
    })
    .transpose()
}

/// Returns the position the next event of a context gets.
async fn head_of(tx: &mut Session, context: &str) -> Result<i64> {
    let head = sqlx::query_scalar("SELECT next_token FROM contexts WHERE name = $1")
        .bind(context)
        .fetch_one(tx)
        .await?;
    Ok(head)
}

/// Divides the events of a stream over another number of segments, which all start from the
/// lowest position there was.
async fn divide(tx: &mut Session, context: &str, stream_id: &str, segments: i32) -> Result<()> {
    // An epoch above every one there was: a confirmation of the old division must not move a
    // segment of the new one.
    let (position, replay_until, epoch): (i64, i64, i64) = sqlx::query_as(
        "SELECT MIN(position), MAX(GREATEST(position, replay_until)), MAX(epoch) + 1 \
         FROM persistent_stream_segments WHERE context = $1 AND stream_id = $2",
    )
    .bind(context)
    .bind(stream_id)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query("UPDATE persistent_streams SET segments = $3 WHERE context = $1 AND stream_id = $2")
        .bind(context)
        .bind(stream_id)
        .bind(segments)
        .execute(&mut *tx)
        .await?;
    let like = Claimed {
        replay_until,
        epoch,
        ..Claimed::first(position)
    };
    recreate_segments(tx, context, stream_id, segments, like).await
}

/// Refreshes the connection `$1`, and returns whether it did so for `$3` seconds without a gap
/// of more than `$2`. It begins anew also if it did since a time that is yet to come, as when the
/// clock of the database was set back.
const REFRESH: &str = "UPDATE persistent_stream_connections SET seen_at = now(), \
     steady_since = CASE WHEN seen_at < now() - make_interval(secs => $2) OR steady_since > now() \
     THEN now() ELSE steady_since END \
     WHERE id = $1 RETURNING steady_since < now() - make_interval(secs => $3)";

/// Replaces the segments of a stream with `segments` unowned ones like `like`.
async fn recreate_segments(
    tx: &mut Session,
    context: &str,
    stream_id: &str,
    segments: i32,
    like: Claimed,
) -> Result<()> {
    sqlx::query("DELETE FROM persistent_stream_segments WHERE context = $1 AND stream_id = $2")
        .bind(context)
        .bind(stream_id)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO persistent_stream_segments (context, stream_id, segment, position, replay_until, epoch) \
         SELECT $1, $2, segment, $4, $5, $6 FROM generate_series(0, $3 - 1) AS segment",
    )
    .bind(context)
    .bind(stream_id)
    .bind(segments)
    .bind(like.position)
    .bind(like.replay_until)
    .bind(like.epoch)
    .execute(tx)
    .await?;
    Ok(())
}

/// Has `connection` hold its `share` of a stream's segments: it gives up what it has more, and
/// takes what is free if it has less. Returns whether it left any for the others at once.
async fn take_share(
    tx: &mut Session,
    context: &str,
    stream_id: &str,
    connection: &str,
    share: i64,
    unconfirmed: &[i32],
) -> Result<bool> {
    let held: Vec<i32> = sqlx::query_scalar(
        "SELECT segment FROM persistent_stream_segments WHERE context = $1 AND stream_id = $2 AND owner = $3 \
         AND closing_since IS NULL ORDER BY segment",
    )
    .bind(context)
    .bind(stream_id)
    .bind(connection)
    .fetch_all(&mut *tx)
    .await?;
    let missing = share - i64::try_from(held.len()).unwrap_or(i64::MAX);
    if missing < 0 {
        let given_up = give_up(&held, share, unconfirmed);
        sqlx::query(
            "UPDATE persistent_stream_segments SET owner = CASE WHEN segment = ANY($4) THEN owner END, \
             closing_since = CASE WHEN segment = ANY($4) THEN now() END \
             WHERE context = $1 AND stream_id = $2 AND (segment = ANY($3) OR segment = ANY($4))",
        )
        .bind(context)
        .bind(stream_id)
        .bind(&given_up.free)
        .bind(&given_up.closing)
        .execute(&mut *tx)
        .await?;
        return Ok(!given_up.free.is_empty());
    }
    if missing > 0 {
        sqlx::query(
            "UPDATE persistent_stream_segments SET owner = $3, closing_since = NULL \
             WHERE context = $1 AND stream_id = $2 \
             AND segment IN (SELECT segment FROM persistent_stream_segments WHERE context = $1 \
             AND stream_id = $2 AND owner IS NULL ORDER BY segment LIMIT $4)",
        )
        .bind(context)
        .bind(stream_id)
        .bind(connection)
        .bind(missing)
        .execute(&mut *tx)
        .await?;
    }
    Ok(false)
}

#[async_trait]
impl Streams for Postgres {
    async fn create_stream(&self, context: &str, definition: &StreamDefinition, position: i64) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let locked = lock_context(&mut tx, context).await?;
        let existing = sqlx::query(
            "SELECT policy, policy_parameters FROM persistent_streams WHERE context = $1 AND stream_id = $2",
        )
        .bind(context)
        .bind(&definition.stream_id)
        .fetch_optional(&mut tx)
        .await?;
        if let Some(row) = existing {
            let (policy, parameters): (String, Vec<String>) = (row.try_get(0)?, row.try_get(1)?);
            if policy != definition.policy || parameters != definition.policy_parameters {
                return Err(Error::StreamConflict {
                    expected_policy: policy,
                });
            }
            return Ok(false);
        }
        check_start(definition.selection.as_deref(), position, locked.next_token)?;
        sqlx::query(
            "INSERT INTO persistent_streams (context, stream_id, name, segments, policy, policy_parameters, filter, \
             selection, incarnation) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        )
        .bind(context)
        .bind(&definition.stream_id)
        .bind(&definition.name)
        .bind(definition.segments)
        .bind(&definition.policy)
        .bind(&definition.policy_parameters)
        .bind(&definition.filter)
        .bind(&definition.selection)
        .bind(new_incarnation())
        .execute(&mut tx)
        .await?;
        let like = Claimed::first(position);
        recreate_segments(&mut tx, context, &definition.stream_id, definition.segments, like).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn streams(&self, context: &str) -> Result<Vec<(StreamDefinition, Vec<SegmentStatus>)>> {
        let definitions = sqlx::query(
            "SELECT stream_id, name, segments, policy, policy_parameters, filter, selection FROM persistent_streams \
             WHERE context = $1 ORDER BY stream_id",
        )
        .bind(context)
        .fetch_all(&self.pool)
        .await?;
        let segments = sqlx::query(
            "SELECT s.stream_id, s.segment, s.position, COALESCE(c.client_id, ''), s.error \
             FROM persistent_stream_segments s LEFT JOIN persistent_stream_connections c ON c.id = s.owner \
             WHERE s.context = $1 ORDER BY s.stream_id, s.segment",
        )
        .bind(context)
        .fetch_all(&self.pool)
        .await?;
        let mut streams = Vec::with_capacity(definitions.len());
        for row in &definitions {
            let definition = StreamDefinition {
                stream_id: row.try_get(0)?,
                name: row.try_get(1)?,
                segments: row.try_get(2)?,
                policy: row.try_get(3)?,
                policy_parameters: row.try_get(4)?,
                filter: row.try_get(5)?,
                selection: row.try_get(6)?,
            };
            let mut statuses = Vec::new();
            for segment in &segments {
                if segment.try_get::<String, _>(0)? == definition.stream_id {
                    statuses.push(SegmentStatus {
                        segment: segment.try_get(1)?,
                        position: segment.try_get(2)?,
                        client_id: segment.try_get(3)?,
                        error: segment.try_get(4)?,
                    });
                }
            }
            streams.push((definition, statuses));
        }
        Ok(streams)
    }

    async fn delete_stream(&self, context: &str, stream_id: &str) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("DELETE FROM persistent_streams WHERE context = $1 AND stream_id = $2")
            .bind(context)
            .bind(stream_id)
            .execute(&mut tx)
            .await?;
        notify(&mut tx, STREAM_CHANNEL, &stream_key(context, stream_id)).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn update_stream(
        &self,
        context: &str,
        stream_id: &str,
        segments: Option<i32>,
        name: Option<&str>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let current = lock_stream(&mut tx, context, stream_id)
            .await?
            .ok_or_else(|| Error::UnknownStream(stream_key(context, stream_id)))?;
        if let Some(name) = name {
            sqlx::query("UPDATE persistent_streams SET name = $3 WHERE context = $1 AND stream_id = $2")
                .bind(context)
                .bind(stream_id)
                .bind(name)
                .execute(&mut tx)
                .await?;
        }
        if let Some(segments) = segments.filter(|segments| *segments != current.segments) {
            divide(&mut tx, context, stream_id, segments).await?;
        }
        notify(&mut tx, STREAM_CHANNEL, &stream_key(context, stream_id)).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn change_selection(&self, context: &str, stream_id: &str, change: SelectionChange<'_>) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let current = lock_stream(&mut tx, context, stream_id)
            .await?
            .ok_or_else(|| Error::UnknownStream(stream_key(context, stream_id)))?;
        if current.selection.as_deref() != Some(change.expected) {
            return Ok(false);
        }
        if change.selection != change.expected {
            sqlx::query(
                "UPDATE persistent_streams SET selection = $3, filter = $4 WHERE context = $1 AND stream_id = $2",
            )
            .bind(context)
            .bind(stream_id)
            .bind(change.selection)
            .bind(change.filter)
            .execute(&mut tx)
            .await?;
            sqlx::query(
                "UPDATE persistent_stream_segments SET epoch = epoch + 1 WHERE context = $1 AND stream_id = $2",
            )
            .bind(context)
            .bind(stream_id)
            .execute(&mut tx)
            .await?;
        }
        if let Some(segments) = change.segments.filter(|segments| *segments != current.segments) {
            divide(&mut tx, context, stream_id, segments).await?;
        }
        notify(&mut tx, STREAM_CHANNEL, &stream_key(context, stream_id)).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn reset_stream(&self, context: &str, stream_id: &str, position: i64) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let stream = lock_stream(&mut tx, context, stream_id)
            .await?
            .ok_or_else(|| Error::UnknownStream(stream_key(context, stream_id)))?;
        check_start(stream.selection.as_deref(), position, head_of(&mut tx, context).await?)?;
        sqlx::query(
            "UPDATE persistent_stream_segments SET replay_until = GREATEST(replay_until, position), \
             position = $3, epoch = epoch + 1 WHERE context = $1 AND stream_id = $2",
        )
        .bind(context)
        .bind(stream_id)
        .bind(position)
        .execute(&mut tx)
        .await?;
        sqlx::query("UPDATE persistent_streams SET resets = resets + 1 WHERE context = $1 AND stream_id = $2")
            .bind(context)
            .bind(stream_id)
            .execute(&mut tx)
            .await?;
        notify(&mut tx, STREAM_CHANNEL, &stream_key(context, stream_id)).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn connect_to_stream(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        client_id: &str,
        selection: Option<&[u8]>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO persistent_stream_connections (id, context, stream_id, client_id, selection) \
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(connection)
        .bind(context)
        .bind(stream_id)
        .bind(client_id)
        .bind(selection)
        .execute(&mut tx)
        .await?;
        notify(&mut tx, STREAM_CHANNEL, &stream_key(context, stream_id)).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn disconnect_from_stream(&self, context: &str, stream_id: &str, connection: &str) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        // Taken first by whatever changes segments, which this does by the reference to it: in
        // another order, two that change several would wait for each other.
        lock_stream(&mut tx, context, stream_id).await?;
        sqlx::query("DELETE FROM persistent_stream_connections WHERE id = $1")
            .bind(connection)
            .execute(&mut tx)
            .await?;
        notify(&mut tx, STREAM_CHANNEL, &stream_key(context, stream_id)).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn renew_stream_connection(&self, connection: &str) -> Result<bool> {
        let renewed = sqlx::query(REFRESH)
            .bind(connection)
            .bind(CONNECTION_GAP_SECONDS)
            .bind(CONNECTION_TIMEOUT_SECONDS)
            .fetch_optional(&self.pool)
            .await?;
        Ok(renewed.is_some())
    }

    async fn rebalance_stream(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        unconfirmed: &[i32],
        read: &[ReadTo],
    ) -> Result<Option<Assignment>> {
        let mut tx = self.pool.begin().await?;
        let Some(stream) = lock_stream(&mut tx, context, stream_id).await? else {
            return Ok(None);
        };
        let steady: Option<bool> = sqlx::query_scalar(REFRESH)
            .bind(connection)
            .bind(CONNECTION_GAP_SECONDS)
            .bind(CONNECTION_TIMEOUT_SECONDS)
            .fetch_optional(&mut tx)
            .await?;
        let Some(steady) = steady else { return Ok(None) };
        if steady {
            sqlx::query(
                "DELETE FROM persistent_stream_connections WHERE context = $1 AND stream_id = $2 \
                 AND seen_at < now() - make_interval(secs => $3)",
            )
            .bind(context)
            .bind(stream_id)
            .bind(CONNECTION_TIMEOUT_SECONDS)
            .execute(&mut tx)
            .await?;
        }
        if !read.is_empty() {
            let head = head_of(&mut tx, context).await?;
            let (lost, epochs): (Vec<i32>, Vec<i64>) = read_past(read, head)
                .iter()
                .map(|read| (read.segment, read.epoch))
                .unzip();
            if !lost.is_empty() {
                // Whoever has them now: the connection may have been taken for gone.
                sqlx::query(
                    "UPDATE persistent_stream_segments s SET epoch = lost.epoch + 1, \
                     replay_until = LEAST(s.replay_until, $5 - 1) \
                     FROM unnest($3::int[], $4::bigint[]) AS lost (segment, epoch) \
                     WHERE s.context = $1 AND s.stream_id = $2 AND s.segment = lost.segment \
                     AND s.epoch <= lost.epoch",
                )
                .bind(context)
                .bind(stream_id)
                .bind(lost)
                .bind(epochs)
                .bind(head)
                .execute(&mut tx)
                .await?;
            }
        }
        // The client that never said it was done may still do so, which must not count for the
        // segment as it is from here on.
        let overdue = sqlx::query(
            "UPDATE persistent_stream_segments SET owner = NULL, closing_since = NULL, epoch = epoch + 1 \
             WHERE context = $1 AND stream_id = $2 AND owner IS NOT NULL \
             AND closing_since < now() - make_interval(secs => $3)",
        )
        .bind(context)
        .bind(stream_id)
        .bind(CLOSE_TIMEOUT.as_secs_f64())
        .execute(&mut tx)
        .await?;
        let mut freed = overdue.rows_affected() > 0;

        let connections: Vec<String> = sqlx::query_scalar(
            "SELECT id FROM persistent_stream_connections WHERE context = $1 AND stream_id = $2 \
             AND selection IS NOT DISTINCT FROM $3 ORDER BY id",
        )
        .bind(context)
        .bind(stream_id)
        .bind(&stream.selection)
        .fetch_all(&mut tx)
        .await?;
        let share = share(stream.segments, &connections, connection);

        freed |= take_share(&mut tx, context, stream_id, connection, share, unconfirmed).await?;

        let rows = sqlx::query(
            "SELECT segment, position, replay_until, epoch FROM persistent_stream_segments \
             WHERE context = $1 AND stream_id = $2 AND owner = $3 AND closing_since IS NULL ORDER BY segment",
        )
        .bind(context)
        .bind(stream_id)
        .bind(connection)
        .fetch_all(&mut tx)
        .await?;
        if freed {
            notify(&mut tx, STREAM_CHANNEL, &stream_key(context, stream_id)).await?;
        }
        tx.commit().await?;
        let held = rows
            .iter()
            .map(|row| {
                Ok(Claimed {
                    segment: row.try_get(0)?,
                    position: row.try_get(1)?,
                    replay_until: row.try_get(2)?,
                    epoch: row.try_get(3)?,
                })
            })
            .collect::<Result<_>>()?;
        Ok(Some(Assignment { held, ..stream }))
    }

    async fn release_stream_segment(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        segment: i32,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        if lock_stream(&mut tx, context, stream_id).await?.is_none() {
            return Ok(());
        }
        let released = sqlx::query(
            "UPDATE persistent_stream_segments SET owner = NULL, closing_since = NULL \
             WHERE context = $1 AND stream_id = $2 AND segment = $3 AND owner = $4 AND closing_since IS NOT NULL",
        )
        .bind(context)
        .bind(stream_id)
        .bind(segment)
        .bind(connection)
        .execute(&mut tx)
        .await?;
        if released.rows_affected() > 0 {
            notify(&mut tx, STREAM_CHANNEL, &stream_key(context, stream_id)).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn confirm_stream_position(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        segment: i32,
        epoch: i64,
        position: i64,
    ) -> Result<bool> {
        let stored = sqlx::query(
            "UPDATE persistent_stream_segments SET position = $6, error = '' \
             WHERE context = $1 AND stream_id = $2 AND segment = $3 AND owner = $4 AND epoch = $5 \
             AND $6 < (SELECT next_token FROM contexts WHERE name = $1)",
        )
        .bind(context)
        .bind(stream_id)
        .bind(segment)
        .bind(connection)
        .bind(epoch)
        .bind(position)
        .execute(&self.pool)
        .await?;
        Ok(stored.rows_affected() > 0)
    }

    async fn report_stream_error(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        segment: i32,
        epoch: i64,
        error: &str,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE persistent_stream_segments SET error = $6 \
             WHERE context = $1 AND stream_id = $2 AND segment = $3 AND owner = $4 AND epoch = $5",
        )
        .bind(context)
        .bind(stream_id)
        .bind(segment)
        .bind(connection)
        .bind(epoch)
        .bind(error)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

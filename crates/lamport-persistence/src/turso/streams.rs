//! Persistent streams on Turso. A stream's segments are divided in a transaction, which
//! holds the connection, as the lock of the stream's row does on PostgreSQL.

use async_trait::async_trait;

use crate::engine::Streams;
use crate::streams::{
    Assignment, CONNECTION_TIMEOUT_SECONDS, Claimed, SegmentStatus, StreamDefinition, share, stream_key,
};
use crate::turso::sql::Sql;
use crate::turso::{Turso, Tx, now};
use crate::{Change, DatabaseError, Error, Result};

/// The policy parameters of a stream as they are stored: a JSON array of strings.
fn encode_parameters(parameters: &[String]) -> Result<String> {
    serde_json::to_string(parameters).map_err(|error| Error::Database(DatabaseError::new(error)))
}

fn decode_parameters(stored: &str) -> Result<Vec<String>> {
    serde_json::from_str(stored).map_err(|error| Error::Database(DatabaseError::new(error)))
}

/// Starts a statement on the rows of one stream: `<start> WHERE context = ? AND stream_id = ?`.
fn of_stream(start: &str, context: &str, stream_id: &str) -> Sql {
    let mut sql = Sql::new(start);
    sql.push(" WHERE context = ")
        .bind(context)
        .push(" AND stream_id = ")
        .bind(stream_id);
    sql
}

/// Returns the segment count of a stream, if it exists.
async fn segments_of(tx: &Tx<'_>, context: &str, stream_id: &str) -> Result<Option<i32>> {
    tx.query(&of_stream(
        "SELECT segments FROM persistent_streams",
        context,
        stream_id,
    ))
    .await?
    .first()
    .map(|row| row.int32(0))
    .transpose()
}

/// Replaces the segments of a stream with `segments` unowned ones at `position`.
async fn recreate_segments(
    tx: &Tx<'_>,
    context: &str,
    stream_id: &str,
    segments: i32,
    position: i64,
    replay_until: i64,
) -> Result<()> {
    tx.execute(&of_stream("DELETE FROM persistent_stream_segments", context, stream_id))
        .await?;
    for segment in 0..segments {
        tx.execute(
            Sql::new(
                "INSERT INTO persistent_stream_segments (context, stream_id, segment, position, replay_until) VALUES (",
            )
            .bind(context)
            .push(", ")
            .bind(stream_id)
            .push(", ")
            .bind(segment)
            .push(", ")
            .bind(position)
            .push(", ")
            .bind(replay_until)
            .push(")"),
        )
        .await?;
    }
    Ok(())
}

/// Removes connections, given by a condition on `persistent_stream_connections`, and frees
/// the segments they held.
async fn remove_connections(tx: &Tx<'_>, condition: &Sql) -> Result<()> {
    tx.execute(
        Sql::new(
            "UPDATE persistent_stream_segments SET owner = NULL              WHERE owner IN (SELECT id FROM persistent_stream_connections WHERE ",
        )
        .push_sql(condition)
        .push(")"),
    )
    .await?;
    tx.execute(Sql::new("DELETE FROM persistent_stream_connections WHERE ").push_sql(condition))
        .await?;
    Ok(())
}

#[async_trait]
impl Streams for Turso {
    async fn create_stream(&self, context: &str, definition: &StreamDefinition, position: i64) -> Result<bool> {
        let tx = self.db.begin().await?;
        let exists = tx
            .query(Sql::new("SELECT 1 FROM contexts WHERE name = ").bind(context))
            .await?;
        if exists.is_empty() {
            tx.rollback().await?;
            return Err(Error::UnknownContext(context.to_owned()));
        }
        let existing = tx
            .query(&of_stream(
                "SELECT policy, policy_parameters FROM persistent_streams",
                context,
                &definition.stream_id,
            ))
            .await?;
        if let Some(row) = existing.first() {
            let (policy, parameters) = (row.text(0)?, decode_parameters(&row.text(1)?)?);
            tx.rollback().await?;
            if policy != definition.policy || parameters != definition.policy_parameters {
                return Err(Error::StreamConflict {
                    expected_policy: policy,
                });
            }
            return Ok(false);
        }
        tx.execute(
            Sql::new(
                "INSERT INTO persistent_streams (context, stream_id, name, segments, policy, policy_parameters, filter) VALUES (",
            )
            .bind(context)
            .push(", ")
            .bind(definition.stream_id.as_str())
            .push(", ")
            .bind(definition.name.as_str())
            .push(", ")
            .bind(definition.segments)
            .push(", ")
            .bind(definition.policy.as_str())
            .push(", ")
            .bind(encode_parameters(&definition.policy_parameters)?)
            .push(", ")
            .bind(definition.filter.as_str())
            .push(")"),
        )
        .await?;
        recreate_segments(&tx, context, &definition.stream_id, definition.segments, position, -1).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn streams(&self, context: &str) -> Result<Vec<(StreamDefinition, Vec<SegmentStatus>)>> {
        let tx = self.db.begin().await?;
        let definitions = tx
            .query(
                Sql::new(
                    "SELECT stream_id, name, segments, policy, policy_parameters, filter FROM persistent_streams \
                     WHERE context = ",
                )
                .bind(context)
                .push(" ORDER BY stream_id"),
            )
            .await?;
        let segments = tx
            .query(
                Sql::new(
                    "SELECT s.stream_id, s.segment, s.position, COALESCE(c.client_id, ''), s.error \
                     FROM persistent_stream_segments s LEFT JOIN persistent_stream_connections c ON c.id = s.owner \
                     WHERE s.context = ",
                )
                .bind(context)
                .push(" ORDER BY s.stream_id, s.segment"),
            )
            .await?;
        tx.rollback().await?;
        let mut streams = Vec::new();
        for row in definitions.iter() {
            let definition = StreamDefinition {
                stream_id: row.text(0)?,
                name: row.text(1)?,
                segments: row.int32(2)?,
                policy: row.text(3)?,
                policy_parameters: decode_parameters(&row.text(4)?)?,
                filter: row.text(5)?,
            };
            let mut statuses = Vec::new();
            for segment in segments.iter() {
                if segment.text(0)? == definition.stream_id {
                    statuses.push(SegmentStatus {
                        segment: segment.int32(1)?,
                        position: segment.int(2)?,
                        client_id: segment.text(3)?,
                        error: segment.text(4)?,
                    });
                }
            }
            streams.push((definition, statuses));
        }
        Ok(streams)
    }

    async fn delete_stream(&self, context: &str, stream_id: &str) -> Result<()> {
        let mut tx = self.db.begin().await?;
        for table in [
            "persistent_streams",
            "persistent_stream_connections",
            "persistent_stream_segments",
        ] {
            tx.execute(&of_stream(&format!("DELETE FROM {table}"), context, stream_id))
                .await?;
        }
        tx.notify(Change::Stream(stream_key(context, stream_id)));
        tx.commit().await
    }

    async fn update_stream(
        &self,
        context: &str,
        stream_id: &str,
        segments: Option<i32>,
        name: Option<&str>,
    ) -> Result<()> {
        let mut tx = self.db.begin().await?;
        let Some(current) = segments_of(&tx, context, stream_id).await? else {
            tx.rollback().await?;
            return Err(Error::UnknownStream(stream_key(context, stream_id)));
        };
        if let Some(name) = name {
            tx.execute(
                Sql::new("UPDATE persistent_streams SET name = ")
                    .bind(name)
                    .push_sql(&of_stream("", context, stream_id)),
            )
            .await?;
        }
        if let Some(segments) = segments.filter(|segments| *segments != current) {
            let range = tx
                .query(&of_stream(
                    "SELECT MIN(position), MAX(MAX(position, replay_until)) FROM persistent_stream_segments",
                    context,
                    stream_id,
                ))
                .await?;
            let row = range.one()?;
            let (lowest, replay_until) = (row.int(0)?, row.int(1)?);
            tx.execute(
                Sql::new("UPDATE persistent_streams SET segments = ")
                    .bind(segments)
                    .push_sql(&of_stream("", context, stream_id)),
            )
            .await?;
            recreate_segments(&tx, context, stream_id, segments, lowest, replay_until).await?;
        }
        tx.notify(Change::Stream(stream_key(context, stream_id)));
        tx.commit().await
    }

    async fn reset_stream(&self, context: &str, stream_id: &str, position: i64) -> Result<()> {
        let mut tx = self.db.begin().await?;
        if segments_of(&tx, context, stream_id).await?.is_none() {
            tx.rollback().await?;
            return Err(Error::UnknownStream(stream_key(context, stream_id)));
        }
        tx.execute(
            Sql::new("UPDATE persistent_stream_segments SET replay_until = MAX(replay_until, position), position = ")
                .bind(position)
                .push(", owner = NULL, epoch = epoch + 1")
                .push_sql(&of_stream("", context, stream_id)),
        )
        .await?;
        tx.notify(Change::Stream(stream_key(context, stream_id)));
        tx.commit().await
    }

    async fn connect_to_stream(&self, context: &str, stream_id: &str, connection: &str, client_id: &str) -> Result<()> {
        let mut tx = self.db.begin().await?;
        if segments_of(&tx, context, stream_id).await?.is_none() {
            tx.rollback().await?;
            return Err(Error::UnknownStream(stream_key(context, stream_id)));
        }
        tx.execute(
            Sql::new("INSERT INTO persistent_stream_connections (id, context, stream_id, client_id, seen_at) VALUES (")
                .bind(connection)
                .push(", ")
                .bind(context)
                .push(", ")
                .bind(stream_id)
                .push(", ")
                .bind(client_id)
                .push(", ")
                .bind(now())
                .push(")"),
        )
        .await?;
        tx.notify(Change::Stream(stream_key(context, stream_id)));
        tx.commit().await
    }

    async fn disconnect_from_stream(&self, context: &str, stream_id: &str, connection: &str) -> Result<()> {
        let mut tx = self.db.begin().await?;
        let mut condition = Sql::new("id = ");
        condition.bind(connection);
        remove_connections(&tx, &condition).await?;
        tx.notify(Change::Stream(stream_key(context, stream_id)));
        tx.commit().await
    }

    async fn rebalance_stream(&self, context: &str, stream_id: &str, connection: &str) -> Result<Option<Assignment>> {
        let mut tx = self.db.begin().await?;
        let Some(segments) = segments_of(&tx, context, stream_id).await? else {
            tx.rollback().await?;
            return Ok(None);
        };
        let at = now();
        let refreshed = tx
            .execute(
                Sql::new("UPDATE persistent_stream_connections SET seen_at = ")
                    .bind(at)
                    .push(" WHERE id = ")
                    .bind(connection),
            )
            .await?;
        if refreshed == 0 {
            tx.rollback().await?;
            return Ok(None);
        }
        let mut gone = Sql::new("context = ");
        gone.bind(context)
            .push(" AND stream_id = ")
            .bind(stream_id)
            .push(" AND seen_at < ")
            .bind(at - CONNECTION_TIMEOUT_SECONDS);
        remove_connections(&tx, &gone).await?;

        let connections: Vec<String> = tx
            .query(of_stream("SELECT id FROM persistent_stream_connections", context, stream_id).push(" ORDER BY id"))
            .await?
            .iter()
            .map(|row| row.text(0))
            .collect::<Result<_>>()?;
        let share = share(segments, &connections, connection);
        let owned = |start: &str| {
            let mut sql = of_stream(start, context, stream_id);
            sql.push(" AND owner = ").bind(connection);
            sql
        };
        let held = tx
            .query(&owned("SELECT COUNT(*) FROM persistent_stream_segments"))
            .await?
            .one()?
            .int(0)?;
        if held > share {
            let mut give_up = Sql::new("UPDATE persistent_stream_segments SET owner = NULL WHERE context = ");
            give_up
                .bind(context)
                .push(" AND stream_id = ")
                .bind(stream_id)
                .push(" AND segment IN (")
                .push_sql(&owned("SELECT segment FROM persistent_stream_segments"))
                .push(" ORDER BY segment DESC LIMIT ")
                .bind(held - share)
                .push(")");
            tx.execute(&give_up).await?;
            tx.notify(Change::Stream(stream_key(context, stream_id)));
        } else if held < share {
            let mut take = Sql::new("UPDATE persistent_stream_segments SET owner = ");
            take.bind(connection)
                .push(" WHERE context = ")
                .bind(context)
                .push(" AND stream_id = ")
                .bind(stream_id)
                .push(" AND segment IN (")
                .push_sql(&of_stream(
                    "SELECT segment FROM persistent_stream_segments",
                    context,
                    stream_id,
                ))
                .push(" AND owner IS NULL ORDER BY segment LIMIT ")
                .bind(share - held)
                .push(")");
            tx.execute(&take).await?;
        }

        let rows = tx
            .query(
                owned("SELECT segment, position, replay_until, epoch FROM persistent_stream_segments")
                    .push(" ORDER BY segment"),
            )
            .await?;
        tx.commit().await?;
        let held = rows
            .iter()
            .map(|row| {
                Ok(Claimed {
                    segment: row.int32(0)?,
                    position: row.int(1)?,
                    replay_until: row.int(2)?,
                    epoch: row.int(3)?,
                })
            })
            .collect::<Result<_>>()?;
        Ok(Some(Assignment { held }))
    }

    async fn confirm_stream_position(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        segment: i32,
        position: i64,
    ) -> Result<()> {
        let mut sql = Sql::new("UPDATE persistent_stream_segments SET position = ");
        sql.bind(position)
            .push(", error = '' WHERE context = ")
            .bind(context)
            .push(" AND stream_id = ")
            .bind(stream_id)
            .push(" AND segment = ")
            .bind(segment)
            .push(" AND owner = ")
            .bind(connection);
        self.db.execute(&sql).await?;
        Ok(())
    }

    async fn report_stream_error(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        segment: i32,
        error: &str,
    ) -> Result<()> {
        let mut sql = Sql::new("UPDATE persistent_stream_segments SET error = ");
        sql.bind(error)
            .push(" WHERE context = ")
            .bind(context)
            .push(" AND stream_id = ")
            .bind(stream_id)
            .push(" AND segment = ")
            .bind(segment)
            .push(" AND owner = ")
            .bind(connection);
        self.db.execute(&sql).await?;
        Ok(())
    }
}

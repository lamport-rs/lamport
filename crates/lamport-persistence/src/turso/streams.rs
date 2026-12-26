//! Persistent streams on Turso. A stream's segments are divided in a transaction, which
//! holds the connection, as the lock of the stream's row does on PostgreSQL.

use async_trait::async_trait;

use crate::engine::Streams;
use crate::streams::{
    Assignment, CLOSE_TIMEOUT, CONNECTION_GAP_SECONDS, CONNECTION_TIMEOUT_SECONDS, Claimed, ReadTo, SegmentStatus,
    SelectionChange, StreamDefinition, check_start, give_up, new_incarnation, read_past, share, stream_key,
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

/// Returns what the segments of a stream are held under, if it exists, and none of them.
async fn stream_of(tx: &Tx<'_>, context: &str, stream_id: &str) -> Result<Option<Assignment>> {
    tx.query(&of_stream(
        "SELECT segments, selection, incarnation, resets FROM persistent_streams",
        context,
        stream_id,
    ))
    .await?
    .first()
    .map(|row| {
        Ok(Assignment {
            segments: row.int32(0)?,
            selection: row.opt_blob(1)?,
            incarnation: row.int(2)?,
            resets: row.int(3)?,
            held: Vec::new(),
        })
    })
    .transpose()
}

/// Divides the events of a stream over another number of segments, which all start from the
/// lowest position there was.
async fn divide(tx: &Tx<'_>, context: &str, stream_id: &str, segments: i32) -> Result<()> {
    let range = tx
        .query(&of_stream(
            "SELECT MIN(position), MAX(MAX(position, replay_until)), MAX(epoch) + 1 FROM persistent_stream_segments",
            context,
            stream_id,
        ))
        .await?;
    let row = range.one()?;
    let like = Claimed {
        replay_until: row.int(1)?,
        epoch: row.int(2)?,
        ..Claimed::first(row.int(0)?)
    };
    tx.execute(
        Sql::new("UPDATE persistent_streams SET segments = ")
            .bind(segments)
            .push_sql(&of_stream("", context, stream_id)),
    )
    .await?;
    recreate_segments(tx, context, stream_id, segments, like).await
}

/// Returns the position the next event of a context gets.
async fn head_of(tx: &Tx<'_>, context: &str) -> Result<i64> {
    let rows = tx
        .query(Sql::new("SELECT next_token FROM contexts WHERE name = ").bind(context))
        .await?;
    rows.first().map_or(Ok(0), |row| row.int(0))
}

/// Starts a statement that refreshes `connection` at `at`.
fn refresh(connection: &str, at: f64) -> Sql {
    let mut sql = Sql::new("UPDATE persistent_stream_connections SET seen_at = ");
    sql.bind(at)
        .push(", steady_since = CASE WHEN seen_at < ")
        .bind(at - CONNECTION_GAP_SECONDS)
        .push(" OR steady_since > ")
        .bind(at)
        .push(" THEN ")
        .bind(at)
        .push(" ELSE steady_since END WHERE id = ")
        .bind(connection);
    sql
}

/// Replaces the segments of a stream with `segments` unowned ones like `like`.
async fn recreate_segments(tx: &Tx<'_>, context: &str, stream_id: &str, segments: i32, like: Claimed) -> Result<()> {
    tx.execute(&of_stream("DELETE FROM persistent_stream_segments", context, stream_id))
        .await?;
    for segment in 0..segments {
        tx.execute(
            Sql::new(
                "INSERT INTO persistent_stream_segments (context, stream_id, segment, position, replay_until, epoch) VALUES (",
            )
            .bind(context)
            .push(", ")
            .bind(stream_id)
            .push(", ")
            .bind(segment)
            .push(", ")
            .bind(like.position)
            .push(", ")
            .bind(like.replay_until)
            .push(", ")
            .bind(like.epoch)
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

/// Starts a statement on the segments of a stream that `connection` has.
fn owned(start: &str, context: &str, stream_id: &str, connection: &str) -> Sql {
    let mut sql = of_stream(start, context, stream_id);
    sql.push(" AND owner = ").bind(connection);
    sql
}

/// Has `connection` hold its `share` of a stream's segments: it gives up what it has more, and
/// takes what is free if it has less. Returns whether it left any for the others at once.
async fn take_share(
    tx: &Tx<'_>,
    context: &str,
    stream_id: &str,
    connection: &str,
    share: i64,
    unconfirmed: &[i32],
) -> Result<bool> {
    let held: Vec<i32> = tx
        .query(
            owned(
                "SELECT segment FROM persistent_stream_segments",
                context,
                stream_id,
                connection,
            )
            .push(" AND closing_since IS NULL ORDER BY segment"),
        )
        .await?
        .iter()
        .map(|row| row.int32(0))
        .collect::<Result<_>>()?;
    let missing = share - i64::try_from(held.len()).unwrap_or(i64::MAX);
    if missing < 0 {
        let given_up = give_up(&held, share, unconfirmed);
        for segment in &held {
            let mut sql = Sql::new("UPDATE persistent_stream_segments SET ");
            if given_up.free.contains(segment) {
                sql.push("owner = NULL");
            } else if given_up.closing.contains(segment) {
                sql.push("closing_since = ").bind(now());
            } else {
                continue;
            }
            sql.push_sql(&of_stream("", context, stream_id))
                .push(" AND segment = ")
                .bind(*segment);
            tx.execute(&sql).await?;
        }
        return Ok(!given_up.free.is_empty());
    }
    if missing > 0 {
        let mut take = Sql::new("UPDATE persistent_stream_segments SET owner = ");
        take.bind(connection)
            .push(", closing_since = NULL WHERE context = ")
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
            .bind(missing)
            .push(")");
        tx.execute(&take).await?;
    }
    Ok(false)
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
        check_start(definition.selection.as_deref(), position, head_of(&tx, context).await?)?;
        tx.execute(
            Sql::new(
                "INSERT INTO persistent_streams (context, stream_id, name, segments, policy, policy_parameters, filter, selection, incarnation) VALUES (",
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
            .push(", ")
            .bind(definition.selection.clone())
            .push(", ")
            .bind(new_incarnation())
            .push(")"),
        )
        .await?;
        let like = Claimed::first(position);
        recreate_segments(&tx, context, &definition.stream_id, definition.segments, like).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn streams(&self, context: &str) -> Result<Vec<(StreamDefinition, Vec<SegmentStatus>)>> {
        let tx = self.db.begin().await?;
        let definitions = tx
            .query(
                Sql::new(
                    "SELECT stream_id, name, segments, policy, policy_parameters, filter, selection FROM persistent_streams \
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
                selection: row.opt_blob(6)?,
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
        let Some(current) = stream_of(&tx, context, stream_id).await? else {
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
        if let Some(segments) = segments.filter(|segments| *segments != current.segments) {
            divide(&tx, context, stream_id, segments).await?;
        }
        tx.notify(Change::Stream(stream_key(context, stream_id)));
        tx.commit().await
    }

    async fn change_selection(&self, context: &str, stream_id: &str, change: SelectionChange<'_>) -> Result<bool> {
        let mut tx = self.db.begin().await?;
        let Some(current) = stream_of(&tx, context, stream_id).await? else {
            tx.rollback().await?;
            return Err(Error::UnknownStream(stream_key(context, stream_id)));
        };
        if current.selection.as_deref() != Some(change.expected) {
            tx.rollback().await?;
            return Ok(false);
        }
        if change.selection != change.expected {
            tx.execute(
                Sql::new("UPDATE persistent_streams SET selection = ")
                    .bind(change.selection)
                    .push(", filter = ")
                    .bind(change.filter)
                    .push_sql(&of_stream("", context, stream_id)),
            )
            .await?;
            tx.execute(&of_stream(
                "UPDATE persistent_stream_segments SET epoch = epoch + 1",
                context,
                stream_id,
            ))
            .await?;
        }
        if let Some(segments) = change.segments.filter(|segments| *segments != current.segments) {
            divide(&tx, context, stream_id, segments).await?;
        }
        tx.notify(Change::Stream(stream_key(context, stream_id)));
        tx.commit().await?;
        Ok(true)
    }

    async fn reset_stream(&self, context: &str, stream_id: &str, position: i64) -> Result<()> {
        let mut tx = self.db.begin().await?;
        let Some(stream) = stream_of(&tx, context, stream_id).await? else {
            tx.rollback().await?;
            return Err(Error::UnknownStream(stream_key(context, stream_id)));
        };
        check_start(stream.selection.as_deref(), position, head_of(&tx, context).await?)?;
        tx.execute(
            Sql::new("UPDATE persistent_stream_segments SET replay_until = MAX(replay_until, position), position = ")
                .bind(position)
                .push(", epoch = epoch + 1")
                .push_sql(&of_stream("", context, stream_id)),
        )
        .await?;
        tx.execute(&of_stream(
            "UPDATE persistent_streams SET resets = resets + 1",
            context,
            stream_id,
        ))
        .await?;
        tx.notify(Change::Stream(stream_key(context, stream_id)));
        tx.commit().await
    }

    async fn connect_to_stream(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        client_id: &str,
        selection: Option<&[u8]>,
    ) -> Result<()> {
        let mut tx = self.db.begin().await?;
        if stream_of(&tx, context, stream_id).await?.is_none() {
            tx.rollback().await?;
            return Err(Error::UnknownStream(stream_key(context, stream_id)));
        }
        let at = now();
        tx.execute(
            Sql::new("INSERT INTO persistent_stream_connections (id, context, stream_id, client_id, selection, seen_at, steady_since) VALUES (")
                .bind(connection)
                .push(", ")
                .bind(context)
                .push(", ")
                .bind(stream_id)
                .push(", ")
                .bind(client_id)
                .push(", ")
                .bind(selection.map(<[u8]>::to_vec))
                .push(", ")
                .bind(at)
                .push(", ")
                .bind(at)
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

    async fn renew_stream_connection(&self, connection: &str) -> Result<bool> {
        Ok(self.db.execute(&refresh(connection, now())).await? > 0)
    }

    async fn rebalance_stream(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        unconfirmed: &[i32],
        read: &[ReadTo],
    ) -> Result<Option<Assignment>> {
        let mut tx = self.db.begin().await?;
        let Some(stream) = stream_of(&tx, context, stream_id).await? else {
            tx.rollback().await?;
            return Ok(None);
        };
        let at = now();
        if tx.execute(&refresh(connection, at)).await? == 0 {
            tx.rollback().await?;
            return Ok(None);
        }
        let steady = tx
            .query(
                Sql::new("SELECT 1 FROM persistent_stream_connections WHERE id = ")
                    .bind(connection)
                    .push(" AND steady_since < ")
                    .bind(at - CONNECTION_TIMEOUT_SECONDS),
            )
            .await?;
        if !steady.is_empty() {
            let mut gone = Sql::new("context = ");
            gone.bind(context)
                .push(" AND stream_id = ")
                .bind(stream_id)
                .push(" AND seen_at < ")
                .bind(at - CONNECTION_TIMEOUT_SECONDS);
            remove_connections(&tx, &gone).await?;
        }
        if !read.is_empty() {
            let head = head_of(&tx, context).await?;
            // Whoever has them now: the connection may have been taken for gone.
            for ReadTo { segment, epoch, .. } in read_past(read, head) {
                let mut sql = Sql::new("UPDATE persistent_stream_segments SET epoch = ");
                sql.bind(epoch + 1)
                    .push(", replay_until = MIN(replay_until, ")
                    .bind(head - 1)
                    .push(")")
                    .push_sql(&of_stream("", context, stream_id))
                    .push(" AND segment = ")
                    .bind(segment)
                    .push(" AND epoch <= ")
                    .bind(epoch);
                tx.execute(&sql).await?;
            }
        }
        let mut overdue = Sql::new(
            "UPDATE persistent_stream_segments SET owner = NULL, closing_since = NULL, epoch = epoch + 1 WHERE context = ",
        );
        overdue
            .bind(context)
            .push(" AND stream_id = ")
            .bind(stream_id)
            .push(" AND owner IS NOT NULL AND closing_since < ")
            .bind(at - CLOSE_TIMEOUT.as_secs_f64());
        let mut freed = tx.execute(&overdue).await? > 0;

        let connections: Vec<String> = tx
            .query(
                of_stream(
                    "SELECT id, selection FROM persistent_stream_connections",
                    context,
                    stream_id,
                )
                .push(" ORDER BY id"),
            )
            .await?
            .iter()
            .map(|row| Ok((row.text(0)?, row.opt_blob(1)?)))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .filter_map(|(id, selection)| (selection == stream.selection).then_some(id))
            .collect();
        let share = share(stream.segments, &connections, connection);
        freed |= take_share(&tx, context, stream_id, connection, share, unconfirmed).await?;

        let rows = tx
            .query(
                owned(
                    "SELECT segment, position, replay_until, epoch FROM persistent_stream_segments",
                    context,
                    stream_id,
                    connection,
                )
                .push(" AND closing_since IS NULL ORDER BY segment"),
            )
            .await?;
        if freed {
            tx.notify(Change::Stream(stream_key(context, stream_id)));
        }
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
        Ok(Some(Assignment { held, ..stream }))
    }

    async fn release_stream_segment(
        &self,
        context: &str,
        stream_id: &str,
        connection: &str,
        segment: i32,
    ) -> Result<()> {
        let mut tx = self.db.begin().await?;
        let mut sql = of_stream(
            "UPDATE persistent_stream_segments SET owner = NULL, closing_since = NULL",
            context,
            stream_id,
        );
        sql.push(" AND segment = ")
            .bind(segment)
            .push(" AND owner = ")
            .bind(connection)
            .push(" AND closing_since IS NOT NULL");
        if tx.execute(&sql).await? > 0 {
            tx.notify(Change::Stream(stream_key(context, stream_id)));
        }
        tx.commit().await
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
        let mut sql = Sql::new("UPDATE persistent_stream_segments SET position = ");
        sql.bind(position)
            .push(", error = '' WHERE context = ")
            .bind(context)
            .push(" AND stream_id = ")
            .bind(stream_id)
            .push(" AND segment = ")
            .bind(segment)
            .push(" AND owner = ")
            .bind(connection)
            .push(" AND epoch = ")
            .bind(epoch)
            .push(" AND ")
            .bind(position)
            .push(" < (SELECT next_token FROM contexts WHERE name = ")
            .bind(context)
            .push(")");
        Ok(self.db.execute(&sql).await? > 0)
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
        let mut sql = Sql::new("UPDATE persistent_stream_segments SET error = ");
        sql.bind(error)
            .push(" WHERE context = ")
            .bind(context)
            .push(" AND stream_id = ")
            .bind(stream_id)
            .push(" AND segment = ")
            .bind(segment)
            .push(" AND owner = ")
            .bind(connection)
            .push(" AND epoch = ")
            .bind(epoch);
        self.db.execute(&sql).await?;
        Ok(())
    }
}

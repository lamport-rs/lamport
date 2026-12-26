//! Tagged events and keyed snapshots on Turso.
//!
//! The queries find events by their criteria the way the PostgreSQL engine's do, starting
//! from the index that holds the matches in sequence order, in the SQLite dialect: a list
//! for each `IN`, and one query per criterion instead of a `UNION`. The events of the
//! matches are joined to them in the same query; their tags are read in further statements
//! on the same connection, which nothing else uses in between.
//!
//! Turso's planner does not use the sequence of an index for an equality on it, nor for a
//! list of values: a lookup of an event or of its tags by sequence walks every row of the
//! context. Such lookups name the index that holds the context and the sequence
//! (`INDEXED BY`), which makes them lookups again. `sqlite_autoindex_dcb_events_1` is the
//! index of the primary key of `dcb_events`; a query that names an index that does not
//! exist fails, so the embedded tests catch a change of that name.

use std::collections::{BTreeSet, HashMap, HashSet};

use async_trait::async_trait;

use crate::append::{Appended, Decision, Write};
use crate::dcb::{Range, selects_everything};
use crate::engine::{Contexts as _, Events, Snapshots};
use crate::shared::Page;
use ::turso::Connection;

use crate::page::{Body, Draft, Found, SENT_ALONG};
use crate::turso::sql::{self, Rows, Sql};
use crate::turso::{Db, Turso, Tx, now};
use crate::{Change, Criterion, DatabaseError, Error, EventPage, NewDcbEvent, Result, Stored, Tag};

/// Most values bound in one `IN` list.
const IN_LIST: usize = 500;

/// The index of `dcb_events` by context and sequence: that of its primary key.
const EVENTS_BY_SEQUENCE: &str = "sqlite_autoindex_dcb_events_1";

/// The index of `dcb_tags` by context, key, value, and sequence: that of its primary key.
const TAGS_BY_TAG: &str = "sqlite_autoindex_dcb_tags_1";

/// Appends ` AND <alias>.sequence >= .. [AND <alias>.sequence < ..]` for `range`.
fn push_bounds(sql: &mut Sql, alias: &str, range: Range) {
    sql.push(&format!(" AND {alias}.sequence >= ")).bind(range.from);
    if let Some(before) = range.before {
        sql.push(&format!(" AND {alias}.sequence < ")).bind(before);
    }
}

/// Builds the query for the sequences in `range` that match `criterion`, lowest first.
///
/// The query starts from an index that holds the matches in sequence order: the tags of the
/// criterion's first tag, or the events of its names. The criterion must ask for something;
/// see [`selects_everything`].
fn matches(context: &str, criterion: &Criterion, range: Range) -> Sql {
    matching_query(context, criterion, range, false)
}

/// Builds the query for the events in `range` that match `criterion`, lowest first, as
/// `(sequence, body)`: the query of [`matches`], with the events joined to the matches.
fn matched_events(context: &str, criterion: &Criterion, range: Range) -> Sql {
    matching_query(context, criterion, range, true)
}

fn matching_query(context: &str, criterion: &Criterion, range: Range, events: bool) -> Sql {
    let mut sql = Sql::default();
    let alias = if let Some((first, others)) = criterion.tags.split_first() {
        if events {
            sql.push(&format!(
                "SELECT e.sequence, {} FROM dcb_tags t JOIN dcb_events e INDEXED BY {EVENTS_BY_SEQUENCE} \
                 ON e.context = t.context AND e.sequence = t.sequence WHERE t.context = ",
                body("e")
            ));
        } else {
            sql.push("SELECT t.sequence FROM dcb_tags t WHERE t.context = ");
        }
        sql.bind(context)
            .push(" AND t.key = ")
            .bind(first.key.as_slice())
            .push(" AND t.value = ")
            .bind(first.value.as_slice());
        push_bounds(&mut sql, "t", range);
        for tag in others {
            sql.push(&format!(
                " AND EXISTS (SELECT 1 FROM dcb_tags o INDEXED BY {TAGS_BY_TAG} WHERE o.context = t.context \
                 AND o.sequence = t.sequence AND o.key = "
            ))
            .bind(tag.key.as_slice())
            .push(" AND o.value = ")
            .bind(tag.value.as_slice())
            .push(")");
        }
        if !criterion.names.is_empty() {
            sql.push(&format!(
                " AND EXISTS (SELECT 1 FROM dcb_events n INDEXED BY {EVENTS_BY_SEQUENCE} WHERE n.context = t.context \
                 AND n.sequence = t.sequence AND n.name IN ("
            ))
            .bind_all(criterion.names.iter().map(String::as_str))
            .push("))");
        }
        "t"
    } else {
        let columns = if events {
            format!("n.sequence, {}", body("n"))
        } else {
            "n.sequence".to_owned()
        };
        sql.push(&format!("SELECT {columns} FROM dcb_events n WHERE n.context = "))
            .bind(context)
            .push(" AND n.name IN (")
            .bind_all(criterion.names.iter().map(String::as_str))
            .push(")");
        push_bounds(&mut sql, "n", range);
        "n"
    };
    sql.push(&format!(
        " ORDER BY {alias}.sequence{}",
        if range.newest_first { " DESC" } else { "" }
    ));
    if let Some(limit) = range.limit {
        sql.push(" LIMIT ").bind(limit);
    }
    sql
}

/// Returns the sequences in `range` that match one of `criteria`, which must ask for
/// something, lowest first.
///
/// One query per criterion, united here: Turso answers a `UNION` whose later members have
/// bound parameters wrongly, so the engine asks no compound query.
async fn matching(connection: &Connection, context: &str, criteria: &[Criterion], range: Range) -> Result<Vec<i64>> {
    let mut found = BTreeSet::new();
    for criterion in criteria {
        for row in sql::query(connection, &matches(context, criterion, range))
            .await?
            .iter()
        {
            found.insert(row.int(0)?);
        }
    }
    let limit = range
        .limit
        .map_or(usize::MAX, |limit| usize::try_from(limit).unwrap_or(0));
    Ok(found.into_iter().take(limit).collect())
}

/// Maps rows of `(position, body)` to [`Stored`] values.
fn stored(rows: &Rows) -> Result<Vec<Stored>> {
    rows.iter()
        .map(|row| {
            Ok(Stored {
                position: row.int(0)?,
                body: row.blob(1)?,
                tags: None,
            })
        })
        .collect()
}

/// The body of the event `alias` if it is small enough to come with its event, and how large it
/// is.
fn body(alias: &str) -> String {
    format!("CASE WHEN length({alias}.body) <= {SENT_ALONG} THEN {alias}.body END, length({alias}.body)")
}

/// Reads the events in rows of a position and what [`body`] says of a body.
fn found(rows: &Rows) -> Result<Vec<Found>> {
    let event = |row: &sql::Row| -> Result<Found> {
        Ok(Found {
            position: row.int(0)?,
            body: Body::sent(row.opt_blob(1)?, Some(row.int(2)?)),
            tags: None,
        })
    };
    rows.iter().map(event).collect()
}

/// Reads the tags of the events at `sequences`, which must be sorted and distinct, in the
/// order they were given.
///
/// Sequences close together, as a batch of a stream has them, are read as one range of the
/// index by sequence; sequences far apart, as an aggregate's are, one by one from it.
async fn tags_of(connection: &Connection, context: &str, sequences: &[i64]) -> Result<Vec<(i64, Tag)>> {
    let (Some(first), Some(last)) = (sequences.first(), sequences.last()) else {
        return Ok(Vec::new());
    };
    let tag = |row: &sql::Row| -> Result<(i64, Tag)> {
        Ok((
            row.int(0)?,
            Tag {
                key: row.blob(1)?,
                value: row.blob(2)?,
            },
        ))
    };
    let dense =
        u64::try_from(last - first).unwrap_or(u64::MAX) < 4 * u64::try_from(sequences.len()).unwrap_or(u64::MAX);
    let mut tags = Vec::new();
    if dense {
        let mut sql =
            Sql::new("SELECT sequence, key, value FROM dcb_tags INDEXED BY dcb_tags_sequence WHERE context = ");
        sql.bind(context)
            .push(" AND sequence >= ")
            .bind(*first)
            .push(" AND sequence <= ")
            .bind(*last)
            .push(" ORDER BY sequence, ordinal");
        let wanted: BTreeSet<i64> = sequences.iter().copied().collect();
        for row in sql::query(connection, &sql).await?.iter() {
            let found = tag(row)?;
            if wanted.contains(&found.0) {
                tags.push(found);
            }
        }
    } else {
        for sequence in sequences {
            let mut sql =
                Sql::new("SELECT sequence, key, value FROM dcb_tags INDEXED BY dcb_tags_sequence WHERE context = ");
            sql.bind(context)
                .push(" AND sequence = ")
                .bind(*sequence)
                .push(" ORDER BY ordinal");
            for row in sql::query(connection, &sql).await?.iter() {
                tags.push(tag(row)?);
            }
        }
    }
    Ok(tags)
}

/// Reads up to `limit` events in `range` that match `criteria`, in order, with their tags if
/// `tags` is set. Everything is read on one connection, which nothing else uses in between,
/// so the events and their tags are read as they were at one moment.
async fn read_events(db: &Db, context: &str, range: Range, criteria: &[Criterion], tags: bool) -> Result<EventPage> {
    let connection = db.connection().await?;
    let mut events = if selects_everything(criteria) {
        let mut sql = Sql::new(&format!(
            "SELECT e.sequence, {} FROM dcb_events e WHERE e.context = ",
            body("e")
        ));
        sql.bind(context);
        push_bounds(&mut sql, "e", range);
        sql.push(if range.newest_first {
            " ORDER BY e.sequence DESC LIMIT "
        } else {
            " ORDER BY e.sequence LIMIT "
        })
        .bind(range.limit.unwrap_or(i64::MAX));
        found(&sql::query(&connection, &sql).await?)?
    } else {
        // Each criterion's matches are found from its index and joined to their events, so
        // that the events are looked up by the few sequences found and never walked in
        // order in search of them; the criteria's matches are united here.
        let mut matched = std::collections::BTreeMap::new();
        for criterion in criteria {
            for event in found(&sql::query(&connection, &matched_events(context, criterion, range)).await?)? {
                matched.entry(event.position).or_insert(event);
            }
        }
        let limit = range
            .limit
            .map_or(usize::MAX, |limit| usize::try_from(limit).unwrap_or(0));
        if range.newest_first {
            matched.into_values().rev().take(limit).collect()
        } else {
            matched.into_values().take(limit).collect()
        }
    };
    if tags {
        let sequences: Vec<i64> = events.iter().map(|event| event.position).collect();
        let mut tags: HashMap<i64, Vec<Tag>> = HashMap::new();
        for (sequence, tag) in tags_of(&connection, context, &sequences).await? {
            tags.entry(sequence).or_default().push(tag);
        }
        for event in &mut events {
            event.tags = Some(tags.remove(&event.position).unwrap_or_default());
        }
    }
    let mut draft = Draft::of(events, range.limit.unwrap_or(i64::MAX));
    draft.cut();
    let mut bodies = Vec::new();
    for position in draft.left_out() {
        let mut sql = Sql::new("SELECT body FROM dcb_events WHERE context = ");
        sql.bind(context).push(" AND sequence = ").bind(position);
        if let Some(row) = sql::query(&connection, &sql).await?.first() {
            bodies.push((position, Body::Read(row.blob(0)?)));
        }
    }
    draft.fill(bodies);
    draft.page().ok_or_else(|| Error::UnknownContext(context.to_owned()))
}

/// Tells for each `(marker, criteria)` of `conditions` whether an event at or after the
/// marker matches one of the criteria, which must not be empty.
pub(super) async fn conditions_violated(
    tx: &Tx<'_>,
    context: &str,
    conditions: &[(i64, &[Criterion])],
) -> Result<Vec<bool>> {
    let mut violated = Vec::with_capacity(conditions.len());
    for (marker, criteria) in conditions {
        let range = Range {
            from: *marker,
            before: None,
            limit: Some(1),
            newest_first: false,
        };
        let found = if selects_everything(criteria) {
            let mut sql = Sql::new("SELECT 1 FROM dcb_events e WHERE e.context = ");
            sql.bind(context);
            push_bounds(&mut sql, "e", range);
            sql.push(" LIMIT 1");
            !tx.query(&sql).await?.is_empty()
        } else {
            !matching(&tx.connection, context, criteria, range).await?.is_empty()
        };
        violated.push(found);
    }
    Ok(violated)
}

/// Reads the positions of the appends that were written before under the identifiers that
/// `writes` carry.
pub(super) async fn written_before(tx: &Tx<'_>, context: &str, writes: &[&Write]) -> Result<HashMap<String, Appended>> {
    let ids: Vec<&str> = writes.iter().filter_map(|write| write.receipt.as_deref()).collect();
    let mut written = HashMap::new();
    for chunk in ids.chunks(IN_LIST) {
        let rows = tx
            .query(
                Sql::new("SELECT id, first_position, next_position FROM append_receipts WHERE context = ")
                    .bind(context)
                    .push(" AND id IN (")
                    .bind_all(chunk.iter().copied())
                    .push(")"),
            )
            .await?;
        for row in rows.iter() {
            let appended = Appended {
                first: row.int(1)?,
                next: row.int(2)?,
            };
            written.insert(row.text(0)?, appended);
        }
    }
    Ok(written)
}

/// Reads which of the commands that `writes` name have a record.
pub(super) async fn recorded_commands(tx: &Tx<'_>, context: &str, writes: &[&Write]) -> Result<HashSet<String>> {
    let ids: Vec<&str> = writes.iter().filter_map(|write| write.command.as_deref()).collect();
    let mut recorded = HashSet::new();
    for chunk in ids.chunks(IN_LIST) {
        let rows = tx
            .query(
                Sql::new("SELECT id FROM commands WHERE context = ")
                    .bind(context)
                    .push(" AND id IN (")
                    .bind_all(chunk.iter().copied())
                    .push(")"),
            )
            .await?;
        for row in rows.iter() {
            recorded.insert(row.text(0)?);
        }
    }
    Ok(recorded)
}

/// Stores what `decision` accepted: the events with their tags, the receipts of the appends
/// accepted under an identifier, and the commands whose appends were accepted. Moves the
/// context's position on.
pub(super) async fn store(tx: &Tx<'_>, context: &str, decision: &Decision<'_>) -> Result<()> {
    let (accepted, issued, next) = (&decision.accepted, &decision.issued, decision.next);
    for (sequence, event) in accepted {
        tx.execute(
            Sql::new("INSERT INTO dcb_events (context, sequence, timestamp, name, body) VALUES (")
                .bind(context)
                .push(", ")
                .bind(*sequence)
                .push(", ")
                .bind(event.timestamp)
                .push(", ")
                .bind(event.name.as_str())
                .push(", ")
                .bind(event.body.as_slice())
                .push(")"),
        )
        .await?;
        insert_tags(tx, context, *sequence, 0, &event.tags).await?;
    }
    let written_at = now();
    for (id, appended) in issued {
        tx.execute(
            Sql::new("INSERT INTO append_receipts (context, id, first_position, next_position, written_at) VALUES (")
                .bind(context)
                .push(", ")
                .bind(*id)
                .push(", ")
                .bind(appended.first)
                .push(", ")
                .bind(appended.next)
                .push(", ")
                .bind(written_at)
                .push(")"),
        )
        .await?;
    }
    for id in &decision.commands {
        tx.execute(
            Sql::new("INSERT INTO commands (context, id, written_at) VALUES (")
                .bind(context)
                .push(", ")
                .bind(*id)
                .push(", ")
                .bind(written_at)
                .push(")"),
        )
        .await?;
    }
    tx.execute(
        Sql::new("UPDATE contexts SET next_token = ")
            .bind(next)
            .push(" WHERE name = ")
            .bind(context),
    )
    .await?;
    Ok(())
}

/// Adds `tags` to the event at `sequence`, numbering them from `ordinal` on. A tag the event
/// carries already is kept once.
async fn insert_tags(tx: &Tx<'_>, context: &str, sequence: i64, ordinal: i64, tags: &[Tag]) -> Result<()> {
    for (offset, tag) in (0_i64..).zip(tags) {
        tx.execute(
            Sql::new("INSERT INTO dcb_tags (context, sequence, key, value, ordinal) VALUES (")
                .bind(context)
                .push(", ")
                .bind(sequence)
                .push(", ")
                .bind(tag.key.as_slice())
                .push(", ")
                .bind(tag.value.as_slice())
                .push(", ")
                .bind(ordinal + offset)
                .push(") ON CONFLICT DO NOTHING"),
        )
        .await?;
    }
    Ok(())
}

/// Checks, in a transaction that writes to `context` as its leader in the term with `epoch`,
/// or as whoever is asked if there is none, that the write may go ahead. The transaction
/// holds the connection, so no change of leader comes between the check and the write.
async fn fence(tx: &Tx<'_>, context: &str, epoch: Option<i64>) -> Result<()> {
    let current = tx
        .query(Sql::new("SELECT leader_epoch FROM contexts WHERE name = ").bind(context))
        .await?
        .first()
        .ok_or_else(|| Error::UnknownContext(context.to_owned()))?
        .int(0)?;
    match epoch {
        Some(epoch) if epoch != current => Err(Error::NotLeader {
            context: context.to_owned(),
            epoch,
        }),
        _ => Ok(()),
    }
}

/// Runs `write` in a transaction fenced for `context` and `epoch`, and commits it if the
/// fence lets it and the write through.
macro_rules! fenced {
    ($db:expr, $context:expr, $epoch:expr, |$tx:ident| $write:block) => {{
        #[allow(unused_mut, reason = "only some writes announce something")]
        let mut $tx = $db.begin().await?;
        let outcome: Result<()> = async {
            fence(&$tx, $context, $epoch).await?;
            $write
            Ok(())
        }
        .await;
        match outcome {
            Ok(()) => $tx.commit().await,
            Err(error) => {
                $tx.rollback().await?;
                Err(error)
            }
        }
    }};
}

#[async_trait]
impl Events for Turso {
    async fn append(&self, context: &str, write: Write) -> Result<Appended> {
        self.appends.submit(context, write).await
    }

    async fn read_dcb_events(
        &self,
        context: &str,
        from: i64,
        before: i64,
        criteria: &[Criterion],
        limit: i64,
        tags: bool,
    ) -> Result<EventPage> {
        let range = Range {
            from,
            before: Some(before),
            limit: Some(limit),
            newest_first: false,
        };
        read_events(&self.db, context, range, criteria, tags).await
    }

    /// The position first, then the events below it: what one query does on PostgreSQL.
    async fn read_dcb_head_and_events(
        &self,
        context: &str,
        from: i64,
        criteria: &[Criterion],
        limit: i64,
        tags: bool,
    ) -> Result<(i64, EventPage)> {
        let head = self.next_position(context).await?;
        let range = Range {
            from,
            before: Some(head),
            limit: Some(limit),
            newest_first: false,
        };
        Ok((head, read_events(&self.db, context, range, criteria, tags).await?))
    }

    /// The process that opened the database is alone with it, and what it keeps of a context goes
    /// with the context ([`Tail::forget`](crate::tail::Tail::forget)). So nothing tells one
    /// context, or one history of it, from another.
    async fn read_dcb_page(&self, context: &str, from: Option<i64>, limit: i64) -> Result<Page> {
        let connection = self.db.connection().await?;
        let head = sql::query(
            &connection,
            Sql::new("SELECT next_token FROM contexts WHERE name = ").bind(context),
        )
        .await?
        .first()
        .ok_or_else(|| Error::UnknownContext(context.to_owned()))?
        .int(0)?;
        let mut page = Page {
            of: (0, 0),
            head,
            events: Vec::new(),
        };
        let Some(from) = from else {
            return Ok(page);
        };
        let rows = sql::query(
            &connection,
            Sql::new("SELECT sequence, timestamp, name, body FROM dcb_events WHERE context = ")
                .bind(context)
                .push(" AND sequence >= ")
                .bind(from)
                .push(" ORDER BY sequence LIMIT ")
                .bind(limit),
        )
        .await?;
        for row in rows.iter() {
            let event = NewDcbEvent {
                timestamp: row.int(1)?,
                name: row.text(2)?,
                tags: Vec::new(),
                body: row.blob(3)?,
            };
            page.events.push((row.int(0)?, event));
        }
        let positions: Vec<i64> = page.events.iter().map(|(position, _)| *position).collect();
        let mut events = page.events.iter_mut().peekable();
        for (position, tag) in tags_of(&connection, context, &positions).await? {
            while events.next_if(|(of, _)| *of < position).is_some() {}
            if let Some((_, event)) = events.peek_mut() {
                event.tags.push(tag);
            }
        }
        Ok(page)
    }

    async fn read_dcb_events_backward(
        &self,
        context: &str,
        before: i64,
        criteria: &[Criterion],
        limit: i64,
        tags: bool,
    ) -> Result<EventPage> {
        let range = Range {
            from: 0,
            before: Some(before),
            limit: Some(limit),
            newest_first: true,
        };
        read_events(&self.db, context, range, criteria, tags).await
    }

    async fn dcb_tags_of(&self, context: &str, sequences: &[i64]) -> Result<Vec<(i64, Tag)>> {
        let mut sorted = sequences.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        tags_of(&*self.db.connection().await?, context, &sorted).await
    }

    async fn dcb_sequence_at(&self, context: &str, timestamp: i64) -> Result<i64> {
        let head = self.next_position(context).await?;
        let newest = self
            .db
            .query(Sql::new("SELECT MAX(timestamp) FROM dcb_events WHERE context = ").bind(context))
            .await?
            .one()?
            .opt_int(0)?;
        if newest.is_none_or(|newest| timestamp >= newest) {
            return Ok(head);
        }
        let found = self
            .db
            .query(
                Sql::new("SELECT sequence FROM dcb_events WHERE context = ")
                    .bind(context)
                    .push(" AND timestamp <= ")
                    .bind(timestamp)
                    .push(" ORDER BY timestamp DESC, sequence DESC LIMIT 1"),
            )
            .await?
            .first()
            .map(|row| row.int(0))
            .transpose()?;
        Ok(found.unwrap_or(0))
    }

    async fn dcb_tags(&self, context: &str, sequence: i64) -> Result<Vec<Tag>> {
        self.db
            .query(
                Sql::new("SELECT key, value FROM dcb_tags INDEXED BY dcb_tags_sequence WHERE context = ")
                    .bind(context)
                    .push(" AND sequence = ")
                    .bind(sequence)
                    .push(" ORDER BY ordinal DESC"),
            )
            .await?
            .iter()
            .map(|row| {
                Ok(Tag {
                    key: row.blob(0)?,
                    value: row.blob(1)?,
                })
            })
            .collect()
    }

    async fn add_dcb_tags(&self, context: &str, epoch: Option<i64>, sequence: i64, tags: &[Tag]) -> Result<()> {
        fenced!(self.db, context, epoch, |tx| {
            if !tags.is_empty() {
                let exists = tx
                    .query(
                        Sql::new(&format!(
                            "SELECT 1 FROM dcb_events INDEXED BY {EVENTS_BY_SEQUENCE} WHERE context = "
                        ))
                        .bind(context)
                        .push(" AND sequence = ")
                        .bind(sequence),
                    )
                    .await?;
                if exists.is_empty() {
                    return Err(Error::Database(DatabaseError::message(&format!(
                        "there is no event {sequence} in context {context} to tag"
                    ))));
                }
                let next = tx
                    .query(
                        Sql::new("SELECT COALESCE(MAX(ordinal) + 1, 0) FROM dcb_tags INDEXED BY dcb_tags_sequence WHERE context = ")
                            .bind(context)
                            .push(" AND sequence = ")
                            .bind(sequence),
                    )
                    .await?
                    .one()?
                    .int(0)?;
                insert_tags(&tx, context, sequence, next, tags).await?;
                tx.notify(Change::Tagged(context.to_owned(), sequence));
            }
        })
    }

    async fn remove_dcb_tags(&self, context: &str, epoch: Option<i64>, sequence: i64, tags: &[Tag]) -> Result<()> {
        fenced!(self.db, context, epoch, |tx| {
            let mut removed = 0;
            for tag in tags {
                removed += tx
                    .execute(
                        Sql::new(&format!(
                            "DELETE FROM dcb_tags INDEXED BY {TAGS_BY_TAG} WHERE context = "
                        ))
                        .bind(context)
                        .push(" AND sequence = ")
                        .bind(sequence)
                        .push(" AND key = ")
                        .bind(tag.key.as_slice())
                        .push(" AND value = ")
                        .bind(tag.value.as_slice()),
                    )
                    .await?;
            }
            if removed > 0 {
                tx.notify(Change::Tagged(context.to_owned(), sequence));
            }
        })
    }
}

#[async_trait]
impl Snapshots for Turso {
    async fn add_dcb_snapshot(
        &self,
        context: &str,
        epoch: Option<i64>,
        key: &[u8],
        sequence: i64,
        prune: bool,
        body: &[u8],
    ) -> Result<()> {
        fenced!(self.db, context, epoch, |tx| {
            tx.execute(
                Sql::new("INSERT INTO dcb_snapshots (context, key, sequence, body) VALUES (")
                    .bind(context)
                    .push(", ")
                    .bind(key)
                    .push(", ")
                    .bind(sequence)
                    .push(", ")
                    .bind(body)
                    .push(") ON CONFLICT (context, key, sequence) DO UPDATE SET body = excluded.body"),
            )
            .await?;
            if prune {
                tx.execute(
                    Sql::new("DELETE FROM dcb_snapshots WHERE context = ")
                        .bind(context)
                        .push(" AND key = ")
                        .bind(key)
                        .push(" AND sequence < ")
                        .bind(sequence),
                )
                .await?;
            }
        })
    }

    async fn delete_dcb_snapshots(&self, context: &str, epoch: Option<i64>, key: &[u8], before: i64) -> Result<()> {
        fenced!(self.db, context, epoch, |tx| {
            tx.execute(
                Sql::new("DELETE FROM dcb_snapshots WHERE context = ")
                    .bind(context)
                    .push(" AND key = ")
                    .bind(key)
                    .push(" AND sequence < ")
                    .bind(before),
            )
            .await?;
        })
    }

    async fn dcb_snapshots(
        &self,
        context: &str,
        key: &[u8],
        from: i64,
        before: i64,
        limit: i64,
    ) -> Result<Vec<Stored>> {
        let rows = self
            .db
            .query(
                Sql::new("SELECT sequence, body FROM dcb_snapshots WHERE context = ")
                    .bind(context)
                    .push(" AND key = ")
                    .bind(key)
                    .push(" AND sequence >= ")
                    .bind(from)
                    .push(" AND sequence < ")
                    .bind(before)
                    .push(" ORDER BY sequence DESC LIMIT ")
                    .bind(limit),
            )
            .await?;
        stored(&rows)
    }

    async fn all_dcb_snapshots(
        &self,
        context: &str,
        after: Option<(&[u8], i64)>,
        limit: i64,
    ) -> Result<Vec<(Vec<u8>, Stored)>> {
        let mut sql = Sql::new("SELECT key, sequence, body FROM dcb_snapshots WHERE context = ");
        sql.bind(context);
        if let Some((key, sequence)) = after {
            sql.push(" AND (key < ")
                .bind(key)
                .push(" OR (key = ")
                .bind(key)
                .push(" AND sequence < ")
                .bind(sequence)
                .push("))");
        }
        sql.push(" ORDER BY key DESC, sequence DESC LIMIT ").bind(limit);
        self.db
            .query(&sql)
            .await?
            .iter()
            .map(|row| {
                Ok((
                    row.blob(0)?,
                    Stored {
                        position: row.int(1)?,
                        body: row.blob(2)?,
                        tags: None,
                    },
                ))
            })
            .collect()
    }

    async fn last_dcb_snapshot(&self, context: &str, key: &[u8]) -> Result<Option<Stored>> {
        let rows = self
            .db
            .query(
                Sql::new("SELECT sequence, body FROM dcb_snapshots WHERE context = ")
                    .bind(context)
                    .push(" AND key = ")
                    .bind(key)
                    .push(" ORDER BY sequence DESC LIMIT 1"),
            )
            .await?;
        Ok(stored(&rows)?.pop())
    }
}

#[cfg(test)]
mod tests {
    use super::matches;
    use crate::dcb::{Criterion, Range, Tag};

    fn tag(key: &str, value: &str) -> Tag {
        Tag {
            key: key.as_bytes().to_vec(),
            value: value.as_bytes().to_vec(),
        }
    }

    const PAGE: Range = Range {
        from: 0,
        before: Some(9),
        limit: Some(5),
        newest_first: false,
    };

    #[test]
    fn a_tagged_criterion_starts_from_its_first_tag_and_requires_the_rest() {
        let criterion = Criterion {
            names: vec!["n".to_owned(), "m".to_owned()],
            tags: vec![tag("k", "v"), tag("l", "w")],
        };
        let sql = matches("c", &criterion, PAGE);
        assert_eq!(
            sql.text(),
            "SELECT t.sequence FROM dcb_tags t WHERE t.context = ? \
             AND t.key = ? AND t.value = ? AND t.sequence >= ? AND t.sequence < ? \
             AND EXISTS (SELECT 1 FROM dcb_tags o INDEXED BY sqlite_autoindex_dcb_tags_1 WHERE o.context = t.context \
             AND o.sequence = t.sequence AND o.key = ? AND o.value = ?) \
             AND EXISTS (SELECT 1 FROM dcb_events n INDEXED BY sqlite_autoindex_dcb_events_1 WHERE n.context = t.context \
             AND n.sequence = t.sequence AND n.name IN (?, ?)) ORDER BY t.sequence LIMIT ?"
        );
        assert_eq!(sql.params().len(), 10);
    }

    #[test]
    fn a_criterion_of_names_alone_starts_from_the_events_of_those_names() {
        let criterion = Criterion {
            names: vec!["n".to_owned()],
            tags: Vec::new(),
        };
        let unbounded = Range {
            from: 3,
            before: None,
            limit: None,
            newest_first: false,
        };
        assert_eq!(
            matches("c", &criterion, unbounded).text(),
            "SELECT n.sequence FROM dcb_events n WHERE n.context = ? AND n.name IN (?) AND n.sequence >= ? \
             ORDER BY n.sequence"
        );
    }
}

//! The events on Turso.
//!
//! The queries find events by their criteria as those of the PostgreSQL engine do, in the SQLite dialect. Each
//! criterion has a query of its own, because Turso returns wrong results for a `UNION` whose later parts have
//! parameters.
//!
//! The planner of Turso doesn't use the position in an index for a lookup of an event or of its tags, and reads every
//! row of the context. So such lookups name their index with `INDEXED BY`. A query that names an index that doesn't
//! exist fails, and the tests then detect it.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use ::turso::Connection;
use async_trait::async_trait;

use crate::append::{self, Batch, Decision, Failure, Written, decide, written};
use crate::engine::Events;
use crate::events::selects_everything;
use crate::memory::Memory;
use crate::page::{Body, Draft, Found, SENT_ALONG};
use crate::turso::sql::{self, Rows, Sql};
use crate::turso::{Db, Turso};
use crate::{Append, AppendListener, Appended, Condition, Criterion, Error, EventPage, PageQuery, Result, Tag};

/// The index of the primary key of `events`.
const EVENTS_BY_POSITION: &str = "sqlite_autoindex_events_1";

/// The index of the primary key of `event_tags`.
const TAGS_BY_TAG: &str = "sqlite_autoindex_event_tags_1";

/// The columns of the event `alias` that [`found`] reads.
fn columns(alias: &str) -> String {
    format!(
        "{alias}.position, CASE WHEN length({alias}.body) <= {SENT_ALONG} THEN {alias}.body END, \
         length({alias}.body)"
    )
}

/// Appends ` AND <alias>.position >= .. [AND <alias>.position < ..] ORDER BY .. LIMIT ..`, as `page` asks.
fn push_range(sql: &mut Sql, alias: &str, page: PageQuery<'_>) {
    sql.push(&format!(" AND {alias}.position >= ")).bind(page.from);
    if let Some(before) = page.before {
        sql.push(&format!(" AND {alias}.position < ")).bind(before);
    }
    let order = if page.newest_first { " DESC" } else { "" };
    sql.push(&format!(" ORDER BY {alias}.position{order} LIMIT "))
        .bind(page.limit);
}

/// The query for the events that `page` selects, by `criterion` alone.
///
/// It starts from an index that has the matches in order: by the first tag, or by the names.
fn matching(context: i64, criterion: &Criterion, page: PageQuery<'_>) -> Sql {
    let Some((first, others)) = criterion.tags.split_first() else {
        let mut sql = Sql::new(&format!("SELECT {} FROM events n WHERE n.context_id = ", columns("n")));
        sql.bind(context);
        if !criterion.names.is_empty() {
            sql.push(" AND n.name IN (")
                .bind_all(criterion.names.iter().map(String::as_str))
                .push(")");
        }
        push_range(&mut sql, "n", page);
        return sql;
    };
    let mut sql = Sql::new(&format!(
        "SELECT {} FROM event_tags t JOIN events e INDEXED BY {EVENTS_BY_POSITION} \
         ON e.context_id = t.context_id AND e.position = t.position WHERE t.context_id = ",
        columns("e")
    ));
    sql.bind(context)
        .push(" AND t.key = ")
        .bind(first.key.as_slice())
        .push(" AND t.value = ")
        .bind(first.value.as_slice());
    for tag in others {
        sql.push(&format!(
            " AND EXISTS (SELECT 1 FROM event_tags o INDEXED BY {TAGS_BY_TAG} WHERE o.context_id = t.context_id \
             AND o.position = t.position AND o.key = "
        ))
        .bind(tag.key.as_slice())
        .push(" AND o.value = ")
        .bind(tag.value.as_slice())
        .push(")");
    }
    if !criterion.names.is_empty() {
        sql.push(" AND e.name IN (")
            .bind_all(criterion.names.iter().map(String::as_str))
            .push(")");
    }
    push_range(&mut sql, "t", page);
    sql
}

/// Reads events without their tags from rows with the [`columns`].
fn found(rows: &Rows) -> Result<Vec<Found>> {
    let event = |row: &sql::Row| {
        Ok(Found {
            position: row.int(0)?,
            body: Body::sent(row.opt_blob(1)?, row.int(2)?),
            tags: Vec::new(),
        })
    };
    rows.iter().map(event).collect()
}

/// Finds the events that `page` selects, in order, without their tags.
async fn find(connection: &Connection, context: i64, page: PageQuery<'_>) -> Result<Vec<Found>> {
    let everything = [Criterion::default()];
    let criteria = if selects_everything(page.criteria) {
        &everything
    } else {
        page.criteria
    };
    let mut matches = BTreeMap::new();
    for criterion in criteria {
        let rows = sql::query(connection, &matching(context, criterion, page)).await?;
        matches.extend(found(&rows)?.into_iter().map(|event| (event.position, event)));
    }
    let limit = usize::try_from(page.limit).unwrap_or(0);
    let matches = matches.into_values();
    Ok(if page.newest_first {
        matches.rev().take(limit).collect()
    } else {
        matches.take(limit).collect()
    })
}

/// Reads the tags of the event at `position`, in the order of the append.
async fn tags(connection: &Connection, context: i64, position: i64) -> Result<Vec<Tag>> {
    let mut sql = Sql::new("SELECT key, value FROM event_tags INDEXED BY event_tags_position WHERE context_id = ");
    sql.bind(context)
        .push(" AND position = ")
        .bind(position)
        .push(" ORDER BY ordinal");
    let rows = sql::query(connection, &sql).await?;
    let tag = |row: &sql::Row| {
        Ok(Tag {
            key: row.blob(0)?,
            value: row.blob(1)?,
        })
    };
    rows.iter().map(tag).collect()
}

/// Returns the identifier and the head of the context `name`, if it exists and has the identifier `id`, if one is given.
pub(super) async fn find_context(connection: &Connection, name: &str, id: Option<i64>) -> Result<(i64, i64)> {
    let mut sql = Sql::new("SELECT id, next_position FROM contexts WHERE name = ");
    sql.bind(name);
    if let Some(id) = id {
        sql.push(" AND id = ").bind(id);
    }
    let rows = sql::query(connection, &sql).await?;
    let row = rows.first().ok_or_else(|| Error::ContextMissing(name.to_owned()))?;
    Ok((row.int(0)?, row.int(1)?))
}

/// Returns for each of `conditions` whether a stored event violates it.
async fn violated(connection: &Connection, context: i64, conditions: &[&Condition]) -> Result<Vec<bool>> {
    let mut violated = Vec::with_capacity(conditions.len());
    for condition in conditions {
        let first = PageQuery {
            context_id: None,
            criteria: &condition.criteria,
            from: condition.position,
            before: None,
            limit: 1,
            newest_first: false,
        };
        violated.push(!find(connection, context, first).await?.is_empty());
    }
    Ok(violated)
}

/// Reads the positions of earlier appends under `write_ids`.
async fn receipts(connection: &Connection, context: i64, write_ids: &[&str]) -> Result<HashMap<String, Appended>> {
    let mut receipts = HashMap::new();
    if write_ids.is_empty() {
        return Ok(receipts);
    }
    let mut sql = Sql::new("SELECT write_id, first_position, next_position FROM append_receipts WHERE context_id = ");
    sql.bind(context)
        .push(" AND write_id IN (")
        .bind_all(write_ids.iter().copied())
        .push(")");
    for row in sql::query(connection, &sql).await?.iter() {
        let appended = Appended {
            first: row.int(1)?,
            next: row.int(2)?,
        };
        receipts.insert(row.text(0)?, appended);
    }
    Ok(receipts)
}

/// Stores the accepted events with their tags and receipts, and moves the head.
async fn store(connection: &Connection, context: i64, decision: &Decision<'_>) -> Result<()> {
    for (position, event) in &decision.accepted {
        let mut insert = Sql::new("INSERT INTO events (context_id, position, timestamp, name, body) VALUES (");
        insert
            .bind(context)
            .push(", ")
            .bind(*position)
            .push(", ")
            .bind(event.timestamp)
            .push(", ")
            .bind(event.name.as_str())
            .push(", ")
            .bind(event.body.as_slice())
            .push(")");
        sql::execute(connection, &insert).await?;
        for (ordinal, tag) in (0_i64..).zip(&event.tags) {
            let mut insert = Sql::new("INSERT INTO event_tags (context_id, position, key, value, ordinal) VALUES (");
            insert
                .bind(context)
                .push(", ")
                .bind(*position)
                .push(", ")
                .bind(tag.key.as_slice())
                .push(", ")
                .bind(tag.value.as_slice())
                .push(", ")
                .bind(ordinal)
                .push(")");
            sql::execute(connection, &insert).await?;
        }
    }
    for (write_id, appended) in &decision.receipts {
        let mut insert = Sql::new(
            "INSERT INTO append_receipts (context_id, write_id, first_position, next_position, written_at) VALUES (",
        );
        insert
            .bind(context)
            .push(", ")
            .bind(*write_id)
            .push(", ")
            .bind(appended.first)
            .push(", ")
            .bind(appended.next)
            .push(", unixepoch())");
        sql::execute(connection, &insert).await?;
    }
    let mut update = Sql::new("UPDATE contexts SET next_position = ");
    update.bind(decision.head).push(" WHERE id = ").bind(context);
    sql::execute(connection, &update).await?;
    Ok(())
}

/// Writes appends to Turso.
#[derive(Debug)]
pub(super) struct Writer(pub(super) Arc<Db>);

#[async_trait]
impl Batch for Writer {
    async fn write_together(&self, context: &str, appends: &[&Append]) -> std::result::Result<Vec<Written>, Failure> {
        let before = Failure::BeforeCommit;
        let tx = self.0.begin().await.map_err(before)?;
        let (id, head) = match find_context(&tx, context, None).await {
            Ok(found) => found,
            Err(Error::ContextMissing(_)) => {
                let missing = |_| Err(Error::ContextMissing(context.to_owned()));
                return Ok(written((0, 0), appends.iter().map(missing).collect()));
            }
            Err(error) => return Err(before(error)),
        };
        let receipts = receipts(&tx, id, &append::write_ids(appends)).await.map_err(before)?;
        let violated = violated(&tx, id, &append::conditions(appends)).await.map_err(before)?;
        let decision = decide(head, receipts, violated, appends);
        if !decision.accepted.is_empty() {
            store(&tx, id, &decision).await.map_err(before)?;
            sql::run(&tx, "COMMIT").await.map_err(Failure::Commit)?;
        }
        Ok(written((id, head), decision.outcomes))
    }
}

#[async_trait]
impl Events for Turso {
    fn listen(&self, listener: Arc<dyn AppendListener>) {
        self.appends.listen(listener);
    }

    fn memory(&self) -> &Arc<Memory> {
        self.appends.memory()
    }

    async fn append(&self, context: &str, append: Append) -> Result<Appended> {
        self.appends.submit(context, append).await
    }

    async fn remove_receipts(&self, age: Duration) -> Result<u64> {
        let connection = self.db.connection().await?;
        let mut delete = Sql::new("DELETE FROM append_receipts WHERE written_at <= unixepoch() - ");
        delete.bind(i64::try_from(age.as_secs()).unwrap_or(i64::MAX));
        sql::execute(&connection, &delete).await
    }

    /// Everything is read while the connection is locked, so the page is of one moment.
    /// Keeps nothing. The database is in this process, so a read costs no connection and no second process.
    async fn read_cached(&self, context: &str, query: PageQuery<'_>) -> Result<EventPage> {
        self.read(context, query).await
    }

    async fn read(&self, context: &str, query: PageQuery<'_>) -> Result<EventPage> {
        let connection = self.db.connection().await?;
        let (context_id, head) = find_context(&connection, context, query.context_id).await?;
        let mut events = find(&connection, context_id, query).await?;
        for event in &mut events {
            event.tags = tags(&connection, context_id, event.position).await?;
        }
        let draft = Draft::of(events, query.limit);
        let more = draft.more;
        let mut bodies = Vec::new();
        for position in draft.left_out() {
            let mut sql = Sql::new(&format!(
                "SELECT body FROM events INDEXED BY {EVENTS_BY_POSITION} WHERE context_id = "
            ));
            sql.bind(context_id).push(" AND position = ").bind(position);
            if let Some(row) = sql::query(&connection, &sql).await?.first() {
                bodies.push((position, row.blob(0)?));
            }
        }
        let events = draft.with_bodies(bodies);
        Ok(EventPage {
            context_id,
            head,
            events: events.ok_or_else(|| Error::ContextMissing(context.to_owned()))?,
            more,
        })
    }

    async fn head(&self, context: &str) -> Result<i64> {
        let connection = self.db.connection().await?;
        Ok(find_context(&connection, context, None).await?.1)
    }

    async fn position_at(&self, context: &str, timestamp: i64) -> Result<i64> {
        let connection = self.db.connection().await?;
        let (id, head) = find_context(&connection, context, None).await?;
        let mut later = Sql::new("SELECT 1 FROM events WHERE context_id = ");
        later
            .bind(id)
            .push(" AND timestamp > ")
            .bind(timestamp)
            .push(" LIMIT 1");
        if sql::query(&connection, &later).await?.first().is_none() {
            return Ok(head);
        }
        let mut last = Sql::new("SELECT position FROM events WHERE context_id = ");
        last.bind(id)
            .push(" AND timestamp <= ")
            .bind(timestamp)
            .push(" ORDER BY timestamp DESC, position DESC LIMIT 1");
        let rows = sql::query(&connection, &last).await?;
        rows.first().map_or(Ok(0), |row| row.int(0))
    }
}

//! The events on PostgreSQL: the queries that find them by their criteria.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::postgres::PgRow;
use sqlx::{Postgres as Pg, QueryBuilder, Row as _};

use crate::engine::Events;
use crate::events::selects_everything;
use crate::histories::{Proof, Reading};
use crate::memory::Memory;
use crate::page::{Body, Draft, Found, SENT_ALONG};
use crate::postgres::Postgres;
use crate::postgres::connections::{Connections, Session};
use crate::{Append, AppendListener, Appended, Condition, Criterion, Error, EventPage, PageQuery, Result, Tag};

/// The positions that a search covers.
#[derive(Debug, Clone, Copy)]
struct Range {
    from: i64,
    before: Option<i64>,
    /// Number of matches at most, in order. Without it, the search has no order.
    limit: Option<i64>,
    newest_first: bool,
}

impl Range {
    fn order(self) -> &'static str {
        if self.newest_first { " DESC" } else { "" }
    }
}

/// How a query refers to its context.
#[derive(Debug, Clone, Copy)]
pub(super) enum ContextRef {
    /// By its identifier.
    Id(i64),
    /// As the `head` of the query found it.
    Head,
}

pub(super) fn push_context(query: &mut QueryBuilder<'_, Pg>, context: ContextRef) {
    match context {
        ContextRef::Id(id) => query.push_bind(id),
        ContextRef::Head => query.push("(SELECT id FROM head)"),
    };
}

/// Appends ` AND <alias>.position >= .. [AND <alias>.position < ..]`.
fn push_bounds(query: &mut QueryBuilder<'_, Pg>, alias: &str, range: Range) {
    query.push(format!(" AND {alias}.position >= ")).push_bind(range.from);
    if let Some(before) = range.before {
        query.push(format!(" AND {alias}.position < ")).push_bind(before);
    }
}

/// Appends a subquery in parentheses for the positions in `range` that match `criterion`, which has a name or a tag.
///
/// It starts from an index that has the matches in order: by the first tag, or by the name if there is only one.
/// Otherwise it would read every event in the range, however few match. With several names and no tag, PostgreSQL
/// chooses between reading the range and sorting the matches. Each other term is looked up per match, in a subquery that returns a
/// value. PostgreSQL can turn `EXISTS` into a join, see [`push_read`].
///
/// With a `number`, each row has it before the position.
fn push_matches<'a>(
    query: &mut QueryBuilder<'a, Pg>,
    context: ContextRef,
    number: Option<usize>,
    criterion: &'a Criterion,
    range: Range,
) {
    let number = number.map_or_default(|number| format!("{number} AS criterion, "));
    let alias = if let Some((first, others)) = criterion.tags.split_first() {
        query.push(format!(
            "(SELECT {number}t.position FROM event_tags t WHERE t.context_id = "
        ));
        push_context(query, context);
        query
            .push(" AND t.key = ")
            .push_bind(first.key.as_slice())
            .push(" AND t.value = ")
            .push_bind(first.value.as_slice());
        push_bounds(query, "t", range);
        for tag in others {
            query
                .push(
                    " AND (SELECT true FROM event_tags o WHERE o.context_id = t.context_id \
                     AND o.position = t.position AND o.key = ",
                )
                .push_bind(tag.key.as_slice())
                .push(" AND o.value = ")
                .push_bind(tag.value.as_slice())
                .push(" LIMIT 1)");
        }
        if !criterion.names.is_empty() {
            query
                .push(
                    " AND (SELECT true FROM events n WHERE n.context_id = t.context_id \
                     AND n.position = t.position AND n.name = ANY(",
                )
                .push_bind(criterion.names.as_slice())
                .push(") LIMIT 1)");
        }
        "t"
    } else {
        query.push(format!(
            "(SELECT {number}n.position FROM events n WHERE n.context_id = "
        ));
        push_context(query, context);
        if let [name] = criterion.names.as_slice() {
            query.push(" AND n.name = ").push_bind(name);
        } else {
            query
                .push(" AND n.name = ANY(")
                .push_bind(criterion.names.as_slice())
                .push(")");
        }
        push_bounds(query, "n", range);
        "n"
    };
    if let Some(limit) = range.limit {
        query
            .push(format!(" ORDER BY {alias}.position{} LIMIT ", range.order()))
            .push_bind(limit);
    }
    query.push(")");
}

/// Appends whether a stored event violates `condition`.
pub(super) fn push_violated<'a>(query: &mut QueryBuilder<'a, Pg>, context: ContextRef, condition: &'a Condition) {
    let range = Range {
        from: condition.position,
        before: None,
        limit: None,
        newest_first: false,
    };
    if selects_everything(&condition.criteria) {
        query.push("EXISTS (SELECT 1 FROM events e WHERE e.context_id = ");
        push_context(query, context);
        push_bounds(query, "e", range);
        query.push(")");
        return;
    }
    query.push("(");
    for (index, criterion) in condition.criteria.iter().enumerate() {
        query.push(if index == 0 { "EXISTS " } else { " OR EXISTS " });
        push_matches(query, context, None, criterion, range);
    }
    query.push(")");
}

/// Returns for each of `conditions` whether a stored event violates it.
///
/// One statement checks all of them, because the context is locked in the meantime.
pub(super) async fn violated(tx: &mut Session, context: i64, conditions: &[&Condition]) -> sqlx::Result<Vec<bool>> {
    if conditions.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = QueryBuilder::new("SELECT ARRAY[");
    for (index, condition) in conditions.iter().enumerate() {
        if index > 0 {
            query.push(", ");
        }
        push_violated(&mut query, ContextRef::Id(context), condition);
    }
    query.push("]::boolean[]");
    query.build_query_scalar().fetch_one(tx).await
}

/// The columns of an event `e`, which [`found`] reads.
fn columns() -> String {
    format!(
        "e.position, CASE WHEN octet_length(e.body) <= {SENT_ALONG} THEN e.body END AS body, \
         octet_length(e.body)::bigint AS size, e.tag_keys, e.tag_values"
    )
}

/// Appends the query for the events of the context in `head` that `page` selects, in order.
fn push_read<'a>(query: &mut QueryBuilder<'a, Pg>, page: PageQuery<'a>) {
    let columns = columns();
    let range = Range {
        from: page.from,
        before: page.before,
        limit: Some(page.limit),
        newest_first: page.newest_first,
    };
    let order = range.order();
    if selects_everything(page.criteria) {
        query.push(format!("SELECT {columns} FROM events e WHERE e.context_id = "));
        push_context(query, ContextRef::Head);
        push_bounds(query, "e", range);
        query
            .push(format!(" ORDER BY e.position{order} LIMIT "))
            .push_bind(page.limit);
        return;
    }
    // The matches are found first, and each event is then looked up in a subquery with a `LIMIT`, which PostgreSQL
    // doesn't turn into a join. It can keep a plan that it made while the table was empty, and a join in such a plan
    // reads every event of the context for each match.
    query.push("WITH matches AS MATERIALIZED (SELECT u.position FROM (");
    for (index, criterion) in page.criteria.iter().enumerate() {
        if index > 0 {
            query.push(" UNION ");
        }
        push_matches(query, ContextRef::Head, None, criterion, range);
    }
    query
        .push(format!(") u ORDER BY u.position{order} LIMIT "))
        .push_bind(page.limit)
        .push(format!(
            ") SELECT e.* FROM matches m CROSS JOIN LATERAL (SELECT {columns} FROM events e WHERE e.context_id = "
        ));
    push_context(query, ContextRef::Head);
    query.push(format!(
        " AND e.position = m.position LIMIT 1) e ORDER BY e.position{order}"
    ));
}

/// Appends the query for what `reading` needs of the context in `head`: a page of matches that are not in memory, and
/// the events that prove the others.
///
/// A match has the numbers of its criteria before its [`columns`]. An event that is a proof has none, and a checksum in
/// place of its body. The text is the same whatever is in memory, so that PostgreSQL can keep its plan.
fn push_read_cached<'a>(query: &mut QueryBuilder<'a, Pg>, page: PageQuery<'a>, reading: &Reading<'_>) {
    query.push("WITH matches AS MATERIALIZED (SELECT array_agg(u.criterion) AS criteria, u.position FROM (");
    for (number, (criterion, from)) in page.criteria.iter().zip(reading.starts()).enumerate() {
        if number > 0 {
            query.push(" UNION ALL ");
        }
        let range = Range {
            from,
            before: Some(reading.before),
            limit: Some(page.limit),
            newest_first: false,
        };
        push_matches(query, ContextRef::Head, Some(number), criterion, range);
    }
    query
        .push(") u GROUP BY u.position ORDER BY u.position LIMIT ")
        .push_bind(page.limit)
        .push(format!(
            ") SELECT m.criteria, e.* FROM matches m CROSS JOIN LATERAL (SELECT {} FROM events e WHERE e.context_id = ",
            columns()
        ));
    push_context(query, ContextRef::Head);
    query.push(" AND e.position = m.position LIMIT 1) e UNION ALL SELECT NULL, e.* FROM UNNEST(");
    query.push_bind(reading.to_prove()).push(
        "::bigint[]) p (position) CROSS JOIN LATERAL ( \
             SELECT e.position, sha256(e.body), 0::bigint, e.tag_keys, e.tag_values FROM events e WHERE e.context_id = ",
    );
    push_context(query, ContextRef::Head);
    query.push(" AND e.position = p.position LIMIT 1) e");
}

/// Reads the event in the [`columns`] from the one with the index `first` on. A context without a match returns one row
/// without an event.
fn found(row: &PgRow, first: usize) -> sqlx::Result<Option<Found>> {
    let Some(position) = row.try_get(first)? else {
        return Ok(None);
    };
    Ok(Some(Found {
        position,
        body: Body::sent(row.try_get(first + 1)?, row.try_get(first + 2)?),
        tags: tags(row, first + 3)?,
    }))
}

/// Reads the tags in the two columns from `first` on.
fn tags(row: &PgRow, first: usize) -> sqlx::Result<Vec<Tag>> {
    let (keys, values): (Vec<Vec<u8>>, Vec<Vec<u8>>) = (row.try_get(first)?, row.try_get(first + 1)?);
    let tags = keys.into_iter().zip(values).map(|(key, value)| Tag { key, value });
    Ok(tags.collect())
}

/// Starts a statement with the `head` of the context that `query` reads, which comes before what follows.
fn with_head<'a>(context: &'a str, query: PageQuery<'_>) -> QueryBuilder<'a, Pg> {
    let mut sql = QueryBuilder::new("WITH head AS (SELECT id, next_position FROM contexts WHERE name = ");
    sql.push_bind(context);
    if let Some(id) = query.context_id {
        sql.push(" AND id = ").push_bind(id);
    }
    sql.push(") SELECT head.id, head.next_position, r.* FROM head LEFT JOIN LATERAL (");
    sql
}

fn missing(context: &str) -> Error {
    Error::ContextMissing(context.to_owned())
}

impl Postgres {
    /// The page of `found`, whose large bodies a second statement reads.
    async fn page(
        &self,
        context: &str,
        (context_id, head): (i64, i64),
        found: Vec<Found>,
        limit: i64,
    ) -> Result<EventPage> {
        let draft = Draft::of(found, limit);
        let more = draft.more;
        let bodies = bodies(&self.pool, context, context_id, &draft.left_out()).await?;
        Ok(EventPage {
            context_id,
            head,
            events: draft.with_bodies(bodies).ok_or_else(|| missing(context))?,
            more,
        })
    }
}

/// Reads the bodies of the events at `positions`, each by its key.
///
/// Only as long as the context with the identifier `id` has the name `context`. After a deletion, the events are
/// removed bit by bit.
async fn bodies(pool: &Connections, context: &str, id: i64, positions: &[i64]) -> sqlx::Result<Vec<(i64, Vec<u8>)>> {
    if positions.is_empty() {
        return Ok(Vec::new());
    }
    sqlx::query_as(
        "SELECT e.position, e.body FROM UNNEST($3::bigint[]) p (position) CROSS JOIN LATERAL ( \
             SELECT e.position, e.body FROM events e \
             WHERE e.context_id = (SELECT id FROM contexts WHERE name = $1 AND id = $2) AND e.position = p.position \
             LIMIT 1 \
         ) e",
    )
    .bind(context)
    .bind(id)
    .bind(positions)
    .fetch_all(pool)
    .await
}

#[async_trait]
impl Events for Postgres {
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
        let removed = sqlx::query("DELETE FROM append_receipts WHERE written_at <= now() - make_interval(secs => $1)")
            .bind(age.as_secs_f64())
            .execute(&self.pool)
            .await?;
        Ok(removed.rows_affected())
    }

    /// One statement reads the head and the events, so the events are all those below the head: both become visible at
    /// once.
    async fn read(&self, context: &str, query: PageQuery<'_>) -> Result<EventPage> {
        let mut sql = with_head(context, query);
        push_read(&mut sql, query);
        sql.push(format!(
            ") r ON true ORDER BY r.position{}",
            if query.newest_first { " DESC" } else { "" }
        ));
        let rows = sql.build().fetch_all(&self.pool).await?;
        let first = rows.first().ok_or_else(|| missing(context))?;
        let at = (first.try_get(0)?, first.try_get(1)?);
        let events = rows.iter().filter_map(|row| found(row, 2).transpose());
        let events = events.collect::<sqlx::Result<_>>()?;
        drop(rows);
        self.page(context, at, events, query.limit).await
    }

    /// One statement returns the new matches and proves the events in memory, so both are of the same moment.
    async fn read_cached(&self, context: &str, query: PageQuery<'_>) -> Result<EventPage> {
        let memory = self.memory();
        let Some(reading) = memory.histories.begin(context, query) else {
            return self.read(context, query).await;
        };
        if query.criteria.len() == 1 && reading.to_prove().is_empty() {
            // Everything is new and matches the one criterion, which takes the database less work to find.
            let page = self.read(context, query).await?;
            let matched: Vec<_> = page.events.iter().map(|event| (event.position, vec![0])).collect();
            let _without_memory = reading.finish(&page, &matched);
            return Ok(page);
        }
        let mut sql = with_head(context, query);
        push_read_cached(&mut sql, query, &reading);
        sql.push(") r ON true");
        let rows = sql.build().fetch_all(&self.pool).await?;
        let first = rows.first().ok_or_else(|| missing(context))?;
        let (context_id, head) = (first.try_get(0)?, first.try_get(1)?);
        let (mut matched, mut events, mut proofs) = (Vec::new(), Vec::new(), Vec::new());
        for row in &rows {
            if let Some(criteria) = row.try_get::<Option<Vec<i32>>, _>(2)? {
                let event = found(row, 3)?;
                matched.extend(event.as_ref().map(|event| (event.position, criteria)));
                events.extend(event);
            } else if let Some(position) = row.try_get(3)? {
                proofs.push(Proof {
                    position,
                    checksum: row.try_get(4)?,
                    tags: tags(row, 6)?,
                });
            }
        }
        drop(rows);
        // `UNION ALL` promises no order.
        matched.sort_unstable_by_key(|(position, _)| *position);
        if !reading.is_proven_by(context_id, &proofs) {
            // The database has lost commits, or the context was deleted and created again.
            memory.forget(context);
            return self.read(context, query).await;
        }
        let events = reading.merged(events);
        let page = self.page(context, (context_id, head), events, query.limit).await?;
        if reading.finish(&page, &matched) {
            Ok(page)
        } else {
            self.read(context, query).await
        }
    }

    async fn head(&self, context: &str) -> Result<i64> {
        sqlx::query_scalar("SELECT next_position FROM contexts WHERE name = $1")
            .bind(context)
            .fetch_optional(&self.pool)
            .await?
            .ok_or_else(|| Error::ContextMissing(context.to_owned()))
    }

    async fn position_at(&self, context: &str, timestamp: i64) -> Result<i64> {
        sqlx::query_scalar(
            "SELECT CASE WHEN EXISTS (SELECT 1 FROM events e WHERE e.context_id = c.id AND e.timestamp > $2) \
             THEN COALESCE((SELECT e.position FROM events e WHERE e.context_id = c.id AND e.timestamp <= $2 \
                            ORDER BY e.timestamp DESC, e.position DESC LIMIT 1), 0) \
             ELSE c.next_position END FROM contexts c WHERE c.name = $1",
        )
        .bind(context)
        .bind(timestamp)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| Error::ContextMissing(context.to_owned()))
    }
}

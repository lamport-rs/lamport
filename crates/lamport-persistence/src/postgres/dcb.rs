//! Tagged events and keyed snapshots on PostgreSQL: the queries that find events by their
//! criteria, and the fenced writes of tags and snapshots.

use async_trait::async_trait;
use sqlx::postgres::PgRow;
use sqlx::{Postgres as Pg, QueryBuilder, Row};

use crate::append::{Appended, Write};
use crate::dcb::{Range, selects_everything};
use crate::engine::{Contexts as _, Events, Snapshots};
use crate::page::{Body, Draft, Found, SENT_ALONG};
use crate::postgres::cluster::TAGGED_CHANNEL;
use crate::postgres::connections::Session;
use crate::postgres::{Connections, FENCED, Postgres, PushContext as _, check_term, stored, tags_of};
use crate::shared::Page;
use crate::{Criterion, EventPage, Result, Stored, Tag};

/// How a query refers to the context it reads.
#[derive(Debug, Clone, Copy)]
enum ContextRef<'a> {
    /// By name: the query looks the identifier up where it needs it.
    Named(&'a str),
    /// As the query's `head` found it, which holds the context's `id`: looked up once.
    Head,
}

/// Pushes the identifier of the context `context` refers to.
fn push_id<'a>(query: &mut QueryBuilder<'a, Pg>, context: ContextRef<'a>) {
    match context {
        ContextRef::Named(name) => {
            query.push_context(name);
        }
        ContextRef::Head => {
            query.push("(SELECT id FROM head)");
        }
    }
}

/// Appends ` AND <alias>.sequence >= .. [AND <alias>.sequence < ..]` for `range`.
fn push_bounds(query: &mut QueryBuilder<'_, Pg>, alias: &str, range: Range) {
    query.push(format!(" AND {alias}.sequence >= ")).push_bind(range.from);
    if let Some(before) = range.before {
        query.push(format!(" AND {alias}.sequence < ")).push_bind(before);
    }
}

/// The direction of an ordering by sequence that `range` asks for.
fn order(range: Range) -> &'static str {
    if range.newest_first { " DESC" } else { "" }
}

/// Appends a parenthesized subquery yielding the sequences in `range` that match `criterion`.
///
/// The subquery starts from an index that holds the matches in sequence order: the tags of
/// the criterion's first tag, or the events of its names. Starting from the events and
/// probing their tags instead reads every event in the range, however few match.
///
/// What else the criterion asks for is looked up per match, in a subquery that yields a value
/// and not with `EXISTS`, which PostgreSQL may turn into a join; see [`push_read`] for what a
/// join costs under a plan made while the tables were empty.
///
/// The criterion must ask for something; see [`selects_everything`].
fn push_matches<'a>(query: &mut QueryBuilder<'a, Pg>, context: ContextRef<'a>, criterion: &Criterion, range: Range) {
    let alias = if let Some((first, others)) = criterion.tags.split_first() {
        query.push("(SELECT t.sequence FROM dcb_tags t WHERE t.context_id = ");
        push_id(query, context);
        query
            .push(" AND t.key = ")
            .push_bind(first.key.clone())
            .push(" AND t.value = ")
            .push_bind(first.value.clone());
        push_bounds(query, "t", range);
        for tag in others {
            query
                .push(
                    " AND (SELECT true FROM dcb_tags o WHERE o.context_id = t.context_id \
                     AND o.sequence = t.sequence AND o.key = ",
                )
                .push_bind(tag.key.clone())
                .push(" AND o.value = ")
                .push_bind(tag.value.clone())
                .push(" LIMIT 1)");
        }
        if !criterion.names.is_empty() {
            query
                .push(
                    " AND (SELECT true FROM dcb_events n WHERE n.context_id = t.context_id \
                     AND n.sequence = t.sequence AND n.name = ANY(",
                )
                .push_bind(criterion.names.clone())
                .push(") LIMIT 1)");
        }
        "t"
    } else {
        query.push("(SELECT n.sequence FROM dcb_events n WHERE n.context_id = ");
        push_id(query, context);
        query
            .push(" AND n.name = ANY(")
            .push_bind(criterion.names.clone())
            .push(")");
        push_bounds(query, "n", range);
        "n"
    };
    if let Some(limit) = range.limit {
        query
            .push(format!(" ORDER BY {alias}.sequence{} LIMIT ", order(range)))
            .push_bind(limit);
    }
    query.push(")");
}

/// Appends the condition that an event at or after `marker` matches one of `criteria`,
/// which must not be empty, as a boolean expression.
fn push_violated<'a>(query: &mut QueryBuilder<'a, Pg>, context: ContextRef<'a>, marker: i64, criteria: &[Criterion]) {
    let range = Range {
        from: marker,
        before: None,
        limit: None,
        newest_first: false,
    };
    query.push("(");
    if selects_everything(criteria) {
        query.push("EXISTS (SELECT 1 FROM dcb_events e WHERE e.context_id = ");
        push_id(query, context);
        push_bounds(query, "e", range);
        query.push(")");
    } else {
        for (index, criterion) in criteria.iter().enumerate() {
            query.push(if index == 0 { "EXISTS " } else { " OR EXISTS " });
            push_matches(query, context, criterion, range);
        }
    }
    query.push(")");
}

/// Tells for each `(marker, criteria)` of `conditions` whether an event at or after the
/// marker matches one of the criteria, which must not be empty.
///
/// One statement for all of them, because they are checked while the context is locked:
/// a round trip each would keep the appends that wait for the lock waiting longer.
pub(crate) async fn conditions_violated(
    tx: &mut Session,
    context: &str,
    conditions: &[(i64, &[Criterion])],
) -> sqlx::Result<Vec<bool>> {
    if conditions.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = QueryBuilder::new("SELECT ARRAY[");
    for (index, (marker, criteria)) in conditions.iter().enumerate() {
        if index > 0 {
            query.push(", ");
        }
        push_violated(&mut query, ContextRef::Named(context), *marker, criteria);
    }
    query.push("]::boolean[]");
    query.build_query_scalar().fetch_one(tx).await
}

/// The keys and the values of the tags of the event `e`, as two arrays in the order the
/// tags were given or added.
const TAGS: &str = "e.tag_keys, e.tag_values";

/// What a statement returns of the body of the event `e`: a zero and the body if it has up to
/// `most` bytes, and otherwise a one and its size in four bytes.
///
/// One value, so that a read can ask for it in a subquery and only where the node does not hold the
/// body already. Two columns need a join, which runs for every event: with 200 events whose bodies
/// are held, that takes 0.096 ms in place of 0.081.
fn body_up_to(most: impl std::fmt::Display) -> String {
    format!(
        "CASE WHEN octet_length(e.body) <= {most} THEN '\\x00'::bytea || e.body \
         ELSE '\\x01'::bytea || int4send(octet_length(e.body)) END"
    )
}

/// The [`body_up_to`] what comes along with its event.
fn body() -> String {
    body_up_to(SENT_ALONG)
}

/// Reads what [`body_up_to`] made of a body, or that a statement did not ask for it.
fn body_in(value: Option<&[u8]>) -> Body {
    match value {
        None => Body::Missing,
        Some([0, body @ ..]) => Body::Read(body.to_vec()),
        Some([_, size @ ..]) => Body::LeftOut(size.iter().fold(0, |size, byte| size << 8 | usize::from(*byte))),
        Some([]) => Body::LeftOut(0),
    }
}

/// Reads the event in the first columns of `row`: its position, what [`body_up_to`] made of its
/// body, and with `tags` its tags, from the column `tags` on. A row may hold none.
fn found(row: &PgRow, tags: Option<usize>) -> Result<Option<Found>> {
    let Some(position) = row.try_get::<Option<i64>, _>(0)? else {
        return Ok(None);
    };
    Ok(Some(Found {
        position,
        body: body_in(row.try_get(1)?),
        tags: tags.map(|column| tags_of(row, column)).transpose()?,
    }))
}

/// Where the tags are in a row of [`push_read`].
const TAGS_AT: usize = 3;

/// Builds the query for the events in `range` that match `criteria`, in order, with the
/// identifier of their context, and their tags if `tags` is set.
fn read_query<'a>(context: &'a str, range: Range, criteria: &[Criterion], tags: bool) -> QueryBuilder<'a, Pg> {
    let mut query = QueryBuilder::new("");
    push_read(&mut query, ContextRef::Named(context), range, criteria, tags);
    query
}

/// Appends the query of [`read_query`] to `query`.
fn push_read<'a>(
    query: &mut QueryBuilder<'a, Pg>,
    context: ContextRef<'a>,
    range: Range,
    criteria: &[Criterion],
    tags: bool,
) {
    let mut columns = format!("e.sequence, {}, e.context_id", body());
    if tags {
        columns = format!("{columns}, {TAGS}");
    }
    let limit = range.limit.unwrap_or(i64::MAX);
    if selects_everything(criteria) {
        query.push(format!("SELECT {columns} FROM dcb_events e WHERE e.context_id = "));
        push_id(query, context);
        push_bounds(query, "e", range);
        query
            .push(format!(" ORDER BY e.sequence{} LIMIT ", order(range)))
            .push_bind(limit);
    } else {
        // The matches are found first and kept apart, so that the events are looked up
        // by the few sequences found and never walked in order in search of them. Each is
        // looked up in a subquery of its own, which `LIMIT` keeps PostgreSQL from turning into
        // a join: it may keep the plan it makes while the table is still empty, and a join
        // planned then reads every event of the context for each match.
        query.push("WITH matches AS MATERIALIZED (SELECT u.sequence FROM (");
        for (index, criterion) in criteria.iter().enumerate() {
            if index > 0 {
                query.push(" UNION ");
            }
            push_matches(query, context, criterion, range);
        }
        query
            .push(format!(") u ORDER BY u.sequence{} LIMIT ", order(range)))
            .push_bind(limit)
            .push(format!(
                ") SELECT e.* FROM matches m CROSS JOIN LATERAL \
                 (SELECT {columns} FROM dcb_events e WHERE e.context_id = "
            ));
        push_id(query, context);
        query.push(format!(
            " AND e.sequence = m.sequence LIMIT 1) e ORDER BY e.sequence{}",
            order(range)
        ));
    }
}

/// Appends a query for the positions in `range` that match `criteria`, in order, each with
/// its [`body`] if it lies at or after `bodies_from` and with null otherwise.
///
/// The body is looked up per position in a subquery of its own, as [`push_read`] does and for
/// the same reason.
fn push_positions<'a>(
    query: &mut QueryBuilder<'a, Pg>,
    context: ContextRef<'a>,
    range: Range,
    criteria: &[Criterion],
    bodies_from: i64,
) {
    query.push("WITH matches AS MATERIALIZED (SELECT u.sequence FROM (");
    for (index, criterion) in criteria.iter().enumerate() {
        if index > 0 {
            query.push(" UNION ");
        }
        push_matches(query, context, criterion, range);
    }
    query
        .push(format!(") u ORDER BY u.sequence{} LIMIT ", order(range)))
        .push_bind(range.limit.unwrap_or(i64::MAX))
        .push(") SELECT m.sequence, CASE WHEN m.sequence >= ")
        .push_bind(bodies_from)
        .push(format!(
            " THEN (SELECT {} FROM dcb_events e WHERE e.context_id = ",
            body()
        ));
    push_id(query, context);
    query.push(" AND e.sequence = m.sequence LIMIT 1) END AS body FROM matches m");
}

impl Postgres {
    /// Makes a page of `rows`, which a query of [`push_read`] for up to `limit` events of
    /// `context` returned.
    async fn page(&self, context: &str, rows: Vec<PgRow>, limit: i64, tags: bool) -> Result<EventPage> {
        let of: Option<i64> = rows.first().map(|row| row.try_get(2)).transpose()?.flatten();
        let events = rows.iter().map(|row| found(row, tags.then_some(TAGS_AT)));
        let events = events.filter_map(Result::transpose).collect::<Result<_>>()?;
        drop(rows);
        let mut draft = Draft::of(events, limit);
        if let Some(of) = of {
            complete(&self.reads, of, &mut draft).await?;
        }
        whole(context, draft)
    }

    /// What [`Events::read_dcb_head_and_events`] returns without tags, with the bodies this
    /// node holds left out of the database's answer.
    ///
    /// The database decides which events match, as in every read, and where the head is, in
    /// one statement. It sends the bodies of the matches from the position up to which the
    /// same criteria were read before; the others are in memory ([`crate::histories`]). Of a
    /// body above [`SENT_ALONG`] it sends the size only. Those of them that fit into the page, and
    /// a body that is not in memory after all, as when its event was given the tag since, are read
    /// by their positions ([`complete`]).
    async fn read_head_and_held(
        &self,
        context: &str,
        range: Range,
        criteria: &[Criterion],
    ) -> Result<(i64, EventPage)> {
        let mut reading = self.histories.begin(context, criteria, range.from);
        let mut query = QueryBuilder::new("WITH head AS (SELECT id, next_token, revision FROM contexts WHERE name = ");
        query
            .push_bind(context)
            .push(") SELECT r.*, head.next_token, head.id, head.revision FROM head LEFT JOIN LATERAL (");
        push_positions(&mut query, ContextRef::Head, range, criteria, reading.bodies_from());
        query.push(") r ON true ORDER BY r.sequence");
        let answer = query.build().fetch_all(&self.reads).await?;
        let Some(first) = answer.first() else {
            return Err(crate::Error::UnknownContext(context.to_owned()));
        };
        let (head, id, revision): (i64, i64, i64) = (first.try_get(2)?, first.try_get(3)?, first.try_get(4)?);

        // A context without a match answers with one row that holds its head alone.
        let events = answer.iter().map(|row| found(row, None)).filter_map(Result::transpose);
        let events = events.collect::<Result<_>>()?;
        drop(answer);
        let mut draft = Draft::of(events, range.limit.unwrap_or(i64::MAX));
        reading.resolve((id, revision), &mut draft.found);
        complete(&self.reads, id, &mut draft).await?;
        let page = whole(context, draft)?;
        reading.finish(head, &page);
        Ok((head, page))
    }
}

/// Ends `draft` by its size, and reads the bodies it is still without. Its events are of the
/// context with the identifier `of`, never of one that was made anew under its name since.
async fn complete(reads: &Connections, of: i64, draft: &mut Draft) -> Result<()> {
    let missing = draft.missing();
    if !missing.is_empty() {
        draft.fill(bodies(reads, of, &missing, SENT_ALONG).await?);
    }
    draft.cut();
    let left_out = draft.left_out();
    if !left_out.is_empty() {
        draft.fill(bodies(reads, of, &left_out, usize::MAX).await?);
    }
    Ok(())
}

/// Reads the bodies of up to `size` bytes of the events at `positions`, and the sizes of
/// larger ones. Each is looked up by itself, as [`push_read`] does and for the same reason.
async fn bodies(reads: &Connections, of: i64, positions: &[i64], size: usize) -> Result<Vec<(i64, Body)>> {
    let query = format!(
        "SELECT p.sequence, (SELECT {} FROM dcb_events e \
                             WHERE e.context_id = $1 AND e.sequence = p.sequence LIMIT 1) \
         FROM UNNEST($2) p (sequence)",
        body_up_to("$3")
    );
    let rows = sqlx::query(&query)
        .bind(of)
        .bind(positions)
        .bind(i32::try_from(size).unwrap_or(i32::MAX))
        .fetch_all(reads)
        .await?;
    let events = rows.iter().map(|row| found(row, None)).filter_map(Result::transpose);
    events
        .map(|event| event.map(|event| (event.position, event.body)))
        .collect()
}

/// The page `draft` came to, whose bodies are all read. An event that matched a moment ago and is
/// gone went with `context`, which was deleted in between.
fn whole(context: &str, draft: Draft) -> Result<EventPage> {
    let page = draft.page();
    page.ok_or_else(|| crate::Error::UnknownContext(context.to_owned()))
}

#[async_trait]
impl Events for Postgres {
    fn rows_hold_tags(&self) -> bool {
        true
    }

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
        let rows = read_query(context, range, criteria, tags)
            .build()
            .fetch_all(&self.reads)
            .await?;
        self.page(context, rows, limit, tags).await
    }

    /// One query, so the events are exactly those below the position it returns: in one
    /// snapshot, every visible event is below the visible position, which moves in the
    /// transaction that stores the events.
    async fn read_dcb_head_and_events(
        &self,
        context: &str,
        from: i64,
        criteria: &[Criterion],
        limit: i64,
        tags: bool,
    ) -> Result<(i64, EventPage)> {
        let range = Range {
            from,
            before: None,
            limit: Some(limit),
            newest_first: false,
        };
        // Reads with tags and reads of everything are those of streams and listings, which
        // read each event once: keeping their bodies would push out the histories read again.
        if self.histories.enabled() && !tags && !selects_everything(criteria) {
            return self.read_head_and_held(context, range, criteria).await;
        }
        // The context is looked up once, by `head`, and the read refers to it there: its row
        // is rewritten by every append, and each look at it walks the versions since vacuum.
        let mut query = QueryBuilder::new("WITH head AS (SELECT id, next_token FROM contexts WHERE name = ");
        query
            .push_bind(context)
            .push(") SELECT r.*, head.next_token FROM head LEFT JOIN LATERAL (");
        push_read(&mut query, ContextRef::Head, range, criteria, tags);
        query.push(") r ON true ORDER BY r.sequence");
        let rows = query.build().fetch_all(&self.reads).await?;
        let head = match rows.first() {
            Some(row) => row.try_get("next_token")?,
            None => return Err(crate::Error::UnknownContext(context.to_owned())),
        };
        Ok((head, self.page(context, rows, limit, tags).await?))
    }

    /// In one statement, so that the context, its history, its head and the events are those of
    /// one moment.
    ///
    /// Planned once, as it is made for each append, where planning it anew costs several times what
    /// running it does.
    async fn read_dcb_page(&self, context: &str, from: Option<i64>, limit: i64) -> Result<Page> {
        let query = format!(
            "WITH head AS (SELECT id, revision, next_token FROM contexts WHERE name = $1) \
             SELECT r.*, head.id, head.revision, head.next_token FROM head LEFT JOIN LATERAL ( \
                 SELECT e.sequence, {body}, {TAGS}, e.timestamp, e.name \
                 FROM dcb_events e WHERE e.context_id = head.id AND e.sequence >= $2 \
                 ORDER BY e.sequence LIMIT $3 \
             ) r ON true ORDER BY r.sequence",
            body = body()
        );
        let rows = sqlx::query(&query)
            .bind(context)
            .bind(from.unwrap_or(i64::MAX))
            .bind(if from.is_some() { limit } else { 0 })
            .fetch_all(&self.follow_pool)
            .await?;
        let Some(first) = rows.first() else {
            return Err(crate::Error::UnknownContext(context.to_owned()));
        };
        let (of, head) = ((first.try_get(6)?, first.try_get(7)?), first.try_get(8)?);
        let (mut events, mut rest) = (Vec::with_capacity(rows.len()), Vec::with_capacity(rows.len()));
        for row in &rows {
            // Without events one row holds the head.
            if let Some(event) = found(row, Some(2))? {
                events.push(event);
                rest.push((row.try_get(4)?, row.try_get(5)?));
            }
        }
        drop(rows);
        let mut draft = Draft::of(events, limit);
        complete(&self.follow_pool, of.0, &mut draft).await?;
        Ok(Page::of(of, head, whole(context, draft)?, rest))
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
        let rows = read_query(context, range, criteria, tags)
            .build()
            .fetch_all(&self.reads)
            .await?;
        self.page(context, rows, limit, tags).await
    }

    async fn dcb_tags_of(&self, context: &str, sequences: &[i64]) -> Result<Vec<(i64, Tag)>> {
        let rows = sqlx::query(
            "SELECT sequence, tag_keys, tag_values FROM dcb_events WHERE context_id = (SELECT id FROM contexts WHERE name = $1) AND sequence = ANY($2) \
             ORDER BY sequence",
        )
        .bind(context)
        .bind(sequences)
        .fetch_all(&self.reads)
        .await?;
        let mut tags = Vec::new();
        for row in &rows {
            let sequence: i64 = row.try_get(0)?;
            tags.extend(tags_of(row, 1)?.into_iter().map(|tag| (sequence, tag)));
        }
        Ok(tags)
    }

    async fn dcb_sequence_at(&self, context: &str, timestamp: i64) -> Result<i64> {
        let head = self.next_position(context).await?;
        let newest: Option<i64> = sqlx::query_scalar(
            "SELECT MAX(timestamp) FROM dcb_events WHERE context_id = (SELECT id FROM contexts WHERE name = $1)",
        )
        .bind(context)
        .fetch_one(&self.reads)
        .await?;
        if newest.is_none_or(|newest| timestamp >= newest) {
            return Ok(head);
        }
        let found: Option<i64> = sqlx::query_scalar(
            "SELECT sequence FROM dcb_events WHERE context_id = (SELECT id FROM contexts WHERE name = $1) AND timestamp <= $2 \
             ORDER BY timestamp DESC, sequence DESC LIMIT 1",
        )
        .bind(context)
        .bind(timestamp)
        .fetch_optional(&self.reads)
        .await?;
        Ok(found.unwrap_or(0))
    }

    async fn dcb_tags(&self, context: &str, sequence: i64) -> Result<Vec<Tag>> {
        let row = sqlx::query("SELECT tag_keys, tag_values FROM dcb_events WHERE context_id = (SELECT id FROM contexts WHERE name = $1) AND sequence = $2")
            .bind(context)
            .bind(sequence)
            .fetch_optional(&self.reads)
            .await?;
        let Some(row) = row else { return Ok(Vec::new()) };
        let mut tags = tags_of(&row, 0)?;
        // An event holds its tags oldest first.
        tags.reverse();
        Ok(tags)
    }

    async fn add_dcb_tags(&self, context: &str, epoch: Option<i64>, sequence: i64, tags: &[Tag]) -> Result<()> {
        // Known before it is written, so that no append decided meanwhile goes without it.
        self.known.tagged(context, sequence, tags);
        let keys: Vec<&[u8]> = tags.iter().map(|tag| tag.key.as_slice()).collect();
        let values: Vec<&[u8]> = tags.iter().map(|tag| tag.value.as_slice()).collect();
        // The event takes the tags it does not hold yet, each once, after those it holds, in
        // the order given.
        let term = sqlx::query(&format!(
            "{FENCED}, tagged AS ( \
                 UPDATE dcb_events e SET (tag_keys, tag_values) = ( \
                     SELECT e.tag_keys || COALESCE(array_agg(n.key ORDER BY n.o), '{{}}'), \
                            e.tag_values || COALESCE(array_agg(n.value ORDER BY n.o), '{{}}') \
                     FROM (SELECT DISTINCT ON (u.key, u.value) u.key, u.value, u.o \
                           FROM UNNEST($4::bytea[], $5::bytea[]) WITH ORDINALITY u (key, value, o) \
                           WHERE NOT EXISTS (SELECT 1 FROM UNNEST(e.tag_keys, e.tag_values) h (key, value) \
                                             WHERE h.key = u.key AND h.value = u.value) \
                           ORDER BY u.key, u.value, u.o) n) \
                 FROM fenced WHERE e.context_id = (SELECT id FROM term) AND e.sequence = $3 \
                 RETURNING e.context_id \
             ), written AS ( \
                 INSERT INTO dcb_tags (context_id, sequence, key, value) \
                 SELECT tagged.context_id, $3, added.* FROM tagged, UNNEST($4::bytea[], $5::bytea[]) AS added \
                 ON CONFLICT DO NOTHING \
             ) \
             SELECT leader_epoch, EXISTS (SELECT 1 FROM tagged), \
                    (SELECT pg_notify($6, $3 || ':' || $1) FROM tagged) FROM term"
        ))
        .bind(context)
        .bind(epoch)
        .bind(sequence)
        .bind(&keys)
        .bind(&values)
        .bind(TAGGED_CHANNEL)
        .fetch_optional(&self.pool)
        .await?;
        let tagged = match &term {
            Some(row) => row.try_get::<bool, _>(1)?,
            None => false,
        };
        check_term(term, context, epoch)?;
        if !tagged && !tags.is_empty() {
            return Err(crate::Error::Database(crate::DatabaseError::message(&format!(
                "there is no event {sequence} in context {context} to tag"
            ))));
        }
        Ok(())
    }

    async fn remove_dcb_tags(&self, context: &str, epoch: Option<i64>, sequence: i64, tags: &[Tag]) -> Result<()> {
        let keys: Vec<&[u8]> = tags.iter().map(|tag| tag.key.as_slice()).collect();
        let values: Vec<&[u8]> = tags.iter().map(|tag| tag.value.as_slice()).collect();
        let term = sqlx::query(&format!(
            "{FENCED}, untagged AS ( \
                 UPDATE dcb_events e SET (tag_keys, tag_values) = ( \
                     SELECT COALESCE(array_agg(h.key ORDER BY h.o), '{{}}'), \
                            COALESCE(array_agg(h.value ORDER BY h.o), '{{}}') \
                     FROM UNNEST(e.tag_keys, e.tag_values) WITH ORDINALITY h (key, value, o) \
                     WHERE NOT EXISTS (SELECT 1 FROM UNNEST($4::bytea[], $5::bytea[]) r (key, value) \
                                       WHERE r.key = h.key AND r.value = h.value)) \
                 FROM fenced WHERE e.context_id = (SELECT id FROM term) AND e.sequence = $3 \
                 RETURNING e.context_id \
             ), removed AS ( \
                 DELETE FROM dcb_tags WHERE context_id = (SELECT id FROM term) AND sequence = $3 AND EXISTS (SELECT 1 FROM fenced) \
                 AND (key, value) IN (SELECT * FROM UNNEST($4::bytea[], $5::bytea[])) \
             ) \
             SELECT leader_epoch, (SELECT pg_notify($6, $3 || ':' || $1) FROM untagged) FROM term"
        ))
        .bind(context)
        .bind(epoch)
        .bind(sequence)
        .bind(&keys)
        .bind(&values)
        .bind(TAGGED_CHANNEL)
        .fetch_optional(&self.pool)
        .await?;
        check_term(term, context, epoch)
    }
}

#[async_trait]
impl Snapshots for Postgres {
    async fn add_dcb_snapshot(
        &self,
        context: &str,
        epoch: Option<i64>,
        key: &[u8],
        sequence: i64,
        prune: bool,
        body: &[u8],
    ) -> Result<()> {
        let term = sqlx::query(&format!(
            "{FENCED}, stored AS ( \
                 INSERT INTO dcb_snapshots (context_id, key, sequence, body) SELECT term.id, $3, $4, $5 FROM fenced, term \
                 ON CONFLICT (context_id, key, sequence) DO UPDATE SET body = EXCLUDED.body \
             ), pruned AS ( \
                 DELETE FROM dcb_snapshots WHERE $6 AND context_id = (SELECT id FROM term) AND key = $3 AND sequence < $4 \
                 AND EXISTS (SELECT 1 FROM fenced) \
             ) \
             SELECT leader_epoch FROM term"
        ))
        .bind(context)
        .bind(epoch)
        .bind(key)
        .bind(sequence)
        .bind(body)
        .bind(prune)
        .fetch_optional(&self.pool)
        .await?;
        check_term(term, context, epoch)
    }

    async fn delete_dcb_snapshots(&self, context: &str, epoch: Option<i64>, key: &[u8], before: i64) -> Result<()> {
        let term = sqlx::query(&format!(
            "{FENCED}, removed AS ( \
                 DELETE FROM dcb_snapshots WHERE context_id = (SELECT id FROM term) AND key = $3 AND sequence < $4 \
                 AND EXISTS (SELECT 1 FROM fenced) \
             ) \
             SELECT leader_epoch FROM term"
        ))
        .bind(context)
        .bind(epoch)
        .bind(key)
        .bind(before)
        .fetch_optional(&self.pool)
        .await?;
        check_term(term, context, epoch)
    }

    async fn dcb_snapshots(
        &self,
        context: &str,
        key: &[u8],
        from: i64,
        before: i64,
        limit: i64,
    ) -> Result<Vec<Stored>> {
        let rows = sqlx::query(
            "SELECT sequence, body FROM dcb_snapshots \
             WHERE context_id = (SELECT id FROM contexts WHERE name = $1) AND key = $2 AND sequence >= $3 AND sequence < $4 ORDER BY sequence DESC LIMIT $5",
        )
        .bind(context)
        .bind(key)
        .bind(from)
        .bind(before)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        stored(&rows)
    }

    async fn all_dcb_snapshots(
        &self,
        context: &str,
        after: Option<(&[u8], i64)>,
        limit: i64,
    ) -> Result<Vec<(Vec<u8>, Stored)>> {
        let (key, sequence) = after.unwrap_or((&[], 0));
        let rows = sqlx::query(
            "SELECT key, sequence, body FROM dcb_snapshots \
             WHERE context_id = (SELECT id FROM contexts WHERE name = $1) AND ($2 OR (key, sequence) < ($3, $4)) \
             ORDER BY key DESC, sequence DESC LIMIT $5",
        )
        .bind(context)
        .bind(after.is_none())
        .bind(key)
        .bind(sequence)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok((
                    row.try_get(0)?,
                    Stored {
                        position: row.try_get(1)?,
                        body: row.try_get(2)?,
                        tags: None,
                    },
                ))
            })
            .collect()
    }

    async fn last_dcb_snapshot(&self, context: &str, key: &[u8]) -> Result<Option<Stored>> {
        let rows = sqlx::query(
            "SELECT sequence, body FROM dcb_snapshots WHERE context_id = (SELECT id FROM contexts WHERE name = $1) AND key = $2 ORDER BY sequence DESC LIMIT 1",
        )
        .bind(context)
        .bind(key)
        .fetch_all(&self.pool)
        .await?;
        Ok(stored(&rows)?.pop())
    }
}

#[cfg(test)]
mod tests {
    use super::push_matches;
    use crate::dcb::{Criterion, Range, Tag};
    use sqlx::{Execute, QueryBuilder};

    fn tag(key: &str, value: &str) -> Tag {
        Tag {
            key: key.as_bytes().to_vec(),
            value: value.as_bytes().to_vec(),
        }
    }

    fn matches(criterion: &Criterion, range: Range) -> String {
        let mut query = QueryBuilder::new("");
        push_matches(&mut query, super::ContextRef::Named("c"), criterion, range);
        query.build().sql().to_owned()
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
            names: vec!["n".to_owned()],
            tags: vec![tag("k", "v"), tag("l", "w")],
        };
        let sql = matches(&criterion, PAGE);
        assert!(
            sql.starts_with(
                "(SELECT t.sequence FROM dcb_tags t WHERE t.context_id = (SELECT id FROM contexts WHERE name = $1) AND t.key = $2 AND t.value = $3 \
                 AND t.sequence >= $4 AND t.sequence < $5 AND (SELECT true FROM dcb_tags o"
            ),
            "{sql}"
        );
        assert!(sql.contains("o.key = $6 AND o.value = $7 LIMIT 1)"), "{sql}");
        assert!(
            sql.ends_with("n.name = ANY($8) LIMIT 1) ORDER BY t.sequence LIMIT $9)"),
            "{sql}"
        );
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
            matches(&criterion, unbounded),
            "(SELECT n.sequence FROM dcb_events n WHERE n.context_id = (SELECT id FROM contexts WHERE name = $1) AND n.name = ANY($2) AND n.sequence >= $3)"
        );
    }
}

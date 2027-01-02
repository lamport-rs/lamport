//! Appends on PostgreSQL: one transaction for the appends that wait together.
//!
//! The transaction locks the row of the context, which orders the appends of all nodes. Other appends to the context
//! wait for each of its round trips, so it is a single statement that commits by itself. That statement decides only
//! whether all appends can be stored. If not, or if they are too many, a transaction of several statements decides
//! each of them.

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use sqlx::postgres::PgArguments;
use sqlx::{Arguments as _, Postgres as Pg, QueryBuilder, Row as _};

use crate::append::{self, Batch, Decision, Failure, Link, Written, decide, written};
use crate::postgres::connections::{Connections, Session};
use crate::postgres::events::{ContextRef, push_context, push_violated, violated};
use crate::{Append, Appended, Condition, Durability, Error, NewEvent, Result};

/// Number of bytes that reach the database per second at least.
const SLOWEST_TRANSFER: usize = 1 << 20;

/// Number of events that one statement stores at most.
///
/// The statement cuts the tags of each event out of the array of all tags, and PostgreSQL walks the array from its
/// start each time. So the time for a statement grows with the square of the number of events.
const STATEMENT_EVENTS: usize = 1000;

/// Number of criteria and tags that a statement with events checks at most. Each takes up to three parameters, and a
/// statement can have 65,535.
const STATEMENT_TERMS: usize = 4096;

/// Writes appends to PostgreSQL.
#[derive(Debug)]
pub(super) struct Writer {
    pub(super) pool: Connections,
    pub(super) durability: Durability,
}

impl Writer {
    /// Writes `appends` in one statement, and returns their outcomes. Returns `None` if that stored nothing, and
    /// [`Writer::write_locked`] has to decide.
    async fn write_at_once(
        &self,
        context: &str,
        appends: &[&Append],
    ) -> std::result::Result<Option<Vec<Written>>, Failure> {
        let conditions = append::conditions(appends);
        let events: usize = appends.iter().map(|append| append.events.len()).sum();
        let terms = conditions.iter().flat_map(|condition| &condition.criteria);
        let terms: usize = terms.map(|criterion| 1 + criterion.tags.len()).sum();
        if events == 0 || events > STATEMENT_EVENTS || terms > STATEMENT_TERMS {
            return Ok(None);
        }
        // Only the statement learns the head. The appends are decided as if it were the highest position of a
        // condition, and the statement requires that the head is not below it. Each condition then covers all events
        // of the appends before it, as it does at any higher head.
        let assumed = conditions.iter().map(|condition| condition.position).max().unwrap_or(0);
        if assumed.checked_add(count(events)).is_none() {
            return Ok(None);
        }
        let unviolated = vec![false; conditions.len()];
        let decision = decide(assumed, HashMap::new(), unviolated, appends);
        let target = Target::Unlocked {
            context,
            least_head: assumed,
            conditions,
            write_ids: append::write_ids(appends),
            durability: self.durability,
        };
        let mut connection = self.pool.acquire().await.map_err(without_connection)?;
        let stored = store_events(&mut connection, target, &decision.accepted, &decision.receipts).await;
        let Some((id, head)) = stored.map_err(while_committing)? else {
            return Ok(None);
        };
        let moved = |outcome: Result<Appended>| {
            outcome.map(|appended| Appended {
                first: appended.first - assumed + head,
                next: appended.next - assumed + head,
            })
        };
        let outcomes = decision.outcomes.into_iter().map(moved).collect();
        Ok(Some(written((id, head), outcomes)))
    }

    /// Writes `appends` in a transaction that locks the context first.
    async fn write_locked(&self, context: &str, appends: &[&Append]) -> std::result::Result<Vec<Written>, Failure> {
        let mut tx = self.pool.begin().await.map_err(without_connection)?;
        let events = appends.iter().flat_map(|append| &append.events);
        allow_transfer(&mut tx, events.map(NewEvent::size).sum())
            .await
            .map_err(before_commit)?;
        let locked = lock(&mut tx, context, self.durability).await.map_err(before_commit)?;
        let Some((id, head)) = locked else {
            let missing = |_| Err(Error::ContextMissing(context.to_owned()));
            return Ok(written((0, 0), appends.iter().map(missing).collect()));
        };
        // Read under the lock: an append that was under way when it was repeated is stored by now, or finds the
        // repetition stored.
        let receipts = receipts(&mut tx, id, &append::write_ids(appends))
            .await
            .map_err(before_commit)?;
        let violated = violated(&mut tx, id, &append::conditions(appends))
            .await
            .map_err(before_commit)?;
        let decision = decide(head, receipts, violated, appends);
        if !decision.accepted.is_empty() {
            store(&mut tx, id, &decision).await.map_err(before_commit)?;
            tx.commit().await.map_err(|error| Failure::Commit(error.into()))?;
        }
        Ok(written((id, head), decision.outcomes))
    }
}

#[async_trait]
impl Batch for Writer {
    async fn write_together(&self, context: &str, appends: &[&Append]) -> std::result::Result<Vec<Written>, Failure> {
        if let Some(outcomes) = self.write_at_once(context, appends).await? {
            return Ok(outcomes);
        }
        self.write_locked(context, appends).await
    }
}

/// Gives the transaction the time to send `bytes` over a slow network. PostgreSQL otherwise ends a transaction that is
/// idle for 5 seconds, and it is idle while its next statement arrives. Costs a round trip, unless `bytes` are few.
async fn allow_transfer(tx: &mut Session, bytes: usize) -> sqlx::Result<()> {
    let seconds = bytes / SLOWEST_TRANSFER;
    if seconds == 0 {
        return Ok(());
    }
    sqlx::query("SELECT set_config('idle_in_transaction_session_timeout', $1, true)")
        .bind((5000 + 1000 * seconds).to_string())
        .execute(tx)
        .await?;
    Ok(())
}

/// Locks the row of the context against other appends and a deletion, until the transaction ends. Returns the
/// identifier and the head of the context, if it exists.
///
/// The same statement sets the durability, for this transaction only, which saves a round trip.
async fn lock(tx: &mut Session, context: &str, durability: Durability) -> sqlx::Result<Option<(i64, i64)>> {
    let statement = match durability {
        Durability::Flushed => "SELECT id, next_position FROM contexts WHERE name = $1 FOR NO KEY UPDATE",
        Durability::Deferred => {
            "SELECT id, next_position, set_config('synchronous_commit', 'off', true) \
             FROM contexts WHERE name = $1 FOR NO KEY UPDATE"
        }
    };
    let row = sqlx::query(statement).bind(context).fetch_optional(tx).await?;
    row.map(|row| Ok((row.try_get(0)?, row.try_get(1)?))).transpose()
}

/// Reads the positions of earlier appends under `write_ids`.
async fn receipts(tx: &mut Session, context: i64, write_ids: &[&str]) -> sqlx::Result<HashMap<String, Appended>> {
    if write_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = sqlx::query(
        "SELECT write_id, first_position, next_position FROM append_receipts \
         WHERE context_id = $1 AND write_id = ANY($2)",
    )
    .bind(context)
    .bind(write_ids)
    .fetch_all(tx)
    .await?;
    rows.iter()
        .map(|row| {
            let appended = Appended {
                first: row.try_get(1)?,
                next: row.try_get(2)?,
            };
            Ok((row.try_get(0)?, appended))
        })
        .collect()
}

/// Stores the accepted events with their tags and receipts, and moves the head. Takes one statement, unless there are
/// more than [`STATEMENT_EVENTS`].
async fn store(tx: &mut Session, context: i64, decision: &Decision<'_>) -> sqlx::Result<()> {
    let mut receipts = decision.receipts.as_slice();
    for events in decision.accepted.chunks(STATEMENT_EVENTS) {
        store_events(tx, Target::Locked(context), events, std::mem::take(&mut receipts)).await?;
    }
    Ok(())
}

/// The context that a statement stores events in.
#[derive(Debug)]
enum Target<'a> {
    /// The one with this identifier, which the transaction has locked.
    Locked(i64),
    /// The one with the name `context`, if the statement can store all appends. The statement is a transaction of its
    /// own.
    Unlocked {
        context: &'a str,
        /// The head is at this position at least.
        least_head: i64,
        /// No stored event violates one of these.
        conditions: Vec<&'a Condition>,
        /// None of these has a receipt.
        write_ids: Vec<&'a str>,
        durability: Durability,
    },
}

/// Appends the update that moves the head of `target` by `events`, as `moved`, which has no row if nothing is stored.
///
/// A statement sees what was committed before it began. If it then waits for the lock of another append, PostgreSQL
/// checks the row of the context again, but not what the other append stored. So the head must still be the one that
/// the statement saw at first: each append that stores an event or a receipt moves it.
fn push_moved<'a>(query: &mut QueryBuilder<'a, Pg>, target: &Target<'a>, events: i64) {
    let moved = "moved AS (UPDATE contexts c SET next_position = c.next_position + ";
    match target {
        Target::Locked(id) => {
            query.push("WITH ").push(moved).push_bind(events);
            query.push(" WHERE c.id = ").push_bind(*id);
        }
        Target::Unlocked {
            context,
            least_head,
            conditions,
            write_ids,
            ..
        } => {
            query
                .push("WITH head AS (SELECT id, next_position FROM contexts WHERE name = ")
                .push_bind(*context)
                .push("), ")
                .push(moved)
                .push_bind(events)
                .push(" FROM head WHERE c.id = head.id AND c.next_position = head.next_position AND c.name = ")
                .push_bind(*context)
                .push(" AND c.next_position >= ")
                .push_bind(*least_head);
            if !write_ids.is_empty() {
                query.push(" AND NOT EXISTS (SELECT 1 FROM append_receipts r WHERE r.context_id = ");
                push_context(query, ContextRef::Head);
                query
                    .push(" AND r.write_id = ANY(")
                    .push_bind(write_ids.clone())
                    .push("))");
            }
            for condition in conditions {
                query.push(" AND NOT ");
                push_violated(query, ContextRef::Head, condition);
            }
        }
    }
    query
        .push(" RETURNING c.id, c.next_position - ")
        .push_bind(events)
        .push(" AS position)");
}

/// Stores `events` with their tags, and `receipts`, and moves the head of `target`, in one statement. Returns the
/// identifier of the context and its head before that, or `None` if nothing was stored.
///
/// The positions of `events` and `receipts` count from the one of the first event.
async fn store_events<'a>(
    session: &mut Session,
    target: Target<'a>,
    events: &[(i64, &'a NewEvent)],
    receipts: &[(&'a str, Appended)],
) -> sqlx::Result<Option<(i64, i64)>> {
    let first = events.first().map_or(0, |(position, _)| *position);
    let (mut positions, mut timestamps, mut names, mut bodies) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut tag_positions, mut tag_keys, mut tag_values) = (Vec::new(), Vec::new(), Vec::new());
    // Where the tags of each event are in the arrays of all tags, from first to last, counted from one. For an event
    // without tags, the last is before the first.
    let (mut first_tags, mut last_tags) = (Vec::new(), Vec::new());
    for (position, event) in events {
        positions.push(*position - first);
        timestamps.push(event.timestamp);
        names.push(event.name.as_str());
        bodies.push(event.body.as_slice());
        first_tags.push(array_index(tag_keys.len() + 1));
        let mut stored = HashSet::with_capacity(event.tags.len());
        for tag in &event.tags {
            if !stored.insert(tag) {
                continue;
            }
            tag_positions.push(*position - first);
            tag_keys.push(tag.key.as_slice());
            tag_values.push(tag.value.as_slice());
        }
        last_tags.push(array_index(tag_keys.len()));
    }
    // The tags are in two parts of the statement, which refer to them by these numbers.
    let mut arguments = PgArguments::default();
    arguments.add(tag_keys).map_err(sqlx::Error::Encode)?;
    arguments.add(tag_values).map_err(sqlx::Error::Encode)?;
    let mut query = QueryBuilder::with_arguments("", arguments);
    push_moved(&mut query, &target, count(events.len()));
    query
        .push(
            ", new_events AS ( \
                 INSERT INTO events (context_id, position, timestamp, name, body, tag_keys, tag_values) \
                 SELECT moved.id, moved.position + u.position, u.timestamp, u.name, u.body, \
                        ($1::bytea[])[u.first:u.last], ($2::bytea[])[u.first:u.last] \
                 FROM moved, UNNEST(",
        )
        .push_bind(positions)
        .push("::bigint[], ")
        .push_bind(timestamps)
        .push("::bigint[], ")
        .push_bind(names)
        .push("::text[], ")
        .push_bind(bodies)
        .push("::bytea[], ")
        .push_bind(first_tags)
        .push("::int[], ")
        .push_bind(last_tags)
        .push(
            "::int[]) u (position, timestamp, name, body, first, last) \
             ), new_tags AS ( \
                 INSERT INTO event_tags (context_id, position, key, value) \
                 SELECT moved.id, moved.position + u.position, u.key, u.value FROM moved, UNNEST(",
        )
        .push_bind(tag_positions)
        .push("::bigint[], $1::bytea[], $2::bytea[]) u (position, key, value))");
    if !receipts.is_empty() {
        let write_ids: Vec<&str> = receipts.iter().map(|(id, _)| *id).collect();
        let firsts: Vec<i64> = receipts.iter().map(|(_, appended)| appended.first - first).collect();
        let nexts: Vec<i64> = receipts.iter().map(|(_, appended)| appended.next - first).collect();
        query
            .push(
                ", new_receipts AS ( \
                     INSERT INTO append_receipts (context_id, write_id, first_position, next_position) \
                     SELECT moved.id, u.write_id, moved.position + u.first, moved.position + u.next FROM moved, UNNEST(",
            )
            .push_bind(write_ids)
            .push("::text[], ")
            .push_bind(firsts)
            .push("::bigint[], ")
            .push_bind(nexts)
            .push("::bigint[]) u (write_id, first, next))");
    }
    query.push(" SELECT id, position");
    if let Target::Unlocked {
        durability: Durability::Deferred,
        ..
    } = target
    {
        query.push(", set_config('synchronous_commit', 'off', true)");
    }
    query.push(" FROM moved");
    let moved = query.build().fetch_optional(session).await?;
    moved.map(|row| Ok((row.try_get(0)?, row.try_get(1)?))).transpose()
}

/// The number of events as the database counts them. An append has far fewer than that integer can count.
fn count(events: usize) -> i64 {
    i64::try_from(events).unwrap_or(i64::MAX)
}

/// Converts the index of an array element to the integer that PostgreSQL uses. A statement has far fewer elements than
/// that integer can count.
fn array_index(index: usize) -> i32 {
    i32::try_from(index).unwrap_or(i32::MAX)
}

/// Whether `error` can be caused by one append: its data, a constraint, or a limit of the database.
///
/// The driver refuses a statement with too many parameters before it sends it. Alone, an append within its limits has
/// fewer.
fn is_of_an_append(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Encode(_) | sqlx::Error::Protocol(_) => true,
        sqlx::Error::Database(refused) => refused.code().as_deref().is_some_and(is_data_refused),
        _ => false,
    }
}

/// Whether PostgreSQL refuses a statement with `code` because of its data, a constraint, or a program limit.
fn is_data_refused(code: &str) -> bool {
    ["22", "23", "54"].iter().any(|class| code.starts_with(class))
}

/// The failure of a statement before the commit.
fn before_commit(error: sqlx::Error) -> Failure {
    if is_of_an_append(&error) {
        return Failure::BeforeCommit(error.into());
    }
    Failure::Unavailable {
        error: error.into(),
        link: Link::Up,
    }
}

/// The failure of a statement that commits by itself. Unless PostgreSQL refused it, it can have been carried out
/// before the connection broke.
fn while_committing(error: sqlx::Error) -> Failure {
    let refused = match &error {
        sqlx::Error::Encode(_) => true,
        sqlx::Error::Database(refused) => refused.code().as_deref().is_some_and(is_refused),
        _ => false,
    };
    if refused {
        before_commit(error)
    } else {
        Failure::Commit(error.into())
    }
}

/// Whether PostgreSQL rolled a statement back that failed with `code`: because of its data, the state of the
/// transaction, a deadlock, a lack of resources, an object in use, or a cancellation. A server that stops can fail a
/// statement that it has committed.
fn is_refused(code: &str) -> bool {
    is_data_refused(code) || ["25", "40", "53", "55"].iter().any(|class| code.starts_with(class)) || code == "57014"
}

/// The failure to get a connection for a transaction.
fn without_connection(error: sqlx::Error) -> Failure {
    use std::io::ErrorKind::{BrokenPipe, ConnectionReset, UnexpectedEof};

    let link = match &error {
        sqlx::Error::PoolTimedOut => Link::Down,
        sqlx::Error::Database(_) => Link::Up,
        // The database closed this connection. The next one can be good.
        sqlx::Error::Io(broken) if matches!(broken.kind(), UnexpectedEof | ConnectionReset | BrokenPipe) => Link::Up,
        _ => Link::Lost,
    };
    Failure::Unavailable {
        error: error.into(),
        link,
    }
}

#[cfg(test)]
mod tests {
    use std::io::ErrorKind::{
        BrokenPipe, ConnectionAborted, ConnectionReset, HostUnreachable, TimedOut, UnexpectedEof,
    };

    use sqlx::{Executor as _, Row as _};

    use super::{
        STATEMENT_EVENTS, STATEMENT_TERMS, Writer, allow_transfer, before_commit, is_data_refused, is_refused, lock,
        while_committing, without_connection,
    };
    use crate::append::{Batch as _, Failure, Link, Written};
    use crate::engine::{Contexts as _, Events as _};
    use crate::postgres::{Postgres, sign_in};
    use crate::{
        Append, AppendSettings, Condition, Criterion, Durability, NewEvent, PageQuery, Password, PostgresServer, Tag,
    };

    /// Connects to a database of its own, and creates the contexts `once` and `locked`.
    async fn engine() -> (lamport_testing::Postgres, Postgres) {
        let postgres = lamport_testing::Postgres::start().await;
        let server = PostgresServer {
            host: "127.0.0.1".to_owned(),
            port: postgres.port(),
            password: Password::Fixed(lamport_testing::PASSWORD.to_owned()),
            ..PostgresServer::default()
        };
        let engine = Postgres::connect(&server, AppendSettings::default(), sign_in::RENEWAL);
        let engine = engine.await.unwrap();
        for context in ["once", "locked"] {
            engine.create_context(context).await.unwrap();
        }
        (postgres, engine)
    }

    fn writer(engine: &Postgres) -> Writer {
        Writer {
            pool: engine.pool.for_appends(),
            durability: Durability::Flushed,
        }
    }

    fn tag(value: &str) -> Tag {
        Tag {
            key: b"k".to_vec(),
            value: value.as_bytes().to_vec(),
        }
    }

    /// An append of one event for each of `events`, which has its name and its tag.
    fn plain(events: &[(&str, &str)]) -> Append {
        let event = |(name, value): &(&str, &str)| NewEvent {
            timestamp: 7,
            name: (*name).to_owned(),
            tags: vec![tag(value), tag("all"), tag(value)],
            body: name.as_bytes().to_vec(),
        };
        Append {
            events: events.iter().map(event).collect(),
            ..Append::default()
        }
    }

    fn named(write_id: &str, append: Append) -> Append {
        Append {
            write_id: Some(write_id.to_owned()),
            ..append
        }
    }

    /// `append`, unless an event from `position` on has one of `names`, if there are any, and the tag `value`.
    fn unless(position: i64, names: &[&str], value: &str, append: Append) -> Append {
        let criterion = Criterion {
            names: names.iter().map(|name| (*name).to_owned()).collect(),
            tags: vec![tag(value), tag("all")],
        };
        Append {
            condition: Some(Condition {
                position,
                criteria: vec![criterion],
            }),
            ..append
        }
    }

    async fn stored(engine: &Postgres, context: &str) -> String {
        let query = PageQuery {
            context_id: None,
            criteria: &[],
            from: 0,
            before: None,
            limit: 5000,
            newest_first: false,
        };
        let page = engine.read(context, query).await.unwrap();
        format!("{} {:?}", page.head, page.events)
    }

    /// What is the same for two contexts, which have different identifiers.
    fn seen(written: &[Written]) -> Vec<String> {
        let one = |one: &Written| format!("{:?} {}", one.outcome, one.stored_in.is_some());
        written.iter().map(one).collect()
    }

    #[tokio::test]
    async fn one_statement_decides_and_stores_as_a_transaction_does() {
        let (_postgres, engine) = engine().await;
        let writer = writer(&engine);
        let everything = Condition {
            position: 4,
            criteria: Vec::new(),
        };
        let batches = [
            vec![plain(&[("a", "1"), ("b", "2")])],
            vec![
                unless(1, &[], "1", plain(&[("c", "1")])),
                // The one before it has such an event.
                unless(1, &[], "1", plain(&[("d", "1")])),
                // The same under other names, which no event has.
                unless(0, &["x", "y"], "1", plain(&[("e", "3")])),
                unless(2, &[], "2", Append::default()),
                named("id", plain(&[("f", "4")])),
                // Repeated while the first one waits.
                named("id", plain(&[("f", "4")])),
                Append::default(),
            ],
            vec![Append {
                condition: Some(Condition {
                    position: 5,
                    ..everything.clone()
                }),
                ..named("other", plain(&[("g", "5")]))
            }],
        ];
        for (round, batch) in batches.iter().enumerate() {
            let appends: Vec<&Append> = batch.iter().collect();
            let once = writer.write_at_once("once", &appends).await.unwrap().unwrap();
            let locked = writer.write_locked("locked", &appends).await.unwrap();
            assert_eq!(seen(&once), seen(&locked), "round {round}");
            assert_eq!(
                stored(&engine, "once").await,
                stored(&engine, "locked").await,
                "round {round}"
            );
        }

        // What one statement doesn't decide.
        let many = vec![("a", "1"); STATEMENT_EVENTS + 1];
        let by_many_tags = Condition {
            position: 0,
            criteria: vec![Criterion {
                names: Vec::new(),
                tags: (0..STATEMENT_TERMS).map(|number| tag(&number.to_string())).collect(),
            }],
        };
        let left = [
            vec![plain(&[("x", "1")]), unless(0, &["a"], "1", plain(&[("x", "1")]))],
            vec![
                plain(&[("x", "1")]),
                Append {
                    condition: Some(everything),
                    ..Append::default()
                },
            ],
            // From the head on that the append before it leaves, which the statement doesn't know.
            vec![plain(&[("x", "1")]), unless(9, &[], "9", plain(&[("x", "1")]))],
            vec![unless(i64::MAX, &[], "9", plain(&[("x", "1")]))],
            // Stored before, and refused if it weren't.
            vec![
                plain(&[("x", "1")]),
                named("id", unless(0, &[], "1", plain(&[("x", "1")]))),
            ],
            vec![unless(0, &[], "9", Append::default())],
            vec![plain(&many)],
            vec![Append {
                condition: Some(by_many_tags),
                ..plain(&[("x", "1")])
            }],
        ];
        for (round, batch) in left.iter().enumerate() {
            let appends: Vec<&Append> = batch.iter().collect();
            let before = stored(&engine, "once").await;
            assert!(
                writer.write_at_once("once", &appends).await.unwrap().is_none(),
                "round {round}"
            );
            assert_eq!(stored(&engine, "once").await, before, "round {round}");
            let once = writer.write_together("once", &appends).await.unwrap();
            let locked = writer.write_locked("locked", &appends).await.unwrap();
            assert_eq!(seen(&once), seen(&locked), "round {round}");
        }
        let missing = writer.write_at_once("missing", &[&plain(&[("x", "1")])]).await;
        assert!(missing.unwrap().is_none());
    }

    #[test]
    fn a_refusal_is_of_one_append_only_for_what_an_append_can_cause() {
        // Text that the database doesn't accept, a constraint, too many columns.
        for code in ["22021", "23505", "54000"] {
            assert!(is_data_refused(code), "{code}");
        }
        // A deadlock, an idle transaction, no connections left, a full disk, a canceled statement, a stop.
        for code in ["40P01", "25P03", "53300", "53100", "57014", "57P01"] {
            assert!(!is_data_refused(code), "{code}");
        }
        let broken = before_commit(sqlx::Error::Io(ConnectionReset.into()));
        assert!(
            matches!(broken, Failure::Unavailable { link: Link::Up, .. }),
            "{broken:?}"
        );
        for code in ["22021", "23505", "40P01", "53100", "57014"] {
            assert!(is_refused(code), "{code}");
        }
        // A pooler that lost its server, a server that stops or crashed.
        for code in ["08006", "57P01", "57P02"] {
            assert!(!is_refused(code), "{code}");
        }
        let unknown = while_committing(sqlx::Error::Io(ConnectionReset.into()));
        assert!(matches!(unknown, Failure::Commit(_)), "{unknown:?}");
        let too_many = before_commit(sqlx::Error::Protocol("too many arguments for query".to_owned()));
        assert!(matches!(too_many, Failure::BeforeCommit(_)), "{too_many:?}");
    }

    #[tokio::test]
    async fn a_large_or_deferred_append_changes_the_settings_of_its_transaction_only() {
        let (_postgres, engine) = engine().await;
        let settings = "SELECT current_setting('idle_in_transaction_session_timeout'), \
                        current_setting('synchronous_commit')";
        for (bytes, durability, expected) in [
            (10 << 20, Durability::Deferred, ["15s", "off"]),
            (1000, Durability::Flushed, ["5s", "on"]),
        ] {
            let mut tx = engine.pool.for_appends().begin().await.unwrap();
            allow_transfer(&mut tx, bytes).await.unwrap();
            assert_eq!(lock(&mut tx, "once", durability).await.unwrap(), Some((1, 0)));
            let row = tx.fetch_one(settings).await.unwrap();
            assert_eq!([row.get::<String, _>(0), row.get(1)], expected);
            tx.commit().await.unwrap();
        }
    }

    #[test]
    fn a_connection_that_breaks_is_told_from_a_host_that_is_gone() {
        let link = |error| match without_connection(error) {
            Failure::Unavailable { link, .. } => link,
            other => panic!("{other:?}"),
        };
        for kind in [UnexpectedEof, ConnectionReset, BrokenPipe] {
            assert_eq!(link(sqlx::Error::Io(kind.into())), Link::Up, "{kind}");
        }
        for kind in [ConnectionAborted, HostUnreachable, TimedOut] {
            assert_eq!(link(sqlx::Error::Io(kind.into())), Link::Lost, "{kind}");
        }
        assert_eq!(link(sqlx::Error::PoolTimedOut), Link::Down);
    }
}

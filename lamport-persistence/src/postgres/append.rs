//! Appends on PostgreSQL: one transaction for the appends that wait together.
//!
//! The transaction locks the row of the context, which orders the appends of all nodes. It has as few statements as
//! possible, because other appends to the context wait for each round trip.

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use sqlx::Row as _;

use crate::append::{self, Batch, Decision, Failure, Link, decide};
use crate::postgres::connections::{Connections, Session};
use crate::postgres::events::violated;
use crate::{Append, Appended, Durability, Error, NewEvent, Result};

/// Number of bytes that reach the database per second at least.
const SLOWEST_TRANSFER: usize = 1 << 20;

/// Number of events that one statement stores at most.
///
/// The statement cuts the tags of each event out of the array of all tags, and PostgreSQL walks the array from its start
/// each time. So the time for a statement grows with the square of the number of events.
const STATEMENT_EVENTS: usize = 1000;

/// Writes appends to PostgreSQL.
#[derive(Debug)]
pub(super) struct Writer {
    pub(super) pool: Connections,
    pub(super) durability: Durability,
}

#[async_trait]
impl Batch for Writer {
    async fn write_together(
        &self,
        context: &str,
        appends: &[&Append],
    ) -> std::result::Result<Vec<Result<Appended>>, Failure> {
        let mut tx = self.pool.begin().await.map_err(without_connection)?;
        let events = appends.iter().flat_map(|append| &append.events);
        allow_transfer(&mut tx, events.map(NewEvent::size).sum())
            .await
            .map_err(before_commit)?;
        let locked = lock(&mut tx, context, self.durability).await.map_err(before_commit)?;
        let Some((id, head)) = locked else {
            let missing = |_| Err(Error::ContextMissing(context.to_owned()));
            return Ok(appends.iter().map(missing).collect());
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
        Ok(decision.outcomes)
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

/// Locks the row of the context against other appends and a deletion, until the transaction ends. Returns the identifier
/// and the head of the context, if it exists.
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
        store_events(tx, context, events, std::mem::take(&mut receipts), decision.head).await?;
    }
    Ok(())
}

/// Stores `events` with their tags, and `receipts`, and moves the head of the context to `head`, in one statement.
async fn store_events(
    tx: &mut Session,
    context: i64,
    events: &[(i64, &NewEvent)],
    receipts: &[(&str, Appended)],
    head: i64,
) -> sqlx::Result<()> {
    let (mut positions, mut timestamps, mut names, mut bodies) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut tag_positions, mut tag_keys, mut tag_values) = (Vec::new(), Vec::new(), Vec::new());
    // Where the tags of each event are in the arrays of all tags, from first to last, counted from one. For an event
    // without tags, the last is before the first.
    let (mut first_tags, mut last_tags) = (Vec::new(), Vec::new());
    for (position, event) in events {
        positions.push(*position);
        timestamps.push(event.timestamp);
        names.push(event.name.as_str());
        bodies.push(event.body.as_slice());
        first_tags.push(array_index(tag_keys.len() + 1));
        let mut stored = HashSet::with_capacity(event.tags.len());
        for tag in &event.tags {
            if !stored.insert(tag) {
                continue;
            }
            tag_positions.push(*position);
            tag_keys.push(tag.key.as_slice());
            tag_values.push(tag.value.as_slice());
        }
        last_tags.push(array_index(tag_keys.len()));
    }
    let write_ids: Vec<&str> = receipts.iter().map(|(id, _)| *id).collect();
    let firsts: Vec<i64> = receipts.iter().map(|(_, appended)| appended.first).collect();
    let nexts: Vec<i64> = receipts.iter().map(|(_, appended)| appended.next).collect();
    sqlx::query(
        "WITH new_events AS ( \
             INSERT INTO events (context_id, position, timestamp, name, body, tag_keys, tag_values) \
             SELECT $1, u.position, u.timestamp, u.name, u.body, \
                    ($7::bytea[])[u.first:u.last], ($8::bytea[])[u.first:u.last] \
             FROM UNNEST($2::bigint[], $3::bigint[], $4::text[], $5::bytea[], $9::int[], $10::int[]) \
                  u (position, timestamp, name, body, first, last) \
         ), new_tags AS ( \
             INSERT INTO event_tags (context_id, position, key, value) \
             SELECT $1, u.* FROM UNNEST($6::bigint[], $7::bytea[], $8::bytea[]) u \
         ), new_receipts AS ( \
             INSERT INTO append_receipts (context_id, write_id, first_position, next_position) \
             SELECT $1, u.* FROM UNNEST($11::text[], $12::bigint[], $13::bigint[]) u \
         ) \
         UPDATE contexts SET next_position = $14 WHERE id = $1",
    )
    .bind(context)
    .bind(positions)
    .bind(timestamps)
    .bind(names)
    .bind(bodies)
    .bind(tag_positions)
    .bind(tag_keys)
    .bind(tag_values)
    .bind(first_tags)
    .bind(last_tags)
    .bind(write_ids)
    .bind(firsts)
    .bind(nexts)
    .bind(head)
    .execute(tx)
    .await?;
    Ok(())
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

    use super::{allow_transfer, before_commit, is_data_refused, lock, without_connection};
    use crate::append::{Failure, Link};
    use crate::engine::Contexts as _;
    use crate::postgres::{Postgres, sign_in};
    use crate::{AppendSettings, Durability, Password, PostgresServer};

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
        let too_many = before_commit(sqlx::Error::Protocol("too many arguments for query".to_owned()));
        assert!(matches!(too_many, Failure::BeforeCommit(_)), "{too_many:?}");
    }

    #[tokio::test]
    async fn a_large_or_deferred_append_changes_the_settings_of_its_transaction_only() {
        let postgres = lamport_testing::Postgres::start().await;
        let server = PostgresServer {
            host: "127.0.0.1".to_owned(),
            port: postgres.port(),
            password: Password::Fixed(lamport_testing::PASSWORD.to_owned()),
            ..PostgresServer::default()
        };
        let engine = Postgres::connect(&server, AppendSettings::default(), sign_in::RENEWAL)
            .await
            .unwrap();
        engine.create_context("c").await.unwrap();
        let settings = "SELECT current_setting('idle_in_transaction_session_timeout'), \
                        current_setting('synchronous_commit')";
        for (bytes, durability, expected) in [
            (10 << 20, Durability::Deferred, ["15s", "off"]),
            (1000, Durability::Flushed, ["5s", "on"]),
        ] {
            let mut tx = engine.pool.for_appends().begin().await.unwrap();
            allow_transfer(&mut tx, bytes).await.unwrap();
            assert_eq!(lock(&mut tx, "c", durability).await.unwrap(), Some((1, 0)));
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

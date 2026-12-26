//! Appends on PostgreSQL: one transaction for the appends waiting together, with every
//! statement that holds the context's row lock kept to as few round trips as possible.
//!
//! One node leads a context and makes its writes, so it knows where the context's positions
//! stand and in which term, from its own last append. While it does, a transaction of
//! appends is one statement on its own: it moves the position on from where this node left
//! it, in the term it knew, and stores the events only if it did. The statement takes the
//! same row lock an append takes, so it orders appends the same way. Whenever the position
//! or the term turned out to be other than this node knew, the appends are written the long
//! way, under a lock taken first, which reads them anew.
//!
//! An append is announced to whoever listens (`pg_notify`) once it is committed, by a task of
//! its own that announces the appends to every context since its last announcement in one
//! statement, each with the position they left the context at, and again until it works. Announcing in the transaction
//! would hold the context's lock through the work the database does for a notification at
//! commit, and make every append wait for it.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use sqlx::Row as _;
use tokio::sync::Notify;

use crate::append::{self, Batch, Decision, Durability, Failure, Link, Locked, Write, Written};
use crate::dcb::NewDcbEvent;
use crate::known::Known;
use crate::postgres::cluster::APPENDED_CHANNEL;
use crate::postgres::connections::{Connections, Session};
use crate::postgres::dcb::conditions_violated;
use crate::postgres::{allow_transfer, lock_context_for};
use crate::{AppendPaths, Error};

/// Counts what [`AppendPaths`] tells.
#[derive(Debug, Default)]
pub(crate) struct Paths {
    statement: AtomicU64,
    locked: AtomicU64,
}

impl Paths {
    pub(crate) fn so_far(&self) -> AppendPaths {
        AppendPaths {
            statement: self.statement.load(Ordering::Relaxed),
            locked: self.locked.load(Ordering::Relaxed),
        }
    }
}

/// Writes appends to PostgreSQL, confirmed as `durability` says.
#[derive(Debug)]
pub(crate) struct Writer {
    pool: Connections,
    durability: Durability,
    /// Where each context's positions stand, as this node's last append to it left them, and
    /// what it knows of the events from there back.
    known: Arc<Known>,
    paths: Arc<Paths>,
    /// The contexts appended to since they were last announced.
    announcer: Announcer,
}

impl Writer {
    pub(crate) fn new(pool: Connections, durability: Durability, known: Arc<Known>, paths: Arc<Paths>) -> Self {
        Self {
            announcer: Announcer::new(pool.clone()),
            pool,
            durability,
            known,
            paths,
        }
    }

    /// Writes `writes` from `head`, as this node left the context, in one statement on its
    /// own.
    ///
    /// Returns `None`, having stored nothing, when the context is no longer where this node
    /// left it, when an append would be refused for a reason that a head this node does not
    /// know may have caused, when the appends accepted have no events, or when an append was
    /// made before under its identifier or its command has a record, which decide instead: then
    /// the appends must be written under the lock.
    async fn write_from<'a>(
        &self,
        context: &str,
        head: Locked,
        writes: &[&'a Write],
    ) -> std::result::Result<Option<Written<'a>>, Failure> {
        let mut connection = self.pool.acquire().await.map_err(without_connection)?;
        // Conditions this node knows to be met from the events it wrote are asked about no
        // further: the statement that stores finds the position where this node left it, or
        // stores nothing. Of the rest, conditions of one tag each, as an aggregate's are, are
        // checked by that statement itself, which then stores nothing if one is violated: the
        // appends are taken to meet them, and written under the lock if they turn out not to.
        // Other conditions are read before that statement: if it finds the position where this
        // node left it, nothing was appended since, and the read saw every stored event.
        let proven = self.known.proven(context, head, writes);
        let unproven = append::unproven(writes, &proven);
        let checks = single_tag_conditions(&unproven);
        let violated = if checks.is_some() {
            vec![false; writes.len()]
        } else {
            let answers = conditions_violated(&mut connection, context, &append::conditions(&unproven))
                .await
                .map_err(before_commit)?;
            append::with_proven(&proven, append::stored_violations(&unproven, answers))
        };
        let decision = append::decide(context, head, append::Before::default(), &violated, writes);
        let unsure = decision
            .outcomes
            .iter()
            .any(|outcome| matches!(outcome, Err(Error::NotLeader { .. } | Error::MarkerAhead { .. })));
        if unsure {
            return Ok(None);
        }
        // The statement asks for the receipts of the appends whose events it stores and for the
        // records of their commands, and for no others. The other appends may have been made
        // before, and be refused for the events they stored then. Those events were committed
        // with the receipt and the record, so a condition that saw them was read before these
        // are looked for here, and they are found.
        let unasked: Vec<&Write> = writes
            .iter()
            .zip(&decision.outcomes)
            .filter(|(write, outcome)| match outcome {
                Ok(_) => write.events.is_empty(),
                Err(error) => matches!(error, Error::ConditionNotMet),
            })
            .map(|(write, _)| *write)
            .collect();
        let made_before = any_made_before(&mut connection, context, &unasked)
            .await
            .map_err(before_commit)?;
        if made_before {
            return Ok(None);
        }
        if !decision.stores {
            // Refused for events that are stored, an append is refused whatever the position.
            // One accepted without events is not decided yet: what it was taken to meet is
            // for the statement that stores to confirm, and there is nothing to store.
            let refused = decision.outcomes.iter().all(Result::is_err);
            return Ok(refused.then(|| Written::outcomes(decision.outcomes)));
        }
        let moved = store(
            &mut connection,
            context,
            &decision,
            head,
            Some(checks.unwrap_or_default()),
            self.durability,
        )
        .await
        .map_err(while_committing)?;
        if !moved {
            return Ok(None);
        }
        self.known.appended(context, head, &decision.accepted, decision.next);
        Ok(Some(Written::stored(head, decision)))
    }

    /// Writes `writes` to `context` in a transaction that locks the context first.
    async fn write_locked<'a>(&self, context: &str, writes: &[&'a Write]) -> std::result::Result<Written<'a>, Failure> {
        let mut tx = self.pool.begin().await.map_err(without_connection)?;
        let events = writes.iter().flat_map(|write| &write.events);
        allow_transfer(&mut tx, events.map(NewDcbEvent::size).sum())
            .await
            .map_err(before_commit)?;
        let mut locked = match lock_context_for(&mut tx, context, self.durability).await {
            Ok(locked) => locked,
            Err(error @ Error::Database(_)) => {
                return Err(Failure::Unavailable { error, link: Link::Up });
            }
            Err(_) => {
                return Ok(Written::outcomes(
                    writes
                        .iter()
                        .map(|_| Err(Error::UnknownContext(context.to_owned())))
                        .collect(),
                ));
            }
        };

        // The context may hold other events than the nodes remember at its last positions,
        // unless this node knows it as its own last append left it: the database may have lost
        // its last commits. Whatever is remembered is remembered of another history then.
        if !self.known.left_at(context, locked) {
            locked.revision = new_revision();
        }

        // What became of the appends that were made before under the identifiers these
        // carry. Read under the lock: an append still on its way when this one was sent has
        // either been written by now, or will find this one written.
        let receipts = written_before(&mut tx, context, writes).await.map_err(before_commit)?;
        // What is stored does not change while the context is locked, so whether the stored
        // events violate a condition can be asked for all appends at once, up front, of those
        // this node does not know to be met.
        let proven = self.known.proven(context, locked, writes);
        let unproven = append::unproven(writes, &proven);
        let answers = conditions_violated(&mut tx, context, &append::conditions(&unproven))
            .await
            .map_err(before_commit)?;
        let violated = append::with_proven(&proven, append::stored_violations(&unproven, answers));
        let held = append::Before {
            receipts,
            commands: recorded_commands(&mut tx, context, writes)
                .await
                .map_err(before_commit)?,
        };
        let decision = append::decide(context, locked, held, &violated, writes);
        if !decision.stores {
            return Ok(Written::outcomes(decision.outcomes));
        }
        store(&mut tx, context, &decision, locked, None, self.durability)
            .await
            .map_err(before_commit)?;
        tx.commit().await.map_err(|error| Failure::Commit(error.into()))?;
        self.known.appended(context, locked, &decision.accepted, decision.next);
        Ok(Written::stored(locked, decision))
    }
}

#[async_trait]
impl Batch for Writer {
    /// From where this node left the context in one statement if it can, otherwise under a
    /// lock.
    #[tracing::instrument(name = "store.append_together", skip_all, fields(context, writes = writes.len()))]
    async fn write_together<'a>(
        &self,
        context: &str,
        writes: &[&'a Write],
    ) -> std::result::Result<Written<'a>, Failure> {
        let mut outcome = None;
        if let Some(head) = self.known.head(context) {
            match self.write_from(context, head, writes).await {
                Ok(Some(outcomes)) => outcome = Some(Ok(outcomes)),
                Ok(None) => {}
                Err(failure) => outcome = Some(Err(failure)),
            }
        }
        let (outcome, path) = match outcome {
            Some(outcome) => (outcome, &self.paths.statement),
            None => (self.write_locked(context, writes).await, &self.paths.locked),
        };
        if outcome.is_ok() {
            path.fetch_add(1, Ordering::Relaxed);
        }
        match &outcome {
            Ok(written) => {
                // Appends answered as written before are announced again, in case the first
                // time was not: they leave the context no further than it is.
                let head = written.outcomes.iter().flatten().map(|appended| appended.next).max();
                if let Some(head) = head {
                    self.announcer.announce(context, Some(head));
                }
            }
            // A commit that failed may have stored, so the appends are announced in case, as
            // far as they may have gone.
            Err(Failure::Commit(_)) => {
                self.known.forget(context);
                self.announcer.announce(context, None);
            }
            Err(Failure::Unavailable { .. }) => self.known.forget(context),
            // What was refused for an append's data leaves the context where it was.
            Err(Failure::BeforeCommit(_)) => {}
        }
        outcome
    }
}

/// Whose fault it is that the database refused a statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refusal {
    /// It may be that of one append: its data, a constraint, or a limit it passes.
    Append,
    /// No append's: PostgreSQL rolled the statement back for the state it is in.
    Statement,
    /// Not known, nor whether the statement was carried out: the database was stopping, or
    /// something between it and this node answered.
    Unknown,
}

/// Reads from a SQLSTATE whose fault a refusal is.
fn refusal(code: Option<&str>) -> Refusal {
    let Some(code) = code else { return Refusal::Unknown };
    match code.get(..2) {
        // Data, constraints, limits of a program.
        Some("22" | "23" | "54") => Refusal::Append,
        // The state of the transaction, a deadlock, resources, an object in use.
        Some("25" | "40" | "53" | "55") => Refusal::Statement,
        // Cancelled, by an operator or a timeout.
        _ if code == "57014" => Refusal::Statement,
        _ => Refusal::Unknown,
    }
}

/// Whether PostgreSQL said that it refused a statement, which stored nothing then.
pub(crate) fn is_refusal(error: &sqlx::Error) -> bool {
    fault(error) != Refusal::Unknown
}

/// Whether PostgreSQL refused a statement for what it was to store, as it will every time.
pub(crate) fn is_refusal_of_data(error: &sqlx::Error) -> bool {
    fault(error) == Refusal::Append
}

/// Returns whose fault `error` is.
fn fault(error: &sqlx::Error) -> Refusal {
    match error {
        sqlx::Error::Encode(_) => Refusal::Append,
        sqlx::Error::Database(refused) => refusal(refused.code().as_deref()),
        _ => Refusal::Unknown,
    }
}

/// The failure of a statement that commits nothing, of a transaction that will not be
/// committed now.
fn before_commit(error: sqlx::Error) -> Failure {
    // The driver refuses a statement with more parameters than fit before it sends it. Alone, an
    // append within its limits has fewer.
    if fault(&error) == Refusal::Append || matches!(error, sqlx::Error::Protocol(_)) {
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
        // One that the database closed. The next may be as good as new.
        sqlx::Error::Io(broken) if matches!(broken.kind(), UnexpectedEof | ConnectionReset | BrokenPipe) => Link::Up,
        _ => Link::Lost,
    };
    Failure::Unavailable {
        error: error.into(),
        link,
    }
}

/// The failure of a statement that commits by itself: unless PostgreSQL said that it refused
/// the statement, it may have been carried out before the connection broke.
fn while_committing(error: sqlx::Error) -> Failure {
    match fault(&error) {
        Refusal::Append => Failure::BeforeCommit(error.into()),
        Refusal::Statement => Failure::Unavailable {
            error: error.into(),
            link: Link::Up,
        },
        Refusal::Unknown => Failure::Commit(error.into()),
    }
}

/// Conditions that the statement storing appends checks itself: no event at or after a
/// marker carries the tag of the same row.
#[derive(Debug, Default)]
struct Checks<'w> {
    markers: Vec<i64>,
    keys: Vec<&'w [u8]>,
    values: Vec<&'w [u8]>,
}

/// The conditions of `writes` as [`Checks`], if every criterion of every condition asks for
/// exactly one tag and nothing else.
fn single_tag_conditions<'w>(writes: &[&'w Write]) -> Option<Checks<'w>> {
    let mut checks = Checks::default();
    for (marker, criteria) in append::conditions(writes) {
        for criterion in criteria {
            let [tag] = criterion.tags.as_slice() else { return None };
            if !criterion.names.is_empty() {
                return None;
            }
            checks.markers.push(marker);
            checks.keys.push(&tag.key);
            checks.values.push(&tag.value);
        }
    }
    Some(checks)
}

/// Reads the positions of the appends that were written before under the identifiers that
/// `writes` carry. Costs nothing for appends without identifiers, which is most of them.
async fn written_before(
    tx: &mut Session,
    context: &str,
    writes: &[&Write],
) -> sqlx::Result<HashMap<String, append::Appended>> {
    let ids: Vec<&str> = writes.iter().filter_map(|write| write.receipt.as_deref()).collect();
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let rows = sqlx::query(
        "SELECT id, first_position, next_position FROM append_receipts \
         WHERE context_id = (SELECT id FROM contexts WHERE name = $1) AND id = ANY($2)",
    )
    .bind(context)
    .bind(&ids)
    .fetch_all(tx)
    .await?;
    rows.iter()
        .map(|row| {
            let appended = append::Appended {
                first: row.try_get(1)?,
                next: row.try_get(2)?,
            };
            Ok((row.try_get(0)?, appended))
        })
        .collect()
}

/// Reads whether any of `writes` was written before under its identifier, or names a command
/// that has a record. Costs nothing for appends that have neither.
async fn any_made_before(connection: &mut Session, context: &str, writes: &[&Write]) -> sqlx::Result<bool> {
    let ids: Vec<&str> = writes.iter().filter_map(|write| write.receipt.as_deref()).collect();
    let commands: Vec<&str> = writes.iter().filter_map(|write| write.command.as_deref()).collect();
    if ids.is_empty() && commands.is_empty() {
        return Ok(false);
    }
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM append_receipts WHERE context_id = (SELECT id FROM contexts WHERE name = $1) \
         AND id = ANY($2)) \
         OR EXISTS (SELECT 1 FROM commands WHERE context_id = (SELECT id FROM contexts WHERE name = $1) \
         AND id = ANY($3))",
    )
    .bind(context)
    .bind(&ids)
    .bind(&commands)
    .fetch_one(connection)
    .await
}

/// Reads which of the commands that `writes` name have a record. Costs nothing for appends
/// that name none.
async fn recorded_commands(
    connection: &mut Session,
    context: &str,
    writes: &[&Write],
) -> sqlx::Result<HashSet<String>> {
    let ids: Vec<&str> = writes.iter().filter_map(|write| write.command.as_deref()).collect();
    if ids.is_empty() {
        return Ok(HashSet::new());
    }
    let recorded = sqlx::query_scalar(
        "SELECT id FROM commands WHERE context_id = (SELECT id FROM contexts WHERE name = $1) AND id = ANY($2)",
    )
    .bind(context)
    .bind(&ids)
    .fetch_all(connection)
    .await?;
    Ok(recorded.into_iter().collect())
}

/// Stores the accepted events with their tags, the receipts of the appends accepted under
/// an identifier, and the commands whose appends were accepted, and moves the context's
/// position on. The caller announces it once it is committed.
///
/// One statement, because every round trip while the context is locked keeps the appends
/// waiting for the lock waiting longer. Each event holds its tags, and `dcb_tags` lists them
/// once more to find events by.
///
/// The context's history is the one of `head` from here on. With `checks`, the position is
/// moved on only if it stands at that head in that term and history, no stored event violates
/// one of the checks, none of the appends has a receipt, and none of the commands has a record,
/// and nothing is stored otherwise; the statement then takes the context's lock itself. Returns
/// whether the position was moved on.
///
/// The statement sees the receipts that were committed before it began. One that another
/// transaction commits while this statement waits for the context's lock it does not see, but
/// then finds the context moved on: a receipt is only ever stored with events.
///
/// A command's row is written by its append or by its answer. Appends to a context follow
/// one another, so two of one command never both find it without a row; an answer recorded
/// while the append is under way is the one thing that can come between, and then the row
/// of the answer stays.
///
/// Each check is a subquery of its own, which `LIMIT` keeps PostgreSQL from turning into a
/// join: it looks up the check's tag from the marker on in the tags' key, whatever the
/// planner believes of the table's size. The statement is planned once for all executions,
/// at a moment the table may still be empty; a join planned then reads every tag of the
/// context once the context has many.
async fn store(
    connection: &mut Session,
    context: &str,
    decision: &Decision<'_>,
    head: Locked,
    checks: Option<Checks<'_>>,
    durability: Durability,
) -> sqlx::Result<bool> {
    let from = checks.as_ref().map(|_| head);
    let checks = checks.unwrap_or_default();
    let (mut sequences, mut timestamps, mut names, mut bodies) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut tag_sequences, mut tag_keys, mut tag_values) = (Vec::new(), Vec::new(), Vec::new());
    // Where each event's tags are in the arrays of all tags, from first to last, counted from
    // one as PostgreSQL counts the elements of an array. An event without tags has the last
    // before the first.
    let (mut first_tags, mut last_tags) = (Vec::new(), Vec::new());
    for (sequence, event) in &decision.accepted {
        sequences.push(*sequence);
        timestamps.push(event.timestamp);
        names.push(event.name.as_str());
        bodies.push(event.body.as_slice());
        first_tags.push(array_index(tag_keys.len() + 1));
        for (index, tag) in event.tags.iter().enumerate() {
            // A tag given twice is held once, where it was first given.
            if event.tags[..index].contains(tag) {
                continue;
            }
            tag_sequences.push(*sequence);
            tag_keys.push(tag.key.as_slice());
            tag_values.push(tag.value.as_slice());
        }
        last_tags.push(array_index(tag_keys.len()));
    }
    let ids: Vec<&str> = decision.issued.iter().map(|(id, _)| *id).collect();
    let firsts: Vec<i64> = decision.issued.iter().map(|(_, appended)| appended.first).collect();
    let nexts: Vec<i64> = decision.issued.iter().map(|(_, appended)| appended.next).collect();
    let moved = sqlx::query(
        "WITH moved AS (UPDATE contexts SET next_token = $12, revision = $22 WHERE name = $1 \
         AND ($13::bigint IS NULL OR (next_token = $13 AND leader_epoch = $14 AND revision = $22 \
         AND NOT EXISTS (SELECT 1 FROM append_receipts r WHERE r.context_id = contexts.id AND r.id = ANY($9::text[])) \
         AND NOT EXISTS (SELECT 1 FROM commands c WHERE c.context_id = contexts.id AND c.id = ANY($21::text[])))) \
         AND NOT EXISTS (SELECT 1 FROM UNNEST($16::bigint[], $17::bytea[], $18::bytea[]) w (marker, key, value) \
         WHERE EXISTS (SELECT 1 FROM dcb_tags t WHERE t.context_id = contexts.id AND t.key = w.key \
         AND t.value = w.value AND t.sequence >= w.marker LIMIT 1)) \
         RETURNING id, name), \
         events AS (INSERT INTO dcb_events (context_id, sequence, timestamp, name, body, tag_keys, tag_values) \
         SELECT moved.id, u.sequence, u.timestamp, u.name, u.body, ($7::bytea[])[u.first:u.last], \
         ($8::bytea[])[u.first:u.last] FROM moved, UNNEST($2::bigint[], $3::bigint[], $4::text[], $5::bytea[], \
         $19::int[], $20::int[]) u (sequence, timestamp, name, body, first, last)), \
         tags AS (INSERT INTO dcb_tags (context_id, sequence, key, value) \
         SELECT moved.id, u.* FROM moved, UNNEST($6::bigint[], $7::bytea[], $8::bytea[]) u), \
         receipts AS (INSERT INTO append_receipts (context_id, id, first_position, next_position) \
         SELECT moved.id, u.* FROM moved, UNNEST($9::text[], $10::bigint[], $11::bigint[]) u), \
         named AS (INSERT INTO commands (context_id, id) \
         SELECT moved.id, u.id FROM moved, UNNEST($21::text[]) u (id) ON CONFLICT (context_id, id) DO NOTHING) \
         SELECT name, CASE WHEN $15 THEN set_config('synchronous_commit', 'off', true) END FROM moved",
    )
    .bind(context)
    .bind(&sequences)
    .bind(&timestamps)
    .bind(&names)
    .bind(&bodies)
    .bind(&tag_sequences)
    .bind(&tag_keys)
    .bind(&tag_values)
    .bind(&ids)
    .bind(&firsts)
    .bind(&nexts)
    .bind(decision.next)
    .bind(from.map(|head| head.next_token))
    .bind(from.map(|head| head.leader_epoch))
    .bind(durability == Durability::Deferred)
    .bind(&checks.markers)
    .bind(&checks.keys)
    .bind(&checks.values)
    .bind(&first_tags)
    .bind(&last_tags)
    .bind(&decision.commands)
    .bind(head.revision)
    .fetch_optional(connection)
    .await?;
    Ok(moved.is_some())
}

/// A value for another history of a context's events, which no history had before: random, as
/// a count kept in the database would go back with it.
fn new_revision() -> i64 {
    uuid::Uuid::new_v4().as_u64_pair().0.cast_signed()
}

/// Converts the index of an element of an array, counted from one, to the integer PostgreSQL
/// indexes arrays with. A statement holds far fewer elements than that integer can count.
fn array_index(index: usize) -> i32 {
    i32::try_from(index).unwrap_or(i32::MAX)
}

/// The contexts to announce, with the position the appends left each at, or `None` where that
/// is not known.
type Due = BTreeMap<String, Option<i64>>;

/// Announces the contexts that were appended to, after the appends are committed.
#[derive(Debug)]
struct Announcer {
    pool: Connections,
    due: Arc<Mutex<Due>>,
    /// Woken when a context is due.
    wake: Arc<Notify>,
    /// Set once the announcing task runs.
    started: OnceLock<()>,
}

/// How long the announcing task pauses after an announcement failed, doubling from the first
/// to the last.
const ANNOUNCE_PAUSE: RangeInclusive<Duration> = Duration::from_millis(100)..=Duration::from_secs(1);

impl Announcer {
    fn new(pool: Connections) -> Self {
        Self {
            pool,
            due: Arc::default(),
            wake: Arc::default(),
            started: OnceLock::new(),
        }
    }

    /// Has `context` announced, as appended to as far as `head`, as soon as the announcing
    /// task gets to it, and starts that task unless it runs. A `head` of `None` says the
    /// appends may have gone anywhere.
    ///
    /// The task runs for as long as the process does; holding nothing but the pool, it needs
    /// no shutdown signal.
    fn announce(&self, context: &str, head: Option<i64>) {
        self.started.get_or_init(|| {
            tokio::spawn(announce_due(
                self.pool.clone(),
                Arc::clone(&self.due),
                Arc::clone(&self.wake),
            ));
        });
        owe(
            &mut self.due.lock().unwrap_or_else(PoisonError::into_inner),
            context.to_owned(),
            head,
        );
        self.wake.notify_one();
    }
}

/// Adds appends to `context` as far as `head` to what is `due`. Of two positions the furthest
/// is announced; one that is not known stays so.
fn owe(due: &mut Due, context: String, head: Option<i64>) {
    due.entry(context)
        .and_modify(|due| *due = due.zip(head).map(|(due, head)| due.max(head)))
        .or_insert(head);
}

/// Announces what is `due` whenever `wake` says that something is. Never returns.
///
/// What could not be announced stays due until it is: the streams of the other nodes would
/// not hear of the appends before the next one to the same context, which may never come.
async fn announce_due(pool: Connections, due: Arc<Mutex<Due>>, wake: Arc<Notify>) {
    let mut failures: u64 = 0;
    let mut pause = *ANNOUNCE_PAUSE.start();
    loop {
        let (contexts, heads): (Vec<String>, Vec<Option<i64>>) =
            std::mem::take(&mut *due.lock().unwrap_or_else(PoisonError::into_inner))
                .into_iter()
                .unzip();
        if contexts.is_empty() {
            wake.notified().await;
            continue;
        }
        let sent = sqlx::query(
            "SELECT pg_notify($1, COALESCE(u.head::text, '') || ':' || u.context) \
             FROM UNNEST($2::text[], $3::bigint[]) AS u (context, head)",
        )
        .bind(APPENDED_CHANNEL)
        .bind(&contexts)
        .bind(&heads)
        .execute(&pool)
        .await;
        match sent {
            Ok(_) => {
                if failures > 0 {
                    tracing::info!(name: "store.append.announced_again", failures, "appends are announced again");
                }
                failures = 0;
                pause = *ANNOUNCE_PAUSE.start();
            }
            Err(error) => {
                if failures == 0 {
                    tracing::warn!(
                        name: "store.append.announce_failed",
                        contexts = contexts.len(),
                        error = %error,
                        "cannot announce appends; trying until it works"
                    );
                }
                failures += 1;
                {
                    let mut due = due.lock().unwrap_or_else(PoisonError::into_inner);
                    for (context, head) in contexts.into_iter().zip(heads) {
                        owe(&mut due, context, head);
                    }
                }
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(*ANNOUNCE_PAUSE.end());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Due, Refusal, before_commit, owe, refusal, while_committing, without_connection};
    use crate::append::{Failure, Link};

    #[test]
    fn a_refusal_is_one_appends_only_for_what_an_append_can_cause() {
        for (codes, expected) in [
            // Text the database does not take, a constraint, too many columns.
            (["22021", "23505", "54000"], Refusal::Append),
            // A deadlock, a transaction left idle, a lock that was not to be had.
            (["40P01", "25P03", "55P03"], Refusal::Statement),
            // No connections left, a full disk, a statement that was cancelled.
            (["53300", "53100", "57014"], Refusal::Statement),
            // A pooler that lost the server, a database that stops or was restarted.
            (["08006", "57P01", "57P02"], Refusal::Unknown),
        ] {
            for code in codes {
                assert_eq!(refusal(Some(code)), expected, "{code}");
            }
        }
        assert_eq!(refusal(None), Refusal::Unknown);
    }

    #[test]
    fn a_connection_that_breaks_was_there() {
        use std::io::ErrorKind::{
            BrokenPipe, ConnectionAborted, ConnectionReset, HostUnreachable, TimedOut, UnexpectedEof,
        };

        for (kinds, expected) in [
            // A pooled connection that the database closed, or one that it did not accept yet.
            ([UnexpectedEof, ConnectionReset, BrokenPipe], Link::Up),
            // One that was given up, and no host.
            ([ConnectionAborted, HostUnreachable, TimedOut], Link::Lost),
        ] {
            for kind in kinds {
                let failure = without_connection(sqlx::Error::Io(kind.into()));
                assert!(
                    matches!(failure, Failure::Unavailable { link, .. } if link == expected),
                    "{kind}: {failure:?}"
                );
            }
        }
    }

    #[test]
    fn what_was_not_sent_to_commit_stored_nothing() {
        let broken = || sqlx::Error::Io(std::io::ErrorKind::ConnectionReset.into());
        assert!(matches!(
            before_commit(broken()),
            Failure::Unavailable { link: Link::Up, .. }
        ));
        assert!(matches!(while_committing(broken()), Failure::Commit(_)));
    }

    #[test]
    fn a_host_that_was_given_up_is_told_from_a_database_that_failed() {
        let link = |error| match without_connection(error) {
            Failure::Unavailable { link, .. } => link,
            other => panic!("{other:?}"),
        };
        let given_up = std::io::ErrorKind::ConnectionAborted;
        assert_eq!(link(sqlx::Error::Io(given_up.into())), Link::Lost);
        assert_eq!(link(sqlx::Error::PoolTimedOut), Link::Down);
    }

    /// The driver refuses a statement with more parameters than fit, before it sends anything.
    #[test]
    fn appends_whose_conditions_do_not_fit_in_one_statement_are_split() {
        let too_many = || sqlx::Error::Protocol("too many arguments for query".to_owned());
        assert!(matches!(before_commit(too_many()), Failure::BeforeCommit(_)));
        // What came back while it was committed may have been stored.
        assert!(matches!(while_committing(too_many()), Failure::Commit(_)));
    }

    #[test]
    fn the_furthest_position_is_announced_unless_one_is_not_known() {
        let mut due = Due::new();
        for (context, head) in [
            ("known", Some(5)),
            ("known", Some(3)),
            ("unknown", Some(5)),
            ("unknown", None),
            ("unknown", Some(7)),
        ] {
            owe(&mut due, context.to_owned(), head);
        }
        assert_eq!(
            due,
            Due::from([("known".to_owned(), Some(5)), ("unknown".to_owned(), None)])
        );
    }
}

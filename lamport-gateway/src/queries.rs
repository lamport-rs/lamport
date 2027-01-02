//! The query bus of one node.
//!
//! A handler subscribes to query names and grants permits. The bus gives each query to one handler of its
//! name, in turn, and queues the query for it. As for commands, the query leaves the queue when the stream
//! of the handler asks for it ([`QueryHandler::next`]) and the handler has a permit.
//!
//! A handler can send as many results as its sender has room for: some at first, and one more for each that
//! the sender takes. So a slow sender slows its own query and no other. What a sender leaves unread is
//! limited in bytes, for each query and for all of them.
//!
//! A live query stays open after its results, and its sender then receives what the handlers of its name send
//! as updates ([`Queries::watch`]).
//!
//! Every decision is made under one lock, without I/O.

mod live;

use std::cmp::Reverse;
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet, LinkedList, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use std::{fmt, mem};

use tokio::sync::Notify;
use tokio::task::AbortHandle;
use tokio::time::Instant;

use crate::commands::{Error, LONGEST_TIMEOUT, MAX_PERMITS, MAX_QUEUED, MAX_UNANSWERED};
use crate::measured::{Measured, QUERIES, Subscription};
use crate::queries::live::{Names, Watched, Watching};
use crate::queued::QueuedBytes;

/// Number of results that a handler can send for a query before its sender has taken any.
const FIRST_RESULTS: u32 = 16;

/// A query on its way to its handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Query<Q> {
    /// Identifies the query while it is open.
    pub id: String,
    /// The name that handlers subscribe to.
    pub name: String,
    /// Queued queries with a higher priority are delivered first.
    pub priority: i64,
    /// The memory that the query uses while it is queued, in bytes.
    pub size: usize,
    /// The query as the handler receives it.
    pub body: Q,
}

/// What a handler receives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryDelivery<Q> {
    /// A query to handle.
    Query {
        /// Identifies the delivery among those of the handler. The first one is 1.
        number: u64,
        /// The number of results that the handler can send for now.
        room: u32,
        /// The query.
        body: Q,
    },
    /// The handler can send more results for a delivery.
    Room {
        /// The number of the delivery.
        number: u64,
        /// The number of further results.
        results: u32,
    },
    /// The query of a delivery is over for its sender.
    Cancelled {
        /// The number of the delivery.
        number: u64,
    },
    /// A live query of a name that the handler is subscribed to. The handler can send updates for it.
    LiveQueryStarted {
        /// Identifies the live query among those of the handler. The first one is 1.
        number: u64,
        /// The query.
        body: Q,
    },
    /// A live query is over.
    LiveQueryEnded {
        /// The number of the live query.
        number: u64,
    },
}

/// What the sender of a query receives. All but the first three are the end of the query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply<R, E> {
    /// A result.
    Result(R),
    /// All current results of a live query were taken, and updates follow.
    Current,
    /// An update of a live query.
    Update(R),
    /// The handler completed the query, or the updates of the live query.
    Completed(E),
    /// No handler in the context is subscribed to the name.
    NoHandler,
    /// Too many queries are queued for the handler, or too much on the node.
    TooManyWaiting {
        /// The name of the handler.
        handler: Arc<str>,
    },
    /// Until the timeout, the handler had no permit, no room on its stream, or 10,000 open deliveries.
    NoPermitInTime {
        /// The name of the handler.
        handler: Arc<str>,
    },
    /// The handler disconnected before it completed the query.
    HandlerLost {
        /// The name of the handler.
        handler: Arc<str>,
        /// Whether the handler had received the query.
        delivered: bool,
    },
    /// The handler sent neither a result nor the end before the timeout.
    TimeUp {
        /// The name of the handler.
        handler: Arc<str>,
    },
    /// The sender left too many results or updates unread. Those that it had not taken are lost.
    LeftUnread,
    /// The node stops, so no handler receives further queries.
    Stopping,
}

/// What the query bus accepts at most.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryLimits {
    /// Number of names that one handler subscribes to. 10,000 by default.
    pub subscriptions: usize,
    /// Longest timeout of a query. 5 minutes by default, and one year at most.
    pub timeout: Duration,
    /// Size of the results and updates that the sender of a query leaves unread, in bytes. 64 MiB by default.
    /// One of them can have any size.
    pub unread_bytes: usize,
    /// Size of the results and updates that all senders leave unread, in bytes. 256 MiB by default.
    pub unread_total_bytes: usize,
}

impl Default for QueryLimits {
    fn default() -> Self {
        Self {
            subscriptions: 10_000,
            timeout: Duration::from_mins(5),
            unread_bytes: 64 * 1024 * 1024,
            unread_total_bytes: 256 * 1024 * 1024,
        }
    }
}

/// The query bus of one node, for queries with a body of type `Q`, results of type `R`, and ends of type `E`.
pub struct Queries<Q, R, E> {
    limits: QueryLimits,
    state: Mutex<State<Q, R, E>>,
}

impl<Q, R, E> fmt::Debug for Queries<Q, R, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state();
        f.debug_struct("Queries")
            .field("limits", &self.limits)
            .field("handlers", &state.handlers.len())
            .field("queries", &state.queries.len())
            .finish_non_exhaustive()
    }
}

impl<Q, R, E> Queries<Q, R, E> {
    /// Creates a bus without handlers. What is queued counts towards `queued_bytes`, and so do open live queries.
    #[must_use]
    pub fn new(limits: QueryLimits, queued_bytes: Arc<QueuedBytes>) -> Self {
        Self {
            limits: QueryLimits {
                timeout: limits.timeout.min(LONGEST_TIMEOUT),
                ..limits
            },
            state: Mutex::new(State {
                handlers: HashMap::new(),
                subscribers: HashMap::new(),
                queries: HashMap::new(),
                identifiers: HashMap::new(),
                live: Names::new(),
                unread: BTreeMap::new(),
                unread_bytes: 0,
                queued_bytes,
                last_number: 0,
                stopped: false,
            }),
        }
    }

    fn state(&self) -> MutexGuard<'_, State<Q, R, E>> {
        // A panic under the lock costs a query at most, which is no reason to stop the bus.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Connects the handler `name` to `context`. It stays connected until it is dropped.
    ///
    /// Two handlers with one name both receive queries.
    #[must_use]
    pub fn connect(self: &Arc<Self>, context: &str, name: &str) -> QueryHandler<Q, R, E> {
        let ready = Arc::new(Notify::new());
        let settled = Arc::new(Notify::new());
        let mut state = self.state();
        let connection = state.number();
        state.handlers.insert(
            connection,
            Connected {
                context: context.to_owned(),
                name: name.into(),
                subscriptions: HashMap::new(),
                permits: 0,
                waiting: BTreeMap::new(),
                waits: false,
                delivered: 0,
                open: HashMap::new(),
                room: VecDeque::new(),
                cancelled: VecDeque::new(),
                watched: Watched::default(),
                ready: Arc::clone(&ready),
                settled: Arc::clone(&settled),
            },
        );
        QueryHandler {
            bus: Arc::clone(self),
            connection,
            ready,
            settled,
        }
    }

    /// Gives `query` to a handler of its name in `context`, and returns where its results are read.
    ///
    /// `timeout` is the time until the first result, and again until each further one and until the end. It
    /// ends at [`QueryLimits::timeout`]. It doesn't run while the handler has no room for a result.
    ///
    /// Call this in a Tokio runtime, in which the bus watches the timeout.
    ///
    /// # Errors
    ///
    /// Returns [`Error::IdTaken`] if a query of the context with the same identifier is open.
    ///
    /// # Panics
    ///
    /// Panics outside a Tokio runtime if the query is queued for a handler.
    pub fn ask(self: &Arc<Self>, context: &str, query: Query<Q>, timeout: Duration) -> Result<Asked<Q, R, E>, Error>
    where
        Q: Send + Sync + 'static,
        R: Send + 'static,
        E: Send + 'static,
    {
        self.open(context, query, timeout, false)
    }

    /// Opens a live query, and returns where its results and updates are read.
    ///
    /// One handler of the name receives `query` as with [`Queries::ask`], with the same `timeout` for its results.
    ///
    /// Every handler of the name receives [`QueryDelivery::LiveQueryStarted`], also one that subscribes later.
    /// The sender receives the results, then [`Reply::Current`], then the updates. There is no timeout after
    /// the results. If the query ends before these are complete, the live query ends in the same way.
    ///
    /// The query counts as queued until the live query ends.
    ///
    /// # Errors
    ///
    /// Returns [`Error::IdTaken`] if a query of the context with the same identifier is open.
    ///
    /// # Panics
    ///
    /// Panics outside a Tokio runtime if the query is queued for a handler.
    pub fn watch(self: &Arc<Self>, context: &str, query: Query<Q>, timeout: Duration) -> Result<Asked<Q, R, E>, Error>
    where
        Q: Send + Sync + 'static,
        R: Send + 'static,
        E: Send + 'static,
    {
        self.open(context, query, timeout, true)
    }

    fn open(
        self: &Arc<Self>,
        context: &str,
        query: Query<Q>,
        timeout: Duration,
        live: bool,
    ) -> Result<Asked<Q, R, E>, Error>
    where
        Q: Send + Sync + 'static,
        R: Send + 'static,
        E: Send + 'static,
    {
        let timeout = timeout.min(self.limits.timeout);
        let changed = Arc::new(Notify::new());
        let mut state = self.state();
        let query = state.ask(context, query, timeout, live, Arc::clone(&changed))?;
        let waits = !matches!(
            state.queries.get(&query),
            Some(Open {
                place: Place::Over(_),
                ..
            })
        );
        drop(state);
        // A task of its own, because the sender asks for nothing while its client doesn't read.
        let timer = waits.then(|| {
            let bus = Arc::clone(self);
            tokio::spawn(async move {
                loop {
                    let Some(until) = bus.state().check_time(query) else {
                        return;
                    };
                    tokio::time::sleep_until(until).await;
                }
            })
            .abort_handle()
        });
        Ok(Asked {
            bus: Arc::clone(self),
            query,
            changed,
            timer,
        })
    }

    /// Stops the delivery of queries: those that are queued, and all new ones, end as [`Reply::Stopping`]. So do
    /// live queries before [`Reply::Current`].
    ///
    /// Handlers can still complete the queries that they received, and send updates.
    pub fn stop(&self) {
        self.state().stop();
    }

    /// Ends the live queries that [`Queries::stop`] left open, as [`Reply::Stopping`].
    pub fn close(&self) {
        self.state().close();
    }
}

/// The sender's side of a query. Dropping it ends the query.
pub struct Asked<Q, R, E> {
    bus: Arc<Queries<Q, R, E>>,
    query: u64,
    changed: Arc<Notify>,
    timer: Option<AbortHandle>,
}

impl<Q, R, E> fmt::Debug for Asked<Q, R, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Asked")
            .field("query", &self.query)
            .finish_non_exhaustive()
    }
}

impl<Q, R, E> Asked<Q, R, E> {
    /// Returns whether the query was queued for a handler.
    #[must_use]
    pub fn was_queued(&self) -> bool {
        self.timer.is_some()
    }

    /// Waits for the next reply, and returns none after the end.
    ///
    /// Each result that is taken gives the handler room for another one, so call this only when there is
    /// room for it. No reply is lost if the future is dropped before it completes.
    pub async fn next(&mut self) -> Option<Reply<R, E>> {
        loop {
            let taken = self.bus.state().take(self.query);
            match taken {
                Taken::Reply(reply) => return Some(reply),
                // Without the lock, because this can be many updates.
                Taken::End(end, left) => {
                    drop(left);
                    return Some(end);
                }
                Taken::Nothing => self.changed.notified().await,
                Taken::Over => return None,
            }
        }
    }
}

impl<Q, R, E> Drop for Asked<Q, R, E> {
    /// Removes the query from the queue, or tells its handler that it is over.
    fn drop(&mut self) {
        if let Some(timer) = &self.timer {
            timer.abort();
        }
        let left = self.bus.state().leave(self.query);
        // Without the lock, because this can be many results.
        drop(left);
    }
}

/// A connected handler of queries. Dropping it disconnects the handler.
pub struct QueryHandler<Q, R, E> {
    bus: Arc<Queries<Q, R, E>>,
    connection: u64,
    ready: Arc<Notify>,
    settled: Arc<Notify>,
}

impl<Q, R, E> fmt::Debug for QueryHandler<Q, R, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryHandler")
            .field("connection", &self.connection)
            .finish_non_exhaustive()
    }
}

impl<Q, R, E> QueryHandler<Q, R, E> {
    /// Subscribes the handler to query names. Subscribing again changes nothing.
    ///
    /// # Errors
    ///
    /// Returns [`Error::TooManySubscriptions`] if the handler would have more than
    /// [`QueryLimits::subscriptions`]. None of the names is subscribed to then.
    pub fn subscribe(&self, names: impl IntoIterator<Item = String>) -> Result<(), Error> {
        let names = names.into_iter().collect();
        self.bus
            .state()
            .subscribe(self.connection, names, self.bus.limits.subscriptions)
    }

    /// Ends the subscriptions of the handler to `names`. Names without a subscription are ignored.
    ///
    /// The queries that it was given already stay with it, those that are still queued included.
    pub fn unsubscribe(&self, names: impl IntoIterator<Item = String>) {
        let names: HashSet<_> = names.into_iter().collect();
        self.bus.state().unsubscribe(self.connection, &names);
    }

    /// Lets the handler receive `permits` more queries.
    ///
    /// # Errors
    ///
    /// Returns [`Error::TooManyPermits`] if the handler would have more than 10,000 unused permits.
    pub fn permit(&self, permits: u32) -> Result<(), Error> {
        let mut state = self.bus.state();
        let Some(handler) = state.handlers.get_mut(&self.connection) else {
            return Ok(());
        };
        let permits = handler.permits.saturating_add(permits);
        if permits > MAX_PERMITS {
            return Err(Error::TooManyPermits);
        }
        handler.permits = permits;
        handler.wake();
        Ok(())
    }

    /// Receives the next delivery. A query uses one permit, and is open until the handler completes it or
    /// receives [`QueryDelivery::Cancelled`].
    ///
    /// A handler with 10,000 open deliveries receives no further query.
    ///
    /// Call this only when the stream of the handler has room, and from one task at a time. No delivery is
    /// lost if the future is dropped before it completes.
    pub async fn next(&self) -> QueryDelivery<Q>
    where
        Q: Clone,
    {
        loop {
            if let Some(delivery) = self.try_next() {
                return delivery;
            }
            self.ready().await;
        }
    }

    /// Receives the next delivery if there is one, as [`QueryHandler::next`] does.
    ///
    /// Without one, [`QueryHandler::ready`] completes when it is worth another try.
    #[must_use]
    pub fn try_next(&self) -> Option<QueryDelivery<Q>>
    where
        Q: Clone,
    {
        let delivery = self.bus.state().deliver(self.connection)?;
        // Without the lock, because the query of a live one is copied, and can be large.
        Some(match delivery {
            QueryDelivery::Query { number, room, body } => QueryDelivery::Query {
                number,
                room,
                body: Arc::unwrap_or_clone(body),
            },
            QueryDelivery::LiveQueryStarted { number, body } => QueryDelivery::LiveQueryStarted {
                number,
                body: Arc::unwrap_or_clone(body),
            },
            QueryDelivery::Room { number, results } => QueryDelivery::Room { number, results },
            QueryDelivery::Cancelled { number } => QueryDelivery::Cancelled { number },
            QueryDelivery::LiveQueryEnded { number } => QueryDelivery::LiveQueryEnded { number },
        })
    }

    /// Waits until the handler may receive something, after [`QueryHandler::try_next`] returned none.
    pub fn ready(&self) -> impl Future<Output = ()> {
        let waits = Waits::new(self);
        async move {
            // All of it, not only the reference in it, so that it is dropped with the future.
            let waits = waits;
            waits.0.ready.notified().await;
        }
    }

    /// Waits until the handler has no open delivery. Call this from one task at a time.
    pub async fn settled(&self) {
        while self.bus.state().is_unsettled(self.connection) {
            self.settled.notified().await;
        }
    }

    /// Disconnects the handler, as dropping it does. It receives nothing from now on.
    pub fn disconnect(&self) {
        self.bus.state().disconnect(self.connection);
    }

    /// Passes `results` for the delivery `number` on to the sender of the query, each with its size in bytes.
    ///
    /// Results for a delivery that is over are ignored. If the sender leaves too many unread, the query ends
    /// as [`Reply::LeftUnread`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::NeverDelivered`] if the handler received no such delivery.
    pub fn respond(&self, number: u64, results: Vec<(usize, R)>) -> Result<(), Error> {
        let mut state = self.bus.state();
        let Some(query) = state.delivered(self.connection, number)? else {
            return Ok(());
        };
        let passed = results.into_iter();
        let dropped: Vec<_> = passed
            .flat_map(|(size, result)| state.pass(query, size, result, &self.bus.limits))
            .collect();
        drop(state);
        // Without the lock, because this can be many results.
        drop(dropped);
        Ok(())
    }

    /// Ends the delivery `number`, whose sender receives `end` after the results. `size` is that of `end` in
    /// bytes, which counts like a result.
    ///
    /// `end` is `Ok` if the handler returned all results. The sender of a live query then receives
    /// [`Reply::Current`] in place of `end`, and the live query goes on unless its updates were completed already.
    ///
    /// The end of a delivery that is over is ignored.
    ///
    /// # Errors
    ///
    /// Returns [`Error::NeverDelivered`] if the handler received no such delivery.
    pub fn complete(&self, number: u64, size: usize, end: Result<E, E>) -> Result<(), Error> {
        let mut state = self.bus.state();
        let Some(query) = state.delivered(self.connection, number)? else {
            return Ok(());
        };
        if end.is_ok() && state.becomes_current(query) {
            return Ok(());
        }
        let (Ok(end) | Err(end)) = end;
        let end = |state: &mut State<Q, R, E>| state.end(query, Reply::Completed(end));
        let dropped = state.unless_overrun(query, size, &self.bus.limits, end);
        drop(state);
        drop(dropped);
        Ok(())
    }

    /// Passes `update` for the live query `number` on to its sender, who receives it after the current results.
    /// `size` is that of `update` in bytes, which counts like a result.
    ///
    /// An update for a live query that is over is ignored.
    ///
    /// # Errors
    ///
    /// Returns [`Error::NeverStarted`] if the handler received no such live query.
    pub fn update(&self, number: u64, size: usize, update: R) -> Result<(), Error> {
        let mut state = self.bus.state();
        let Some(query) = state.watched(self.connection, number)? else {
            return Ok(());
        };
        let dropped = state.update(query, size, update, &self.bus.limits);
        drop(state);
        drop(dropped);
        Ok(())
    }

    /// Ends the live query `number` for all its handlers. Its sender receives `end` after the current results
    /// and the updates. `size` is that of `end` in bytes, which counts like a result.
    ///
    /// The end of a live query that is over is ignored.
    ///
    /// # Errors
    ///
    /// Returns [`Error::NeverStarted`] if the handler received no such live query.
    pub fn complete_updates(&self, number: u64, size: usize, end: E) -> Result<(), Error> {
        let mut state = self.bus.state();
        let Some(query) = state.watched(self.connection, number)? else {
            return Ok(());
        };
        let by = (self.connection, number);
        let dropped = state.complete_updates(query, by, size, end, &self.bus.limits);
        drop(state);
        drop(dropped);
        Ok(())
    }
}

impl<Q, R, E> Drop for QueryHandler<Q, R, E> {
    /// Ends the queries that are queued for the handler or open with it, as [`Reply::HandlerLost`]. Other live
    /// queries go on.
    fn drop(&mut self) {
        self.disconnect();
    }
}

/// A stream that waits for the next delivery, and takes it at once.
struct Waits<'a, Q, R, E>(&'a QueryHandler<Q, R, E>);

impl<'a, Q, R, E> Waits<'a, Q, R, E> {
    fn new(stream: &'a QueryHandler<Q, R, E>) -> Self {
        if let Some(handler) = stream.bus.state().handlers.get_mut(&stream.connection) {
            handler.waits = true;
            // One can have been queued since the stream found none.
            handler.wake();
        }
        Self(stream)
    }
}

impl<Q, R, E> Drop for Waits<'_, Q, R, E> {
    fn drop(&mut self) {
        if let Some(handler) = self.0.bus.state().handlers.get_mut(&self.0.connection) {
            handler.waits = false;
        }
    }
}

/// The place of a query in a queue: the higher priority first, then the earlier query.
type Turn = (Reverse<i64>, u64);

/// A context, and the identifier of a query in it.
type Identifier = (String, String);

struct State<Q, R, E> {
    /// The connected handlers, by connection.
    handlers: HashMap<u64, Connected<Q>>,
    /// Who is subscribed to what, by context and query name.
    subscribers: HashMap<String, HashMap<String, Subscribers>>,
    /// The queries whose senders have not received the end, by number.
    queries: HashMap<u64, Open<Q, R, E>>,
    /// The numbers of the same queries.
    identifiers: HashMap<Arc<Identifier>, u64>,
    /// The live queries that handlers are told of, by context and query name.
    live: Names,
    /// The queries with unread results or an unread end. The first one is that whose sender has taken nothing for
    /// the longest time.
    unread: BTreeMap<u64, u64>,
    /// The size of all unread results, updates and ends.
    unread_bytes: usize,
    /// The size of what is queued on the node, and of the open live queries.
    queued_bytes: Arc<QueuedBytes>,
    /// The last number that a connection, a query or a place in `unread` got.
    last_number: u64,
    /// Whether no query is delivered any more.
    stopped: bool,
}

/// The handlers of a query name, which take turns.
///
/// Each name has its own turn: with one for all, queries that are always sent in the same order would each
/// go to the same handler.
#[derive(Default)]
struct Subscribers {
    /// In the order in which they subscribed.
    connections: Vec<u64>,
    /// The number of queries of the name.
    turn: usize,
}

struct Connected<Q> {
    context: String,
    name: Arc<str>,
    /// The query names that it is subscribed to.
    subscriptions: HashMap<String, Subscription>,
    permits: u32,
    waiting: BTreeMap<Turn, Waiting<Q>>,
    /// Whether the stream has room and waits for a query, as [`Waits`] does.
    waits: bool,
    /// The number of its last delivery.
    delivered: u64,
    /// The queries that it has not completed, by delivery.
    open: HashMap<u64, u64>,
    /// The deliveries with new room. Those that are over by now are skipped.
    room: VecDeque<u64>,
    /// The deliveries whose end it has to be told.
    cancelled: VecDeque<u64>,
    watched: Watched,
    /// Wakes the stream when it can receive something.
    ready: Arc<Notify>,
    /// Wakes who waits for the end of the last delivery.
    settled: Arc<Notify>,
}

struct Waiting<Q> {
    size: usize,
    /// Shared with the live query, if it is one.
    body: Arc<Q>,
}

/// Results, each with its size.
///
/// Each has its own memory, which is free once it is read. A `VecDeque` would keep the memory of the most
/// results that it ever had, and no limit would count it.
type Results<R> = LinkedList<(usize, R)>;

/// A query whose sender has not received the end.
struct Open<Q, R, E> {
    identifier: Arc<Identifier>,
    place: Place<R, E>,
    /// Absent once it is no longer with a handler.
    measured: Option<Measured>,
    timeout: Duration,
    /// When the time for the next result is up. It counts only while the handler has room.
    until: Instant,
    /// The results that the sender has not taken.
    results: Results<R>,
    /// What only a live query has.
    live: Option<Box<Watching<Q, R, E>>>,
    /// The size of these results, of updates, and of the end.
    bytes: usize,
    /// The place in [`State::unread`], if the sender has something to read.
    turn: Option<u64>,
    /// The room that the handler has not been told of.
    room: u32,
    /// Wakes the sender.
    changed: Arc<Notify>,
}

enum Place<R, E> {
    /// In the queue of the connection.
    Queued(u64, Turn),
    /// With the connection, under the number of the delivery.
    Delivered(u64, u64),
    /// With no connection, because the results of the live query are complete.
    Watching,
    /// The end, which the sender receives after the results and the updates.
    Over(Reply<R, E>),
}

impl<Q, R, E> Open<Q, R, E> {
    /// Whether the handler can send a result, as far as the sender is concerned.
    fn has_room(&self) -> bool {
        self.results.len() < FIRST_RESULTS as usize
    }

    /// Measures that it is no longer with a handler, which `completed` it or not.
    fn leave_handler(&mut self, completed: bool) {
        if let Some(measured) = self.measured.take()
            && completed
        {
            measured.answered();
        }
    }

    /// Returns what the sender can take next before the end, with its size.
    fn next(&mut self) -> Option<(usize, Reply<R, E>)> {
        if let Some((size, result)) = self.results.pop_front() {
            return Some((size, Reply::Result(result)));
        }
        self.live.as_mut()?.next()
    }
}

/// What a sender can take.
enum Taken<R, E> {
    Reply(Reply<R, E>),
    /// The end, and the updates that the sender doesn't receive.
    End(Reply<R, E>, Results<R>),
    /// Nothing yet.
    Nothing,
    /// Nothing, because it received the end.
    Over,
}

impl<Q> Connected<Q> {
    fn can_receive(&self) -> bool {
        self.permits > 0 && self.open.len() < MAX_UNANSWERED
    }

    /// Has the stream ask for a query again, if there is one that the handler can receive.
    fn wake(&mut self) {
        if self.can_receive() && !self.waiting.is_empty() {
            self.waits = false;
            self.ready.notify_one();
        }
    }
}

impl<Q, R, E> State<Q, R, E> {
    fn number(&mut self) -> u64 {
        self.last_number += 1;
        self.last_number
    }

    /// Opens `query`, gives it to a handler if there is one, and returns its number.
    fn ask(
        &mut self,
        context: &str,
        query: Query<Q>,
        timeout: Duration,
        live: bool,
        changed: Arc<Notify>,
    ) -> Result<u64, Error> {
        let identifier = Arc::new((context.to_owned(), query.id));
        if self.identifiers.contains_key(&identifier) {
            return Err(Error::IdTaken);
        }
        let number = self.number();
        let body = Arc::new(query.body);
        let waiting = Waiting {
            size: query.size,
            body: Arc::clone(&body),
        };
        let place = self.give(number, context, &query.name, query.priority, live, waiting);
        let live = live && matches!(place, Place::Queued(..));
        let handler = match place {
            Place::Queued(connection, _) => self.handlers.get(&connection),
            _ => None,
        };
        let subscription = handler.and_then(|handler| handler.subscriptions.get(&query.name));
        let measured = subscription.map(|subscription| subscription.queue(&QUERIES, context, &query.name));
        self.identifiers.insert(Arc::clone(&identifier), number);
        self.queries.insert(
            number,
            Open {
                identifier,
                place,
                measured,
                timeout,
                until: Instant::now() + timeout,
                results: Results::new(),
                live: None,
                bytes: 0,
                turn: None,
                room: 0,
                changed,
            },
        );
        if live {
            self.watch(number, context, query.name, query.size, body);
        }
        Ok(number)
    }

    /// Queues the query `number` for the handler of `name` whose turn it is, and returns its place.
    fn give(
        &mut self,
        number: u64,
        context: &str,
        name: &str,
        priority: i64,
        live: bool,
        mut waiting: Waiting<Q>,
    ) -> Place<R, E> {
        if self.stopped {
            return Place::Over(Reply::Stopping);
        }
        let subscribers = self.subscribers.get_mut(context).and_then(|names| names.get_mut(name));
        let chosen = subscribers.and_then(Subscribers::next);
        let Some((connection, handler)) = chosen.and_then(|chosen| Some((chosen, self.handlers.get_mut(&chosen)?)))
        else {
            return Place::Over(Reply::NoHandler);
        };
        // A handler that keeps up receives the query at once, so the queues of others don't matter to it.
        // The node keeps the query of a live one in any case.
        let delivered = !live && handler.waits && handler.can_receive();
        if handler.waiting.len() >= MAX_QUEUED || !self.queued_bytes.add(waiting.size, delivered) {
            let handler = Arc::clone(&handler.name);
            return Place::Over(Reply::TooManyWaiting { handler });
        }
        if live {
            // The live query has these bytes, until it ends.
            waiting.size = 0;
        }
        let turn = (Reverse(priority), number);
        handler.waiting.insert(turn, waiting);
        handler.wake();
        Place::Queued(connection, turn)
    }

    /// Returns what the handler `connection` receives next, if there is anything.
    fn deliver(&mut self, connection: u64) -> Option<QueryDelivery<Arc<Q>>> {
        let handler = self.handlers.get_mut(&connection)?;
        if let Some(number) = handler.cancelled.pop_front() {
            return Some(QueryDelivery::Cancelled { number });
        }
        while let Some(number) = handler.room.pop_front() {
            let query = handler.open.get(&number);
            if let Some(open) = query.and_then(|query| self.queries.get_mut(query)) {
                let results = mem::take(&mut open.room);
                return Some(QueryDelivery::Room { number, results });
            }
        }
        // Before a query, because this can be the one for the current results.
        if let Some(told) = self.tell(connection) {
            return Some(told);
        }
        let handler = self.handlers.get_mut(&connection)?;
        if !handler.can_receive() {
            return None;
        }
        let ((_, query), Waiting { size, body }) = handler.waiting.pop_first()?;
        self.queued_bytes.remove(size);
        handler.permits -= 1;
        handler.delivered += 1;
        let number = handler.delivered;
        handler.open.insert(number, query);
        if let Some(open) = self.queries.get_mut(&query) {
            open.place = Place::Delivered(connection, number);
            if let Some(measured) = &mut open.measured {
                measured.delivered();
            }
        }
        Some(QueryDelivery::Query {
            number,
            room: FIRST_RESULTS,
            body,
        })
    }

    /// Returns the query of the delivery `number` to `connection`, unless the delivery is over.
    fn delivered(&self, connection: u64, number: u64) -> Result<Option<u64>, Error> {
        let Some(handler) = self.handlers.get(&connection) else {
            return Ok(None);
        };
        if number == 0 || number > handler.delivered {
            return Err(Error::NeverDelivered(number));
        }
        Ok(handler.open.get(&number).copied())
    }

    /// Passes a result on to the sender of `query`, unless the query is over.
    fn pass(&mut self, query: u64, size: usize, result: R, limits: &QueryLimits) -> Vec<Results<R>> {
        self.unless_overrun(query, size, limits, |state| {
            if let Some(open) = state.queries.get_mut(&query) {
                open.results.push_back((size, result));
                open.until = Instant::now() + open.timeout;
                open.changed.notify_one();
            }
        })
    }

    /// Counts `size` as unread by the sender of `query`, and has `add` add what has that size.
    ///
    /// Queries whose senders have too much unread then end. Returns their results.
    fn unless_overrun(
        &mut self,
        query: u64,
        size: usize,
        limits: &QueryLimits,
        add: impl FnOnce(&mut Self),
    ) -> Vec<Results<R>> {
        let turn = self.number();
        let mut dropped = Vec::new();
        let Some(open) = self.queries.get_mut(&query) else {
            return dropped;
        };
        if matches!(open.place, Place::Over(_)) {
            return dropped;
        }
        // One result can have any size, or a sender could never read it.
        if open.bytes > 0 && open.bytes.saturating_add(size) > limits.unread_bytes {
            dropped.extend(self.overrun(query));
            return dropped;
        }
        if open.turn.is_none() {
            open.turn = Some(turn);
            self.unread.insert(turn, query);
        }
        open.bytes += size;
        self.unread_bytes += size;
        add(self);
        while self.unread_bytes > limits.unread_total_bytes && self.unread_bytes > size {
            let Some((_, &first)) = self.unread.first_key_value() else {
                break;
            };
            dropped.extend(self.overrun(first));
        }
        dropped
    }

    /// Ends `query` because its sender left too much unread, and returns its results.
    fn overrun(&mut self, query: u64) -> Option<Results<R>> {
        let results = self.take_results(query)?;
        self.end(query, Reply::LeftUnread);
        // What the sender reads next is the end, whether or not it knows that it has all results.
        self.queries.get_mut(&query)?.live = None;
        Some(results)
    }

    /// Takes all unread results and updates of `query`. Nothing of it counts as unread then.
    fn take_results(&mut self, query: u64) -> Option<Results<R>> {
        let open = self.queries.get_mut(&query)?;
        if let Some(turn) = open.turn.take() {
            self.unread.remove(&turn);
        }
        self.unread_bytes -= mem::take(&mut open.bytes);
        let mut results = mem::take(&mut open.results);
        if let Some(live) = &mut open.live {
            results.append(&mut live.updates);
        }
        Some(results)
    }

    /// Returns the next reply for the sender of `query`, and counts it as read.
    fn take(&mut self, query: u64) -> Taken<R, E> {
        let turn = self.number();
        let Some(open) = self.queries.get_mut(&query) else {
            return Taken::Over;
        };
        let had_room = open.has_room();
        let Some((size, reply)) = open.next() else {
            if !matches!(open.place, Place::Over(_)) {
                return Taken::Nothing;
            }
            let left = self.take_results(query).unwrap_or_default();
            return match self.remove(query) {
                Some(Open {
                    place: Place::Over(end),
                    ..
                }) => Taken::End(end, left),
                _ => Taken::Over,
            };
        };
        open.bytes -= size;
        self.unread_bytes -= size;
        if let Some(before) = open.turn.take() {
            self.unread.remove(&before);
        }
        if open.bytes > 0 {
            open.turn = Some(turn);
            self.unread.insert(turn, query);
        }
        if !had_room && open.has_room() {
            open.until = Instant::now() + open.timeout;
        }
        if let Place::Delivered(connection, number) = open.place
            && let Some(handler) = self.handlers.get_mut(&connection)
        {
            open.room += 1;
            if open.room == 1 {
                handler.room.push_back(number);
                handler.ready.notify_one();
            }
        }
        Taken::Reply(reply)
    }

    /// Ends `query` if its time is up, and returns when to check it again if it is not over.
    fn check_time(&mut self, query: u64) -> Option<Instant> {
        let now = Instant::now();
        let open = self.queries.get(&query)?;
        let connection = match open.place {
            Place::Queued(connection, _) | Place::Delivered(connection, _) => connection,
            Place::Watching | Place::Over(_) => return None,
        };
        if !open.has_room() {
            // The time starts anew once there is room, so it can't be up before.
            return Some(now + open.timeout);
        }
        if open.until > now {
            return Some(open.until);
        }
        let handler = Arc::clone(&self.handlers.get(&connection)?.name);
        let end = match open.place {
            Place::Queued(..) => Reply::NoPermitInTime { handler },
            _ => Reply::TimeUp { handler },
        };
        self.end(query, end);
        None
    }

    /// Ends `query`. Its sender receives `end` after the results.
    fn end(&mut self, query: u64, end: Reply<R, E>) {
        let Some(open) = self.queries.get_mut(&query) else {
            return;
        };
        let completed = matches!(end, Reply::Completed(_));
        let place = mem::replace(&mut open.place, Place::Over(end));
        open.leave_handler(completed);
        open.changed.notify_one();
        self.release(&place, completed);
        self.end_watching(query);
    }

    /// Takes a query from its handler, which is told unless it `completed` the query.
    fn release(&mut self, place: &Place<R, E>, completed: bool) {
        match place {
            Place::Queued(connection, turn) => {
                let handler = self.handlers.get_mut(connection);
                if let Some(waiting) = handler.and_then(|handler| handler.waiting.remove(turn)) {
                    self.queued_bytes.remove(waiting.size);
                }
            }
            Place::Delivered(connection, number) => {
                let Some(handler) = self.handlers.get_mut(connection) else {
                    return;
                };
                handler.open.remove(number);
                if handler.open.is_empty() {
                    handler.settled.notify_one();
                }
                if !completed {
                    handler.cancelled.push_back(*number);
                    handler.ready.notify_one();
                }
                handler.wake();
            }
            Place::Watching | Place::Over(_) => {}
        }
    }

    /// Ends `query`, whose sender is gone, and returns its results.
    fn leave(&mut self, query: u64) -> Option<Results<R>> {
        let results = self.take_results(query)?;
        self.end_watching(query);
        let open = self.remove(query)?;
        self.release(&open.place, false);
        Some(results)
    }

    /// Forgets `query`, which has no results, and frees its identifier.
    fn remove(&mut self, query: u64) -> Option<Open<Q, R, E>> {
        let open = self.queries.remove(&query)?;
        self.identifiers.remove(&open.identifier);
        Some(open)
    }

    fn is_unsettled(&self, connection: u64) -> bool {
        let handler = self.handlers.get(&connection);
        handler.is_some_and(|handler| !handler.open.is_empty())
    }

    /// Ends every queued query. No query is queued from now on.
    fn stop(&mut self) {
        self.stopped = true;
        let handlers = self.handlers.values();
        let queued: Vec<u64> = handlers
            .flat_map(|handler| handler.waiting.keys())
            .map(|(_, query)| *query)
            .collect();
        for query in queued {
            self.end(query, Reply::Stopping);
        }
        self.stop_watching();
    }

    fn subscribe(&mut self, connection: u64, names: HashSet<String>, limit: usize) -> Result<(), Error> {
        let Some(handler) = self.handlers.get_mut(&connection) else {
            return Ok(());
        };
        let added = names.iter().filter(|name| !handler.subscriptions.contains_key(*name));
        if handler.subscriptions.len() + added.count() > limit {
            return Err(Error::TooManySubscriptions(limit));
        }
        let context = handler.context.clone();
        let subscribers = self.subscribers.entry(context.clone()).or_default();
        let mut added = Vec::new();
        for name in names {
            if let Entry::Vacant(subscription) = handler.subscriptions.entry(name.clone()) {
                subscription.insert(Subscription::new(&QUERIES, &context, &name));
                subscribers
                    .entry(name.clone())
                    .or_default()
                    .connections
                    .push(connection);
                added.push(name);
            }
        }
        for name in added {
            self.catch_up(connection, &context, &name);
        }
        Ok(())
    }

    fn unsubscribe(&mut self, connection: u64, names: &HashSet<String>) {
        let Some(handler) = self.handlers.get_mut(&connection) else {
            return;
        };
        let Some(subscribers) = self.subscribers.get_mut(&handler.context) else {
            return;
        };
        for name in names {
            if handler.subscriptions.remove(name).is_none() {
                continue;
            }
            if let Some(subscribed) = subscribers.get_mut(name) {
                subscribed.connections.retain(|other| *other != connection);
                if subscribed.connections.is_empty() {
                    subscribers.remove(name);
                }
            }
        }
        if subscribers.is_empty() {
            self.subscribers.remove(&handler.context);
        }
    }

    fn disconnect(&mut self, connection: u64) {
        let Some(handler) = self.handlers.get(&connection) else {
            return;
        };
        let names = handler.subscriptions.keys().cloned().collect();
        self.unsubscribe(connection, &names);
        let Some(handler) = self.handlers.remove(&connection) else {
            return;
        };
        self.leave_watched(connection, handler.watched);
        for ((_, query), waiting) in handler.waiting {
            self.queued_bytes.remove(waiting.size);
            let handler = Arc::clone(&handler.name);
            self.end(
                query,
                Reply::HandlerLost {
                    handler,
                    delivered: false,
                },
            );
        }
        for query in handler.open.into_values() {
            let handler = Arc::clone(&handler.name);
            self.end(
                query,
                Reply::HandlerLost {
                    handler,
                    delivered: true,
                },
            );
        }
    }
}

impl Subscribers {
    /// Returns the connection whose turn it is, and moves the turn on.
    fn next(&mut self) -> Option<u64> {
        let at = self.turn.checked_rem(self.connections.len())?;
        self.turn = self.turn.wrapping_add(1);
        self.connections.get(at).copied()
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use proptest::prelude::{Just, Strategy, any, prop_oneof, proptest};

    use super::{Asked, Place, Queries, Query, QueryDelivery, QueryHandler, QueryLimits};
    use crate::queued::QueuedBytes;

    const LIMITS: QueryLimits = QueryLimits {
        subscriptions: 2,
        timeout: Duration::from_secs(10),
        unread_bytes: 6,
        unread_total_bytes: 9,
    };

    /// What senders and handlers do. A number picks one of those that exist.
    #[derive(Debug, Clone)]
    enum Step {
        Connect,
        Disconnect(usize),
        Subscribe(usize, u8),
        Unsubscribe(usize, u8),
        Permit(usize),
        Receive(usize),
        Respond(usize, u64, usize),
        Complete(usize, u64, usize, bool),
        Update(usize, u64, usize),
        CompleteUpdates(usize, u64, usize),
        Ask {
            live: bool,
            id: u8,
            name: u8,
            priority: i64,
            size: usize,
        },
        Read(usize),
        Leave(usize),
        Wait(u64),
        Stop,
        Close,
    }

    fn step() -> impl Strategy<Value = Step> {
        let one = any::<usize>;
        prop_oneof![
            2 => Just(Step::Connect),
            1 => one().prop_map(Step::Disconnect),
            3 => (one(), 0..3_u8).prop_map(|(at, name)| Step::Subscribe(at, name)),
            1 => (one(), 0..3_u8).prop_map(|(at, name)| Step::Unsubscribe(at, name)),
            3 => one().prop_map(Step::Permit),
            6 => one().prop_map(Step::Receive),
            6 => (one(), 1..4_u64, 0..4_usize).prop_map(|(at, number, size)| Step::Respond(at, number, size)),
            3 => (one(), 1..4_u64, 0..4_usize, any::<bool>())
                .prop_map(|(at, number, size, all)| Step::Complete(at, number, size, all)),
            4 => (one(), 1..5_u64, 0..4_usize).prop_map(|(at, number, size)| Step::Update(at, number, size)),
            1 => (one(), 1..5_u64, 0..4_usize).prop_map(|(at, number, size)| Step::CompleteUpdates(at, number, size)),
            8 => (any::<bool>(), 0..12_u8, 0..3_u8, -1..2_i64, 0..4_usize)
                .prop_map(|(live, id, name, priority, size)| Step::Ask { live, id, name, priority, size }),
            4 => one().prop_map(Step::Read),
            1 => one().prop_map(Step::Leave),
            1 => prop_oneof![Just(1), Just(5), Just(11)].prop_map(Step::Wait),
        ]
    }

    type Bus = Queries<(), (), ()>;

    /// Checks that the parts of the state agree with each other.
    fn check(bus: &Bus, senders: usize) {
        let state = bus.state();
        let waiting = || state.handlers.values().flat_map(|handler| handler.waiting.iter());
        let open: usize = state.handlers.values().map(|handler| handler.open.len()).sum();
        let sizes: usize = waiting().map(|(_, waiting)| waiting.size).sum();
        assert_eq!(state.queued_bytes.used(), sizes + state.check_live());
        assert!(!state.stopped || waiting().count() == 0);
        assert_eq!(state.identifiers.len(), state.queries.len());
        assert!(state.queries.len() <= senders, "a query outlives its sender");

        let (mut held, mut unread, mut given) = (0, 0, 0);
        for (number, query) in &state.queries {
            assert_eq!(state.identifiers[&query.identifier], *number);
            let updates = query.live.iter().flat_map(|live| &live.updates);
            let results: usize = query.results.iter().chain(updates).map(|(size, ())| size).sum();
            assert!(results <= query.bytes);
            assert!(query.bytes <= LIMITS.unread_bytes);
            held += query.bytes;
            if let Some(turn) = query.turn {
                assert_eq!(state.unread[&turn], *number);
                unread += 1;
            } else {
                assert_eq!(query.bytes, 0);
            }
            match query.place {
                Place::Queued(connection, turn) => assert!(state.handlers[&connection].waiting.contains_key(&turn)),
                Place::Delivered(connection, delivery) => {
                    assert_eq!(state.handlers[&connection].open[&delivery], *number);
                    assert!(results == query.bytes || query.live.is_some());
                }
                Place::Watching => {
                    assert_eq!(results, query.bytes);
                    assert!(query.live.is_some());
                    continue;
                }
                Place::Over(_) => continue,
            }
            given += 1;
        }
        assert_eq!(given, waiting().count() + open);
        assert_eq!(state.unread_bytes, held);
        assert_eq!(state.unread.len(), unread);
        assert!(held <= LIMITS.unread_total_bytes);

        for (connection, handler) in &state.handlers {
            for name in handler.subscriptions.keys() {
                let subscribed = &state.subscribers[&handler.context][name].connections;
                assert_eq!(subscribed.iter().filter(|other| *other == connection).count(), 1);
            }
        }
        let subscriptions: usize = state.handlers.values().map(|handler| handler.subscriptions.len()).sum();
        let subscribed = state.subscribers.values().flat_map(|names| names.values());
        let subscribed: Vec<_> = subscribed.map(|subscribers| subscribers.connections.len()).collect();
        assert!(!subscribed.contains(&0));
        assert_eq!(subscribed.iter().sum::<usize>(), subscriptions);
    }

    async fn run(steps: Vec<Step>) {
        let bus = Arc::new(Bus::new(LIMITS, Arc::new(QueuedBytes::new(6))));
        let mut handlers: Vec<QueryHandler<(), (), ()>> = Vec::new();
        let mut senders: Vec<Asked<(), (), ()>> = Vec::new();
        let mut context = Context::from_waker(Waker::noop());
        for step in steps {
            let pick = |at: usize| at.checked_rem(handlers.len()).map(|at| &handlers[at]);
            match step {
                Step::Connect => handlers.push(bus.connect("context", "one")),
                Step::Disconnect(at) if !handlers.is_empty() => drop(handlers.remove(at % handlers.len())),
                Step::Leave(at) if !senders.is_empty() => drop(senders.remove(at % senders.len())),
                Step::Read(at) if !senders.is_empty() => {
                    let at = at % senders.len();
                    let _reply = pin!(senders[at].next()).poll(&mut context);
                }
                Step::Disconnect(_) | Step::Leave(_) | Step::Read(_) => {}
                Step::Subscribe(at, name) => {
                    let _limit = pick(at).map(|handler| handler.subscribe([name.to_string()]));
                }
                Step::Unsubscribe(at, name) => {
                    let _none = pick(at).map(|handler| handler.unsubscribe([name.to_string()]));
                }
                Step::Permit(at) => {
                    let _none = pick(at).map(|handler| handler.permit(2));
                }
                Step::Receive(at) => {
                    if let Some(QueryDelivery::Room { results, .. }) = pick(at).and_then(QueryHandler::try_next) {
                        assert!(results > 0, "room for nothing");
                    }
                }
                Step::Respond(at, number, size) => {
                    let _never = pick(at).map(|handler| handler.respond(number, vec![(size, ())]));
                }
                Step::Complete(at, number, size, all) => {
                    let end = if all { Ok(()) } else { Err(()) };
                    let _never = pick(at).map(|handler| handler.complete(number, size, end));
                }
                Step::Update(at, number, size) => {
                    let _never = pick(at).map(|handler| handler.update(number, size, ()));
                }
                Step::CompleteUpdates(at, number, size) => {
                    let _never = pick(at).map(|handler| handler.complete_updates(number, size, ()));
                }
                Step::Ask {
                    live,
                    id,
                    name,
                    priority,
                    size,
                } => {
                    let query = Query {
                        id: id.to_string(),
                        name: name.to_string(),
                        priority,
                        size,
                        body: (),
                    };
                    senders.extend(if live {
                        bus.watch("context", query, LIMITS.timeout)
                    } else {
                        bus.ask("context", query, LIMITS.timeout)
                    });
                }
                Step::Stop => bus.stop(),
                Step::Close => {
                    bus.stop();
                    bus.close();
                }
                Step::Wait(seconds) => tokio::time::sleep(Duration::from_secs(seconds)).await,
            }
            check(&bus, senders.len());
        }

        drop(handlers);
        bus.stop();
        bus.close();
        for sender in &mut senders {
            while let Poll::Ready(reply) = pin!(sender.next()).poll(&mut context) {
                if reply.is_none() {
                    break;
                }
            }
        }
        check(&bus, senders.len());
        let state = bus.state();
        assert!(state.queries.is_empty(), "a query outlives its handler");
        assert!(state.subscribers.is_empty());
        assert!(state.live.is_empty());
    }

    /// Random steps seldom reach this.
    #[tokio::test(start_paused = true)]
    async fn a_handler_that_was_not_told_of_a_live_query_before_a_stop_leaves_nothing() {
        let live = Step::Ask {
            live: true,
            id: 1,
            name: 1,
            priority: 0,
            size: 1,
        };
        run(vec![
            Step::Connect,
            Step::Subscribe(0, 1),
            Step::Permit(0),
            live,
            Step::Receive(0),
            Step::Receive(0),
            Step::Complete(0, 1, 1, true),
            Step::Connect,
            Step::Subscribe(1, 1),
            Step::Stop,
            Step::Disconnect(1),
        ])
        .await;
    }

    proptest! {
        #[test]
        fn the_state_is_consistent_after_every_step(
            mut steps in proptest::collection::vec(step(), 1..120),
            stop in 0..240_usize,
            close in any::<bool>(),
        ) {
            // Half of the runs have one stop.
            if stop < steps.len() {
                steps.insert(stop, if close { Step::Close } else { Step::Stop });
            }
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();
            runtime.block_on(run(steps));
        }
    }
}

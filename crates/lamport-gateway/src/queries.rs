//! The query bus of one node.
//!
//! A handler connects, says which application it is an instance of, subscribes to query
//! names, and gives permits: the number of queries it will take. A query is given to one
//! instance of each application that handles its name, or to one handler in all when its
//! sender wants one answer, at once and for good. It waits at each of them, by priority,
//! for a permit. An answer is passed on as it comes, and the query ends when each handler
//! it was given to has completed it or has left. A failure is kept back until then, and
//! dropped when a handler answers after it.
//!
//! A handler may send a query as many responses as its sender has room for: a first
//! allowance comes with the query, and more as the sender takes what was sent. So a slow
//! sender slows its own query and no other.
//!
//! A subscription query is told to every handler of its name. What they send for it is
//! passed on in the order it comes, one permit of the subscriber's each, until the
//! subscriber ends it.
//!
//! Everything the bus decides is decided under one lock and without I/O.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::fmt;
use std::future::poll_fn;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

/// Number of queries that may wait for one handler's permits.
///
/// As for commands: a handler that gives no permits would otherwise fill the node's memory
/// with what its senders keep asking.
const MAX_WAITING: usize = 10_000;

/// Number of responses a handler may send to a query before its sender took any.
const FIRST_RESPONSES: u64 = 32;

/// Number of responses the sender takes from a handler before the handler is allowed as
/// many more.
const MORE_RESPONSES: u64 = 16;

/// A query on its way to its handlers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Query<Q> {
    /// The identifier its handlers' responses name it by.
    pub id: String,
    /// The name handlers subscribe to.
    pub name: String,
    /// Higher goes first among the queries that wait for one handler.
    pub priority: i64,
    /// Whether one handler is asked, whatever number of applications handle the name.
    pub single: bool,
    /// The query as a handler is to receive it.
    pub body: Q,
}

/// What the bus sends a connected handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Delivery<Q, S> {
    /// A query to answer.
    Query {
        /// The query as its sender gave it.
        body: Q,
        /// How long it waited for a permit of the handler.
        waited: Duration,
    },
    /// The handler may send the query `query` this many more responses.
    Responses {
        /// The query's identifier.
        query: String,
        /// The number of responses.
        permits: u64,
    },
    /// The sender of the query `query` no longer waits for it.
    Cancel {
        /// The query's identifier.
        query: String,
    },
    /// What a subscriber says about a subscription query: that it begins, that it ends, or
    /// that it wants an initial result.
    Subscription(S),
}

/// Where a connected handler reads what the bus sends it.
pub type Deliveries<Q, S> = mpsc::UnboundedReceiver<Delivery<Q, S>>;

/// What the sender of a query is told, apart from the query's end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply<R> {
    /// A handler's response.
    Response(R),
    /// A handler the query was given to left before it completed the query, and no handler
    /// answered after that.
    HandlerLost {
        /// The handler, as it named itself.
        client: String,
    },
    /// Too many queries already wait for a handler the query would be given to, and no
    /// handler answered after that.
    Overloaded {
        /// The handler, as it named itself.
        client: String,
    },
}

/// What the subscriber of a subscription query is told.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Told<U> {
    /// What a handler sent for the subscription.
    Update(U),
    /// A handler sent something the subscriber had no permit for. The subscription has
    /// ended, and its handlers are told.
    OutOfPermits,
}

/// The query bus of one node.
///
/// `Q` is a query as a handler receives it and `R` a response to it; `S` is what a
/// subscriber says to the handlers of a subscription query and `U` what they send back.
pub struct Queries<Q, R, S, U> {
    state: Mutex<State<Q, R, S, U>>,
}

impl<Q, R, S, U> fmt::Debug for Queries<Q, R, S, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state();
        f.debug_struct("Queries")
            .field("handlers", &state.handlers.len())
            .field("queries", &state.queries.len())
            .field("subscriptions", &state.watches.len())
            .finish_non_exhaustive()
    }
}

impl<Q, R, S, U> Default for Queries<Q, R, S, U> {
    fn default() -> Self {
        Self::new()
    }
}

struct State<Q, R, S, U> {
    /// The connected handlers, by the number of their connection.
    handlers: HashMap<u64, Connected<Q, S>>,
    /// Who is subscribed to what: context, then query name, in the order they subscribed.
    subscribers: HashMap<String, HashMap<String, Vec<u64>>>,
    /// The queries whose senders still wait, by their number.
    queries: HashMap<u64, Open<R>>,
    /// The subscription queries whose subscribers are still there, by their number.
    watches: HashMap<u64, Watching<S, U>>,
    /// The number of the subscription query handlers mean by an identifier, per context.
    watched: HashMap<(String, String), u64>,
    /// The number the next connection, query, or subscription query gets.
    next: u64,
    /// Counts the queries asked, which takes turns among the instances of an application.
    turn: usize,
}

struct Connected<Q, S> {
    context: String,
    /// The handler as it named itself, empty until it did.
    client: String,
    /// The application the handler is an instance of, empty until it said.
    component: String,
    permits: u64,
    waiting: BinaryHeap<Waiting<Q>>,
    /// The queries the handler was sent and has not completed, by their identifier. Queries
    /// that share an identifier are answered in the order they were sent.
    open: HashMap<String, VecDeque<u64>>,
    deliveries: mpsc::UnboundedSender<Delivery<Q, S>>,
}

struct Waiting<Q> {
    priority: i64,
    sequence: u64,
    /// The number of the query.
    query: u64,
    id: String,
    body: Q,
    since: Instant,
}

impl<Q> PartialEq for Waiting<Q> {
    fn eq(&self, other: &Self) -> bool {
        self.sequence == other.sequence
    }
}

impl<Q> Eq for Waiting<Q> {}

impl<Q> PartialOrd for Waiting<Q> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<Q> Ord for Waiting<Q> {
    /// The greater goes first: the higher priority, then the earlier query.
    fn cmp(&self, other: &Self) -> Ordering {
        self.priority
            .cmp(&other.priority)
            .then_with(|| other.sequence.cmp(&self.sequence))
    }
}

/// A query whose sender still waits.
struct Open<R> {
    id: String,
    /// Where the sender reads, with the connection each reply came from. `None` once every
    /// handler the query was given to is done with it.
    replies: Option<mpsc::UnboundedSender<(u64, Reply<R>)>>,
    /// The handlers that are not done with the query, each with the number of its responses
    /// the sender took since the handler was last allowed more.
    pending: HashMap<u64, u64>,
    /// The handlers the query was sent to, which are told when the sender stops waiting.
    sent: Vec<u64>,
    /// The latest failure, with the handler it came from. It is kept back until the query
    /// ends, and dropped when a handler answers after it.
    failure: Option<(u64, Reply<R>)>,
}

impl<R> Open<R> {
    /// Passes a reply on to the sender, and with it drops the failure that was kept back.
    fn pass(&mut self, connection: u64, reply: Reply<R>) {
        self.failure = None;
        self.send(connection, reply);
    }

    fn send(&self, connection: u64, reply: Reply<R>) {
        if let Some(replies) = &self.replies {
            // A sender that stopped waiting is not told.
            let _gone = replies.send((connection, reply));
        }
    }
}

/// A subscription query whose subscriber is still there.
struct Watching<S, U> {
    context: String,
    id: String,
    /// The handlers that were told of the subscription.
    handlers: Vec<u64>,
    permits: u64,
    /// Where the subscriber reads. `None` once it was told that it is out of permits.
    updates: Option<mpsc::UnboundedSender<Told<U>>>,
    /// What tells a handler that the subscription has ended. `None` once they were told,
    /// after which nothing is passed on.
    unsubscribe: Option<S>,
}

impl<Q, R, S, U> State<Q, R, S, U> {
    fn number(&mut self) -> u64 {
        let number = self.next;
        self.next += 1;
        number
    }

    /// The live handlers among `connections`, one of each application: the instance whose
    /// turn it is. Applications come in the order their first instance comes.
    fn one_of_each(&self, connections: &[u64]) -> Vec<u64> {
        let mut applications: Vec<(&str, Vec<u64>)> = Vec::new();
        for connection in connections {
            let Some(handler) = self.handlers.get(connection) else {
                continue;
            };
            match applications
                .iter_mut()
                .find(|(component, _)| *component == handler.component)
            {
                Some((_, instances)) => instances.push(*connection),
                None => applications.push((&handler.component, vec![*connection])),
            }
        }
        applications
            .into_iter()
            .map(|(_, instances)| instances[self.turn % instances.len()])
            .collect()
    }

    /// The handlers subscribed to the queries named `name` in `context`.
    fn subscribed(&self, context: &str, name: &str) -> Vec<u64> {
        self.subscribers
            .get(context)
            .and_then(|names| names.get(name))
            .map(|subscribed| {
                subscribed
                    .iter()
                    .copied()
                    .filter(|connection| self.handlers.contains_key(connection))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Sends the handler `connection` the queries it has permits for.
    fn deliver(&mut self, connection: u64) {
        let Self { handlers, queries, .. } = self;
        let Some(handler) = handlers.get_mut(&connection) else {
            return;
        };
        while handler.permits > 0 {
            let Some(next) = handler.waiting.pop() else { return };
            // A sender that stopped waiting has no use for an answer, and its query is not
            // worth a permit.
            let Some(open) = queries.get_mut(&next.query) else {
                continue;
            };
            let query = Delivery::Query {
                body: next.body,
                waited: next.since.elapsed(),
            };
            if handler.deliveries.send(query).is_err() {
                // The connection is going away; its handle fails what it holds when it drops.
                handler.waiting.clear();
                return;
            }
            let _sent = handler.deliveries.send(Delivery::Responses {
                query: next.id.clone(),
                permits: FIRST_RESPONSES,
            });
            handler.permits -= 1;
            handler.open.entry(next.id).or_default().push_back(next.query);
            open.sent.push(connection);
        }
    }

    /// Records that the handler `connection` is done with the query `query`, with a
    /// failure if that is how.
    fn done(&mut self, query: u64, connection: u64, failure: Option<Reply<R>>) {
        let Some(open) = self.queries.get_mut(&query) else {
            return;
        };
        if !open.pending.contains_key(&connection) {
            return;
        }
        if let Some(failure) = failure {
            open.failure = Some((connection, failure));
        }
        open.pending.remove(&connection);
        if open.pending.is_empty() {
            // The failure that no answer followed is the last thing the sender is told.
            if let Some((from, failure)) = open.failure.take() {
                open.send(from, failure);
            }
            open.replies = None;
        }
    }

    /// Tells its handlers that the subscription query `watch` has ended, once.
    fn unwatch(&mut self, watch: u64)
    where
        S: Clone,
    {
        let Some(watching) = self.watches.get_mut(&watch) else {
            return;
        };
        let Some(unsubscribe) = watching.unsubscribe.take() else {
            return;
        };
        for connection in &watching.handlers {
            if let Some(handler) = self.handlers.get(connection) {
                let _gone = handler.deliveries.send(Delivery::Subscription(unsubscribe.clone()));
            }
        }
    }
}

impl<Q, R, S, U> Queries<Q, R, S, U> {
    /// Creates a bus nobody is connected to.
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: Mutex::new(State {
                handlers: HashMap::new(),
                subscribers: HashMap::new(),
                queries: HashMap::new(),
                watches: HashMap::new(),
                watched: HashMap::new(),
                next: 0,
                turn: 0,
            }),
        }
    }

    fn state(&self) -> MutexGuard<'_, State<Q, R, S, U>> {
        // Nothing under the lock can leave the state half changed in a way that matters
        // more than a lost query, so a panic elsewhere does not stop the bus.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Connects a handler of the context `context`.
    ///
    /// Returns the handler's side of the bus, and what the bus sends it. The handler is
    /// connected until its side is dropped.
    #[must_use]
    pub fn connect(self: &Arc<Self>, context: &str) -> (QueryHandler<Q, R, S, U>, Deliveries<Q, S>) {
        let (deliveries, received) = mpsc::unbounded_channel();
        let mut state = self.state();
        let connection = state.number();
        state.handlers.insert(
            connection,
            Connected {
                context: context.to_owned(),
                client: String::new(),
                component: String::new(),
                permits: 0,
                waiting: BinaryHeap::new(),
                open: HashMap::new(),
                deliveries,
            },
        );
        let handler = QueryHandler {
            bus: Arc::clone(self),
            connection,
        };
        (handler, received)
    }

    /// Gives `query` to the handlers of its name in `context`, and returns where their
    /// replies are read, or `None` if nobody handles the name.
    ///
    /// The handlers are chosen here. Dropping what is returned ends the query: handlers it
    /// was sent to are told, and it is taken back from those it still waits for.
    #[must_use]
    pub fn ask(self: &Arc<Self>, context: &str, query: &Query<Q>) -> Option<Asked<Q, R, S, U>>
    where
        Q: Clone,
    {
        let mut state = self.state();
        state.turn = state.turn.wrapping_add(1);
        let subscribed = state.subscribed(context, &query.name);
        let chosen = if query.single {
            subscribed
                .get(state.turn % subscribed.len().max(1))
                .map(|one| vec![*one])
                .unwrap_or_default()
        } else {
            state.one_of_each(&subscribed)
        };
        if chosen.is_empty() {
            return None;
        }
        let number = state.number();
        let (replies, read) = mpsc::unbounded_channel();
        state.queries.insert(
            number,
            Open {
                id: query.id.clone(),
                replies: Some(replies),
                pending: chosen.iter().map(|connection| (*connection, 0)).collect(),
                sent: Vec::new(),
                failure: None,
            },
        );
        let since = Instant::now();
        for connection in chosen {
            let Some(handler) = state.handlers.get_mut(&connection) else {
                continue;
            };
            if handler.waiting.len() >= MAX_WAITING {
                let client = handler.client.clone();
                state.done(number, connection, Some(Reply::Overloaded { client }));
                continue;
            }
            handler.waiting.push(Waiting {
                priority: query.priority,
                sequence: number,
                query: number,
                id: query.id.clone(),
                body: query.body.clone(),
                since,
            });
            state.deliver(connection);
        }
        drop(state);
        Some(Asked {
            bus: Arc::clone(self),
            query: number,
            replies: read,
            taken: None,
        })
    }

    /// Tells every handler of the queries named `name` in `context` of a subscription
    /// query, with `subscribe`, and returns where what they send for it is read, or `None`
    /// if nobody handles the name.
    ///
    /// Handlers name the subscription by `id` in what they send. `unsubscribe` is what they
    /// are told when it ends: when the subscriber says so, has no permit for something a
    /// handler sent, or drops what is returned. A handler that subscribes to the name
    /// later is not told of it.
    #[must_use]
    pub fn watch(
        self: &Arc<Self>,
        context: &str,
        name: &str,
        id: &str,
        subscribe: &S,
        unsubscribe: S,
    ) -> Option<Watch<Q, R, S, U>>
    where
        S: Clone,
    {
        let mut state = self.state();
        let handlers = state.subscribed(context, name);
        if handlers.is_empty() {
            return None;
        }
        for connection in &handlers {
            if let Some(handler) = state.handlers.get(connection) {
                let _gone = handler.deliveries.send(Delivery::Subscription(subscribe.clone()));
            }
        }
        let number = state.number();
        let (updates, read) = mpsc::unbounded_channel();
        state.watches.insert(
            number,
            Watching {
                context: context.to_owned(),
                id: id.to_owned(),
                handlers,
                permits: 0,
                updates: Some(updates),
                unsubscribe: Some(unsubscribe),
            },
        );
        // Handlers mean the latest subscription of an identifier by it.
        state.watched.insert((context.to_owned(), id.to_owned()), number);
        drop(state);
        Some(Watch {
            bus: Arc::clone(self),
            subscription: number,
            updates: read,
        })
    }
}

/// A connected handler's side of the bus. Dropping it disconnects the handler.
pub struct QueryHandler<Q, R, S, U> {
    bus: Arc<Queries<Q, R, S, U>>,
    connection: u64,
}

impl<Q, R, S, U> fmt::Debug for QueryHandler<Q, R, S, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryHandler")
            .field("connection", &self.connection)
            .finish_non_exhaustive()
    }
}

impl<Q, R, S, U> QueryHandler<Q, R, S, U> {
    /// Records what the handler calls itself and which application it is an instance of.
    ///
    /// The name is what senders are told when the handler leaves. An empty one of either
    /// leaves what was recorded before.
    pub fn name(&self, client: &str, component: &str) {
        let mut state = self.bus.state();
        if let Some(handler) = state.handlers.get_mut(&self.connection) {
            if !client.is_empty() && handler.client != client {
                client.clone_into(&mut handler.client);
            }
            if !component.is_empty() && handler.component != component {
                component.clone_into(&mut handler.component);
            }
        }
    }

    /// Subscribes the handler to the queries named `name`. Subscribing again changes
    /// nothing.
    pub fn subscribe(&self, name: &str) {
        let mut state = self.bus.state();
        let Some(context) = state
            .handlers
            .get(&self.connection)
            .map(|handler| handler.context.clone())
        else {
            return;
        };
        let subscribed = state
            .subscribers
            .entry(context)
            .or_default()
            .entry(name.to_owned())
            .or_default();
        if !subscribed.contains(&self.connection) {
            subscribed.push(self.connection);
        }
    }

    /// Ends the handler's subscription to the queries named `name`.
    ///
    /// The queries it was given already stay with it, those that still wait included.
    pub fn unsubscribe(&self, name: &str) {
        let mut state = self.bus.state();
        let State {
            handlers, subscribers, ..
        } = &mut *state;
        let Some(handler) = handlers.get(&self.connection) else {
            return;
        };
        let Some(names) = subscribers.get_mut(&handler.context) else {
            return;
        };
        if let Some(subscribed) = names.get_mut(name) {
            subscribed.retain(|connection| *connection != self.connection);
            if subscribed.is_empty() {
                names.remove(name);
            }
        }
        if names.is_empty() {
            subscribers.remove(&handler.context);
        }
    }

    /// Lets the bus send the handler `permits` more queries.
    pub fn permit(&self, permits: u64) {
        let mut state = self.bus.state();
        if let Some(handler) = state.handlers.get_mut(&self.connection) {
            handler.permits = handler.permits.saturating_add(permits);
            state.deliver(self.connection);
        }
    }

    /// Passes the handler's response to the query `id` on to its sender.
    ///
    /// `failed` says that the response is an error. An error is kept back until every
    /// handler of the query is done with it, and passed on then unless a handler answered
    /// after it; of several errors the latest is kept. A response to a query the handler
    /// does not hold is dropped.
    pub fn respond(&self, id: &str, response: R, failed: bool) {
        let mut state = self.bus.state();
        let Some(query) = state
            .handlers
            .get(&self.connection)
            .and_then(|handler| handler.open.get(id))
            .and_then(|open| open.front().copied())
        else {
            return;
        };
        let Some(open) = state.queries.get_mut(&query) else {
            return;
        };
        if !open.pending.contains_key(&self.connection) {
            return;
        }
        if failed {
            open.failure = Some((self.connection, Reply::Response(response)));
        } else {
            open.pass(self.connection, Reply::Response(response));
        }
    }

    /// Records that the handler has no more responses to the query `id`.
    pub fn complete(&self, id: &str) {
        let mut state = self.bus.state();
        let Some(handler) = state.handlers.get_mut(&self.connection) else {
            return;
        };
        let Some(open) = handler.open.get_mut(id) else {
            return;
        };
        let query = open.pop_front();
        if open.is_empty() {
            handler.open.remove(id);
        }
        if let Some(query) = query {
            state.done(query, self.connection, None);
        }
    }

    /// Passes what the handler sends for the subscription query `id` on to its subscriber.
    ///
    /// It costs the subscriber a permit. With none left, the subscription ends: the
    /// subscriber is told why, and the handlers that it has ended.
    ///
    /// Returns whether the handler holds that subscription. What it sends for one that has
    /// ended, or that it was not told of, is dropped, and `false` says that the handler is
    /// still to be told so.
    pub fn update(&self, id: &str, update: U) -> bool
    where
        S: Clone,
    {
        let mut state = self.bus.state();
        let Some(context) = state
            .handlers
            .get(&self.connection)
            .map(|handler| handler.context.clone())
        else {
            return false;
        };
        let Some(watch) = state.watched.get(&(context, id.to_owned())).copied() else {
            return false;
        };
        let Some(watching) = state.watches.get_mut(&watch) else {
            return false;
        };
        if watching.unsubscribe.is_none() || !watching.handlers.contains(&self.connection) {
            return false;
        }
        if watching.permits == 0 {
            if let Some(updates) = watching.updates.take() {
                let _gone = updates.send(Told::OutOfPermits);
            }
            state.unwatch(watch);
            return true;
        }
        watching.permits -= 1;
        if let Some(updates) = &watching.updates {
            let _gone = updates.send(Told::Update(update));
        }
        true
    }
}

impl<Q, R, S, U> Drop for QueryHandler<Q, R, S, U> {
    /// Disconnects the handler: its subscriptions end, and every query it holds, sent to
    /// it or still waiting, counts as failed by it. Subscribers of subscription queries
    /// are not told.
    fn drop(&mut self) {
        let mut state = self.bus.state();
        let Some(handler) = state.handlers.remove(&self.connection) else {
            return;
        };
        if let Some(names) = state.subscribers.get_mut(&handler.context) {
            names.retain(|_, subscribed| {
                subscribed.retain(|connection| *connection != self.connection);
                !subscribed.is_empty()
            });
            if names.is_empty() {
                state.subscribers.remove(&handler.context);
            }
        }
        for watching in state.watches.values_mut() {
            watching.handlers.retain(|connection| *connection != self.connection);
        }
        let held = handler
            .open
            .into_values()
            .flatten()
            .chain(handler.waiting.into_iter().map(|waiting| waiting.query));
        for query in held {
            let lost = Reply::HandlerLost {
                client: handler.client.clone(),
            };
            state.done(query, self.connection, Some(lost));
        }
    }
}

/// The sender's side of a query. Dropping it ends the query.
pub struct Asked<Q, R, S, U> {
    bus: Arc<Queries<Q, R, S, U>>,
    query: u64,
    replies: mpsc::UnboundedReceiver<(u64, Reply<R>)>,
    /// The handler whose response was returned last and has not counted as taken yet.
    taken: Option<u64>,
}

impl<Q, R, S, U> fmt::Debug for Asked<Q, R, S, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Asked")
            .field("query", &self.query)
            .finish_non_exhaustive()
    }
}

impl<Q, R, S, U> Asked<Q, R, S, U> {
    /// Waits for the next reply to the query, and returns `None` once every handler it was
    /// given to is done with it.
    ///
    /// Asking for the next reply says that the sender took the one before: after enough of
    /// one handler's responses, that handler is allowed more.
    pub async fn next(&mut self) -> Option<Reply<R>> {
        poll_fn(|context| self.poll_next(context)).await
    }

    /// Polls for the next reply to the query, as [`next`](Self::next) waits for it.
    pub fn poll_next(&mut self, context: &mut Context<'_>) -> Poll<Option<Reply<R>>> {
        self.took();
        let received = ready!(self.replies.poll_recv(context));
        Poll::Ready(received.map(|(from, reply)| {
            if matches!(reply, Reply::Response(_)) {
                self.taken = Some(from);
            }
            reply
        }))
    }

    fn took(&mut self) {
        let Some(connection) = self.taken.take() else {
            return;
        };
        let mut state = self.bus.state();
        let State { handlers, queries, .. } = &mut *state;
        let Some(open) = queries.get_mut(&self.query) else {
            return;
        };
        let Some(taken) = open.pending.get_mut(&connection) else {
            return;
        };
        *taken += 1;
        if *taken < MORE_RESPONSES {
            return;
        }
        *taken = 0;
        if let Some(handler) = handlers.get(&connection) {
            let _gone = handler.deliveries.send(Delivery::Responses {
                query: open.id.clone(),
                permits: MORE_RESPONSES,
            });
        }
    }
}

impl<Q, R, S, U> Drop for Asked<Q, R, S, U> {
    fn drop(&mut self) {
        let mut state = self.bus.state();
        let Some(open) = state.queries.remove(&self.query) else {
            return;
        };
        for connection in open.pending.keys().chain(&open.sent) {
            let Some(handler) = state.handlers.get_mut(connection) else {
                continue;
            };
            if !open.sent.contains(connection) {
                handler.waiting.retain(|waiting| waiting.query != self.query);
                continue;
            }
            if let Some(queries) = handler.open.get_mut(&open.id) {
                queries.retain(|query| *query != self.query);
                if queries.is_empty() {
                    handler.open.remove(&open.id);
                }
            }
        }
        for connection in &open.sent {
            if let Some(handler) = state.handlers.get(connection) {
                let _gone = handler.deliveries.send(Delivery::Cancel { query: open.id.clone() });
            }
        }
    }
}

/// The subscriber's side of a subscription query. Dropping it ends the subscription.
pub struct Watch<Q, R, S: Clone, U> {
    bus: Arc<Queries<Q, R, S, U>>,
    subscription: u64,
    updates: mpsc::UnboundedReceiver<Told<U>>,
}

impl<Q, R, S: Clone, U> fmt::Debug for Watch<Q, R, S, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Watch")
            .field("watch", &self.subscription)
            .finish_non_exhaustive()
    }
}

impl<Q, R, S: Clone, U> Watch<Q, R, S, U> {
    /// Waits for what a handler sends next. Returns `None` when nothing more will come:
    /// after [`Told::OutOfPermits`].
    pub async fn next(&mut self) -> Option<Told<U>> {
        self.updates.recv().await
    }

    /// Lets the bus pass the subscriber `permits` more of what handlers send.
    pub fn permit(&self, permits: u64) {
        let mut state = self.bus.state();
        if let Some(watching) = state.watches.get_mut(&self.subscription) {
            watching.permits = watching.permits.saturating_add(permits);
        }
    }

    /// Asks one instance of each application among the subscription's handlers for an
    /// initial result, with `request`. What they answer comes as any other update.
    pub fn initial(&self, request: &S) {
        let mut state = self.bus.state();
        state.turn = state.turn.wrapping_add(1);
        let Some(watching) = state.watches.get(&self.subscription) else {
            return;
        };
        if watching.unsubscribe.is_none() {
            return;
        }
        for connection in state.one_of_each(&watching.handlers) {
            if let Some(handler) = state.handlers.get(&connection) {
                let _gone = handler.deliveries.send(Delivery::Subscription(request.clone()));
            }
        }
    }

    /// Ends the subscription: its handlers are told, and what they send for it from here
    /// on is dropped. The subscriber is told nothing more.
    pub fn unsubscribe(&self) {
        self.bus.state().unwatch(self.subscription);
    }
}

impl<Q, R, S: Clone, U> Drop for Watch<Q, R, S, U> {
    fn drop(&mut self) {
        let mut state = self.bus.state();
        state.unwatch(self.subscription);
        let Some(watching) = state.watches.remove(&self.subscription) else {
            return;
        };
        let key = (watching.context, watching.id);
        if state.watched.get(&key) == Some(&self.subscription) {
            state.watched.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::sync::mpsc::UnboundedReceiver;

    use super::{
        Asked, Delivery, FIRST_RESPONSES, MAX_WAITING, MORE_RESPONSES, Queries, Query, QueryHandler, Reply, Told,
    };

    type Bus = Queries<&'static str, &'static str, &'static str, &'static str>;
    type Handler = QueryHandler<&'static str, &'static str, &'static str, &'static str>;
    type Sent = UnboundedReceiver<Delivery<&'static str, &'static str>>;
    type Sender = Asked<&'static str, &'static str, &'static str, &'static str>;

    fn query(id: &str, name: &str) -> Query<&'static str> {
        Query {
            id: id.to_owned(),
            name: name.to_owned(),
            priority: 0,
            single: false,
            body: "body",
        }
    }

    fn single(id: &str, name: &str) -> Query<&'static str> {
        Query {
            single: true,
            ..query(id, name)
        }
    }

    /// Connects the handler `client` of the application `component`, subscribed to `name`
    /// and with `permits`.
    fn handler(bus: &Arc<Bus>, client: &str, component: &str, name: &str, permits: u64) -> (Handler, Sent) {
        let (handler, sent) = bus.connect("context");
        handler.name(client, component);
        handler.subscribe(name);
        handler.permit(permits);
        (handler, sent)
    }

    /// What the handler was sent and has not been read yet, without the time a query waited.
    fn sent(deliveries: &mut Sent) -> Vec<String> {
        let mut seen = Vec::new();
        while let Ok(delivery) = deliveries.try_recv() {
            seen.push(match delivery {
                Delivery::Query { body, .. } => format!("query {body}"),
                Delivery::Responses { query, permits } => format!("{permits} responses to {query}"),
                Delivery::Cancel { query } => format!("cancel {query}"),
                Delivery::Subscription(said) => format!("subscription {said}"),
            });
        }
        seen
    }

    /// The replies the sender can read now, and whether the query has ended.
    fn replies(asked: &mut Sender) -> (Vec<Reply<&'static str>>, bool) {
        let mut seen = Vec::new();
        loop {
            match asked.replies.try_recv() {
                Ok((_, reply)) => seen.push(reply),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => return (seen, false),
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => return (seen, true),
            }
        }
    }

    fn asked(connection: &str) -> Vec<String> {
        vec![
            "query body".to_owned(),
            format!("{FIRST_RESPONSES} responses to {connection}"),
        ]
    }

    #[test]
    fn a_query_nobody_subscribed_to_has_no_handler() {
        let bus = Arc::new(Bus::new());
        let (_handler, _sent) = handler(&bus, "one", "app", "known", 1);

        assert!(bus.ask("context", &query("q", "unknown")).is_none());
        assert!(bus.ask("elsewhere", &query("q", "known")).is_none());
        assert!(bus.ask("context", &query("q", "known")).is_some());
    }

    #[test]
    fn a_query_reaches_one_instance_of_each_application_and_ends_when_each_completed_it() {
        let bus = Arc::new(Bus::new());
        let (first, mut first_sent) = handler(&bus, "a-1", "a", "name", 5);
        let (_second, mut second_sent) = handler(&bus, "a-2", "a", "name", 5);
        let (other, mut other_sent) = handler(&bus, "b-1", "b", "name", 5);

        let sender = bus.ask("context", &query("q-1", "name")).expect("handlers");

        // The instances of an application take turns; this turn is the second one's.
        assert_eq!(sent(&mut first_sent), Vec::<String>::new());
        assert_eq!(sent(&mut second_sent), asked("q-1"));
        assert_eq!(sent(&mut other_sent), asked("q-1"));
        drop(sender);

        let mut sender = bus.ask("context", &query("q-2", "name")).expect("handlers");
        assert_eq!(sent(&mut first_sent), asked("q-2"));
        first.respond("q-2", "from a", false);
        first.respond("q-2", "more from a", false);
        first.complete("q-2");
        assert_eq!(
            replies(&mut sender),
            (vec![Reply::Response("from a"), Reply::Response("more from a")], false)
        );
        other.respond("q-2", "from b", false);
        assert_eq!(replies(&mut sender), (vec![Reply::Response("from b")], false));
        other.complete("q-2");
        assert_eq!(replies(&mut sender), (Vec::new(), true));
    }

    #[test]
    fn a_query_for_one_answer_reaches_one_handler_whatever_its_application() {
        let bus = Arc::new(Bus::new());
        let (_first, mut first_sent) = handler(&bus, "a-1", "a", "name", 5);
        let (_other, mut other_sent) = handler(&bus, "b-1", "b", "name", 5);

        let _one = bus.ask("context", &single("q-1", "name")).expect("handlers");
        let _two = bus.ask("context", &single("q-2", "name")).expect("handlers");

        assert_eq!(sent(&mut other_sent), asked("q-1"));
        assert_eq!(sent(&mut first_sent), asked("q-2"));
    }

    #[test]
    fn queries_wait_for_permits_by_priority_and_one_whose_sender_gave_up_is_not_sent() {
        let bus = Arc::new(Bus::new());
        let (waited_for, mut deliveries) = handler(&bus, "one", "app", "name", 0);
        let prioritized = |id: &str, priority, body| Query {
            priority,
            body,
            ..query(id, "name")
        };

        let _low = bus.ask("context", &prioritized("q-low", 0, "low")).expect("handlers");
        let given_up = bus.ask("context", &prioritized("q-gone", 9, "gone")).expect("handlers");
        let _high = bus.ask("context", &prioritized("q-high", 5, "high")).expect("handlers");
        drop(given_up);
        assert_eq!(sent(&mut deliveries), Vec::<String>::new());

        waited_for.permit(1);
        assert_eq!(
            sent(&mut deliveries),
            vec![
                "query high".to_owned(),
                format!("{FIRST_RESPONSES} responses to q-high")
            ]
        );
        waited_for.permit(5);
        assert_eq!(
            sent(&mut deliveries),
            vec!["query low".to_owned(), format!("{FIRST_RESPONSES} responses to q-low")]
        );
    }

    #[test]
    fn a_failure_is_kept_back_until_the_query_ends_and_dropped_when_an_answer_follows_it() {
        let bus = Arc::new(Bus::new());
        let (failing, _failing_sent) = handler(&bus, "a-1", "a", "name", 5);
        let (other, _other_sent) = handler(&bus, "b-1", "b", "name", 5);

        // Dropped when an answer follows it.
        let mut sender = bus.ask("context", &query("q-1", "name")).expect("handlers");
        failing.respond("q-1", "refused", true);
        failing.complete("q-1");
        assert_eq!(replies(&mut sender), (Vec::new(), false));
        other.respond("q-1", "answer", false);
        other.complete("q-1");
        assert_eq!(replies(&mut sender), (vec![Reply::Response("answer")], true));

        // Passed on at the end when it follows the answer.
        let mut sender = bus.ask("context", &query("q-2", "name")).expect("handlers");
        other.respond("q-2", "answer", false);
        failing.respond("q-2", "refused", true);
        other.complete("q-2");
        assert_eq!(replies(&mut sender), (vec![Reply::Response("answer")], false));
        failing.complete("q-2");
        assert_eq!(replies(&mut sender), (vec![Reply::Response("refused")], true));

        // Of two failures the later one is passed on.
        let mut sender = bus.ask("context", &query("q-3", "name")).expect("handlers");
        failing.respond("q-3", "refused first", true);
        other.respond("q-3", "refused last", true);
        other.complete("q-3");
        assert_eq!(replies(&mut sender), (Vec::new(), false));
        failing.complete("q-3");
        assert_eq!(replies(&mut sender), (vec![Reply::Response("refused last")], true));

        // Kept back even by the only handler asked, until it completes the query.
        let mut sender = bus.ask("context", &single("q-4", "name")).expect("handlers");
        failing.respond("q-4", "refused", true);
        other.respond("q-4", "refused", true);
        assert_eq!(replies(&mut sender), (Vec::new(), false));
        failing.complete("q-4");
        other.complete("q-4");
        assert_eq!(replies(&mut sender), (vec![Reply::Response("refused")], true));
    }

    #[test]
    fn a_handler_that_leaves_fails_the_queries_it_holds_sent_or_waiting() {
        let bus = Arc::new(Bus::new());
        let (leaving, _leaving_sent) = handler(&bus, "a-1", "a", "name", 1);
        let (other, _other_sent) = handler(&bus, "b-1", "b", "name", 5);
        let lost = Reply::HandlerLost {
            client: "a-1".to_owned(),
        };

        let mut sent_to_both = bus.ask("context", &query("q-1", "name")).expect("handlers");
        let mut waiting = bus.ask("context", &query("q-2", "name")).expect("handlers");
        let mut answered_after = bus.ask("context", &query("q-3", "name")).expect("handlers");
        other.respond("q-1", "answer", false);
        drop(leaving);
        other.respond("q-3", "answer", false);
        for id in ["q-1", "q-2", "q-3"] {
            other.complete(id);
        }

        // A failure like any other: passed on at the end unless an answer followed it.
        assert_eq!(
            replies(&mut sent_to_both),
            (vec![Reply::Response("answer"), lost.clone()], true)
        );
        assert_eq!(replies(&mut waiting), (vec![lost], true));
        assert_eq!(replies(&mut answered_after), (vec![Reply::Response("answer")], true));
        // The application that left is asked no more.
        let _later = bus.ask("context", &query("q-4", "name")).expect("handlers");
        assert_eq!(
            bus.state().queries.values().map(|open| open.pending.len()).max(),
            Some(1)
        );
    }

    #[test]
    fn a_sender_that_stops_waiting_has_its_query_cancelled_where_it_was_sent() {
        let bus = Arc::new(Bus::new());
        let (done, mut done_sent) = handler(&bus, "a-1", "a", "name", 5);
        let (_busy, mut busy_sent) = handler(&bus, "b-1", "b", "name", 5);
        let (_waiting, mut waiting_sent) = handler(&bus, "c-1", "c", "name", 0);

        let sender = bus.ask("context", &query("q-1", "name")).expect("handlers");
        done.respond("q-1", "answer", false);
        done.complete("q-1");
        assert_eq!(sent(&mut done_sent), asked("q-1"));
        assert_eq!(sent(&mut busy_sent), asked("q-1"));
        drop(sender);

        // Told whether it completed the query or not, as clients know it.
        assert_eq!(sent(&mut done_sent), vec!["cancel q-1".to_owned()]);
        assert_eq!(sent(&mut busy_sent), vec!["cancel q-1".to_owned()]);
        assert_eq!(sent(&mut waiting_sent), Vec::<String>::new());
        // A response that comes after all is dropped.
        done.respond("q-1", "late", false);
        assert!(bus.state().queries.is_empty());
    }

    #[tokio::test]
    async fn a_handler_is_allowed_more_responses_as_the_sender_takes_them() {
        let bus = Arc::new(Bus::new());
        let (streaming, mut deliveries) = handler(&bus, "one", "app", "name", 1);
        let mut sender = bus.ask("context", &query("q-1", "name")).expect("handlers");
        assert_eq!(sent(&mut deliveries), asked("q-1"));

        for _ in 0..MORE_RESPONSES {
            streaming.respond("q-1", "item", false);
        }
        for _ in 0..MORE_RESPONSES {
            assert_eq!(sender.next().await, Some(Reply::Response("item")));
        }
        // The last one counts as taken once the sender asks for the next.
        assert_eq!(sent(&mut deliveries), Vec::<String>::new());
        streaming.respond("q-1", "item", false);
        assert_eq!(sender.next().await, Some(Reply::Response("item")));
        assert_eq!(
            sent(&mut deliveries),
            vec![format!("{MORE_RESPONSES} responses to q-1")]
        );

        streaming.complete("q-1");
        assert_eq!(sender.next().await, None);
        assert_eq!(sent(&mut deliveries), Vec::<String>::new());
    }

    #[test]
    fn a_handler_with_too_many_queries_waiting_is_given_no_more() {
        let bus = Arc::new(Bus::new());
        let (_stuck, _sent) = handler(&bus, "one", "app", "name", 0);
        let waiting: Vec<_> = (0..MAX_WAITING)
            .map(|index| {
                bus.ask("context", &query(&index.to_string(), "name"))
                    .expect("handlers")
            })
            .collect();

        let mut refused = bus.ask("context", &query("one-more", "name")).expect("handlers");

        assert_eq!(
            replies(&mut refused),
            (
                vec![Reply::Overloaded {
                    client: "one".to_owned()
                }],
                true
            )
        );
        // Senders that give up make room.
        drop(waiting);
        let mut accepted = bus.ask("context", &query("again", "name")).expect("handlers");
        assert_eq!(replies(&mut accepted), (Vec::new(), false));
    }

    #[tokio::test]
    async fn a_subscription_query_is_told_to_every_handler_and_passes_on_what_they_send() {
        let bus = Arc::new(Bus::new());
        let (first, mut first_sent) = handler(&bus, "a-1", "a", "name", 0);
        let (second, mut second_sent) = handler(&bus, "a-2", "a", "name", 0);
        let (other, mut other_sent) = handler(&bus, "b-1", "b", "name", 0);
        assert!(
            bus.watch("context", "unknown", "s-0", &"subscribe", "unsubscribe")
                .is_none()
        );

        let mut subscriber = bus
            .watch("context", "name", "s-1", &"subscribe", "unsubscribe")
            .expect("handlers");
        subscriber.permit(3);
        for deliveries in [&mut first_sent, &mut second_sent, &mut other_sent] {
            assert_eq!(sent(deliveries), vec!["subscription subscribe".to_owned()]);
        }

        // An initial result is asked of one instance of each application.
        subscriber.initial(&"initial");
        assert_eq!(sent(&mut first_sent), Vec::<String>::new());
        assert_eq!(sent(&mut second_sent), vec!["subscription initial".to_owned()]);
        assert_eq!(sent(&mut other_sent), vec!["subscription initial".to_owned()]);

        assert!(first.update("s-1", "change 1"));
        assert!(other.update("s-1", "change 2"));
        assert!(!second.update("s-other", "of no subscription"));
        assert_eq!(subscriber.next().await, Some(Told::Update("change 1")));
        assert_eq!(subscriber.next().await, Some(Told::Update("change 2")));

        subscriber.unsubscribe();
        assert!(!first.update("s-1", "dropped"));
        for deliveries in [&mut first_sent, &mut second_sent, &mut other_sent] {
            assert_eq!(sent(deliveries), vec!["subscription unsubscribe".to_owned()]);
        }
        drop(subscriber);
        // Handlers are told once.
        assert_eq!(sent(&mut first_sent), Vec::<String>::new());
        assert!(bus.state().watches.is_empty() && bus.state().watched.is_empty());
    }

    #[tokio::test]
    async fn a_subscription_query_ends_when_its_subscriber_has_no_permit_or_goes() {
        let bus = Arc::new(Bus::new());
        let (updating, mut deliveries) = handler(&bus, "one", "app", "name", 0);

        let mut subscriber = bus
            .watch("context", "name", "s-1", &"subscribe", "unsubscribe")
            .expect("handlers");
        subscriber.permit(1);
        assert!(updating.update("s-1", "change 1"));
        // The handler is told that the subscription has ended, as the others are.
        assert!(updating.update("s-1", "change 2"));
        assert!(!updating.update("s-1", "change 3"));
        assert_eq!(subscriber.next().await, Some(Told::Update("change 1")));
        assert_eq!(subscriber.next().await, Some(Told::OutOfPermits));
        assert_eq!(
            sent(&mut deliveries),
            vec![
                "subscription subscribe".to_owned(),
                "subscription unsubscribe".to_owned()
            ]
        );

        let gone = bus
            .watch("context", "name", "s-2", &"subscribe", "unsubscribe")
            .expect("handlers");
        drop(gone);
        assert_eq!(
            sent(&mut deliveries),
            vec![
                "subscription subscribe".to_owned(),
                "subscription unsubscribe".to_owned()
            ]
        );

        // A handler that leaves is not the subscriber's concern.
        let mut left_alone = bus
            .watch("context", "name", "s-3", &"subscribe", "unsubscribe")
            .expect("handlers");
        drop(updating);
        left_alone.updates.try_recv().unwrap_err();
        assert!(!left_alone.updates.is_closed());
    }
}

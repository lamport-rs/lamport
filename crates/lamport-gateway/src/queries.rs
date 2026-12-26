//! The query bus of one node.
//!
//! A handler connects, says which application it is an instance of, subscribes to query
//! names, and gives permits: the number of queries it will take. A query is given to one
//! instance of each application that handles its name, or to one handler in all when its
//! sender wants one answer, at once. It waits at each of them, by priority, for a permit. An answer is passed on as it comes, and the query ends when each handler
//! it was given to has completed it or has left. A failure is kept back until then, and
//! dropped when a handler answers after it.
//!
//! A handler may send a query as many responses as its sender has room for: a first
//! allowance comes with the query, and more as the sender takes what was sent. So a slow
//! sender slows its own query and no other.
//!
//! A subscription query is told to every handler of its name, and to those that subscribe to
//! the name while it goes on. What they send for it is passed on in the order it comes, one
//! permit of the subscriber's each, until the subscriber ends it.
//!
//! The bus also knows the handlers connected to other nodes, once it is told of them, and
//! chooses among all of them. For a handler elsewhere it connects a [`Relay`], which takes
//! part in the one query or subscription query as any handler does, and hands it to the
//! caller to pass what it is sent on to that node. There, [`Queries::deliver`] and
//! [`Queries::deliver_subscription`] take it to the handler. What a query's sender and a
//! subscriber allow is counted by their own node's bus alone. A query that never got to its
//! handler there is handed on to another that may answer it as well
//! ([`QueryHandler::hand_on`]), and so is what a subscriber asked of such a handler
//! ([`QueryHandler::hand_on_initial`]). Nothing else moves a query. A subscription query gets a
//! relay for every handler elsewhere it goes on without, each time the bus is told of them:
//! for those that are new, and for those whose relay went.
//!
//! Everything the bus decides is decided under one lock and without I/O.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::future::poll_fn;
use std::sync::atomic::{AtomicUsize, Ordering as Memory};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, watch};
use uuid::Uuid;

use crate::commands::{Elsewhere, Queue, connection_name, connection_named, queued};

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

/// How long a node that refused a subscription query is not brought it again.
///
/// An expired token is refused for good, and costs one call in this time. But nodes read the
/// keys of an identity provider each at its own time, about once a minute, so one may refuse a
/// token that it takes a moment later.
const REFUSED_FOR: Duration = Duration::from_secs(60);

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
    /// A handler sent more than the bus holds for a sender that does not read it, and was told
    /// that the query is over. The last reply, whatever other handlers answered, because the
    /// sender did not get all there was. Dropped only if the query is ended first ([`Asked::end`]).
    Unread {
        /// The handler, as it named itself.
        client: String,
    },
}

/// How much of what handlers send for one query, or one subscription query, a bus holds until
/// it is read.
///
/// The allowance of responses does not bound that: a handler may not keep to it, and says
/// nothing of how large each is. What comes when nothing is held is taken whatever its size.
pub struct Unread<R, U> {
    /// The most bytes held.
    pub bytes: usize,
    /// Returns the size of a response.
    pub response: fn(&R) -> usize,
    /// Returns the size of what is sent for a subscription query.
    pub update: fn(&U) -> usize,
}

impl<R, U> Clone for Unread<R, U> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<R, U> Copy for Unread<R, U> {}

impl<R, U> fmt::Debug for Unread<R, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Unread")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

/// What the subscriber of a subscription query is told.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Told<U> {
    /// What a handler sent for the subscription.
    Update(U),
    /// A handler sent something the subscriber had no permit for. The subscription has
    /// ended, and its handlers are told.
    OutOfPermits,
    /// Handlers sent more than the bus holds for a subscriber that does not read it. The
    /// subscription has ended, and its handlers are told.
    Unread,
}

/// The subscription of a query handler connected to a node, as other nodes are told of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuerySubscription {
    /// The handler's connection, named so that no other on any node has the same name.
    pub connection: String,
    /// The context the handler is connected to.
    pub context: String,
    /// The name of the queries it subscribed to.
    pub name: String,
    /// The handler, as it named itself.
    pub client: String,
    /// The application the handler is an instance of.
    pub component: String,
}

/// A handler connected to another node, as it takes part in one query or subscription query
/// of this bus.
///
/// Whoever is given it passes `deliveries` on to that node, and answers with `handler` for
/// the handler there. Dropping `handler` says that the handler is gone.
pub struct Relay<Q, R, S, U> {
    /// The handler, and where it is.
    pub elsewhere: Elsewhere<QuerySubscription>,
    /// The handler's side of the bus.
    pub handler: QueryHandler<Q, R, S, U>,
    /// What the bus sends the handler. The first responses it may send are not among it:
    /// its own bus allows them.
    pub deliveries: Deliveries<Q, S>,
}

type Relays<Q, R, S, U> = Vec<Relay<Q, R, S, U>>;

/// What takes the relays of one subscription query to the nodes of their handlers.
type Carrier<Q, R, S, U> = Arc<dyn Fn(Relay<Q, R, S, U>) + Send + Sync>;

impl<Q, R, S, U> fmt::Debug for Relay<Q, R, S, U> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Relay")
            .field("elsewhere", &self.elsewhere)
            .finish_non_exhaustive()
    }
}

/// The query bus of one node.
///
/// `Q` is a query as a handler receives it and `R` a response to it; `S` is what a
/// subscriber says to the handlers of a subscription query and `U` what they send back.
pub struct Queries<Q, R, S, U> {
    state: Mutex<State<Q, R, S, U>>,
    /// Tells this bus's connections from those of any other, on any node.
    instance: String,
    /// Changes with every subscription that begins, ends, or changes.
    subscriptions: watch::Sender<()>,
    unread: Unread<R, U>,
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
    /// Who is subscribed to what on the other nodes, in the same way.
    elsewhere: HashMap<String, HashMap<String, Vec<Elsewhere<QuerySubscription>>>>,
    /// The queries whose senders still wait, by their number.
    queries: HashMap<u64, Open<R>>,
    /// The subscription queries whose subscribers are still there, by their number.
    watches: HashMap<u64, Watching<Q, R, S, U>>,
    /// The number the next connection, query, or subscription query gets.
    next: u64,
    /// Counts the queries asked, by context and name, which takes turns among the instances of
    /// an application. One count for all of them would send queries that are always asked in the
    /// same order to the same instances. Holds only names that a handler is subscribed to.
    turns: HashMap<String, HashMap<String, Turns>>,
}

/// The ways handlers are chosen for the queries of one name.
#[derive(Clone, Copy)]
enum Choice {
    /// One instance of each application.
    Each,
    /// One handler in all.
    One,
    /// One instance of each application among those that hold a subscription.
    Initial,
}

/// Whose turn it is for the queries of one name.
///
/// Each way of choosing has a count of its own: a client that asks for a name in two ways in
/// turn would otherwise ask the same instance the same way each time.
struct Turns([usize; 3]);

impl Turns {
    /// Returns the turns of a name that starts at `first`, whichever way it is asked for.
    const fn starting_at(first: usize) -> Self {
        Self([first; 3])
    }

    const fn now(&self, choice: Choice) -> usize {
        let Self([each, one, initial]) = self;
        match choice {
            Choice::Each => *each,
            Choice::One => *one,
            Choice::Initial => *initial,
        }
    }

    /// Moves the turn of `choice` on and returns it.
    const fn next(&mut self, choice: Choice) -> usize {
        let Self([each, one, initial]) = self;
        let turn = match choice {
            Choice::Each => each,
            Choice::One => one,
            Choice::Initial => initial,
        };
        *turn = turn.wrapping_add(1);
        *turn
    }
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
    /// The number of the subscription query the handler means by an identifier: the one it
    /// was told of last.
    watched: HashMap<String, u64>,
    /// The connection of the handler on another node that this stands for, if it does.
    relay: Option<String>,
    deliveries: mpsc::UnboundedSender<Delivery<Q, S>>,
}

struct Waiting<Q> {
    priority: i64,
    sequence: u64,
    /// The number of the query.
    query: u64,
    id: String,
    name: String,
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

/// How many bytes wait to be read by one sender or subscriber. What adds to it does so under
/// the lock of the bus; reading takes from it without.
#[derive(Clone, Default)]
struct Held(Arc<AtomicUsize>);

impl Held {
    /// Adds `size` bytes if no more than `most` are held then, or if none are now, and
    /// returns whether it did.
    fn add(&self, size: usize, most: usize) -> bool {
        let held = self.0.load(Memory::Relaxed);
        if held > 0 && held.saturating_add(size) > most {
            return false;
        }
        self.0.fetch_add(size, Memory::Relaxed);
        true
    }

    fn read(&self, size: usize) {
        self.0.fetch_sub(size, Memory::Relaxed);
    }
}

/// A query whose sender still waits.
struct Open<R> {
    id: String,
    held: Held,
    /// Where the sender reads, with the connection each reply came from. `None` once every
    /// handler the query was given to is done with it.
    replies: Option<mpsc::UnboundedSender<(u64, Reply<R>)>>,
    /// The handlers that are not done with the query, each with the number of its responses
    /// the sender took since the handler was last allowed more.
    pending: HashMap<u64, u64>,
    /// The handlers the query was sent to, which are told when the sender stops waiting.
    sent: Vec<u64>,
    /// The latest failure, with the handler it came from. It is kept back until the query
    /// ends, and dropped when a handler answers after it. That what a handler sent was left out
    /// ([`Reply::Unread`]) stays, whatever a handler sends after it.
    failure: Option<(u64, Reply<R>)>,
    /// Whether the sender is the bus of another node, which keeps failures back and allows
    /// responses itself.
    relayed: bool,
}

impl<R> Open<R> {
    /// Passes a reply on to the sender, and with it drops the failure that was kept back.
    fn pass(&mut self, connection: u64, reply: Reply<R>) {
        self.keep(None);
        self.send(connection, reply);
    }

    /// Keeps `failure` back instead of the one before it.
    fn keep(&mut self, failure: Option<(u64, Reply<R>)>) {
        if !matches!(self.failure, Some((_, Reply::Unread { .. }))) {
            self.failure = failure;
        }
    }

    fn send(&self, connection: u64, reply: Reply<R>) {
        if let Some(replies) = &self.replies {
            // A sender that stopped waiting is not told.
            let _gone = replies.send((connection, reply));
        }
    }
}

/// A subscription query whose subscriber is still there.
struct Watching<Q, R, S, U> {
    id: String,
    held: Held,
    /// The handlers that were told of the subscription.
    handlers: Vec<u64>,
    permits: u64,
    /// Where the subscriber reads. `None` once it was told why the subscription ended.
    updates: Option<mpsc::UnboundedSender<Told<U>>>,
    /// What tells a handler of the subscription.
    subscribe: S,
    /// What tells a handler that the subscription has ended. `None` once they were told,
    /// after which nothing is passed on.
    unsubscribe: Option<S>,
    subscriber: Subscriber<Q, R, S, U>,
}

/// Who began a subscription query.
enum Subscriber<Q, R, S, U> {
    /// A client of this node.
    Here {
        /// The context of the query.
        context: String,
        /// The name of the query.
        name: String,
        /// Takes the relays to the handlers on other nodes.
        carrier: Carrier<Q, R, S, U>,
        /// When a node last refused the subscription, by the endpoint of the node.
        refusals: HashMap<String, Instant>,
    },
    /// The bus of another node, which chose the handler itself, counts permits itself, and is
    /// to hear when the handler leaves.
    There {
        /// What that node calls the subscription, unlike any other of any node.
        subscription: String,
    },
}

/// A subscription query, and the handlers on other nodes it goes on without.
struct Missed<Q, R, S, U> {
    watch: u64,
    context: String,
    handlers: Vec<Chosen>,
    carrier: Carrier<Q, R, S, U>,
}

/// A handler a query may be given to.
enum Candidate<'a> {
    Here(u64),
    There(&'a Elsewhere<QuerySubscription>),
}

/// A handler that was chosen among the candidates.
enum Chosen {
    Here(u64),
    There(Elsewhere<QuerySubscription>),
}

/// Returns what `all` holds for the name `name` in `context`.
fn named<'a, T>(all: &'a HashMap<String, HashMap<String, Vec<T>>>, context: &str, name: &str) -> &'a [T] {
    all.get(context)
        .and_then(|names| names.get(name))
        .map_or(&[], Vec::as_slice)
}

fn own(candidates: Vec<Candidate<'_>>) -> Vec<Chosen> {
    candidates
        .into_iter()
        .map(|candidate| match candidate {
            Candidate::Here(connection) => Chosen::Here(connection),
            Candidate::There(handler) => Chosen::There(handler.clone()),
        })
        .collect()
}

/// Returns one of `candidates` for each application, named beside them: the instance whose
/// turn `turn` is. Applications come in the order their first instance comes.
fn one_of_each<'a, T>(turn: usize, candidates: impl Iterator<Item = (&'a str, T)>) -> Vec<T> {
    let mut applications: Vec<(&str, Vec<T>)> = Vec::new();
    for (component, candidate) in candidates {
        match applications.iter_mut().find(|(known, _)| *known == component) {
            Some((_, instances)) => instances.push(candidate),
            None => applications.push((component, vec![candidate])),
        }
    }
    applications
        .into_iter()
        .map(|(_, mut instances)| instances.swap_remove(turn % instances.len()))
        .collect()
}

impl<Q, R, S, U> State<Q, R, S, U> {
    fn number(&mut self) -> u64 {
        let number = self.next;
        self.next += 1;
        number
    }

    /// Connects a handler of `context`: one here, or the relay of the one elsewhere whose
    /// connection is named `relay`.
    fn connected(&mut self, context: &str, relay: Option<String>) -> (u64, Deliveries<Q, S>) {
        let (deliveries, received) = mpsc::unbounded_channel();
        let connection = self.number();
        self.handlers.insert(
            connection,
            Connected {
                context: context.to_owned(),
                client: String::new(),
                component: String::new(),
                permits: 0,
                waiting: BinaryHeap::new(),
                open: HashMap::new(),
                watched: HashMap::new(),
                relay,
                deliveries,
            },
        );
        (connection, received)
    }

    /// The handlers of every node subscribed to the queries named `name` in `context`, each
    /// with its application.
    fn subscribed(&self, context: &str, name: &str) -> Vec<(&str, Candidate<'_>)> {
        let here = named(&self.subscribers, context, name).iter().filter_map(|connection| {
            let handler = self.handlers.get(connection)?;
            Some((handler.component.as_str(), Candidate::Here(*connection)))
        });
        let there = named(&self.elsewhere, context, name)
            .iter()
            .map(|handler| (handler.subscription.component.as_str(), Candidate::There(handler)));
        here.chain(there).collect()
    }

    /// Returns whether a handler of any node is subscribed to the queries named `name` in
    /// `context`.
    fn handled(&self, context: &str, name: &str) -> bool {
        !named(&self.subscribers, context, name).is_empty() || !named(&self.elsewhere, context, name).is_empty()
    }

    /// Returns whose turn it is for the queries named `name` in `context` that are asked by
    /// `choice`, and moves it on. Returns `None` if nobody is subscribed to them.
    ///
    /// A new name starts one turn further for each name known by then. Names that are first
    /// asked together, as those of a page are, would otherwise all be at the same instance's
    /// turn each time. That is no guarantee: names of several applications, or asked at
    /// different rates, can still fall in step.
    fn turn(&mut self, context: &str, name: &str, choice: Choice) -> Option<usize> {
        if !self.handled(context, name) {
            return None;
        }
        // Looked up first, so that only the first query of a name costs the names' copies.
        if let Some(turns) = self.turns.get_mut(context).and_then(|names| names.get_mut(name)) {
            return Some(turns.next(choice));
        }
        let names = self.turns.entry(context.to_owned()).or_default();
        let first = names.len();
        let turns = names
            .entry(name.to_owned())
            .or_insert_with(|| Turns::starting_at(first));
        Some(turns.next(choice))
    }

    /// Returns whose turn it is for the queries named `name` in `context` that are asked by
    /// `choice`, without moving it on.
    fn turn_now(&self, context: &str, name: &str, choice: Choice) -> usize {
        let turns = self.turns.get(context).and_then(|names| names.get(name));
        turns.map_or(0, |turns| turns.now(choice))
    }

    /// Forgets the turns of the name `name` in `context` if nobody is subscribed to it any
    /// more.
    fn forget_turns_of(&mut self, context: &str, name: &str) {
        if self.handled(context, name) {
            return;
        }
        if let Some(names) = self.turns.get_mut(context) {
            names.remove(name);
            if names.is_empty() {
                self.turns.remove(context);
            }
        }
    }

    /// Forgets the turns of the names nobody is subscribed to any more.
    fn forget_turns(&mut self) {
        let Self {
            turns,
            subscribers,
            elsewhere,
            ..
        } = self;
        turns.retain(|context, names| {
            names.retain(|name, _| {
                !named(subscribers, context, name).is_empty() || !named(elsewhere, context, name).is_empty()
            });
            !names.is_empty()
        });
    }

    /// Gives the query `number` to the handler `connection`.
    fn give(&mut self, number: u64, connection: u64, query: &Query<Q>, since: Instant)
    where
        Q: Clone,
    {
        let Some(handler) = self.handlers.get_mut(&connection) else {
            return;
        };
        if handler.waiting.len() >= MAX_WAITING {
            let client = handler.client.clone();
            self.done(number, connection, Some(Reply::Overloaded { client }));
            return;
        }
        handler.waiting.push(Waiting {
            priority: query.priority,
            sequence: number,
            query: number,
            id: query.id.clone(),
            name: query.name.clone(),
            body: query.body.clone(),
            since,
        });
        self.deliver(connection);
    }

    /// Opens a query for the handlers `connections`, and returns its number and where its
    /// replies are read.
    fn open(&mut self, id: &str, connections: &[u64], relayed: bool) -> (u64, Replies<R>) {
        let number = self.number();
        let (replies, read) = mpsc::unbounded_channel();
        let held = Held::default();
        self.queries.insert(
            number,
            Open {
                id: id.to_owned(),
                held: held.clone(),
                replies: Some(replies),
                pending: connections.iter().map(|connection| (*connection, 0)).collect(),
                sent: Vec::new(),
                failure: None,
                relayed,
            },
        );
        (number, Replies { read, held })
    }

    /// Begins a subscription query of `subscriber` that no handler holds yet, and returns its
    /// number and where what they send for it is read.
    fn begin(
        &mut self,
        id: &str,
        subscribe: &S,
        unsubscribe: S,
        subscriber: Subscriber<Q, R, S, U>,
    ) -> (u64, Updates<U>)
    where
        S: Clone,
    {
        let number = self.number();
        let (updates, read) = mpsc::unbounded_channel();
        let held = Held::default();
        self.watches.insert(
            number,
            Watching {
                id: id.to_owned(),
                held: held.clone(),
                handlers: Vec::new(),
                permits: match subscriber {
                    Subscriber::Here { .. } => 0,
                    Subscriber::There { .. } => u64::MAX,
                },
                updates: Some(updates),
                subscribe: subscribe.clone(),
                unsubscribe: Some(unsubscribe),
                subscriber,
            },
        );
        (number, Updates { read, held })
    }

    /// Has the handler `connection` hold the subscription query `watch`, and tells it of the
    /// subscription unless it is `told` already.
    fn hold(&mut self, connection: u64, watch: u64, told: bool)
    where
        S: Clone,
    {
        let (Some(handler), Some(watching)) = (self.handlers.get_mut(&connection), self.watches.get_mut(&watch)) else {
            return;
        };
        // The handler means the latest subscription of an identifier by it.
        handler.watched.insert(watching.id.clone(), watch);
        watching.handlers.push(connection);
        if !told {
            let subscribe = watching.subscribe.clone();
            let _gone = handler.deliveries.send(Delivery::Subscription(subscribe));
        }
    }

    /// Takes the subscription query `id` that the handler `connection` holds from the call that
    /// brought it, if another node brings it once more: the one it calls `subscription`.
    /// Returns whether it did. The handler is told nothing, and nothing more comes of that call.
    ///
    /// The other node found that call broken, and this one has not yet.
    fn take_over(&mut self, connection: u64, id: &str, subscription: &str) -> bool {
        let Some(watching) = self
            .watched(connection, id)
            .and_then(|watch| self.watches.get_mut(&watch))
        else {
            return false;
        };
        let same = matches!(&watching.subscriber, Subscriber::There { subscription: before } if before == subscription);
        if same {
            watching.unsubscribe = None;
            watching.updates = None;
            watching.handlers.clear();
        }
        same
    }

    /// Returns the subscription queries that go on `now` without a handler on another node, each
    /// with those handlers. Those of a node that refused the subscription lately are left out.
    fn missed(&self, now: Instant) -> Vec<Missed<Q, R, S, U>> {
        let missed = |(watch, watching): (&u64, &Watching<Q, R, S, U>)| {
            let Subscriber::Here {
                context,
                name,
                carrier,
                refusals,
            } = &watching.subscriber
            else {
                return None;
            };
            let there = named(&self.elsewhere, context, name);
            if there.is_empty() || watching.unsubscribe.is_none() {
                return None;
            }
            let relays = watching.handlers.iter().filter_map(|connection| {
                let handler = self.handlers.get(connection)?;
                handler.relay.as_deref()
            });
            let relayed: HashSet<&str> = relays.collect();
            let refused = |endpoint: &str| {
                let refusal = refusals.get(endpoint);
                refusal.is_some_and(|at| now.saturating_duration_since(*at) < REFUSED_FOR)
            };
            let handlers: Vec<_> = there
                .iter()
                .filter(|handler| !relayed.contains(handler.subscription.connection.as_str()))
                .filter(|handler| !refused(&handler.endpoint))
                .map(|handler| Chosen::There(handler.clone()))
                .collect();
            (!handlers.is_empty()).then(|| Missed {
                watch: *watch,
                context: context.clone(),
                handlers,
                carrier: Arc::clone(carrier),
            })
        };
        self.watches.iter().filter_map(missed).collect()
    }

    /// Tells the handler `connection` of the subscription queries of the queries named `name`
    /// in `context` that go on and that it was not told of, in the order they began.
    fn catch_up(&mut self, connection: u64, context: &str, name: &str)
    where
        S: Clone,
    {
        let goes_on = |watching: &Watching<Q, R, S, U>| {
            let of_the_name = matches!(
                &watching.subscriber,
                Subscriber::Here { context: its_context, name: its_name, .. }
                    if its_context == context && its_name == name
            );
            of_the_name && watching.unsubscribe.is_some() && !watching.handlers.contains(&connection)
        };
        let mut missed: Vec<_> = self
            .watches
            .iter()
            .filter(|(_, watching)| goes_on(watching))
            .map(|(watch, _)| *watch)
            .collect();
        missed.sort_unstable();
        for watch in missed {
            self.hold(connection, watch, false);
        }
    }

    /// Forgets what the handler `connection`, which was of `context`, was subscribed to and what
    /// it was told of.
    fn forget(&mut self, context: &str, connection: u64) {
        if let Some(names) = self.subscribers.get_mut(context) {
            names.retain(|_, subscribed| {
                subscribed.retain(|subscriber| *subscriber != connection);
                !subscribed.is_empty()
            });
            if names.is_empty() {
                self.subscribers.remove(context);
            }
        }
        self.forget_turns();
        for watching in self.watches.values_mut() {
            watching.handlers.retain(|handler| *handler != connection);
            if matches!(watching.subscriber, Subscriber::There { .. }) && watching.handlers.is_empty() {
                watching.updates = None;
            }
        }
    }

    /// Returns the subscription query that the handler `connection` holds and means by `id`.
    fn watched(&self, connection: u64, id: &str) -> Option<u64> {
        let watch = *self.handlers.get(&connection)?.watched.get(id)?;
        let watching = self.watches.get(&watch)?;
        let holds = watching.unsubscribe.is_some() && watching.handlers.contains(&connection);
        holds.then_some(watch)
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
            // A connection that is going away holds the query whether or not it could still
            // read it: its handle fails what it holds when it drops.
            let _sent = handler.deliveries.send(query);
            if handler.relay.is_none() {
                let _sent = handler.deliveries.send(Delivery::Responses {
                    query: next.id.clone(),
                    permits: FIRST_RESPONSES,
                });
            }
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
            open.keep(Some((connection, failure)));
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

    /// Ends the query `query`, named `id`, at the handler `connection`: it has more unread than
    /// the bus holds. The handler is told as if the sender were gone, and has failed it.
    fn overrun(&mut self, query: u64, id: &str, connection: u64) {
        let Some(handler) = self.handlers.get_mut(&connection) else {
            return;
        };
        if let Some(open) = handler.open.get_mut(id) {
            open.retain(|held| *held != query);
            if open.is_empty() {
                handler.open.remove(id);
            }
        }
        let _gone = handler.deliveries.send(Delivery::Cancel { query: id.to_owned() });
        let client = handler.client.clone();
        if let Some(open) = self.queries.get_mut(&query) {
            // It has been told, and is not told again when the sender leaves.
            open.sent.retain(|sent| *sent != connection);
        }
        self.done(query, connection, Some(Reply::Unread { client }));
    }

    /// Ends the subscription query `watch` for the reason its subscriber is told.
    fn end(&mut self, watch: u64, why: Told<U>)
    where
        S: Clone,
    {
        if let Some(updates) = self
            .watches
            .get_mut(&watch)
            .and_then(|watching| watching.updates.take())
        {
            let _gone = updates.send(why);
        }
        self.unwatch(watch);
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
    /// Creates a bus nobody is connected to, which holds whatever is not read.
    #[must_use]
    pub fn new() -> Self {
        Self::bounded(Unread {
            bytes: usize::MAX,
            response: |_| 0,
            update: |_| 0,
        })
    }

    /// Creates a bus nobody is connected to, which holds no more than `unread` for a sender or
    /// a subscriber.
    #[must_use]
    pub fn bounded(unread: Unread<R, U>) -> Self {
        Self {
            unread,
            state: Mutex::new(State {
                handlers: HashMap::new(),
                subscribers: HashMap::new(),
                elsewhere: HashMap::new(),
                queries: HashMap::new(),
                watches: HashMap::new(),
                next: 0,
                turns: HashMap::new(),
            }),
            instance: Uuid::new_v4().to_string(),
            subscriptions: watch::Sender::new(()),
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
        let (connection, received) = self.state().connected(context, None);
        let handler = QueryHandler {
            bus: Arc::clone(self),
            connection,
        };
        (handler, received)
    }

    /// Gives `query` to the handlers of its name in `context`, and returns where their
    /// replies are read, or `None` if nobody handles the name.
    ///
    /// The handlers are chosen here, among those of every node. `relay` is given each that
    /// is connected to another node. Dropping what is returned ends the query: handlers it
    /// was sent to are told, and it is taken back from those it still waits for.
    #[must_use]
    pub fn ask(
        self: &Arc<Self>,
        context: &str,
        query: &Query<Q>,
        relay: impl FnMut(Relay<Q, R, S, U>),
    ) -> Option<Asked<Q, R, S, U>>
    where
        Q: Clone,
    {
        let mut state = self.state();
        let choice = if query.single { Choice::One } else { Choice::Each };
        let turn = state.turn(context, &query.name, choice)?;
        let mut subscribed = state.subscribed(context, &query.name);
        let chosen = if subscribed.is_empty() {
            return None;
        } else if query.single {
            vec![subscribed.swap_remove(turn % subscribed.len()).1]
        } else {
            one_of_each(turn, subscribed.into_iter())
        };
        let chosen = own(chosen);
        let (connections, relays) = self.connect_chosen(&mut state, context, chosen);
        let (number, read) = state.open(&query.id, &connections, false);
        let since = Instant::now();
        for connection in connections {
            state.give(number, connection, query, since);
        }
        drop(state);
        relays.into_iter().for_each(relay);
        Some(Asked {
            bus: Arc::clone(self),
            query: number,
            replies: read,
            taken: None,
        })
    }

    /// Gives `query`, which another node's bus chose a handler for, to that handler: the one
    /// of `context` whose connection to this node is named `connection`.
    ///
    /// Returns `None` if that handler has left, or is connected to another context than the
    /// query's sender was let into. The handler may send a query the first responses at
    /// once, and more only with [`Asked::allow`]. A failure is returned as it comes.
    #[must_use]
    pub fn deliver(self: &Arc<Self>, context: &str, connection: &str, query: &Query<Q>) -> Option<Asked<Q, R, S, U>>
    where
        Q: Clone,
    {
        let mut state = self.state();
        let connection = self.connection_of(&state, context, connection)?;
        let (number, read) = state.open(&query.id, &[connection], true);
        state.give(number, connection, query, Instant::now());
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
    /// `relay` is given each handler that is connected to another node: now, and each time
    /// [`know`](Self::know) finds one that the subscription goes on without. It is called
    /// without the lock of the bus.
    ///
    /// Handlers name the subscription by `id` in what they send. `unsubscribe` is what they
    /// are told when it ends: when the subscriber says so, has no permit for something a
    /// handler sent, or drops what is returned. A handler that subscribes to the name while it
    /// goes on is told of it then, also after every handler it began with has left.
    #[must_use]
    pub fn watch(
        self: &Arc<Self>,
        context: &str,
        name: &str,
        id: &str,
        (subscribe, unsubscribe): (&S, S),
        relay: impl Fn(Relay<Q, R, S, U>) + Send + Sync + 'static,
    ) -> Option<Watch<Q, R, S, U>>
    where
        S: Clone,
    {
        let mut state = self.state();
        let handlers: Vec<_> = state
            .subscribed(context, name)
            .into_iter()
            .map(|(_, handler)| handler)
            .collect();
        if handlers.is_empty() {
            return None;
        }
        let handlers = own(handlers);
        let (connections, relays) = self.connect_chosen(&mut state, context, handlers);
        let carrier: Carrier<Q, R, S, U> = Arc::new(relay);
        let subscriber = Subscriber::Here {
            context: context.to_owned(),
            name: name.to_owned(),
            carrier: Arc::clone(&carrier),
            refusals: HashMap::new(),
        };
        let (number, read) = state.begin(id, subscribe, unsubscribe, subscriber);
        for connection in connections {
            state.hold(connection, number, false);
        }
        drop(state);
        for relay in relays {
            carrier(relay);
        }
        Some(Watch {
            bus: Arc::clone(self),
            subscription: number,
            updates: read,
        })
    }

    /// Tells the handler that [`deliver`](Self::deliver) would find by `context` and
    /// `connection` of a subscription query of another node, as [`watch`](Self::watch)
    /// does. Returns `None` if there is no such handler.
    ///
    /// What the handler sends costs no permit here. When the handler leaves, nothing more
    /// comes.
    ///
    /// The other node calls the subscription `subscription`, unlike any other of any node. If
    /// the handler holds it already, from an earlier call whose end this node has not noticed
    /// yet, it is told nothing, and nothing more comes of that call.
    #[must_use]
    pub fn deliver_subscription(
        self: &Arc<Self>,
        context: &str,
        connection: &str,
        subscription: &str,
        id: &str,
        (subscribe, unsubscribe): (&S, S),
    ) -> Option<Watch<Q, R, S, U>>
    where
        S: Clone,
    {
        let mut state = self.state();
        let connection = self.connection_of(&state, context, connection)?;
        let told = state.take_over(connection, id, subscription);
        let subscriber = Subscriber::There {
            subscription: subscription.to_owned(),
        };
        let (number, read) = state.begin(id, subscribe, unsubscribe, subscriber);
        state.hold(connection, number, told);
        drop(state);
        Some(Watch {
            bus: Arc::clone(self),
            subscription: number,
            updates: read,
        })
    }

    /// Returns the subscriptions of the handlers connected to this bus.
    #[must_use]
    pub fn subscriptions(&self) -> Vec<QuerySubscription> {
        let state = self.state();
        let mut all = Vec::new();
        for (context, names) in &state.subscribers {
            for (name, subscribed) in names {
                all.extend(subscribed.iter().filter_map(|connection| {
                    let handler = state.handlers.get(connection)?;
                    Some(QuerySubscription {
                        connection: connection_name(&self.instance, *connection),
                        context: context.clone(),
                        name: name.clone(),
                        client: handler.client.clone(),
                        component: handler.component.clone(),
                    })
                }));
            }
        }
        all
    }

    /// Returns what the handlers connected to this bus subscribe to and what waits for
    /// them, by context and name.
    #[must_use]
    pub fn queues(&self) -> Vec<Queue> {
        let state = self.state();
        let subscribed = state.subscribers.iter().flat_map(|(context, names)| {
            names
                .iter()
                .map(|(name, subscribers)| (context.as_str(), name.as_str(), subscribers.len()))
        });
        // What waits for a handler on another node waits there.
        let here = state.handlers.values().filter(|handler| handler.relay.is_none());
        let waiting = here.flat_map(|handler| {
            let wanted = handler
                .waiting
                .iter()
                .filter(|waiting| state.queries.contains_key(&waiting.query));
            wanted.map(|waiting| (handler.context.as_str(), waiting.name.as_str()))
        });
        queued(subscribed, waiting)
    }

    /// Returns a receiver that hears of every change to what [`Queries::subscriptions`]
    /// returns.
    #[must_use]
    pub fn subscription_changes(&self) -> watch::Receiver<()> {
        self.subscriptions.subscribe()
    }

    /// Makes `handlers` the handlers this bus knows on other nodes, and has those that a
    /// subscription query goes on without told of it.
    ///
    /// Each gets a relay, as [`watch`](Self::watch) gives them. One whose relay went, because
    /// the call to its node broke, gets another here. So it is worth telling the bus of the same
    /// handlers again from time to time.
    pub fn know(self: &Arc<Self>, handlers: Vec<Elsewhere<QuerySubscription>>)
    where
        S: Clone,
    {
        let mut elsewhere: HashMap<String, HashMap<String, Vec<_>>> = HashMap::new();
        for handler in handlers {
            let QuerySubscription { context, name, .. } = &handler.subscription;
            elsewhere
                .entry(context.clone())
                .or_default()
                .entry(name.clone())
                .or_default()
                .push(handler);
        }
        let mut state = self.state();
        state.elsewhere = elsewhere;
        state.forget_turns();
        let mut carried = Vec::new();
        for missed in state.missed(Instant::now()) {
            let (connections, relays) = self.connect_chosen(&mut state, &missed.context, missed.handlers);
            for connection in connections {
                state.hold(connection, missed.watch, false);
            }
            carried.push((missed.carrier, relays));
        }
        drop(state);
        for (carrier, relays) in carried {
            for relay in relays {
                carrier(relay);
            }
        }
    }

    /// Returns the handler of `context` whose connection to this bus is named `connection`.
    fn connection_of(&self, state: &State<Q, R, S, U>, context: &str, connection: &str) -> Option<u64> {
        let connection = connection_named(&self.instance, connection)?;
        let handler = state.handlers.get(&connection)?;
        (handler.relay.is_none() && handler.context == context).then_some(connection)
    }

    /// Returns the connections of `chosen`, with a relay connected for each handler that is
    /// on another node.
    fn connect_chosen(
        self: &Arc<Self>,
        state: &mut State<Q, R, S, U>,
        context: &str,
        chosen: Vec<Chosen>,
    ) -> (Vec<u64>, Relays<Q, R, S, U>) {
        let mut relays = Vec::new();
        let connections = chosen
            .into_iter()
            .map(|chosen| match chosen {
                Chosen::Here(connection) => connection,
                Chosen::There(elsewhere) => {
                    let there = elsewhere.subscription.connection.clone();
                    let (connection, deliveries) = state.connected(context, Some(there));
                    if let Some(handler) = state.handlers.get_mut(&connection) {
                        handler.client.clone_from(&elsewhere.subscription.client);
                        handler.component.clone_from(&elsewhere.subscription.component);
                        // The handler gives its permits to its own bus, where the query
                        // waits for one.
                        handler.permits = 1;
                    }
                    let handler = QueryHandler {
                        bus: Arc::clone(self),
                        connection,
                    };
                    relays.push(Relay {
                        elsewhere,
                        handler,
                        deliveries,
                    });
                    connection
                }
            })
            .collect();
        (connections, relays)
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
        let Some(handler) = state.handlers.get_mut(&self.connection) else {
            return;
        };
        let mut changed = false;
        if !client.is_empty() && handler.client != client {
            client.clone_into(&mut handler.client);
            changed = true;
        }
        if !component.is_empty() && handler.component != component {
            component.clone_into(&mut handler.component);
            changed = true;
        }
        if changed {
            self.bus.subscriptions.send_replace(());
        }
    }

    /// Subscribes the handler to the queries named `name`, and tells it of the subscription
    /// queries that go on. Subscribing again changes nothing.
    pub fn subscribe(&self, name: &str)
    where
        S: Clone,
    {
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
            .entry(context.clone())
            .or_default()
            .entry(name.to_owned())
            .or_default();
        if !subscribed.contains(&self.connection) {
            subscribed.push(self.connection);
            state.catch_up(self.connection, &context, name);
            self.bus.subscriptions.send_replace(());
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
        let context = handler.context.clone();
        if names.is_empty() {
            subscribers.remove(&context);
        }
        state.forget_turns_of(&context, name);
        self.bus.subscriptions.send_replace(());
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
    ///
    /// If the sender left so much unread that the bus does not hold the response too, the
    /// handler is done with the query: it is told that the query is over, and the sender that
    /// it failed.
    pub fn respond(&self, id: &str, response: R, failed: bool) {
        let size = (self.bus.unread.response)(&response);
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
        if failed && !open.relayed {
            open.keep(Some((self.connection, Reply::Response(response))));
        } else if !open.held.add(size, self.bus.unread.bytes) {
            state.overrun(query, id, self.connection);
        } else {
            open.pass(self.connection, Reply::Response(response));
        }
    }

    /// Records that the handler's own node held more of its responses to the query `id` than it
    /// may, and dropped the rest. The handler's client goes by the name `client`.
    pub fn cut_off(&self, id: &str, client: String) {
        let mut state = self.bus.state();
        let query = state
            .handlers
            .get(&self.connection)
            .and_then(|handler| handler.open.get(id))
            .and_then(|open| open.front().copied());
        if let Some(query) = query {
            state.done(query, self.connection, Some(Reply::Unread { client }));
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
    /// It costs the subscriber a permit. With none left, or with more unread than the bus
    /// holds, the subscription ends: the subscriber is told why, and the handlers that it has
    /// ended.
    ///
    /// Returns whether the handler holds that subscription. What it sends for one that has
    /// ended, or that it was not told of, is dropped, and `false` says that the handler is
    /// still to be told so.
    pub fn update(&self, id: &str, update: U) -> bool
    where
        S: Clone,
    {
        let size = (self.bus.unread.update)(&update);
        let mut state = self.bus.state();
        let Some(watch) = state.watched(self.connection, id) else {
            return false;
        };
        let Some(watching) = state.watches.get_mut(&watch) else {
            return false;
        };
        if watching.permits == 0 {
            state.end(watch, Told::OutOfPermits);
            return true;
        }
        if !watching.held.add(size, self.bus.unread.bytes) {
            state.end(watch, Told::Unread);
            return true;
        }
        watching.permits -= 1;
        if let Some(updates) = &watching.updates {
            let _gone = updates.send(Told::Update(update));
        }
        true
    }
}

impl<Q, R, S, U> QueryHandler<Q, R, S, U> {
    /// Hands `query` on to another handler that its sender may as well be answered by, since the
    /// one this relay stands for was never given it: another instance of the application, or any
    /// handler if the query is for one result. Those on other nodes that `left_out` names are not
    /// chosen. The query was asked at `since`.
    ///
    /// Returns the relay of that handler if it is connected to another node. The query is off this
    /// relay's hands then, as it is once a handler of this bus has it. If there is no other handler,
    /// or nobody waits for the query any more, nothing changes: the relay still holds it, and
    /// dropping it says that its handler is gone.
    #[must_use]
    pub fn hand_on(
        &self,
        query: &Query<Q>,
        since: Instant,
        left_out: impl Fn(&Elsewhere<QuerySubscription>) -> bool,
    ) -> Option<Relay<Q, R, S, U>>
    where
        Q: Clone,
    {
        let mut state = self.bus.state();
        let relay = state.handlers.get(&self.connection)?;
        let number = relay.open.get(&query.id).and_then(|open| open.front().copied())?;
        let asked = state.queries.get(&number)?;
        let mut others = state.subscribed(&relay.context, &query.name);
        others.retain(|(component, other)| {
            let suits = query.single || *component == relay.component;
            suits
                && match other {
                    Candidate::Here(connection) => !asked.pending.contains_key(connection),
                    Candidate::There(other) => {
                        relay.relay.as_ref() != Some(&other.subscription.connection) && !left_out(other)
                    }
                }
        });
        if others.is_empty() {
            return None;
        }
        // The turn stays where it is. Moved on, it would come to the same handler with each query
        // while there is no way to it, and to the others never.
        let context = relay.context.clone();
        let choice = if query.single { Choice::One } else { Choice::Each };
        let turn = state.turn_now(&context, &query.name, choice);
        let (_, next) = others.swap_remove(turn % others.len());
        let next = own(vec![next]);
        // From here on nothing returns early: a relay that is dropped takes the lock.
        let (connections, mut relays) = self.bus.connect_chosen(&mut state, &context, next);
        for connection in connections {
            if let Some(open) = state.queries.get_mut(&number) {
                open.pending.insert(connection, 0);
            }
            state.give(number, connection, query, since);
        }
        // This relay is done with it last, or the query would have ended in between.
        if let Some(relay) = state.handlers.get_mut(&self.connection) {
            relay.open.remove(&query.id);
        }
        if let Some(open) = state.queries.get_mut(&number) {
            open.sent.retain(|connection| *connection != self.connection);
        }
        state.done(number, self.connection, None);
        relays.pop()
    }

    /// Asks another handler for the initial results of the subscription query `id` that this
    /// relay did not bring to its own: another instance of the application that holds the
    /// subscription, one connected to this bus if there is one.
    ///
    /// `asked` are the requests that were read from `deliveries` before, which is what the relay
    /// is sent. The relay has no part in the subscription any more then. If no other instance
    /// holds it, nobody is asked, and the subscriber is not told.
    pub fn hand_on_initial(&self, id: &str, asked: Vec<S>, deliveries: &mut Deliveries<Q, S>) {
        let mut state = self.bus.state();
        let Some(watch) = state.watched(self.connection, id) else {
            return;
        };
        let State { handlers, watches, .. } = &mut *state;
        let (Some(relay), Some(watching)) = (handlers.get(&self.connection), watches.get_mut(&watch)) else {
            return;
        };
        // From here on it is sent nothing more, so what has come is all there is. The
        // subscription goes on, so that is requests for initial results only.
        watching.handlers.retain(|connection| *connection != self.connection);
        let come = std::iter::from_fn(|| deliveries.try_recv().ok()).filter_map(|delivery| match delivery {
            Delivery::Subscription(request) => Some(request),
            Delivery::Query { .. } | Delivery::Responses { .. } | Delivery::Cancel { .. } => None,
        });
        let others = watching
            .handlers
            .iter()
            .filter_map(|connection| handlers.get(connection));
        let instances = others.filter(|other| other.component == relay.component);
        let Some(next) = instances.min_by_key(|instance| instance.relay.is_some()) else {
            return;
        };
        for request in asked.into_iter().chain(come) {
            let _gone = next.deliveries.send(Delivery::Subscription(request));
        }
    }

    /// Ends the subscription query `id`, as the handler's own node holds more of what the
    /// handler sent for it than it may.
    pub fn overrun(&self, id: &str)
    where
        S: Clone,
    {
        let mut state = self.bus.state();
        if let Some(watch) = state.watched(self.connection, id) {
            state.end(watch, Told::Unread);
        }
    }

    /// Records that the handler's own node, which is at `endpoint`, does not let the subscriber
    /// of the subscription query `id` in, as when its token has expired. Returns whether that
    /// node had not refused the subscription before.
    ///
    /// The subscription is given no relay to that node for a minute.
    #[must_use]
    pub fn refused(&self, id: &str, endpoint: &str) -> bool {
        let mut state = self.bus.state();
        let watching = state
            .watched(self.connection, id)
            .and_then(|watch| state.watches.get_mut(&watch));
        let Some(Watching {
            subscriber: Subscriber::Here { refusals, .. },
            ..
        }) = watching
        else {
            return false;
        };
        refusals.insert(endpoint.to_owned(), Instant::now()).is_none()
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
        if handler.relay.is_some() {
            // A relay is subscribed to no name, and holds only what it was made for. One comes
            // and goes with each query, and for each subscription every few seconds while its
            // node cannot be reached, so its end must not look at all the others.
            for watch in handler.watched.values() {
                if let Some(watching) = state.watches.get_mut(watch) {
                    watching.handlers.retain(|connection| *connection != self.connection);
                }
            }
        } else {
            state.forget(&handler.context, self.connection);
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
        drop(state);
        if handler.relay.is_none() {
            self.bus.subscriptions.send_replace(());
        }
    }
}

/// Where the sender of a query reads the replies, each with the connection it came from.
struct Replies<R> {
    read: mpsc::UnboundedReceiver<(u64, Reply<R>)>,
    held: Held,
}

/// Where a subscriber reads what it is told.
struct Updates<U> {
    read: mpsc::UnboundedReceiver<Told<U>>,
    held: Held,
}

/// The sender's side of a query. Dropping it ends the query.
pub struct Asked<Q, R, S, U> {
    bus: Arc<Queries<Q, R, S, U>>,
    query: u64,
    replies: Replies<R>,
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
        let received = ready!(self.replies.read.poll_recv(context));
        Poll::Ready(received.map(|(from, reply)| {
            if let Reply::Response(response) = &reply {
                self.taken = Some(from);
                self.replies.held.read((self.bus.unread.response)(response));
            }
            reply
        }))
    }

    /// Ends the query, and returns whether a handler was not done with it.
    ///
    /// The handlers it was sent to are told, and it is taken back from those it still waits
    /// for. What was sent for it before can still be read. After that the replies end, without
    /// a failure that was kept back.
    pub fn end(&mut self) -> bool {
        let mut state = self.bus.state();
        let Some(open) = state.queries.remove(&self.query) else {
            return false;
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
        !open.pending.is_empty()
    }

    /// Allows the handler of a query of another node `permits` more responses, as that
    /// node's bus said.
    pub fn allow(&self, permits: u64) {
        let state = self.bus.state();
        let Some(open) = state.queries.get(&self.query) else {
            return;
        };
        for connection in &open.sent {
            if let Some(handler) = state.handlers.get(connection) {
                let _gone = handler.deliveries.send(Delivery::Responses {
                    query: open.id.clone(),
                    permits,
                });
            }
        }
    }

    fn took(&mut self) {
        let Some(connection) = self.taken.take() else {
            return;
        };
        let mut state = self.bus.state();
        let State { handlers, queries, .. } = &mut *state;
        let Some(open) = queries.get_mut(&self.query).filter(|open| !open.relayed) else {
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
        self.end();
    }
}

/// The subscriber's side of a subscription query. Dropping it ends the subscription.
pub struct Watch<Q, R, S: Clone, U> {
    bus: Arc<Queries<Q, R, S, U>>,
    subscription: u64,
    updates: Updates<U>,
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
    /// after the reason the subscription ended, or once the handler of another node's subscription left.
    pub async fn next(&mut self) -> Option<Told<U>> {
        poll_fn(|context| self.poll_next(context)).await
    }

    /// Polls for what a handler sends next, as [`next`](Self::next) waits for it.
    pub fn poll_next(&mut self, context: &mut Context<'_>) -> Poll<Option<Told<U>>> {
        let received = ready!(self.updates.read.poll_recv(context));
        if let Some(Told::Update(update)) = &received {
            self.updates.held.read((self.bus.unread.update)(update));
        }
        Poll::Ready(received)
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
        let watching = state.watches.get(&self.subscription);
        let Some(watching) = watching.filter(|watching| watching.unsubscribe.is_some()) else {
            return;
        };
        let asked = match &watching.subscriber {
            Subscriber::Here { context, name, .. } => Some((context.clone(), name.clone())),
            Subscriber::There { .. } => None,
        };
        // Its handlers may hold the subscription and be subscribed to the name no longer.
        let turn = asked
            .and_then(|(context, name)| state.turn(&context, &name, Choice::Initial))
            .unwrap_or(0);
        let watching = state.watches.get(&self.subscription);
        let handlers = watching.into_iter().flat_map(|watching| &watching.handlers);
        let handlers = handlers.filter_map(|connection| {
            let handler = state.handlers.get(connection)?;
            Some((handler.component.as_str(), *connection))
        });
        for connection in one_of_each(turn, handlers) {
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
        for connection in watching.handlers {
            if let Some(handler) = state.handlers.get_mut(&connection)
                && handler.watched.get(&watching.id) == Some(&self.subscription)
            {
                handler.watched.remove(&watching.id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, mpsc};
    use std::task::{Context, Poll, Waker};
    use std::time::{Duration, Instant};

    use tokio::sync::mpsc::UnboundedReceiver;

    use super::{
        Asked, Delivery, Elsewhere, FIRST_RESPONSES, MAX_WAITING, MORE_RESPONSES, Queries, Query, QueryHandler,
        QuerySubscription, Queue, REFUSED_FOR, Relay, Reply, Told, Unread, Watch,
    };

    type Bus = Queries<&'static str, &'static str, &'static str, &'static str>;
    type Handler = QueryHandler<&'static str, &'static str, &'static str, &'static str>;
    type Sent = UnboundedReceiver<Delivery<&'static str, &'static str>>;
    type Subscriber = Watch<&'static str, &'static str, &'static str, &'static str>;
    type Sender = Asked<&'static str, &'static str, &'static str, &'static str>;

    /// Asks `query` on `bus`, all of whose handlers are its own.
    fn ask(bus: &Arc<Bus>, context: &str, query: &Query<&'static str>) -> Option<Sender> {
        bus.ask(context, query, |relay| panic!("asked of {relay:?}"))
    }

    fn watch(bus: &Arc<Bus>, name: &str, id: &str) -> Option<Subscriber> {
        bus.watch("context", name, id, (&"subscribe", "unsubscribe"), |relay| {
            panic!("told to {relay:?}")
        })
    }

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
            match asked.replies.read.try_recv() {
                Ok((_, reply)) => seen.push(reply),
                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => return (seen, false),
                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => return (seen, true),
            }
        }
    }

    /// Returns what reads the next reply of `asked` as its sender does, if there is one now.
    fn reader(asked: &mut Sender) -> impl FnMut() -> Option<Reply<&'static str>> {
        || match asked.poll_next(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(reply) => reply,
            Poll::Pending => None,
        }
    }

    /// Reads what the subscriber is told next, if there is anything now.
    fn updated(subscriber: &mut Subscriber) -> Option<Told<&'static str>> {
        match subscriber.poll_next(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(told) => told,
            Poll::Pending => None,
        }
    }

    fn asked(connection: &str) -> Vec<String> {
        vec![
            "query body".to_owned(),
            format!("{FIRST_RESPONSES} responses to {connection}"),
        ]
    }

    /// Creates a bus that holds 10 bytes for a sender or a subscriber.
    fn holding_ten() -> Arc<Bus> {
        Arc::new(Bus::bounded(Unread {
            bytes: 10,
            response: |response| response.len(),
            update: |update| update.len(),
        }))
    }

    #[test]
    fn a_handler_is_done_with_a_query_once_its_sender_left_too_much_unread() {
        let bus = holding_ten();
        let (greedy, mut deliveries) = handler(&bus, "greedy", "a", "name", 5);
        let mut sender = ask(&bus, "context", &query("q-1", "name")).expect("handlers");
        assert_eq!(sent(&mut deliveries), asked("q-1"));

        greedy.respond("q-1", "12345", false);
        greedy.respond("q-1", "67890", false);
        assert_eq!(sent(&mut deliveries), Vec::<String>::new());
        greedy.respond("q-1", "1", false);
        assert_eq!(sent(&mut deliveries), ["cancel q-1"]);
        greedy.respond("q-1", "after", false);
        greedy.complete("q-1");

        let client = "greedy".to_owned();
        let read = [
            Reply::Response("12345"),
            Reply::Response("67890"),
            Reply::Unread { client },
        ];
        assert_eq!(replies(&mut sender), (read.to_vec(), true));
        drop(sender);
        assert_eq!(sent(&mut deliveries), Vec::<String>::new(), "it was told already");
        // The handler goes on with other queries.
        let _next = ask(&bus, "context", &query("q-2", "name")).expect("handlers");
        assert_eq!(sent(&mut deliveries), asked("q-2"));
    }

    #[test]
    fn what_a_sender_read_is_held_no_more_and_one_response_may_be_of_any_size() {
        let bus = holding_ten();
        let (large, mut deliveries) = handler(&bus, "large", "a", "name", 5);
        let mut sender = ask(&bus, "context", &query("q-1", "name")).expect("handlers");
        let mut next = reader(&mut sender);
        assert_eq!(next(), None);
        for _ in 0..5 {
            large.respond("q-1", "more than ten bytes", false);
            assert_eq!(next(), Some(Reply::Response("more than ten bytes")));
        }
        drop(next);
        assert_eq!(sent(&mut deliveries), asked("q-1"));
    }

    #[test]
    fn what_a_sender_leaves_unread_counts_for_all_its_handlers_and_ends_one() {
        let bus = holding_ten();
        let (first, mut first_sent) = handler(&bus, "a-1", "a", "name", 5);
        let (second, mut second_sent) = handler(&bus, "b-1", "b", "name", 5);
        let mut sender = ask(&bus, "context", &query("q-1", "name")).expect("handlers");
        assert_eq!(
            (sent(&mut first_sent), sent(&mut second_sent)),
            (asked("q-1"), asked("q-1"))
        );

        first.respond("q-1", "12345678", false);
        second.respond("q-1", "123", false);
        assert_eq!(sent(&mut second_sent), ["cancel q-1"]);
        assert_eq!(sent(&mut first_sent), Vec::<String>::new());
        // The other handler goes on. Neither its answer nor its failure hides that the sender
        // did not get all there was.
        first.respond("q-1", "90", false);
        first.respond("q-1", "refused", true);
        first.complete("q-1");
        let client = "b-1".to_owned();
        let read = vec![
            Reply::Response("12345678"),
            Reply::Response("90"),
            Reply::Unread { client },
        ];
        assert_eq!(replies(&mut sender), (read, true));
    }

    #[test]
    fn a_subscription_ends_once_its_subscriber_left_too_much_unread() {
        let bus = holding_ten();
        let (greedy, mut deliveries) = handler(&bus, "greedy", "a", "name", 5);
        let mut subscriber = watch(&bus, "name", "s-1").expect("handlers");
        subscriber.permit(100);
        assert!(greedy.update("s-1", "12345"));
        assert!(greedy.update("s-1", "67890"));
        assert_eq!(sent(&mut deliveries), ["subscription subscribe"]);
        assert!(greedy.update("s-1", "1"));
        assert_eq!(sent(&mut deliveries), ["subscription unsubscribe"]);
        assert!(!greedy.update("s-1", "after"));
        let mut told = Vec::new();
        while let Ok(update) = subscriber.updates.read.try_recv() {
            told.push(update);
        }
        assert_eq!(told, [Told::Update("12345"), Told::Update("67890"), Told::Unread]);

        // One that is read goes on, and one whose handler's node says so ends.
        let mut subscriber = watch(&bus, "name", "s-2").expect("handlers");
        subscriber.permit(100);
        for _ in 0..5 {
            assert!(greedy.update("s-2", "more than ten bytes"));
            assert_eq!(updated(&mut subscriber), Some(Told::Update("more than ten bytes")));
        }
        greedy.overrun("s-2");
        assert_eq!(updated(&mut subscriber), Some(Told::Unread));
        assert!(!greedy.update("s-2", "after"));
    }

    #[test]
    fn a_query_nobody_subscribed_to_has_no_handler() {
        let bus = Arc::new(Bus::new());
        let (_handler, _sent) = handler(&bus, "one", "app", "known", 1);

        assert!(ask(&bus, "context", &query("q", "unknown")).is_none());
        assert!(ask(&bus, "elsewhere", &query("q", "known")).is_none());
        assert!(ask(&bus, "context", &query("q", "known")).is_some());
    }

    #[test]
    fn a_query_reaches_one_instance_of_each_application_and_ends_when_each_completed_it() {
        let bus = Arc::new(Bus::new());
        let (first, mut first_sent) = handler(&bus, "a-1", "a", "name", 5);
        let (_second, mut second_sent) = handler(&bus, "a-2", "a", "name", 5);
        let (other, mut other_sent) = handler(&bus, "b-1", "b", "name", 5);

        let sender = ask(&bus, "context", &query("q-1", "name")).expect("handlers");

        // The instances of an application take turns; this turn is the second one's.
        assert_eq!(sent(&mut first_sent), Vec::<String>::new());
        assert_eq!(sent(&mut second_sent), asked("q-1"));
        assert_eq!(sent(&mut other_sent), asked("q-1"));
        drop(sender);

        let mut sender = ask(&bus, "context", &query("q-2", "name")).expect("handlers");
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
    fn queries_of_two_names_asked_in_turn_are_each_shared_by_the_instances() {
        for single in [false, true] {
            let bus = Arc::new(Bus::new());
            let (first, mut first_sent) = handler(&bus, "a-1", "a", "list", 1000);
            let (second, mut second_sent) = handler(&bus, "a-2", "a", "list", 1000);
            first.subscribe("find");
            second.subscribe("find");
            for number in 0..50 {
                for name in ["list", "find"] {
                    let asked = Query {
                        single,
                        ..query(&format!("{name}-{number}"), name)
                    };
                    let _sender = ask(&bus, "context", &asked).expect("handlers");
                }
            }

            for sent_to in [sent(&mut first_sent), sent(&mut second_sent)] {
                for name in ["list", "find"] {
                    let cancelled = format!("cancel {name}-");
                    let count = sent_to.iter().filter(|line| line.starts_with(&cancelled)).count();
                    assert_eq!(count, 25, "{name}, single: {single}");
                }
            }
        }
    }

    #[test]
    fn initial_results_of_two_names_asked_in_turn_are_each_shared_by_the_instances() {
        let bus = Arc::new(Bus::new());
        let (first, mut first_sent) = handler(&bus, "a-1", "a", "list", 0);
        let (second, mut second_sent) = handler(&bus, "a-2", "a", "list", 0);
        first.subscribe("find");
        second.subscribe("find");
        for number in 0..10 {
            for name in ["list", "find"] {
                let id = format!("{name}-{number}");
                let subscriber = bus
                    .watch("context", name, &id, (&"subscribe", "unsubscribe"), |_| {})
                    .expect("handlers");
                subscriber.initial(&name);
            }
        }

        for sent_to in [sent(&mut first_sent), sent(&mut second_sent)] {
            for name in ["list", "find"] {
                let asked = format!("subscription {name}");
                assert_eq!(sent_to.iter().filter(|line| **line == asked).count(), 5, "{sent_to:?}");
            }
        }
    }

    #[test]
    fn queries_of_many_names_asked_together_are_shared_by_the_instances_each_time() {
        let bus = Arc::new(Bus::new());
        let (first, mut first_sent) = handler(&bus, "a-1", "a", "name-0", 1000);
        let (second, mut second_sent) = handler(&bus, "a-2", "a", "name-0", 1000);
        let names: Vec<_> = (0..10).map(|number| format!("name-{number}")).collect();
        for name in &names {
            first.subscribe(name);
            second.subscribe(name);
        }

        for _page in 0..4 {
            for name in &names {
                let _sender = ask(&bus, "context", &query(name, name)).expect("handlers");
            }
            let counts = [&mut first_sent, &mut second_sent].map(|received| {
                let received = sent(received);
                received.iter().filter(|line| line.starts_with("cancel")).count()
            });
            assert_eq!(counts, [5, 5]);
        }
    }

    #[test]
    fn a_name_asked_in_two_ways_in_turn_is_shared_by_the_instances_each_way() {
        let bus = Arc::new(Bus::new());
        let (_first, mut first_sent) = handler(&bus, "a-1", "a", "name", 1000);
        let (_second, mut second_sent) = handler(&bus, "a-2", "a", "name", 1000);
        let subscriber = bus
            .watch("context", "name", "s", (&"subscribe", "unsubscribe"), |_| {})
            .expect("handlers");

        for _ in 0..10 {
            let _all = ask(&bus, "context", &query("all", "name")).expect("handlers");
            let _one = ask(&bus, "context", &single("one", "name")).expect("handlers");
            subscriber.initial(&"initial");
            let _one_more = ask(&bus, "context", &single("one", "name")).expect("handlers");
        }

        for received in [sent(&mut first_sent), sent(&mut second_sent)] {
            let count = |of: &str| received.iter().filter(|line| *line == of).count();
            let counts = [count("cancel all"), count("cancel one"), count("subscription initial")];
            assert_eq!(counts, [5, 10, 5]);
        }
    }

    #[test]
    fn turns_are_kept_only_for_names_that_have_a_handler() {
        let (bus, there) = (Arc::new(Bus::new()), Arc::new(Bus::new()));
        let kept = || {
            let state = bus.state();
            let names = state.turns.values().flat_map(|names| names.keys()).cloned();
            names.collect::<std::collections::BTreeSet<_>>()
        };
        let (leaving, _left) = handler(&bus, "a-1", "a", "left", 5);
        let (staying, _sent) = handler(&bus, "a-2", "a", "unsubscribed", 5);
        let (_there, _) = handler(&there, "a-3", "a", "elsewhere", 5);
        bus.know(at("there", &there));
        for name in ["left", "unsubscribed", "elsewhere"] {
            assert!(bus.ask("context", &query("q", name), |_| {}).is_some());
        }
        assert!(ask(&bus, "context", &query("q", "made up")).is_none());
        assert_eq!(kept(), ["elsewhere", "left", "unsubscribed"].map(str::to_owned).into());

        drop(leaving);
        assert_eq!(kept(), ["elsewhere", "unsubscribed"].map(str::to_owned).into());
        staying.unsubscribe("unsubscribed");
        assert_eq!(kept(), ["elsewhere".to_owned()].into());
        bus.know(Vec::new());
        assert!(bus.state().turns.is_empty());
    }

    #[test]
    fn a_query_for_one_answer_reaches_one_handler_whatever_its_application() {
        let bus = Arc::new(Bus::new());
        let (_first, mut first_sent) = handler(&bus, "a-1", "a", "name", 5);
        let (_other, mut other_sent) = handler(&bus, "b-1", "b", "name", 5);

        let _one = ask(&bus, "context", &single("q-1", "name")).expect("handlers");
        let _two = ask(&bus, "context", &single("q-2", "name")).expect("handlers");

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

        let _low = ask(&bus, "context", &prioritized("q-low", 0, "low")).expect("handlers");
        let given_up = ask(&bus, "context", &prioritized("q-gone", 9, "gone")).expect("handlers");
        let _high = ask(&bus, "context", &prioritized("q-high", 5, "high")).expect("handlers");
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
        let mut sender = ask(&bus, "context", &query("q-1", "name")).expect("handlers");
        failing.respond("q-1", "refused", true);
        failing.complete("q-1");
        assert_eq!(replies(&mut sender), (Vec::new(), false));
        other.respond("q-1", "answer", false);
        other.complete("q-1");
        assert_eq!(replies(&mut sender), (vec![Reply::Response("answer")], true));

        // Passed on at the end when it follows the answer.
        let mut sender = ask(&bus, "context", &query("q-2", "name")).expect("handlers");
        other.respond("q-2", "answer", false);
        failing.respond("q-2", "refused", true);
        other.complete("q-2");
        assert_eq!(replies(&mut sender), (vec![Reply::Response("answer")], false));
        failing.complete("q-2");
        assert_eq!(replies(&mut sender), (vec![Reply::Response("refused")], true));

        // Of two failures the later one is passed on.
        let mut sender = ask(&bus, "context", &query("q-3", "name")).expect("handlers");
        failing.respond("q-3", "refused first", true);
        other.respond("q-3", "refused last", true);
        other.complete("q-3");
        assert_eq!(replies(&mut sender), (Vec::new(), false));
        failing.complete("q-3");
        assert_eq!(replies(&mut sender), (vec![Reply::Response("refused last")], true));

        // Kept back even by the only handler asked, until it completes the query.
        let mut sender = ask(&bus, "context", &single("q-4", "name")).expect("handlers");
        failing.respond("q-4", "refused", true);
        other.respond("q-4", "refused", true);
        assert_eq!(replies(&mut sender), (Vec::new(), false));
        failing.complete("q-4");
        other.complete("q-4");
        assert_eq!(replies(&mut sender), (vec![Reply::Response("refused")], true));
    }

    /// A handler's connection stops reading a moment before the bus hears that it left. A
    /// query given to it in between is answered like any other it held.
    #[test]
    fn a_query_asked_while_its_handler_is_leaving_fails() {
        let bus = Arc::new(Bus::new());
        let (leaving, read) = handler(&bus, "a-1", "a", "name", 5);
        let connection = bus.subscriptions().remove(0).connection;
        drop(read);

        let mut asked = ask(&bus, "context", &query("q-1", "name")).unwrap();
        let mut delivered = bus.deliver("context", &connection, &query("q-2", "name")).unwrap();
        drop(leaving);

        for sender in [&mut asked, &mut delivered] {
            let lost = Reply::HandlerLost {
                client: "a-1".to_owned(),
            };
            assert_eq!(replies(sender), (vec![lost], true));
        }
    }

    #[test]
    fn a_handler_that_leaves_fails_the_queries_it_holds_sent_or_waiting() {
        let bus = Arc::new(Bus::new());
        let (leaving, _leaving_sent) = handler(&bus, "a-1", "a", "name", 1);
        let (other, _other_sent) = handler(&bus, "b-1", "b", "name", 5);
        let lost = Reply::HandlerLost {
            client: "a-1".to_owned(),
        };

        let mut sent_to_both = ask(&bus, "context", &query("q-1", "name")).expect("handlers");
        let mut waiting = ask(&bus, "context", &query("q-2", "name")).expect("handlers");
        let mut answered_after = ask(&bus, "context", &query("q-3", "name")).expect("handlers");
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
        let _later = ask(&bus, "context", &query("q-4", "name")).expect("handlers");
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

        let sender = ask(&bus, "context", &query("q-1", "name")).expect("handlers");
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

    #[test]
    fn a_query_that_is_ended_is_over_for_its_handlers_and_its_sender_reads_what_there_was() {
        let bus = Arc::new(Bus::new());
        let (slow, mut slow_sent) = handler(&bus, "a-1", "a", "name", 5);
        let (refusing, mut refusing_sent) = handler(&bus, "b-1", "b", "name", 5);
        let (waiting, mut waiting_sent) = handler(&bus, "c-1", "c", "name", 0);
        let mut sender = ask(&bus, "context", &query("q-1", "name")).expect("handlers");
        slow.respond("q-1", "first", false);
        refusing.respond("q-1", "failure", true);
        assert_eq!(sent(&mut slow_sent), asked("q-1"));
        assert_eq!(sent(&mut refusing_sent), asked("q-1"));

        assert!(sender.end(), "no handler was done with it");
        assert_eq!(sent(&mut slow_sent), ["cancel q-1"]);
        assert_eq!(sent(&mut refusing_sent), ["cancel q-1"]);
        slow.respond("q-1", "late", false);
        waiting.permit(1);
        assert_eq!(sent(&mut waiting_sent), Vec::<String>::new(), "it was taken back");
        assert_eq!(replies(&mut sender), (vec![Reply::Response("first")], true));
        assert!(!sender.end(), "it had ended");
        drop(sender);
        assert_eq!(sent(&mut slow_sent), Vec::<String>::new(), "it was told already");
        assert!(bus.state().queries.is_empty());
    }

    #[test]
    fn a_query_every_handler_is_done_with_is_not_ended_and_keeps_its_failure() {
        let bus = Arc::new(Bus::new());
        let (handler, _sent) = handler(&bus, "a-1", "a", "name", 5);
        let mut sender = ask(&bus, "context", &query("q-1", "name")).expect("handlers");
        handler.respond("q-1", "answer", false);
        handler.respond("q-1", "failure", true);
        handler.complete("q-1");

        assert!(!sender.end());
        let read = vec![Reply::Response("answer"), Reply::Response("failure")];
        assert_eq!(replies(&mut sender), (read, true));
    }

    #[tokio::test]
    async fn a_handler_is_allowed_more_responses_as_the_sender_takes_them() {
        let bus = Arc::new(Bus::new());
        let (streaming, mut deliveries) = handler(&bus, "one", "app", "name", 1);
        let mut sender = ask(&bus, "context", &query("q-1", "name")).expect("handlers");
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
            .map(|index| ask(&bus, "context", &query(&index.to_string(), "name")).expect("handlers"))
            .collect();

        let mut refused = ask(&bus, "context", &query("one-more", "name")).expect("handlers");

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
        let mut accepted = ask(&bus, "context", &query("again", "name")).expect("handlers");
        assert_eq!(replies(&mut accepted), (Vec::new(), false));
    }

    #[tokio::test]
    async fn a_subscription_query_is_told_to_every_handler_and_passes_on_what_they_send() {
        let bus = Arc::new(Bus::new());
        let (first, mut first_sent) = handler(&bus, "a-1", "a", "name", 0);
        let (second, mut second_sent) = handler(&bus, "a-2", "a", "name", 0);
        let (other, mut other_sent) = handler(&bus, "b-1", "b", "name", 0);
        assert!(watch(&bus, "unknown", "s-0").is_none());

        let mut subscriber = watch(&bus, "name", "s-1").expect("handlers");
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
        assert!(bus.state().watches.is_empty());
        assert!(bus.state().handlers.values().all(|handler| handler.watched.is_empty()));
    }

    #[test]
    fn a_handler_that_subscribes_later_is_told_of_the_subscription_queries_that_are_open() {
        let bus = Arc::new(Bus::new());
        let begin = |id: &'static str| {
            let subscriber = bus.watch("context", "name", id, (&id, "unsubscribe"), |relay| {
                panic!("told to {relay:?}")
            });
            let subscriber = subscriber.expect("handlers");
            subscriber.permit(5);
            subscriber
        };
        let (first, mut first_sent) = handler(&bus, "a-1", "a", "name", 0);
        let mut subscribers = ["s-1", "s-2", "s-3", "s-4", "s-5", "s-6", "s-7", "s-8", "s-9"].map(begin);
        // One that its subscriber ended is over, though the subscriber is still there.
        subscribers[4].unsubscribe();
        sent(&mut first_sent);

        // In the order they began, so that the latest of an identifier is told last.
        let (later, mut later_sent) = handler(&bus, "a-2", "a", "name", 0);
        let told = |ids: &[&str]| -> Vec<String> { ids.iter().map(|id| format!("subscription {id}")).collect() };
        let open = ["s-1", "s-2", "s-3", "s-4", "s-6", "s-7", "s-8", "s-9"];
        assert_eq!(sent(&mut later_sent), told(&open));
        assert!(later.update("s-1", "change"));
        assert_eq!(updated(&mut subscribers[0]), Some(Told::Update("change")));
        assert!(!later.update("s-5", "of one that is over"));

        // Nobody is told twice, and a handler that is subscribed to the name no longer keeps what
        // it was told of.
        later.subscribe("name");
        later.unsubscribe("name");
        assert!(later.update("s-2", "change"));
        later.subscribe("name");
        assert_eq!(sent(&mut later_sent), Vec::<String>::new());
        assert_eq!(sent(&mut first_sent), Vec::<String>::new());

        // Other names and other contexts have subscription queries of their own.
        let (_other, mut other_sent) = handler(&bus, "a-3", "a", "other", 0);
        let (elsewhere, mut elsewhere_sent) = bus.connect("elsewhere");
        elsewhere.subscribe("name");
        assert_eq!(sent(&mut other_sent), Vec::<String>::new());
        assert_eq!(sent(&mut elsewhere_sent), Vec::<String>::new());

        // One without any handler left goes on, and is told to the next.
        drop((first, later));
        let (next, mut next_sent) = handler(&bus, "b-1", "b", "name", 0);
        assert_eq!(sent(&mut next_sent), told(&open));
        subscribers[0].initial(&"initial");
        assert_eq!(sent(&mut next_sent), told(&["initial"]));
        drop(subscribers);
        assert_eq!(
            sent(&mut next_sent),
            vec!["subscription unsubscribe".to_owned(); open.len()]
        );
        assert!(!next.update("s-1", "dropped"));
        assert!(bus.state().handlers.values().all(|handler| handler.watched.is_empty()));
    }

    #[tokio::test]
    async fn a_subscription_query_ends_when_its_subscriber_has_no_permit_or_goes() {
        let bus = Arc::new(Bus::new());
        let (updating, mut deliveries) = handler(&bus, "one", "app", "name", 0);

        let mut subscriber = watch(&bus, "name", "s-1").expect("handlers");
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

        let gone = watch(&bus, "name", "s-2").expect("handlers");
        drop(gone);
        assert_eq!(
            sent(&mut deliveries),
            vec![
                "subscription subscribe".to_owned(),
                "subscription unsubscribe".to_owned()
            ]
        );

        // A handler that leaves is not the subscriber's concern.
        let mut left_alone = watch(&bus, "name", "s-3").expect("handlers");
        drop(updating);
        left_alone.updates.read.try_recv().unwrap_err();
        assert!(!left_alone.updates.read.is_closed());
    }

    /// The subscriptions of `bus` as a node reached at `endpoint` is known for them.
    fn at(endpoint: &str, bus: &Bus) -> Vec<Elsewhere<QuerySubscription>> {
        bus.subscriptions()
            .into_iter()
            .map(|subscription| Elsewhere {
                endpoint: endpoint.to_owned(),
                subscription,
            })
            .collect()
    }

    type Relayed = Relay<&'static str, &'static str, &'static str, &'static str>;

    /// Asks `query` on `bus` and returns the relays of the handlers on other nodes.
    fn ask_everywhere(bus: &Arc<Bus>, query: &Query<&'static str>) -> (Sender, Vec<Relayed>) {
        let mut relays = Vec::new();
        let asked = bus.ask("context", query, |relay| relays.push(relay)).expect("handlers");
        (asked, relays)
    }

    #[test]
    fn a_query_is_asked_of_one_instance_of_each_application_on_any_node() {
        let (here, there) = (Arc::new(Bus::new()), Arc::new(Bus::new()));
        let (_a1, mut a1_sent) = handler(&here, "a-1", "a", "name", 5);
        let (_a2, _) = handler(&there, "a-2", "a", "name", 5);
        let (_b1, _) = handler(&there, "b-1", "b", "name", 5);
        here.know(at("there", &there));

        let mut asked = Vec::new();
        for turn in 0..2 {
            let (_sender, relays) = ask_everywhere(&here, &query(&format!("q-{turn}"), "name"));
            let mut clients: Vec<_> = relays
                .iter()
                .map(|relay| {
                    assert_eq!(relay.elsewhere.endpoint, "there");
                    relay.elsewhere.subscription.client.clone()
                })
                .collect();
            if !sent(&mut a1_sent).is_empty() {
                clients.push("a-1".to_owned());
            }
            clients.sort();
            asked.push(clients);
        }
        asked.sort();
        assert_eq!(asked, [["a-1", "b-1"], ["a-2", "b-1"]]);

        // One answer is asked of one handler of all of them.
        let mut clients = Vec::new();
        for turn in 0..3 {
            let (_sender, relays) = ask_everywhere(&here, &single(&format!("q-{turn}"), "name"));
            assert!(relays.len() <= 1);
            clients.extend(relays.into_iter().map(|relay| relay.elsewhere.subscription.client));
        }
        clients.sort();
        assert_eq!(clients, ["a-2", "b-1"]);

        // A relay is a handler of its one query, not one that other nodes are told of.
        assert_eq!(here.subscriptions().len(), 1);
        here.know(Vec::new());
        assert!(ask(&here, "context", &query("q", "name")).is_some());
    }

    #[tokio::test]
    async fn a_relay_takes_part_in_a_query_as_its_handler_does() {
        let (here, there) = (Arc::new(Bus::new()), Arc::new(Bus::new()));
        let (_handler, _) = handler(&there, "one", "app", "name", 5);
        here.know(at("there", &there));

        let (mut sender, mut relays) = ask_everywhere(&here, &query("q-1", "name"));
        let mut relay = relays.pop().expect("a relay");
        // The first responses are the other bus's to allow.
        assert_eq!(sent(&mut relay.deliveries), ["query body"]);
        for _ in 0..MORE_RESPONSES {
            relay.handler.respond("q-1", "answer", false);
        }
        assert!(relay.deliveries.try_recv().is_err(), "the sender took none yet");
        for _ in 0..MORE_RESPONSES {
            assert_eq!(sender.next().await, Some(Reply::Response("answer")));
        }
        assert!(
            relay.deliveries.try_recv().is_err(),
            "the sender has not taken the last one"
        );
        relay.handler.respond("q-1", "error", true);
        assert_eq!(polled(&mut sender), None, "the error is kept back");
        assert_eq!(
            sent(&mut relay.deliveries),
            [format!("{MORE_RESPONSES} responses to q-1")]
        );
        drop(relay.handler);
        let lost = Reply::HandlerLost {
            client: "one".to_owned(),
        };
        assert_eq!(sender.next().await, Some(lost));
        assert_eq!(sender.next().await, None);
        drop(sender);

        // A sender that leaves is told to the relay, which waits for no permit here.
        let (sender, mut relays) = ask_everywhere(&here, &query("q-2", "name"));
        let mut relay = relays.pop().expect("a relay");
        drop(sender);
        assert_eq!(sent(&mut relay.deliveries), ["query body", "cancel q-2"]);
        drop(relay);
        assert!(here.state().handlers.is_empty());
        assert!(here.state().queries.is_empty());
    }

    /// Asks `query` on `bus` until the turn is that of the handler named `client` on another node,
    /// and returns the sender with that handler's relay. Those of other handlers are dropped.
    fn ask_until_it_is(client: &str, bus: &Arc<Bus>, query: &Query<&'static str>) -> (Sender, Relayed) {
        for _ in 0..10 {
            let (sender, relays) = ask_everywhere(bus, query);
            let mut relays = relays.into_iter();
            if let Some(relay) = relays.find(|relay| relay.elsewhere.subscription.client == client) {
                return (sender, relay);
            }
        }
        panic!("it is never the turn of {client}");
    }

    #[test]
    fn a_query_its_handler_was_never_given_goes_to_another_instance_of_the_application() {
        let (here, there) = (Arc::new(Bus::new()), Arc::new(Bus::new()));
        let (a1, mut a1_sent) = handler(&here, "a-1", "a", "name", 5);
        let (_a2, _) = handler(&there, "a-2", "a", "name", 5);
        let (_b1, mut b1_sent) = handler(&here, "b-1", "b", "other", 5);
        here.know(at("there", &there));
        let (mut sender, relay) = ask_until_it_is("a-2", &here, &query("q", "name"));
        sent(&mut a1_sent);

        let next = relay.handler.hand_on(&query("q", "name"), Instant::now(), |_| false);
        assert!(next.is_none(), "it went to the instance that is connected here");
        assert_eq!(
            sent(&mut a1_sent),
            ["query body".to_owned(), format!("{FIRST_RESPONSES} responses to q")]
        );
        drop(relay);
        assert_eq!(polled(&mut sender), None, "nobody was lost");
        // It answers with nothing, and that is all the sender is told.
        a1.complete("q");
        assert_eq!(replies(&mut sender), (Vec::new(), true));
        assert_eq!(sent(&mut b1_sent), Vec::<String>::new());
    }

    #[test]
    fn a_query_its_handler_was_never_given_goes_to_an_instance_on_a_third_node_with_its_age() {
        let (here, second, third) = (Arc::new(Bus::new()), Arc::new(Bus::new()), Arc::new(Bus::new()));
        let (_a1, _) = handler(&second, "a-1", "a", "name", 5);
        let (_a2, _) = handler(&third, "a-2", "a", "name", 5);
        here.know([at("second", &second), at("third", &third)].concat());
        let (mut sender, relay) = ask_until_it_is("a-1", &here, &query("q", "name"));

        let since = Instant::now()
            .checked_sub(Duration::from_secs(2))
            .expect("it runs that long");
        let next = relay
            .handler
            .hand_on(&query("q", "name"), since, |other| other.endpoint == "second");
        let mut next = next.expect("the relay of the instance on the third node");
        assert_eq!(next.elsewhere.endpoint, "third");
        let Some(Delivery::Query { waited, .. }) = next.deliveries.try_recv().ok() else {
            panic!("it is given the query");
        };
        assert!(waited >= Duration::from_secs(2), "{waited:?}");
        drop(relay);
        next.handler.respond("q", "answer", false);
        next.handler.complete("q");
        assert_eq!(replies(&mut sender), (vec![Reply::Response("answer")], true));
    }

    #[test]
    fn a_query_no_other_instance_can_take_fails_with_the_handler_it_was_for() {
        let (here, there) = (Arc::new(Bus::new()), Arc::new(Bus::new()));
        let (_a1, _) = handler(&there, "a-1", "a", "name", 5);
        let (_a2, _) = handler(&there, "a-2", "a", "name", 5);
        let (b1, mut b1_sent) = handler(&here, "b-1", "b", "name", 5);
        here.know(at("there", &there));
        let (mut sender, relay) = ask_until_it_is("a-1", &here, &query("q", "name"));
        assert!(!sent(&mut b1_sent).is_empty(), "its own part of the query");
        b1.complete("q");

        // Another application was asked already, or is none that this one's answer replaces.
        let next = relay.handler.hand_on(&query("q", "name"), Instant::now(), |_| true);
        assert!(next.is_none());
        assert_eq!(sent(&mut b1_sent), Vec::<String>::new());
        drop(relay);
        let lost = Reply::HandlerLost {
            client: "a-1".to_owned(),
        };
        assert_eq!(replies(&mut sender), (vec![lost], true));

        // For one result, any handler will do.
        let (_sender, relay) = ask_until_it_is("a-1", &here, &single("q", "name"));
        sent(&mut b1_sent);
        let next = relay.handler.hand_on(&single("q", "name"), Instant::now(), |_| true);
        assert!(next.is_none());
        assert_eq!(sent(&mut b1_sent).first().map(String::as_str), Some("query body"));
    }

    #[test]
    fn a_query_whose_sender_is_gone_is_handed_on_to_nobody() {
        let (here, there) = (Arc::new(Bus::new()), Arc::new(Bus::new()));
        let (_a1, mut a1_sent) = handler(&here, "a-1", "a", "name", 5);
        let (_a2, _) = handler(&there, "a-2", "a", "name", 5);
        here.know(at("there", &there));
        let (sender, relay) = ask_until_it_is("a-2", &here, &query("q", "name"));
        sent(&mut a1_sent);
        drop(sender);
        assert!(
            relay
                .handler
                .hand_on(&query("q", "name"), Instant::now(), |_| false)
                .is_none()
        );
        assert_eq!(sent(&mut a1_sent), Vec::<String>::new());
        drop(relay);
        assert!(here.state().queries.is_empty());
        assert_eq!(here.state().handlers.len(), 1);
    }

    /// Polls `sender` once: the reply that is there, if there is one.
    fn polled(sender: &mut Sender) -> Option<Reply<&'static str>> {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        match sender.poll_next(&mut context) {
            std::task::Poll::Ready(reply) => reply,
            std::task::Poll::Pending => None,
        }
    }

    #[test]
    fn a_query_of_another_node_goes_to_the_handler_it_names_and_leaves_the_counting_to_that_node() {
        let bus = Arc::new(Bus::new());
        let (one, mut one_sent) = handler(&bus, "one", "app", "name", 1);
        let (_two, mut two_sent) = handler(&bus, "two", "app", "name", 1);
        let named = bus
            .subscriptions()
            .into_iter()
            .find(|subscription| subscription.client == "one")
            .expect("the first handler")
            .connection;
        for unknown in ["", "1", "another-node-0", &format!("{named}9")] {
            assert!(
                bus.deliver("context", unknown, &query("q", "name")).is_none(),
                "{unknown}"
            );
        }
        // A sender is let into one context, and names a handler of no other.
        assert!(bus.deliver("another", &named, &query("q", "name")).is_none());

        let mut sender = bus
            .deliver("context", &named, &query("q-1", "name"))
            .expect("the handler");
        assert_eq!(sent(&mut one_sent), asked("q-1"));
        for _ in 0..MORE_RESPONSES {
            one.respond("q-1", "answer", false);
        }
        for _ in 0..MORE_RESPONSES {
            assert_eq!(polled(&mut sender), Some(Reply::Response("answer")));
        }
        assert_eq!(polled(&mut sender), None);
        assert_eq!(sent(&mut one_sent), Vec::<String>::new());
        sender.allow(7);
        assert_eq!(sent(&mut one_sent), ["7 responses to q-1"]);
        // What is kept back is that node's to decide too.
        one.respond("q-1", "error", true);
        one.respond("q-1", "after it", false);
        assert_eq!(polled(&mut sender), Some(Reply::Response("error")));
        assert_eq!(polled(&mut sender), Some(Reply::Response("after it")));
        one.complete("q-1");
        assert_eq!(replies(&mut sender), (vec![], true));
        drop(sender);
        assert_eq!(sent(&mut one_sent), ["cancel q-1"]);
        assert_eq!(sent(&mut two_sent), Vec::<String>::new());
    }

    /// Subscribes to `name` on `bus`, and returns where its relays come: those of the handlers
    /// elsewhere it knows, and then those of each it is told of later.
    fn watch_everywhere(bus: &Arc<Bus>, id: &str) -> (Subscriber, mpsc::Receiver<Relayed>) {
        let (carried, relays) = mpsc::channel();
        let subscriber = bus.watch("context", "name", id, (&"subscribe", "unsubscribe"), move |relay| {
            // What is done with a relay may take the lock of the bus, so it has to be free.
            let _name = relay_of(&relay);
            carried.send(relay).expect("the test reads its relays");
        });
        (subscriber.expect("handlers"), relays)
    }

    /// The name the handler `relay` stands for goes by.
    fn relay_of(relay: &Relayed) -> String {
        relay.handler.permit(0);
        relay.elsewhere.subscription.client.clone()
    }

    /// The names of the handlers whose relays came since the last look, sorted, with the relays.
    fn come(relays: &mpsc::Receiver<Relayed>) -> (Vec<String>, Vec<Relayed>) {
        let mut come: Vec<_> = relays.try_iter().collect();
        come.sort_by_key(relay_of);
        (come.iter().map(relay_of).collect(), come)
    }

    #[test]
    fn an_initial_result_a_handler_was_never_asked_for_is_asked_of_another_instance() {
        let (here, there) = (Arc::new(Bus::new()), Arc::new(Bus::new()));
        let (_a1, _) = handler(&there, "a-1", "a", "name", 0);
        let (_a2, _) = handler(&there, "a-2", "a", "name", 0);
        let (_b1, mut b1_sent) = handler(&here, "b-1", "b", "name", 0);
        here.know(at("there", &there));
        let (subscriber, relayed) = watch_everywhere(&here, "s-1");
        let (_, mut relays) = come(&relayed);
        for relay in &mut relays {
            assert_eq!(sent(&mut relay.deliveries), ["subscription subscribe"]);
        }
        assert_eq!(sent(&mut b1_sent), ["subscription subscribe"]);

        // Each instance has its turn. What the first is asked for goes to the second.
        subscriber.initial(&"initial 1");
        subscriber.initial(&"initial 2");
        assert_eq!(sent(&mut b1_sent).len(), 2);
        let (mut second, mut first) = (relays.remove(1), relays.remove(0));
        let own = sent(&mut second.deliveries);
        assert_eq!(own.len(), 1);
        first
            .handler
            .hand_on_initial("s-1", vec!["read before"], &mut first.deliveries);
        let handed = sent(&mut second.deliveries);
        assert_eq!(handed.len(), 2, "{handed:?}");
        assert_eq!(handed[0], "subscription read before");
        assert_ne!(handed[1], own[0]);

        // It is asked no more, though it has not left.
        subscriber.initial(&"initial 3");
        subscriber.initial(&"initial 4");
        assert_eq!(sent(&mut first.deliveries), Vec::<String>::new());
        assert_eq!(sent(&mut second.deliveries).len(), 2);
        assert_eq!(sent(&mut b1_sent).len(), 2);

        // One that is connected here comes before one elsewhere.
        here.know(at("there", &there));
        let (names, mut again) = come(&relayed);
        assert_eq!(names, ["a-1"], "the way to it is tried again");
        assert_eq!(sent(&mut again[0].deliveries), ["subscription subscribe"]);
        let (_a3, mut a3_sent) = handler(&here, "a-3", "a", "name", 0);
        assert_eq!(sent(&mut a3_sent), ["subscription subscribe"]);
        second
            .handler
            .hand_on_initial("s-1", vec!["of the second"], &mut second.deliveries);
        assert_eq!(sent(&mut a3_sent), ["subscription of the second"]);
        assert_eq!(sent(&mut b1_sent), Vec::<String>::new());

        // The other application has one instance, and one that has ended nobody is asked for.
        subscriber.unsubscribe();
        assert_eq!(sent(&mut again[0].deliveries), ["subscription unsubscribe"]);
        assert_eq!(sent(&mut a3_sent), ["subscription unsubscribe"]);
        let mut last = again.remove(0);
        last.handler
            .hand_on_initial("s-1", vec!["too late"], &mut last.deliveries);
        assert_eq!(sent(&mut a3_sent), Vec::<String>::new());
    }

    #[test]
    fn a_handler_on_another_node_that_a_subscription_query_goes_on_without_gets_a_relay_once() {
        let (here, there) = (Arc::new(Bus::new()), Arc::new(Bus::new()));
        let (_first, _) = handler(&there, "a-1", "a", "name", 0);
        here.know(at("there", &there));
        let (_subscriber, relayed) = watch_everywhere(&here, "s-1");
        let (names, mut first) = come(&relayed);
        assert_eq!(names, ["a-1"]);

        // Only the one that is new, and only for its name.
        let (_second, _) = handler(&there, "a-2", "a", "name", 0);
        let (_other, _) = handler(&there, "a-3", "a", "another name", 0);
        here.know(at("there", &there));
        let (names, mut second) = come(&relayed);
        assert_eq!(names, ["a-2"]);
        assert_eq!(sent(&mut second[0].deliveries), ["subscription subscribe"]);
        assert!(second[0].handler.update("s-1", "no permit"));
        here.know(at("there", &there));
        assert_eq!(come(&relayed).0, Vec::<String>::new());

        // The subscription ended with that update, for want of a permit: nobody else is told.
        assert_eq!(
            sent(&mut first[0].deliveries),
            ["subscription subscribe", "subscription unsubscribe"]
        );
        let (_late, _) = handler(&there, "a-4", "a", "name", 0);
        here.know(at("there", &there));
        assert_eq!(come(&relayed).0, Vec::<String>::new());

        let (subscriber, relayed) = watch_everywhere(&here, "s-2");
        let (names, mut relays) = come(&relayed);
        assert_eq!(names, ["a-1", "a-2", "a-4"]);
        // The call to the node of one broke. It is made again.
        drop(relays.remove(0));
        here.know(at("there", &there));
        let (names, again) = come(&relayed);
        assert_eq!(names, ["a-1"]);
        relays.extend(again);
        // No handler elsewhere is known for a while, and then all of them are again.
        here.know(Vec::new());
        here.know(at("there", &there));
        assert_eq!(come(&relayed).0, Vec::<String>::new());

        // Its subscriber is gone.
        subscriber.unsubscribe();
        relays.clear();
        here.know(at("there", &there));
        assert_eq!(come(&relayed).0, Vec::<String>::new());
        drop(subscriber);
        here.know(at("there", &there));
        assert_eq!(come(&relayed).0, Vec::<String>::new());
    }

    #[test]
    fn a_subscription_query_that_another_node_refused_is_brought_there_again_only_after_a_while() {
        let (here, there) = (Arc::new(Bus::new()), Arc::new(Bus::new()));
        let (_kept, _) = handler(&there, "a-1", "a", "name", 0);
        here.know(at("there", &there));
        let (subscriber, relayed) = watch_everywhere(&here, "s-1");
        subscriber.permit(5);
        let kept = come(&relayed).1.remove(0);
        let (_late, _) = handler(&there, "a-2", "a", "name", 0);
        here.know(at("there", &there));
        let refused = come(&relayed).1.remove(0);
        assert!(refused.handler.refused("s-1", "there"));
        assert!(!refused.handler.refused("s-1", "there"), "it is known by now");
        drop(refused);

        here.know(at("there", &there));
        assert_eq!(come(&relayed).0, Vec::<String>::new());
        // That node may take the token later, once it has read the keys of the identity provider.
        let missed = |now| here.state().missed(now).len();
        assert_eq!(missed(Instant::now()), 0);
        assert_eq!(missed(Instant::now() + REFUSED_FOR), 1);
        // The others take it as before.
        let third = Arc::new(Bus::new());
        let (_third, _) = handler(&third, "a-4", "a", "name", 0);
        let everywhere = [at("there", &there), at("third", &third)].concat();
        here.know(everywhere);
        let (names, _relays) = come(&relayed);
        assert_eq!(names, ["a-4"]);
        // It goes on with those it had, and with who comes to its own node.
        assert!(kept.handler.update("s-1", "from a-1"));
        let (_own, mut own_sent) = handler(&here, "a-3", "a", "name", 0);
        assert_eq!(sent(&mut own_sent), ["subscription subscribe"]);
        // Another subscriber's token may be good.
        let (_subscriber, relayed) = watch_everywhere(&here, "s-2");
        assert_eq!(come(&relayed).0, ["a-1", "a-2", "a-4"]);
    }

    #[test]
    fn a_subscription_query_brought_again_by_its_node_takes_the_place_of_the_call_before() {
        let bus = Arc::new(Bus::new());
        let (one, mut one_sent) = handler(&bus, "one", "app", "name", 0);
        let connection = bus.subscriptions().remove(0).connection;
        let bring = |subscription: &str| {
            bus.deliver_subscription(
                "context",
                &connection,
                subscription,
                "s-1",
                (&"subscribe", "unsubscribe"),
            )
            .expect("the handler")
        };
        let mut before = bring("here-1");
        assert_eq!(sent(&mut one_sent), ["subscription subscribe"]);

        // The handler hears nothing of it, neither now nor once the call before is found broken.
        let mut again = bring("here-1");
        assert!(one.update("s-1", "once"));
        assert_eq!(updated(&mut again), Some(Told::Update("once")));
        assert_eq!(updated(&mut before), None);
        assert!(before.updates.read.is_closed());
        drop(before);
        assert_eq!(sent(&mut one_sent), Vec::<String>::new());
        assert!(one.update("s-1", "afterwards"));
        assert_eq!(updated(&mut again), Some(Told::Update("afterwards")));

        // Another subscription under the identifier is one more, as on one node.
        let mut other = bring("there-1");
        assert_eq!(sent(&mut one_sent), ["subscription subscribe"]);
        assert!(one.update("s-1", "to the later"));
        assert_eq!(updated(&mut other), Some(Told::Update("to the later")));
        assert_eq!(updated(&mut again), None);
        drop(other);
        assert_eq!(sent(&mut one_sent), ["subscription unsubscribe"]);
    }

    #[tokio::test]
    async fn a_subscription_query_reaches_handlers_on_every_node() {
        let (here, there) = (Arc::new(Bus::new()), Arc::new(Bus::new()));
        let (local, _local_sent) = handler(&here, "a-1", "a", "name", 1);
        let (second, mut second_sent) = handler(&there, "a-2", "a", "name", 1);
        let (other, mut other_sent) = handler(&there, "b-1", "b", "name", 1);
        here.know(at("there", &there));
        let (mut subscriber, relayed) = watch_everywhere(&here, "s-1");
        subscriber.permit(3);
        let mut relays: Vec<_> = relayed.try_iter().collect();
        assert_eq!(relays.len(), 2);
        // Each relay is a subscription of its own there, under the same identifier.
        let mut delivered: Vec<_> = relays
            .iter_mut()
            .map(|relay| {
                assert_eq!(sent(&mut relay.deliveries), ["subscription subscribe"]);
                there
                    .deliver_subscription(
                        "context",
                        &relay.elsewhere.subscription.connection,
                        "here-1",
                        "s-1",
                        (&"subscribe", "unsubscribe"),
                    )
                    .expect("the handler")
            })
            .collect();
        assert_eq!(sent(&mut second_sent), ["subscription subscribe"]);
        assert_eq!(sent(&mut other_sent), ["subscription subscribe"]);

        // What a handler sends costs no permit there, and one of the subscriber's here.
        assert!(second.update("s-1", "from a-2"));
        assert!(other.update("s-1", "from b-1"));
        assert_eq!(delivered[0].next().await, Some(Told::Update("from a-2")));
        assert_eq!(delivered[1].next().await, Some(Told::Update("from b-1")));
        assert!(relays[0].handler.update("s-1", "from a-2"));
        assert!(relays[1].handler.update("s-1", "from b-1"));
        assert!(local.update("s-1", "from a-1"));
        for expected in ["from a-2", "from b-1", "from a-1"] {
            assert_eq!(subscriber.next().await, Some(Told::Update(expected)));
        }

        // The other node hears that a handler left, and its relay goes.
        drop(second);
        assert_eq!(delivered[0].next().await, None);
        drop(relays.remove(0));
        // With no permit left the subscription ends everywhere.
        assert!(relays[0].handler.update("s-1", "one too many"));
        assert_eq!(subscriber.next().await, Some(Told::OutOfPermits));
        assert_eq!(sent(&mut relays[0].deliveries), ["subscription unsubscribe"]);
        drop(delivered);
        assert_eq!(sent(&mut other_sent), ["subscription unsubscribe"]);
        assert!(!other.update("s-1", "afterwards"));
        assert!(
            there
                .deliver_subscription("another", "", "here-1", "s-1", (&"subscribe", "unsubscribe"))
                .is_none()
        );
    }

    #[test]
    fn a_queue_holds_what_waits_for_the_handlers_connected_here() {
        let bus = Arc::new(Bus::new());
        let queue = |name: &str, handlers, waiting| Queue {
            context: "context".to_owned(),
            name: name.to_owned(),
            handlers,
            waiting,
        };
        let (first, _sent) = handler(&bus, "first", "app", "name", 0);
        first.subscribe("idle");
        let (_second, _more) = handler(&bus, "second", "other app", "name", 1);
        bus.know(vec![Elsewhere {
            endpoint: "http://another:8124".to_owned(),
            subscription: QuerySubscription {
                connection: "another-1".to_owned(),
                context: "context".to_owned(),
                name: "name".to_owned(),
                client: "there".to_owned(),
                component: "third app".to_owned(),
            },
        }]);
        let mut relays = Vec::new();
        // One handler has a permit, and the one on another node is its own node's to count.
        let given_up = bus.ask("context", &query("q-1", "name"), |relay| relays.push(relay));
        let asked = bus.ask("context", &query("q-2", "name"), |relay| relays.push(relay));
        assert_eq!(relays.len(), 2);
        assert_eq!(bus.queues(), [queue("idle", 1, 0), queue("name", 2, 3)]);
        drop(given_up);
        assert_eq!(bus.queues(), [queue("idle", 1, 0), queue("name", 2, 2)]);
        first.permit(5);
        assert_eq!(bus.queues(), [queue("idle", 1, 0), queue("name", 2, 1)]);
        drop(asked);
        assert_eq!(bus.queues(), [queue("idle", 1, 0), queue("name", 2, 0)]);
    }

    #[test]
    fn what_other_nodes_are_told_follows_the_subscriptions() {
        let bus = Arc::new(Bus::new());
        let mut changes = bus.subscription_changes();
        let told = |bus: &Bus| -> Vec<(String, String, String)> {
            let mut told: Vec<_> = bus
                .subscriptions()
                .into_iter()
                .map(|told| (told.name, told.client, told.component))
                .collect();
            told.sort();
            told
        };
        let own = |name: &str| (name.to_owned(), "one".to_owned(), "app".to_owned());
        let (handler, _sent) = bus.connect("context");
        handler.name("one", "app");
        handler.subscribe("first");
        handler.subscribe("second");
        assert!(changes.has_changed().unwrap());
        changes.mark_unchanged();
        assert_eq!(told(&bus), [own("first"), own("second")]);

        // Giving permits and naming itself alike again changes nothing.
        handler.permit(5);
        handler.name("one", "app");
        handler.name("one", "");
        handler.subscribe("first");
        assert!(!changes.has_changed().unwrap());

        handler.unsubscribe("first");
        assert!(changes.has_changed().unwrap());
        changes.mark_unchanged();
        assert_eq!(told(&bus), [own("second")]);
        drop(handler);
        assert!(changes.has_changed().unwrap());
        assert_eq!(told(&bus), []);
    }
}

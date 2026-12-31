//! The command bus of one node.
//!
//! A handler subscribes to command names and grants permits. The bus picks a handler for each command
//! at once and queues the command for it. The command leaves the queue when the stream of the handler
//! asks for the next one ([`Handler::next`]) and the handler has a permit. The stream asks only when it
//! has room, so there is no other buffer.
//!
//! Every decision is made under one lock, without I/O.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use std::{fmt, mem};

use tokio::sync::{Notify, oneshot};
use tokio::time::Instant;

use crate::routing;

/// A command on its way to a handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Command<C> {
    /// Identifies the command while it runs.
    pub id: String,
    /// The name that handlers subscribe to.
    pub name: String,
    /// Commands with one key reach one handler. Without a key, the identifier takes its place.
    pub routing_key: Option<String>,
    /// Queued commands with a higher priority are delivered first.
    pub priority: i64,
    /// The memory that the command uses while it is queued, in bytes.
    pub size: usize,
    /// The command as the handler receives it.
    pub body: C,
}

/// What became of a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome<R> {
    /// The handler answered.
    Answered(R),
    /// The command was not delivered to a handler, and will not be.
    NotRun(NotRun),
    /// The command was delivered, and its result is not known.
    Unknown(Unknown),
}

/// Why a command was not delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotRun {
    /// No handler in the context is subscribed to the name.
    NoHandler,
    /// Too many commands are queued for the handler, or on the node.
    TooManyWaiting,
    /// The handler had no permit for the command, or no room on its stream, before the timeout.
    NoPermitInTime,
}

/// Why the result of a delivered command is not known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unknown {
    /// The handler disconnected before it answered.
    HandlerLost,
    /// The handler did not answer before the timeout.
    TimeUp,
}

/// A request that the bus rejects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// A command of the context with the same identifier is still running.
    #[error("a command with this identifier is still running")]
    IdTaken,
    /// An answer to a delivery that the handler did not receive.
    #[error("no delivery has the number {0}")]
    NeverDelivered(u64),
    /// A grant that brings the handler above 10,000 unused permits.
    #[error("a handler can have at most {MAX_PERMITS} unused permits")]
    TooManyPermits,
    /// A subscription to more names than [`Limits::subscriptions`].
    #[error("a handler can subscribe to at most {0} names")]
    TooManySubscriptions(usize),
}

/// Number of unused permits that a handler can have.
const MAX_PERMITS: u32 = 10_000;

/// Number of commands that can be queued for one handler.
const MAX_QUEUED: usize = 10_000;

/// Load factor of a subscription without one.
const DEFAULT_LOAD: u32 = 100;

/// What the bus accepts at most.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Size of the commands that are queued on the node, in bytes. 256 MiB by default.
    pub queued_bytes: usize,
    /// Number of names that one handler subscribes to. 10,000 by default.
    pub subscriptions: usize,
    /// Longest timeout of a command, and the longest time that it keeps its identifier. 5 minutes by
    /// default.
    pub timeout: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            queued_bytes: 256 * 1024 * 1024,
            subscriptions: 10_000,
            timeout: Duration::from_mins(5),
        }
    }
}

/// The command bus of one node, for commands with a body of type `C` and answers of type `R`.
pub struct Commands<C, R> {
    limits: Limits,
    state: Mutex<State<C, R>>,
}

impl<C, R> fmt::Debug for Commands<C, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state();
        f.debug_struct("Commands")
            .field("limits", &self.limits)
            .field("handlers", &state.handlers.len())
            .field("running", &state.running.len())
            .finish_non_exhaustive()
    }
}

impl<C, R> Commands<C, R> {
    /// Creates a bus without handlers.
    #[must_use]
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            state: Mutex::new(State {
                handlers: HashMap::new(),
                subscribers: HashMap::new(),
                running: HashMap::new(),
                identifiers: HashMap::new(),
                given_up: BTreeSet::new(),
                queued_bytes: 0,
                last_number: 0,
            }),
        }
    }

    /// Connects the handler `name` to `context`. It stays connected until it is dropped.
    ///
    /// Routing uses the name: a handler that connects again under its name receives the same keys.
    #[must_use]
    pub fn connect(self: &Arc<Self>, context: &str, name: &str) -> Handler<C, R> {
        let ready = Arc::new(Notify::new());
        let mut state = self.state();
        let connection = state.number();
        state.handlers.insert(
            connection,
            Connected {
                context: context.to_owned(),
                name: name.to_owned(),
                subscriptions: HashSet::new(),
                permits: 0,
                queue: BTreeMap::new(),
                waits: false,
                delivered: 0,
                open: HashMap::new(),
                ready: Arc::clone(&ready),
            },
        );
        Handler {
            bus: Arc::clone(self),
            connection,
            ready,
        }
    }

    /// Sends `command` to a handler of its name in `context`, and returns what became of it.
    ///
    /// `timeout` is the time that the sender waits, and ends at [`Limits::timeout`]. If the future is
    /// dropped before it completes, a queued command is removed from the queue. A delivered command
    /// continues, and its answer is discarded. It keeps its identifier until it is answered.
    ///
    /// # Errors
    ///
    /// Returns [`Error::IdTaken`] if a command of the context with the same identifier is running.
    pub async fn dispatch(&self, context: &str, command: Command<C>, timeout: Duration) -> Result<Outcome<R>, Error> {
        let (sender, mut outcome) = oneshot::channel();
        let number = self.state().accept(context, command, sender, &self.limits)?;
        let waiting = Waiting { bus: self, number };
        let received = if let Ok(received) = tokio::time::timeout(timeout.min(self.limits.timeout), &mut outcome).await
        {
            // The command is over, so there is nothing to give up.
            mem::forget(waiting);
            received
        } else {
            // This decides the outcome, unless an answer came first.
            drop(waiting);
            outcome.await
        };
        // The bus answers every command, so an error is not expected. The command may have been delivered.
        Ok(received.unwrap_or(Outcome::Unknown(Unknown::HandlerLost)))
    }

    fn state(&self) -> MutexGuard<'_, State<C, R>> {
        // A panic under the lock costs a command at most, which is no reason to stop the bus.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A sender that waits for the outcome of the command `number`. Dropping it gives the command up.
struct Waiting<'a, C, R> {
    bus: &'a Commands<C, R>,
    number: u64,
}

impl<C, R> Drop for Waiting<'_, C, R> {
    fn drop(&mut self) {
        self.bus.state().give_up(self.number);
    }
}

/// A command that a handler received.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Delivery<C> {
    /// Identifies the delivery among those of the handler. The first one is 1.
    pub number: u64,
    /// The command.
    pub body: C,
}

/// A connected handler. Dropping it disconnects the handler.
pub struct Handler<C, R> {
    bus: Arc<Commands<C, R>>,
    connection: u64,
    ready: Arc<Notify>,
}

impl<C, R> fmt::Debug for Handler<C, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handler")
            .field("connection", &self.connection)
            .finish_non_exhaustive()
    }
}

impl<C, R> Handler<C, R> {
    /// Subscribes the handler to command names, each with a load factor. 0 counts as 100.
    ///
    /// Another subscription to the same name replaces the load factor.
    ///
    /// # Errors
    ///
    /// Returns [`Error::TooManySubscriptions`] if the handler would have more than
    /// [`Limits::subscriptions`]. None of the names is subscribed to then.
    pub fn subscribe(&self, names: impl IntoIterator<Item = (String, u32)>) -> Result<(), Error> {
        let names = names.into_iter().collect();
        self.bus
            .state()
            .subscribe(self.connection, names, self.bus.limits.subscriptions)
    }

    /// Lets the handler receive `permits` more commands.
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
        if !handler.queue.is_empty() {
            handler.wake();
        }
        Ok(())
    }

    /// Receives the next command. It counts as delivered from now on, and uses one permit.
    ///
    /// Call this only when the stream of the handler has room, and from one task at a time. No command is
    /// lost if the future is dropped before it completes.
    pub async fn next(&self) -> Delivery<C> {
        loop {
            if let Some(delivery) = self.bus.state().deliver(self.connection) {
                return delivery;
            }
            self.ready.notified().await;
        }
    }

    /// Passes the answer to the delivery `number` on to the sender of the command.
    ///
    /// Further answers to a delivery are ignored.
    ///
    /// # Errors
    ///
    /// Returns [`Error::NeverDelivered`] if the handler received no such delivery.
    pub fn answer(&self, number: u64, answer: R) -> Result<(), Error> {
        let mut state = self.bus.state();
        let Some(handler) = state.handlers.get(&self.connection) else {
            return Ok(());
        };
        if number == 0 || number > handler.delivered {
            return Err(Error::NeverDelivered(number));
        }
        if let Some(command) = handler.open.get(&number).copied() {
            state.finish(command, Outcome::Answered(answer));
        }
        Ok(())
    }
}

/// The place of a command in a queue: the higher priority first, then the earlier command.
type Turn = (Reverse<i64>, u64);

/// A context, and the identifier of a command in it.
type Identifier = (String, String);

struct State<C, R> {
    /// The connected handlers, by connection.
    handlers: HashMap<u64, Connected<C>>,
    /// The streams that are subscribed to a command name: by context, command name and handler name. The
    /// stream that subscribed last is the last one, and receives the commands.
    subscribers: HashMap<String, HashMap<String, BTreeMap<String, Vec<Subscriber>>>>,
    /// The commands that are not over, by number.
    running: HashMap<u64, Running<R>>,
    /// The numbers of the same commands.
    identifiers: HashMap<Arc<Identifier>, u64>,
    /// The delivered commands whose senders no longer wait, by the time at which they are over.
    given_up: BTreeSet<(Instant, u64)>,
    /// The size of all queued commands.
    queued_bytes: usize,
    /// The last number that a connection or a command got.
    last_number: u64,
}

struct Subscriber {
    connection: u64,
    load: u32,
}

struct Connected<C> {
    context: String,
    name: String,
    /// The command names that it is subscribed to.
    subscriptions: HashSet<String>,
    permits: u32,
    queue: BTreeMap<Turn, Command<C>>,
    /// Whether the stream has room, asked for a command, and got none.
    waits: bool,
    /// The number of its last delivery.
    delivered: u64,
    /// The commands that it has not answered, by delivery.
    open: HashMap<u64, u64>,
    /// Wakes the stream when it can receive a command.
    ready: Arc<Notify>,
}

struct Running<R> {
    identifier: Arc<Identifier>,
    /// The handler that it is queued for or was delivered to.
    connection: u64,
    place: Place,
    /// When the command is over at the latest.
    until: Instant,
    /// Absent once the sender no longer waits.
    sender: Option<oneshot::Sender<Outcome<R>>>,
}

#[derive(Clone, Copy)]
enum Place {
    Queued(Turn),
    /// The number of the delivery.
    Delivered(u64),
}

impl<C> Connected<C> {
    /// Has the stream ask for a command again.
    fn wake(&mut self) {
        self.waits = false;
        self.ready.notify_one();
    }
}

impl<C, R> State<C, R> {
    fn number(&mut self) -> u64 {
        self.last_number += 1;
        self.last_number
    }

    /// Queues `command` for its handler, and returns its number. `sender` is told what becomes of it.
    fn accept(
        &mut self,
        context: &str,
        command: Command<C>,
        sender: oneshot::Sender<Outcome<R>>,
        limits: &Limits,
    ) -> Result<u64, Error> {
        let now = Instant::now();
        while let Some(&(until, number)) = self.given_up.first()
            && until <= now
        {
            self.given_up.pop_first();
            self.finish(number, Outcome::Unknown(Unknown::TimeUp));
        }
        let identifier = Arc::new((context.to_owned(), command.id.clone()));
        if self.identifiers.contains_key(&identifier) {
            return Err(Error::IdTaken);
        }
        let number = self.number();
        let chosen = self.choose(context, &command);
        let Some((connection, handler)) = chosen.and_then(|chosen| Some((chosen, self.handlers.get_mut(&chosen)?)))
        else {
            let _gone = sender.send(Outcome::NotRun(NotRun::NoHandler));
            return Ok(number);
        };
        // A handler that keeps up receives the command at once, so the queues of others don't matter to it.
        let queues = !(handler.waits && handler.permits > 0 && handler.queue.is_empty());
        let full = self.queued_bytes.saturating_add(command.size) > limits.queued_bytes;
        if handler.queue.len() >= MAX_QUEUED || (queues && full) {
            let _gone = sender.send(Outcome::NotRun(NotRun::TooManyWaiting));
            return Ok(number);
        }
        self.queued_bytes += command.size;
        let turn = (Reverse(command.priority), number);
        handler.queue.insert(turn, command);
        handler.wake();
        self.identifiers.insert(Arc::clone(&identifier), number);
        self.running.insert(
            number,
            Running {
                identifier,
                connection,
                place: Place::Queued(turn),
                until: now + limits.timeout,
                sender: Some(sender),
            },
        );
        Ok(number)
    }

    /// Returns the connection of the handler that `command` is for.
    fn choose(&self, context: &str, command: &Command<C>) -> Option<u64> {
        let handlers = self.subscribers.get(context)?.get(&command.name)?.iter();
        let handlers = handlers.filter_map(|(name, streams)| {
            let stream = streams.last()?;
            Some((name.as_str(), stream.load, stream.connection))
        });
        let key = command.routing_key.as_deref().unwrap_or(&command.id);
        routing::pick(key, handlers)
    }

    /// Takes the next command from the queue of `connection`, if the handler has a permit for it.
    fn deliver(&mut self, connection: u64) -> Option<Delivery<C>> {
        let handler = self.handlers.get_mut(&connection)?;
        handler.waits = handler.permits == 0 || handler.queue.is_empty();
        if handler.waits {
            return None;
        }
        let ((_, number), command) = handler.queue.pop_first()?;
        self.queued_bytes -= command.size;
        handler.permits -= 1;
        handler.delivered += 1;
        handler.open.insert(handler.delivered, number);
        if let Some(running) = self.running.get_mut(&number) {
            running.place = Place::Delivered(handler.delivered);
        }
        Some(Delivery {
            number: handler.delivered,
            body: command.body,
        })
    }

    /// Ends the wait of the sender of the command `number`, unless the command is over.
    ///
    /// A queued command is over then. A delivered one goes on until its handler answers it.
    fn give_up(&mut self, number: u64) {
        let Some(running) = self.running.get_mut(&number) else {
            return;
        };
        if let Place::Queued(_) = running.place {
            self.finish(number, Outcome::NotRun(NotRun::NoPermitInTime));
        } else {
            self.given_up.insert((running.until, number));
            if let Some(sender) = running.sender.take() {
                let _gone = sender.send(Outcome::Unknown(Unknown::TimeUp));
            }
        }
    }

    /// Ends the command `number`, and tells its sender the outcome.
    fn finish(&mut self, number: u64, outcome: Outcome<R>) {
        let Some(running) = self.running.remove(&number) else {
            return;
        };
        self.identifiers.remove(&running.identifier);
        self.given_up.remove(&(running.until, number));
        if let Some(handler) = self.handlers.get_mut(&running.connection) {
            match running.place {
                Place::Queued(turn) => {
                    if let Some(command) = handler.queue.remove(&turn) {
                        self.queued_bytes -= command.size;
                    }
                }
                Place::Delivered(delivery) => {
                    handler.open.remove(&delivery);
                }
            }
        }
        if let Some(sender) = running.sender {
            let _gone = sender.send(outcome);
        }
    }

    fn subscribe(&mut self, connection: u64, names: HashMap<String, u32>, limit: usize) -> Result<(), Error> {
        let Some(handler) = self.handlers.get_mut(&connection) else {
            return Ok(());
        };
        let added = names.keys().filter(|name| !handler.subscriptions.contains(*name));
        if handler.subscriptions.len() + added.count() > limit {
            return Err(Error::TooManySubscriptions(limit));
        }
        let subscribers = self.subscribers.entry(handler.context.clone()).or_default();
        for (name, load) in names {
            let load = if load == 0 { DEFAULT_LOAD } else { load };
            handler.subscriptions.insert(name.clone());
            let handlers = subscribers.entry(name).or_default();
            let streams = handlers.entry(handler.name.clone()).or_default();
            streams.retain(|stream| stream.connection != connection);
            streams.push(Subscriber { connection, load });
        }
        Ok(())
    }
}

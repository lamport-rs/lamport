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

use crate::measured::{COMMANDS, Measured, Subscription};
use crate::queued::QueuedBytes;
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome<R> {
    /// The handler answered.
    Answered(R),
    /// The command was not delivered to a handler, and will not be.
    NotRun(NotRun),
    /// The command was delivered, and its result is not known.
    Unknown(Unknown),
}

/// Why a command was not delivered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotRun {
    /// No handler in the context is subscribed to the name.
    NoHandler,
    /// Too many commands are queued for the handler, or on the node.
    TooManyWaiting {
        /// The name of the handler.
        handler: Arc<str>,
    },
    /// Until the timeout, the handler had no permit, no room on its stream, or 10,000 deliveries without
    /// an answer.
    NoPermitInTime {
        /// The name of the handler.
        handler: Arc<str>,
    },
    /// The node stops, so no handler receives further commands.
    Stopping,
}

/// Why the result of a delivered command is not known.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unknown {
    /// The handler disconnected before it answered.
    HandlerLost {
        /// The name of the handler.
        handler: Arc<str>,
    },
    /// The handler did not answer before the timeout.
    TimeUp {
        /// The name of the handler.
        handler: Arc<str>,
    },
}

/// A request that a bus rejects.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// A command of the context with the same identifier is still running, or a query is open.
    #[error("the identifier is still in use")]
    IdTaken,
    /// An answer or a result for a delivery that the handler did not receive.
    #[error("no delivery has the number {0}")]
    NeverDelivered(u64),
    /// An update for a live query that the handler did not receive.
    #[error("no live query has the number {0}")]
    NeverStarted(u64),
    /// A grant that brings the handler above 10,000 unused permits.
    #[error("a handler can have at most {MAX_PERMITS} unused permits")]
    TooManyPermits,
    /// A subscription to more names than [`Limits::subscriptions`].
    #[error("a handler can subscribe to at most {0} names")]
    TooManySubscriptions(usize),
}

/// Number of unused permits that a handler can have.
pub(crate) const MAX_PERMITS: u32 = 10_000;

/// Number of commands that can be queued for one handler.
pub(crate) const MAX_QUEUED: usize = 10_000;

/// Number of deliveries without an answer that a handler can have. It receives no command at the limit.
pub(crate) const MAX_UNANSWERED: usize = 10_000;

/// Number of commands past the longest timeout that the bus removes with each new command.
///
/// Each new command adds one at most, so they don't pile up, and no command waits for the removal of all.
const REMOVED_AT_ONCE: usize = 100;

/// Load factor of a subscription without one.
const DEFAULT_LOAD: u32 = 100;

/// Longest value of [`Limits::timeout`], so that the end of a timeout is a time that the clock can count to.
pub(crate) const LONGEST_TIMEOUT: Duration = Duration::from_hours(365 * 24);

/// What the bus accepts at most.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Size of the commands that are queued on the node, in bytes, with what shares
    /// [`Commands::queued_bytes`]. 256 MiB by default.
    pub queued_bytes: usize,
    /// Number of names that one handler subscribes to. 10,000 by default.
    pub subscriptions: usize,
    /// Longest timeout of a command, and the longest time that it keeps its identifier. 5 minutes by
    /// default, and one year at most.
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
            limits: Limits {
                timeout: limits.timeout.min(LONGEST_TIMEOUT),
                ..limits
            },
            state: Mutex::new(State {
                handlers: HashMap::new(),
                subscribers: HashMap::new(),
                running: HashMap::new(),
                identifiers: HashMap::new(),
                given_up: BTreeSet::new(),
                queued_bytes: Arc::new(QueuedBytes::new(limits.queued_bytes)),
                last_number: 0,
                stopped: false,
            }),
        }
    }

    /// Connects the handler `name` to `context`. It stays connected until it is dropped.
    ///
    /// Routing uses the name: a handler that connects again under its name receives the same keys.
    #[must_use]
    pub fn connect(self: &Arc<Self>, context: &str, name: &str) -> Handler<C, R> {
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
                queue: BTreeMap::new(),
                waits: false,
                delivered: 0,
                open: HashMap::new(),
                ready: Arc::clone(&ready),
                settled: Arc::clone(&settled),
            },
        );
        Handler {
            bus: Arc::clone(self),
            connection,
            ready,
            settled,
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
        let timeout = timeout.min(self.limits.timeout);
        let number = self.state().accept(context, command, timeout, sender, &self.limits)?;
        let waiting = Waiting { bus: self, number };
        let received = if let Ok(received) = tokio::time::timeout(timeout, &mut outcome).await {
            // The command is over, so there is nothing to give up.
            mem::forget(waiting);
            received
        } else {
            // This decides the outcome, unless an answer came first.
            drop(waiting);
            outcome.await
        };
        // The bus answers every command, so an error is not expected. The command may have been delivered.
        Ok(received.unwrap_or_else(|_| Outcome::Unknown(Unknown::HandlerLost { handler: "".into() })))
    }

    /// Returns the count of the bytes that are queued, to share its limit with another bus.
    #[must_use]
    pub fn queued_bytes(&self) -> Arc<QueuedBytes> {
        Arc::clone(&self.state().queued_bytes)
    }

    /// Stops the delivery of commands: those that are queued, and all new ones, end as [`NotRun::Stopping`].
    ///
    /// Handlers can still answer the commands that they received.
    pub fn stop(&self) {
        self.state().stop();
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
    settled: Arc<Notify>,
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
    /// Another subscription to the same name replaces the load factor. If another stream of this handler
    /// is subscribed to a name, this stream receives the commands from now on, the queued ones included.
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

    /// Ends the subscriptions of the handler to `names`. Names without a subscription are ignored.
    ///
    /// Queued commands of these names move to another handler, or end as [`NotRun::NoHandler`]. The handler
    /// can still answer the commands that it received.
    pub fn unsubscribe(&self, names: impl IntoIterator<Item = String>) {
        let names = names.into_iter().collect();
        self.bus.state().unsubscribe(self.connection, &names);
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
    /// A handler with 10,000 deliveries that it has not answered receives no command. A delivery can stop
    /// counting without an answer once [`Limits::timeout`] has passed since the command arrived.
    ///
    /// Call this only when the stream of the handler has room, and from one task at a time. No command is
    /// lost if the future is dropped before it completes.
    pub async fn next(&self) -> Delivery<C> {
        loop {
            if let Some(delivery) = self.try_next() {
                return delivery;
            }
            self.ready().await;
        }
    }

    /// Receives the next command if there is one, as [`Handler::next`] does.
    ///
    /// Without one, [`Handler::ready`] completes when it is worth another try.
    #[must_use]
    pub fn try_next(&self) -> Option<Delivery<C>> {
        self.bus.state().deliver(self.connection)
    }

    /// Waits until the handler may receive a command, after [`Handler::try_next`] returned none.
    pub fn ready(&self) -> impl Future<Output = ()> {
        let waits = Waits::new(self);
        async move {
            // All of it, not only the reference in it, so that it is dropped with the future.
            let waits = waits;
            waits.0.ready.notified().await;
        }
    }

    /// Waits until the handler has answered every command that it received.
    ///
    /// A delivery stops counting without an answer once [`Limits::timeout`] has passed since the command
    /// arrived. Call this from one task at a time.
    pub async fn settled(&self) {
        loop {
            let Some(until) = self.bus.state().unsettled(self.connection) else {
                return;
            };
            // Whichever comes first is worth another look.
            let _late = tokio::time::timeout_at(until, self.settled.notified()).await;
        }
    }

    /// Disconnects the handler, as dropping it does. It receives nothing from now on.
    pub fn disconnect(&self) {
        self.bus.state().disconnect(self.connection);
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
            if let Some(running) = state.running.get(&command) {
                running.measured.answered();
            }
            state.finish(command, Outcome::Answered(answer));
        }
        Ok(())
    }
}

impl<C, R> Drop for Handler<C, R> {
    /// Moves the queued commands to other handlers, and ends the delivered ones as
    /// [`Unknown::HandlerLost`].
    fn drop(&mut self) {
        self.disconnect();
    }
}

/// A stream that waits for the next delivery, and takes it at once.
struct Waits<'a, C, R>(&'a Handler<C, R>);

impl<'a, C, R> Waits<'a, C, R> {
    fn new(stream: &'a Handler<C, R>) -> Self {
        if let Some(handler) = stream.bus.state().handlers.get_mut(&stream.connection) {
            handler.waits = true;
            // One can have been queued since the stream found none.
            if !handler.queue.is_empty() {
                handler.wake();
            }
        }
        Self(stream)
    }
}

impl<C, R> Drop for Waits<'_, C, R> {
    fn drop(&mut self) {
        if let Some(handler) = self.0.bus.state().handlers.get_mut(&self.0.connection) {
            handler.waits = false;
        }
    }
}

/// The place of a command in a queue: the higher priority first, then the earlier command.
type Turn = (Reverse<i64>, u64);

/// A context, and the identifier of a command in it.
type Identifier = (String, String);

/// The streams that are subscribed to a command name, by handler name. The stream that subscribed last is
/// the last one, and receives the commands.
type Subscribers = BTreeMap<Arc<str>, Vec<Subscriber>>;

struct State<C, R> {
    /// The connected handlers, by connection.
    handlers: HashMap<u64, Connected<C>>,
    /// Who is subscribed to what, by context and command name.
    subscribers: HashMap<String, HashMap<String, Subscribers>>,
    /// The commands that are not over, by number.
    running: HashMap<u64, Running<R>>,
    /// The numbers of the same commands.
    identifiers: HashMap<Arc<Identifier>, u64>,
    /// The delivered commands whose senders no longer wait, by the time at which they are over.
    given_up: BTreeSet<(Instant, u64)>,
    /// The size of what is queued on the node.
    queued_bytes: Arc<QueuedBytes>,
    /// The last number that a connection or a command got.
    last_number: u64,
    /// Whether no command is delivered any more.
    stopped: bool,
}

struct Subscriber {
    connection: u64,
    /// The routing hash of the name of its handler.
    hash: u64,
    load: u32,
}

struct Connected<C> {
    context: String,
    name: Arc<str>,
    /// The command names that it is subscribed to.
    subscriptions: HashMap<String, Subscription>,
    permits: u32,
    queue: BTreeMap<Turn, Queued<C>>,
    /// Whether the stream has room and waits for a command, as [`Waits`] does.
    waits: bool,
    /// The number of its last delivery.
    delivered: u64,
    /// The commands that it has not answered, by delivery.
    open: HashMap<u64, u64>,
    /// Wakes the stream when it can receive a command.
    ready: Arc<Notify>,
    /// Wakes who waits for the last answer.
    settled: Arc<Notify>,
}

struct Queued<C> {
    command: Command<C>,
    /// When its sender stops waiting.
    until: Instant,
}

struct Running<R> {
    identifier: Arc<Identifier>,
    /// The handler that it is queued for or was delivered to.
    connection: u64,
    place: Place,
    measured: Measured,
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
    fn can_receive(&self) -> bool {
        self.permits > 0 && self.open.len() < MAX_UNANSWERED
    }

    /// Has the stream ask for a command again, if the handler can receive one.
    fn wake(&mut self) {
        if self.can_receive() {
            self.waits = false;
            self.ready.notify_one();
        }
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
        timeout: Duration,
        sender: oneshot::Sender<Outcome<R>>,
        limits: &Limits,
    ) -> Result<u64, Error> {
        let now = Instant::now();
        self.remove_expired(now);
        let identifier = Arc::new((context.to_owned(), command.id.clone()));
        if let Some(number) = self.identifiers.get(&identifier).copied() {
            let expired = self
                .running
                .get(&number)
                .is_none_or(|running| self.given_up.contains(&(running.until, number)) && running.until <= now);
            if !expired {
                return Err(Error::IdTaken);
            }
            self.remove(number);
        }
        let number = self.number();
        if self.stopped {
            let _gone = sender.send(Outcome::NotRun(NotRun::Stopping));
            return Ok(number);
        }
        let chosen = self.choose(context, &command).and_then(|chosen| {
            let handler = self.handlers.get_mut(&chosen)?;
            let measured = handler
                .subscriptions
                .get(&command.name)?
                .queue(&COMMANDS, context, &command.name);
            Some((chosen, handler, measured))
        });
        let Some((connection, handler, measured)) = chosen else {
            let _gone = sender.send(Outcome::NotRun(NotRun::NoHandler));
            return Ok(number);
        };
        // A handler that keeps up receives the command at once, so the queues of others don't matter to it.
        let delivered = handler.waits && handler.can_receive();
        if handler.queue.len() >= MAX_QUEUED || !self.queued_bytes.add(command.size, delivered) {
            let _gone = sender.send(Outcome::NotRun(NotRun::TooManyWaiting {
                handler: Arc::clone(&handler.name),
            }));
            return Ok(number);
        }
        let turn = (Reverse(command.priority), number);
        let queued = Queued {
            command,
            until: now + timeout,
        };
        handler.queue.insert(turn, queued);
        handler.wake();
        self.identifiers.insert(Arc::clone(&identifier), number);
        self.running.insert(
            number,
            Running {
                identifier,
                connection,
                place: Place::Queued(turn),
                measured,
                until: now + limits.timeout,
                sender: Some(sender),
            },
        );
        Ok(number)
    }

    /// Ends every queued command. No command is queued from now on.
    fn stop(&mut self) {
        self.stopped = true;
        let queued: Vec<u64> = self
            .handlers
            .values()
            .flat_map(|handler| handler.queue.keys())
            .map(|(_, number)| *number)
            .collect();
        for number in queued {
            self.finish(number, Outcome::NotRun(NotRun::Stopping));
        }
    }

    /// Returns when the first unanswered delivery of `connection` stops counting, after it ended those
    /// that already have. Returns none if there are no unanswered deliveries.
    fn unsettled(&mut self, connection: u64) -> Option<Instant> {
        let now = Instant::now();
        let open = self.handlers.get(&connection)?.open.values();
        let open: Vec<_> = open
            .filter_map(|number| Some((*number, self.running.get(number)?)))
            .map(|(number, running)| (number, running.until))
            .collect();
        let mut first = None;
        for (number, until) in open {
            if until <= now {
                // The timer of the sender can be late.
                self.give_up(number);
                self.remove(number);
            } else {
                first = Some(first.map_or(until, |first: Instant| first.min(until)));
            }
        }
        first
    }

    /// Ends some of the delivered commands that are past the longest timeout.
    fn remove_expired(&mut self, now: Instant) {
        for _ in 0..REMOVED_AT_ONCE {
            match self.given_up.first() {
                Some(&(until, number)) if until <= now => drop(self.remove(number)),
                _ => return,
            }
        }
    }

    /// Returns the connection of the handler that `command` is for.
    fn choose(&self, context: &str, command: &Command<C>) -> Option<u64> {
        let handlers = self.subscribers.get(context)?.get(&command.name)?.values();
        let handlers = handlers.filter_map(|streams| streams.last());
        let handlers = handlers.map(|stream| (stream.hash, stream.load, stream.connection));
        let key = command.routing_key.as_deref().unwrap_or(&command.id);
        routing::pick(key, handlers)
    }

    /// Takes the next command from the queue of `connection`, if the handler can receive one.
    fn deliver(&mut self, connection: u64) -> Option<Delivery<C>> {
        loop {
            let handler = self.handlers.get_mut(&connection)?;
            if !handler.can_receive() {
                return None;
            }
            let ((_, number), Queued { command, until }) = handler.queue.pop_first()?;
            self.queued_bytes.remove(command.size);
            // The timer of the sender can be late. The command is not worth a permit then.
            if until <= Instant::now() {
                let handler = Arc::clone(&handler.name);
                self.finish(number, Outcome::NotRun(NotRun::NoPermitInTime { handler }));
                continue;
            }
            handler.permits -= 1;
            handler.delivered += 1;
            handler.open.insert(handler.delivered, number);
            if let Some(running) = self.running.get_mut(&number) {
                running.place = Place::Delivered(handler.delivered);
                running.measured.delivered();
            }
            return Some(Delivery {
                number: handler.delivered,
                body: command.body,
            });
        }
    }

    /// Ends the wait of the sender of the command `number`, unless the command is over.
    ///
    /// A queued command is over then. A delivered one goes on until its handler answers it.
    fn give_up(&mut self, number: u64) {
        let Some(running) = self.running.get_mut(&number) else {
            return;
        };
        let Some(handler) = self.handlers.get(&running.connection) else {
            return;
        };
        let handler = Arc::clone(&handler.name);
        if let Place::Queued(_) = running.place {
            self.finish(number, Outcome::NotRun(NotRun::NoPermitInTime { handler }));
        } else {
            self.given_up.insert((running.until, number));
            if let Some(sender) = running.sender.take() {
                let _gone = sender.send(Outcome::Unknown(Unknown::TimeUp { handler }));
            }
        }
    }

    /// Ends the command `number`, and tells its sender the outcome.
    fn finish(&mut self, number: u64, outcome: Outcome<R>) {
        if let Some(sender) = self.remove(number) {
            let _gone = sender.send(outcome);
        }
    }

    /// Removes the command `number`, and returns its sender if that one still waits.
    fn remove(&mut self, number: u64) -> Option<oneshot::Sender<Outcome<R>>> {
        let running = self.running.remove(&number)?;
        self.identifiers.remove(&running.identifier);
        self.given_up.remove(&(running.until, number));
        if let Some(handler) = self.handlers.get_mut(&running.connection) {
            match running.place {
                Place::Queued(turn) => {
                    if let Some(queued) = handler.queue.remove(&turn) {
                        self.queued_bytes.remove(queued.command.size);
                    }
                }
                Place::Delivered(delivery) => {
                    handler.open.remove(&delivery);
                    if handler.open.is_empty() {
                        handler.settled.notify_one();
                    }
                    if handler.waits && !handler.queue.is_empty() {
                        handler.wake();
                    }
                }
            }
        }
        running.sender
    }

    fn subscribe(&mut self, connection: u64, names: HashMap<String, u32>, limit: usize) -> Result<(), Error> {
        let Some(handler) = self.handlers.get_mut(&connection) else {
            return Ok(());
        };
        let added = names.keys().filter(|name| !handler.subscriptions.contains_key(*name));
        if handler.subscriptions.len() + added.count() > limit {
            return Err(Error::TooManySubscriptions(limit));
        }
        let hash = routing::hash(&handler.name);
        let mut replaced: HashMap<u64, HashSet<String>> = HashMap::new();
        let subscribers = self.subscribers.entry(handler.context.clone()).or_default();
        for (name, load) in names {
            let load = if load == 0 { DEFAULT_LOAD } else { load };
            let subscription = handler.subscriptions.entry(name.clone());
            subscription.or_insert_with(|| Subscription::new(&COMMANDS, &handler.context, &name));
            let handlers = subscribers.entry(name.clone()).or_default();
            let streams = handlers.entry(Arc::clone(&handler.name)).or_default();
            if let Some(last) = streams.last()
                && last.connection != connection
            {
                replaced.entry(last.connection).or_default().insert(name);
            }
            streams.retain(|stream| stream.connection != connection);
            streams.push(Subscriber { connection, hash, load });
        }
        for (older, names) in replaced {
            self.move_queued(older, &names, Some(connection));
        }
        Ok(())
    }

    fn unsubscribe(&mut self, connection: u64, names: &HashSet<String>) {
        let Some(handler) = self.handlers.get_mut(&connection) else {
            return;
        };
        let before = handler.subscriptions.len();
        handler.subscriptions.retain(|name, _| !names.contains(name));
        if handler.subscriptions.len() == before {
            return;
        }
        self.end_subscriptions(connection, names);
    }

    /// Removes `connection` from the subscribers of `names`, and moves its queued commands.
    fn end_subscriptions(&mut self, connection: u64, names: &HashSet<String>) {
        let Some(handler) = self.handlers.get_mut(&connection) else {
            return;
        };
        if let Some(subscribers) = self.subscribers.get_mut(&handler.context) {
            for name in names {
                let Some(handlers) = subscribers.get_mut(name) else {
                    continue;
                };
                if let Some(streams) = handlers.get_mut(&handler.name) {
                    streams.retain(|stream| stream.connection != connection);
                    if streams.is_empty() {
                        handlers.remove(&handler.name);
                    }
                }
                if handlers.is_empty() {
                    subscribers.remove(name);
                }
            }
            if subscribers.is_empty() {
                self.subscribers.remove(&handler.context);
            }
        }
        self.move_queued(connection, names, None);
    }

    fn disconnect(&mut self, connection: u64) {
        let Some(handler) = self.handlers.get_mut(&connection) else {
            return;
        };
        let names = mem::take(&mut handler.subscriptions).into_keys().collect();
        self.end_subscriptions(connection, &names);
        let Some(handler) = self.handlers.remove(&connection) else {
            return;
        };
        for number in handler.open.into_values() {
            let handler = Arc::clone(&handler.name);
            self.finish(number, Outcome::Unknown(Unknown::HandlerLost { handler }));
        }
    }

    /// Moves the commands of `names` that are queued for `connection` to the connection `to`, or chooses
    /// again for each of them without one. A command keeps its place among those of its new handler.
    fn move_queued(&mut self, connection: u64, names: &HashSet<String>, to: Option<u64>) {
        let Some(handler) = self.handlers.get_mut(&connection) else {
            return;
        };
        let context = handler.context.clone();
        let moved: Vec<_> = handler
            .queue
            .extract_if(.., |_, queued| names.contains(&queued.command.name))
            .collect();
        for (turn, queued) in moved {
            let number = turn.1;
            let chosen = to.or_else(|| self.choose(&context, &queued.command));
            let reason = match chosen.and_then(|chosen| Some((chosen, self.handlers.get_mut(&chosen)?))) {
                None => NotRun::NoHandler,
                Some((_, handler)) if handler.queue.len() >= MAX_QUEUED => NotRun::TooManyWaiting {
                    handler: Arc::clone(&handler.name),
                },
                Some((chosen, handler)) => {
                    handler.queue.insert(turn, queued);
                    handler.wake();
                    if let Some(running) = self.running.get_mut(&number) {
                        running.connection = chosen;
                    }
                    continue;
                }
            };
            self.queued_bytes.remove(queued.command.size);
            self.finish(number, Outcome::NotRun(reason));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::{Pin, pin};
    use std::sync::Arc;
    use std::task::{Context, Waker};
    use std::time::Duration;

    use proptest::prelude::{Just, Strategy, any, prop_oneof, proptest};

    use super::{Command, Commands, Handler, Limits, Place};

    const LIMITS: Limits = Limits {
        queued_bytes: 6,
        subscriptions: 2,
        timeout: Duration::from_secs(20),
    };

    /// What senders and handlers do. A number picks one of those that exist.
    #[derive(Debug, Clone)]
    enum Step {
        Connect(u8),
        Disconnect(usize),
        Subscribe(usize, u8, u32),
        Unsubscribe(usize, u8),
        Permit(usize),
        Receive(usize),
        Answer(usize, u64),
        Send {
            id: u8,
            name: u8,
            priority: i64,
            size: usize,
        },
        Cancel(usize),
        Wait(u64),
        Settle(usize),
        Stop,
    }

    fn step() -> impl Strategy<Value = Step> {
        let one = any::<usize>;
        prop_oneof![
            2 => (0..2_u8).prop_map(Step::Connect),
            1 => one().prop_map(Step::Disconnect),
            3 => (one(), 0..3_u8, 0..3_u32).prop_map(|(at, name, load)| Step::Subscribe(at, name, load)),
            1 => (one(), 0..3_u8).prop_map(|(at, name)| Step::Unsubscribe(at, name)),
            3 => one().prop_map(Step::Permit),
            5 => one().prop_map(Step::Receive),
            3 => (one(), 1..4_u64).prop_map(|(at, number)| Step::Answer(at, number)),
            8 => (0..12_u8, 0..3_u8, -1..2_i64, 0..4_usize)
                .prop_map(|(id, name, priority, size)| Step::Send { id, name, priority, size }),
            1 => one().prop_map(Step::Cancel),
            1 => prop_oneof![Just(1), Just(10), Just(20)].prop_map(Step::Wait),
            1 => one().prop_map(Step::Settle),
        ]
    }

    /// Checks that the parts of the state agree with each other.
    fn check(bus: &Commands<(), ()>, waiting: usize) {
        let state = bus.state();
        let queued = || state.handlers.values().flat_map(|handler| handler.queue.iter());
        let open: usize = state.handlers.values().map(|handler| handler.open.len()).sum();
        assert_eq!(
            state.queued_bytes.used(),
            queued().map(|(_, queued)| queued.command.size).sum::<usize>()
        );
        assert_eq!(state.running.len(), queued().count() + open);
        assert!(!state.stopped || queued().count() == 0);
        assert_eq!(state.identifiers.len(), state.running.len());
        let given_up = state
            .running
            .values()
            .filter(|running| running.sender.is_none())
            .count();
        assert_eq!(state.given_up.len(), given_up);
        assert_eq!(state.running.len() - given_up, waiting, "a sender waits for nothing");

        for (number, running) in &state.running {
            assert_eq!(state.identifiers[&running.identifier], *number);
            let handler = &state.handlers[&running.connection];
            match running.place {
                Place::Delivered(delivery) => assert_eq!(handler.open[&delivery], *number),
                Place::Queued(turn) => {
                    let name = &handler.queue[&turn].command.name;
                    assert!(handler.subscriptions.contains_key(name));
                    let streams = &state.subscribers[&handler.context][name][&handler.name];
                    assert_eq!(streams.last().unwrap().connection, running.connection);
                }
            }
        }
        let subscriptions: usize = state.handlers.values().map(|handler| handler.subscriptions.len()).sum();
        let streams = state.subscribers.values().flat_map(|names| names.values());
        let streams = streams.flat_map(|handlers| handlers.values());
        assert_eq!(streams.map(Vec::len).sum::<usize>(), subscriptions);
    }

    async fn run(steps: Vec<Step>) {
        let bus = Arc::new(Commands::<(), ()>::new(LIMITS));
        let mut handlers: Vec<Handler<(), ()>> = Vec::new();
        let mut sent: Vec<Pin<Box<dyn Future<Output = _> + '_>>> = Vec::new();
        let mut context = Context::from_waker(Waker::noop());
        for step in steps {
            let pick = |at: usize| at.checked_rem(handlers.len()).map(|at| &handlers[at]);
            match step {
                Step::Connect(name) => handlers.push(bus.connect("context", &name.to_string())),
                Step::Disconnect(at) if !handlers.is_empty() => drop(handlers.remove(at % handlers.len())),
                Step::Cancel(at) if !sent.is_empty() => drop(sent.remove(at % sent.len())),
                Step::Disconnect(_) | Step::Cancel(_) => {}
                Step::Subscribe(at, name, load) => {
                    let _limit = pick(at).map(|handler| handler.subscribe([(name.to_string(), load)]));
                }
                Step::Unsubscribe(at, name) => {
                    let _none = pick(at).map(|handler| handler.unsubscribe([name.to_string()]));
                }
                Step::Permit(at) => {
                    let _none = pick(at).map(|handler| handler.permit(2));
                }
                Step::Receive(at) => {
                    let _none = pick(at).map(|handler| pin!(handler.next()).poll(&mut context).is_ready());
                }
                Step::Answer(at, number) => {
                    let _never = pick(at).map(|handler| handler.answer(number, ()));
                }
                Step::Send {
                    id,
                    name,
                    priority,
                    size,
                } => {
                    let command = Command {
                        id: id.to_string(),
                        name: name.to_string(),
                        routing_key: None,
                        priority,
                        size,
                        body: (),
                    };
                    sent.push(Box::pin(bus.dispatch("context", command, Duration::from_secs(10))));
                }
                Step::Settle(at) => {
                    if let Some(handler) = pick(at) {
                        let settled = pin!(handler.settled()).poll(&mut context).is_ready();
                        assert_eq!(settled, bus.state().handlers[&handler.connection].open.is_empty());
                    }
                }
                Step::Stop => bus.stop(),
                Step::Wait(seconds) => tokio::time::advance(Duration::from_secs(seconds)).await,
            }
            sent.retain_mut(|sent| sent.as_mut().poll(&mut context).is_pending());
            check(&bus, sent.len());
        }

        drop(handlers);
        sent.retain_mut(|sent| sent.as_mut().poll(&mut context).is_pending());
        assert!(sent.is_empty(), "a command outlives its handlers");
        check(&bus, 0);
        assert!(bus.state().running.is_empty());
        assert!(bus.state().subscribers.is_empty());
    }

    proptest! {
        #[test]
        fn the_state_is_consistent_after_every_step(
            mut steps in proptest::collection::vec(step(), 1..80),
            stop in 0..160_usize,
        ) {
            // Half of the runs have one stop.
            if stop < steps.len() {
                steps.insert(stop, Step::Stop);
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

//! The command bus of one node.
//!
//! A handler connects, subscribes to command names, and gives permits: the number of
//! commands it will take. A dispatched command is given to one handler of its name at once,
//! and waits there until the handler has a permit for it. Among the commands that wait for
//! one handler, the higher priority goes first, and of equal priorities the one that came
//! first.
//!
//! When a handler leaves, what it was sent is lost, because it may have been executed. What
//! still waited for it was sent to nobody, so another handler is chosen for it. If that one is
//! connected to this bus as well, the command keeps its place: it goes before those of its
//! priority that came later. On its way between nodes it loses its place, and joins behind
//! those of its priority. Nothing else moves a command, and one that was only offered
//! ([`Commands::offer`]) is returned instead.
//!
//! The bus also knows the handlers connected to other nodes, once it is told of them. It
//! picks among all of them, and every node picks alike. A command whose handler is
//! elsewhere is handed to the caller to be sent there, where [`Commands::deliver`] takes it.
//! It is returned from there if its handler left without having been sent it, and the bus it
//! was dispatched on chooses again.
//!
//! Everything the bus decides is decided under one lock and without I/O.

use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;
use uuid::Uuid;

/// Number of commands that may wait for one handler's permits.
///
/// A handler that gives no permits, or fewer than it is sent commands, would otherwise fill
/// the node's memory with what its senders keep sending. Ten thousand is far more than a
/// handler that works leaves waiting, and at a kilobyte or so a command, few megabytes.
const MAX_WAITING: usize = 10_000;

/// Load factor of a handler that gave none, which is how handlers say "as much as the others".
const DEFAULT_LOAD: u32 = 100;

/// A command on its way to a handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Command<C> {
    /// The identifier its handler's answer names it by.
    pub id: String,
    /// The name handlers subscribe to.
    pub name: String,
    /// What picks the handler: commands of one key reach one handler, while its handlers stay.
    pub routing_key: Option<String>,
    /// Higher goes first among the commands that wait for one handler.
    pub priority: i64,
    /// The command as the handler is to receive it.
    pub body: C,
    /// When the command is taken back if its handler has not been sent it by then, for want
    /// of a permit. Without one it waits for as long as its handler takes.
    pub sent_by: Option<Instant>,
}

/// What became of a dispatched command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome<R> {
    /// Its handler answered.
    Answered(R),
    /// Nobody is subscribed to its name. The command was sent to no handler.
    NoHandler,
    /// The handler it was sent to left before answering. The command may have been
    /// executed, in whole or in part, or not at all.
    HandlerLost {
        /// The handler, as it named itself.
        client: String,
    },
    /// Too many commands already wait for the handler it would be given to. The command
    /// was not given to anyone.
    Overloaded {
        /// The handler, as it named itself.
        client: String,
    },
    /// The handler it was given to had no permit for it in the time the command allowed. The
    /// command was taken back, and was not sent to it.
    Unsent {
        /// The handler, as it named itself.
        client: String,
    },
}

/// What became of a command that a node was to give to one handler of its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Given<C, R> {
    /// It is over with the command.
    Over(Outcome<R>),
    /// The handler left before it was sent the command, or had left already. The command can
    /// be given to another.
    Returned(Command<C>),
}

/// The command bus of one node, for commands with a body of type `C` and answers of type `R`.
pub struct Commands<C, R> {
    state: Mutex<State<C, R>>,
    /// Tells this bus's connections from those of any other, on any node.
    instance: String,
    /// Changes with every subscription that begins, ends, or changes.
    subscriptions: watch::Sender<()>,
    /// Changes with those, and with the handlers known on other nodes.
    handlers: watch::Sender<()>,
}

/// The subscription of a handler connected to a node, as other nodes are told of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Subscription {
    /// The handler's connection, named so that no other on any node has the same name.
    pub connection: String,
    /// The context the handler is connected to.
    pub context: String,
    /// The name of the commands it subscribed to.
    pub name: String,
    /// The handler, as it named itself.
    pub client: String,
    /// The share of the commands it asks for, relative to the other handlers.
    pub load: u32,
}

/// The subscription of a handler that is connected to another node: to commands, or to
/// queries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Elsewhere<S = Subscription> {
    /// Where the node is reached that the handler is connected to.
    pub endpoint: String,
    /// What the handler subscribed to.
    pub subscription: S,
}

/// The requests of one name in a context, at the handlers connected to one node.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Queue {
    /// The context of the requests.
    pub context: String,
    /// The name handlers subscribe to.
    pub name: String,
    /// The handlers subscribed to it.
    pub handlers: usize,
    /// The requests that wait for a permit of the handler they were given to.
    pub waiting: usize,
}

/// Returns the queues of the names that have a subscriber or a request that waits, by context
/// and name: `subscribed` gives how many handlers each has, and `waiting` names the context
/// and the name of each request that waits.
pub(crate) fn queued<'a>(
    subscribed: impl Iterator<Item = (&'a str, &'a str, usize)>,
    waiting: impl Iterator<Item = (&'a str, &'a str)>,
) -> Vec<Queue> {
    let mut queues: BTreeMap<(&str, &str), (usize, usize)> = BTreeMap::new();
    for (context, name, handlers) in subscribed.filter(|(_, _, handlers)| *handlers > 0) {
        queues.entry((context, name)).or_default().0 += handlers;
    }
    for of in waiting {
        queues.entry(of).or_default().1 += 1;
    }
    queues
        .into_iter()
        .map(|((context, name), (handlers, waiting))| Queue {
            context: context.to_owned(),
            name: name.to_owned(),
            handlers,
            waiting,
        })
        .collect()
}

impl<C, R> fmt::Debug for Commands<C, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.state();
        f.debug_struct("Commands")
            .field("handlers", &state.handlers.len())
            .finish_non_exhaustive()
    }
}

impl<C, R> Default for Commands<C, R> {
    fn default() -> Self {
        Self::new()
    }
}

struct State<C, R> {
    /// The connected handlers, by the number of their connection.
    handlers: HashMap<u64, Connected<C, R>>,
    /// Who is subscribed to what: context, then command name.
    subscribers: HashMap<String, HashMap<String, Vec<Subscriber>>>,
    /// Who is subscribed to what on the other nodes, in the same way.
    elsewhere: HashMap<String, HashMap<String, Vec<Elsewhere>>>,
    /// The number the next connection gets.
    next_connection: u64,
    /// The number the next command gets, which orders commands of one priority.
    next_command: u64,
}

struct Subscriber {
    connection: u64,
    load: u32,
}

struct Connected<C, R> {
    context: String,
    /// The handler as it named itself, empty until it did.
    client: String,
    permits: u64,
    /// The commands that wait for a permit, the next to be sent first.
    waiting: BTreeMap<Turn, Waiting<C, R>>,
    /// The commands the handler was sent and has not answered, by identifier. Commands that
    /// share an identifier are answered in the order they were sent.
    open: HashMap<String, VecDeque<oneshot::Sender<Given<C, R>>>>,
    deliveries: mpsc::UnboundedSender<C>,
}

/// When a command that waits is sent: the higher priority first, then the earlier command,
/// by its number, which no other has.
type Turn = (Reverse<i64>, u64);

/// Where a command waits for its handler's permit.
struct Place {
    /// No two commands of a bus have the same, and it stays when the command moves to
    /// another handler.
    turn: Turn,
    /// When the command is taken back if it still waits.
    sent_by: Option<Instant>,
}

struct Waiting<C, R> {
    command: Command<C>,
    /// Whether another handler is chosen for it if this one leaves. It is returned otherwise.
    moves: bool,
    reply: oneshot::Sender<Given<C, R>>,
}

impl<C, R> Connected<C, R> {
    /// Sends the handler the commands it has permits for.
    fn deliver(&mut self) {
        while self.permits > 0 {
            let Some((turn, next)) = self.waiting.pop_first() else {
                return;
            };
            // A sender that stopped waiting has no use for an answer, and its command is
            // not worth a permit.
            if next.reply.is_closed() {
                continue;
            }
            let Waiting { command, moves, reply } = next;
            if let Err(mpsc::error::SendError(body)) = self.deliveries.send(command.body) {
                // The connection is going away. The command waits on, for the handler's side
                // to be dropped.
                let command = Command { body, ..command };
                self.waiting.insert(turn, Waiting { command, moves, reply });
                return;
            }
            self.permits -= 1;
            self.open.entry(command.id).or_default().push_back(reply);
        }
    }
}

/// Mixes a 64-bit value so that every bit of it depends on every bit that went in.
///
/// This is the finalizer of `MurmurHash3`; the two multipliers are its constants.
const fn mixed(mut value: u64) -> u64 {
    value ^= value >> 33;
    value = value.wrapping_mul(0xff51_afd7_ed55_8ccd);
    value ^= value >> 33;
    value = value.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    value ^ (value >> 33)
}

/// Hashes a routing key together with a handler's name.
///
/// The result has to be the same on every node and in every version, because nodes that
/// are given commands of one key must pick the same handler. So this is FNV-1a, with its
/// 64-bit offset basis and prime, spelled out here instead of a hasher of the standard
/// library, whose algorithm may change between releases.
fn hashed(key: &str, client: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    // 0xff is no byte of UTF-8, so it separates the two without a key and a client ever
    // running into each other.
    for byte in key.bytes().chain([0xff]).chain(client.bytes()) {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    mixed(hash)
}

/// How strongly the handler `client` with the load factor `load` draws the key `key`.
///
/// The handler with the highest score gets the key. This is weighted rendezvous hashing:
/// each handler gets a share of the keys in proportion to its load factor, and a handler
/// that comes or goes moves only the keys it gains or had.
fn score(key: &str, client: &str, load: u32) -> f64 {
    // The upper half of the hash as a number in (0, 1]: 32 bits tell handlers apart well
    // enough, and fit a float exactly.
    let draw = u32::try_from(hashed(key, client) >> 32).unwrap_or(u32::MAX);
    let unit = (f64::from(draw) + 1.0) / 4_294_967_296.0;
    unit.ln() / f64::from(load.max(1))
}

/// Returns what picks the handler of `command`, which came as the one numbered `sequence`:
/// its key, or its identifier without one, or its number without either.
fn key<C>(command: &Command<C>, sequence: u64) -> Cow<'_, str> {
    match command.routing_key.as_deref() {
        Some(key) => key.into(),
        None if command.id.is_empty() => sequence.to_string().into(),
        None => command.id.as_str().into(),
    }
}

/// The handler a command is for.
enum Chosen<'a> {
    Here(u64),
    There(&'a Elsewhere),
}

/// The handlers a command is dispatched among.
#[derive(Clone, Copy)]
enum Among {
    /// Those of every node.
    All,
    /// Those connected to this bus.
    Here,
}

impl Chosen<'_> {
    /// The name of the handler's connection, on any node.
    fn connection(&self, instance: &str) -> String {
        match self {
            Self::Here(connection) => connection_name(instance, *connection),
            Self::There(handler) => handler.subscription.connection.clone(),
        }
    }
}

/// Names the connection `connection` of the bus `instance` among those of every node.
pub(crate) fn connection_name(instance: &str, connection: u64) -> String {
    format!("{instance}-{connection}")
}

/// Returns the connection of the bus `instance` that `name` names, if it names one of that
/// bus.
pub(crate) fn connection_named(instance: &str, name: &str) -> Option<u64> {
    name.strip_prefix(instance)?.strip_prefix('-')?.parse().ok()
}

impl<C, R> State<C, R> {
    /// Picks the handler of a command by its key, among the subscribers to its name on
    /// every node, or on this one if `among` says so. Nodes that know the same handlers
    /// pick the same one. The connections `gone` of other nodes are left out.
    fn choose(
        &self,
        instance: &str,
        among: Among,
        gone: &[String],
        context: &str,
        name: &str,
        key: &str,
    ) -> Option<Chosen<'_>> {
        fn named<'a, S>(all: &'a HashMap<String, HashMap<String, Vec<S>>>, context: &str, name: &str) -> &'a [S] {
            all.get(context)
                .and_then(|names| names.get(name))
                .map_or(&[], Vec::as_slice)
        }
        let here = named(&self.subscribers, context, name).iter().filter_map(|subscriber| {
            let handler = self.handlers.get(&subscriber.connection)?;
            Some((
                score(key, &handler.client, subscriber.load),
                Chosen::Here(subscriber.connection),
            ))
        });
        let elsewhere = match among {
            Among::All => named(&self.elsewhere, context, name),
            Among::Here => &[],
        };
        let elsewhere = elsewhere
            .iter()
            .filter(|handler| !gone.contains(&handler.subscription.connection));
        let there = elsewhere.map(|handler| {
            let Subscription { client, load, .. } = &handler.subscription;
            (score(key, client, *load), Chosen::There(handler))
        });
        here.chain(there)
            .max_by(|(left, left_handler), (right, right_handler)| {
                left.total_cmp(right).then_with(|| {
                    left_handler
                        .connection(instance)
                        .cmp(&right_handler.connection(instance))
                })
            })
            .map(|(_, handler)| handler)
    }

    /// Has a command wait at `turn` for the handler `connection`, without sending it yet. Its
    /// sender is told if too many wait there already.
    fn place(&mut self, connection: u64, turn: Turn, waiting: Waiting<C, R>) {
        let refused = match self.handlers.get_mut(&connection) {
            Some(handler) if handler.waiting.len() < MAX_WAITING => {
                handler.waiting.insert(turn, waiting);
                return;
            }
            Some(handler) => Given::Over(Outcome::Overloaded {
                client: handler.client.clone(),
            }),
            None => Given::Returned(waiting.command),
        };
        // A sender that stopped waiting is not told.
        let _gone = waiting.reply.send(refused);
    }

    /// Sends the handler `connection` the commands it has permits for.
    fn deliver(&mut self, connection: u64) {
        if let Some(handler) = self.handlers.get_mut(&connection) {
            handler.deliver();
        }
    }

    /// Has `command` wait for the handler `connection`, and sends it if there is a permit.
    /// Returns where it waits. What becomes of it goes to `reply`.
    fn give(
        &mut self,
        connection: u64,
        command: Command<C>,
        moves: bool,
        reply: oneshot::Sender<Given<C, R>>,
    ) -> Place {
        let place = Place {
            turn: (Reverse(command.priority), self.next_command),
            sent_by: command.sent_by,
        };
        self.next_command += 1;
        self.place(connection, place.turn, Waiting { command, moves, reply });
        self.deliver(connection);
        place
    }

    /// Chooses again for the commands that waited for a handler of `context` that left, and
    /// has each wait in its old place among those of its new handler.
    ///
    /// A command that is for a handler on another node goes back to its sender, which sends
    /// it there. So does one that is not to move.
    fn move_on(&mut self, instance: &str, context: &str, left: BTreeMap<Turn, Waiting<C, R>>) {
        let mut takers = BTreeSet::new();
        for (turn, waiting) in left {
            if waiting.reply.is_closed() {
                continue;
            }
            let given = if waiting.moves {
                let command = &waiting.command;
                let key = key(command, turn.1);
                match self.choose(instance, Among::All, &[], context, &command.name, &key) {
                    None => Given::Over(Outcome::NoHandler),
                    Some(Chosen::There(_)) => Given::Returned(waiting.command),
                    Some(Chosen::Here(connection)) => {
                        self.place(connection, turn, waiting);
                        takers.insert(connection);
                        continue;
                    }
                }
            } else {
                Given::Returned(waiting.command)
            };
            let _gone = waiting.reply.send(given);
        }
        // Once all of them are in place, so that a permit goes to the first of them.
        for connection in takers {
            self.deliver(connection);
        }
    }

    /// Takes back the command that waits at `turn`, and returns the handler it waited for
    /// as it named itself. Returns nothing if the command waits no longer: it was sent to
    /// its handler, or is no longer with a handler of this bus.
    fn take_back(&mut self, turn: Turn) -> Option<String> {
        self.handlers.values_mut().find_map(|handler| {
            handler.waiting.remove(&turn)?;
            Some(handler.client.clone())
        })
    }
}

impl<C, R> Commands<C, R> {
    /// Creates a bus nobody is connected to.
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: Mutex::new(State {
                handlers: HashMap::new(),
                subscribers: HashMap::new(),
                elsewhere: HashMap::new(),
                next_connection: 0,
                next_command: 0,
            }),
            instance: Uuid::new_v4().to_string(),
            subscriptions: watch::Sender::new(()),
            handlers: watch::Sender::new(()),
        }
    }

    fn state(&self) -> MutexGuard<'_, State<C, R>> {
        // Nothing under the lock can leave the state half changed in a way that matters
        // more than a lost command, so a panic elsewhere does not stop the bus.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Connects a handler of the context `context`.
    ///
    /// Returns the handler's side of the bus, and the commands the bus sends it. The handler
    /// is connected until its side is dropped.
    #[must_use]
    pub fn connect(self: &Arc<Self>, context: &str) -> (Handler<C, R>, mpsc::UnboundedReceiver<C>) {
        let (deliveries, commands) = mpsc::unbounded_channel();
        let mut state = self.state();
        let connection = state.next_connection;
        state.next_connection += 1;
        state.handlers.insert(
            connection,
            Connected {
                context: context.to_owned(),
                client: String::new(),
                permits: 0,
                waiting: BTreeMap::new(),
                open: HashMap::new(),
                deliveries,
            },
        );
        let handler = Handler {
            bus: Arc::clone(self),
            connection,
        };
        (handler, commands)
    }

    /// Gives `command` to a handler of its name in `context` and returns what became of it.
    ///
    /// The handler is chosen before this first waits. A sender that stops waiting leaves the
    /// command with its handler if it was sent there already, and takes it back otherwise.
    /// So does a command that names a time to be sent by ([`Command::sent_by`]), when that
    /// time passes: it is answered as unsent then, or stays with the handler that has it.
    /// If the handler is connected to another node, `send` sends the command there and
    /// returns what [`Commands::deliver`] made of it there.
    ///
    /// Another handler is chosen if that one leaves before it was sent the command, as often
    /// as it takes. `send` is given a handler for the command once at most. For a command that
    /// may not go to another without its sender's word, use [`Commands::offer`].
    pub async fn dispatch<F>(
        &self,
        context: &str,
        mut command: Command<C>,
        mut send: impl FnMut(Elsewhere, Command<C>) -> F,
    ) -> Outcome<R>
    where
        F: Future<Output = Given<C, R>>,
    {
        // The handlers on other nodes that returned the command. This node may count them as
        // there for a while yet, and would choose them again.
        let mut gone = Vec::new();
        loop {
            let given = self
                .attempt(Among::All, true, &mut gone, context, command, &mut send)
                .await;
            command = match given {
                Given::Over(outcome) => return outcome,
                Given::Returned(command) => command,
            };
        }
    }

    /// Gives `command` to a handler of its name in `context` as [`Commands::dispatch`] does,
    /// but to one handler only: the command is returned if that one leaves before it was sent
    /// it.
    ///
    /// A handler on another node that returns the command is added to `gone`, and none in it is
    /// chosen. The same list given with the next offer keeps the command from it, though this
    /// node may count it as there for a while yet.
    pub async fn offer<F>(
        &self,
        gone: &mut Vec<String>,
        context: &str,
        command: Command<C>,
        send: impl FnMut(Elsewhere, Command<C>) -> F,
    ) -> Given<C, R>
    where
        F: Future<Output = Given<C, R>>,
    {
        self.attempt(Among::All, false, gone, context, command, send).await
    }

    /// Gives `command` to a handler of its name in `context` that is connected to this bus, as
    /// [`Commands::offer`] does; handlers known on other nodes are not considered.
    pub async fn offer_here(&self, context: &str, command: Command<C>) -> Given<C, R> {
        // None of these handlers is on another node.
        let send = |_, command| std::future::ready(Given::Returned(command));
        self.attempt(Among::Here, false, &mut Vec::new(), context, command, send)
            .await
    }

    /// Gives `command` to the handler chosen for it and returns what became of it. The
    /// connections `gone` are not chosen, and one on another node that returns it is added.
    async fn attempt<F>(
        &self,
        among: Among,
        moves: bool,
        gone: &mut Vec<String>,
        context: &str,
        command: Command<C>,
        mut send: impl FnMut(Elsewhere, Command<C>) -> F,
    ) -> Given<C, R>
    where
        F: Future<Output = Given<C, R>>,
    {
        let (reply, outcome) = oneshot::channel();
        match self.enqueue(among, moves, gone, context, command, reply) {
            Placed::Nowhere => Given::Over(Outcome::NoHandler),
            Placed::Here(place) => self.outcome(place, outcome).await,
            Placed::There(handler, command) => {
                let connection = handler.subscription.connection.clone();
                let given = send(handler, command).await;
                if matches!(given, Given::Returned(_)) {
                    gone.push(connection);
                }
                given
            }
        }
    }

    /// Returns what became of the command that waits at `place`, which `outcome` tells. The
    /// command is taken back if its time to be sent passes first.
    async fn outcome(&self, place: Place, mut outcome: oneshot::Receiver<Given<C, R>>) -> Given<C, R> {
        let lost = || Given::Over(Outcome::HandlerLost { client: String::new() });
        let Some(sent_by) = place.sent_by else {
            return outcome.await.unwrap_or_else(|_| lost());
        };
        tokio::select! {
            biased;
            given = &mut outcome => return given.unwrap_or_else(|_| lost()),
            () = tokio::time::sleep_until(sent_by) => {}
        }
        let unsent = |client| Given::Over(Outcome::Unsent { client });
        // Whether it was sent is decided under the lock, so it is taken back or its handler
        // has it, never both.
        let taken_back = self.state().take_back(place.turn);
        if let Some(client) = taken_back {
            return unsent(client);
        }
        match outcome.await {
            // Its handler left as its time passed, and it is too late for another.
            Ok(Given::Returned(_)) => unsent(String::new()),
            Ok(over) => over,
            Err(_) => lost(),
        }
    }

    /// Gives `command`, which another node's bus chose a handler for, to that handler: the
    /// one of `context` whose connection to this node is named `connection`.
    ///
    /// The command goes to no other handler of this bus. It is returned, for the other node
    /// to choose again, if that handler leaves before it was sent the command, has left
    /// already, or is connected to another context than the command's sender was let into. It
    /// is taken back at the time it names, as [`Commands::dispatch`] does it.
    pub async fn deliver(&self, context: &str, connection: &str, command: Command<C>) -> Given<C, R> {
        let connection = connection_named(&self.instance, connection);
        let (reply, outcome) = oneshot::channel();
        let place = {
            let mut state = self.state();
            let handler = connection.and_then(|connection| Some((connection, state.handlers.get(&connection)?)));
            match handler {
                Some((connection, handler)) if handler.context == context => {
                    state.give(connection, command, false, reply)
                }
                _ => return Given::Returned(command),
            }
        };
        self.outcome(place, outcome).await
    }

    /// Returns the subscriptions of the handlers connected to this bus.
    #[must_use]
    pub fn subscriptions(&self) -> Vec<Subscription> {
        let state = self.state();
        let mut all = Vec::new();
        for (context, names) in &state.subscribers {
            for (name, subscribers) in names {
                all.extend(subscribers.iter().filter_map(|subscriber| {
                    let handler = state.handlers.get(&subscriber.connection)?;
                    Some(Subscription {
                        connection: connection_name(&self.instance, subscriber.connection),
                        context: context.clone(),
                        name: name.clone(),
                        client: handler.client.clone(),
                        load: subscriber.load,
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
        let waiting = state.handlers.values().flat_map(|handler| {
            // What nobody waits for any more is dropped when its turn comes.
            let wanted = handler.waiting.values().filter(|waiting| !waiting.reply.is_closed());
            wanted.map(|waiting| (handler.context.as_str(), waiting.command.name.as_str()))
        });
        queued(subscribed, waiting)
    }

    /// Returns a receiver that hears of every change to what [`Commands::subscriptions`]
    /// returns.
    #[must_use]
    pub fn subscription_changes(&self) -> watch::Receiver<()> {
        self.subscriptions.subscribe()
    }

    /// Returns a receiver that hears of every change to the handlers a command is
    /// dispatched among: those connected here, and those known on other nodes.
    #[must_use]
    pub fn handler_changes(&self) -> watch::Receiver<()> {
        self.handlers.subscribe()
    }

    /// Tells of a change to the subscriptions of this bus.
    fn changed(&self) {
        self.subscriptions.send_replace(());
        self.handlers.send_replace(());
    }

    /// Makes `handlers` the handlers this bus knows on other nodes.
    pub fn know(&self, handlers: Vec<Elsewhere>) {
        let mut elsewhere: HashMap<String, HashMap<String, Vec<Elsewhere>>> = HashMap::new();
        for handler in handlers {
            let Subscription { context, name, .. } = &handler.subscription;
            elsewhere
                .entry(context.clone())
                .or_default()
                .entry(name.clone())
                .or_default()
                .push(handler);
        }
        let mut state = self.state();
        if state.elsewhere != elsewhere {
            state.elsewhere = elsewhere;
            self.handlers.send_replace(());
        }
    }

    /// Returns whether a command named `name` has a handler in `context`: one connected to
    /// this bus, or one known on another node.
    #[must_use]
    pub fn handles(&self, context: &str, name: &str) -> bool {
        self.state()
            .choose(&self.instance, Among::All, &[], context, name, "")
            .is_some()
    }

    /// Returns whether a command named `name` has a handler in `context` that is connected
    /// to this bus.
    #[must_use]
    pub fn handles_here(&self, context: &str, name: &str) -> bool {
        self.state()
            .choose(&self.instance, Among::Here, &[], context, name, "")
            .is_some()
    }

    /// Has `command` wait for its handler, which tells `reply` what becomes of it, or returns
    /// the handler with the command if it is on another node. The connections `gone` of other
    /// nodes get it no more. `moves` says whether it goes to another if its handler leaves.
    fn enqueue(
        &self,
        among: Among,
        moves: bool,
        gone: &[String],
        context: &str,
        command: Command<C>,
        reply: oneshot::Sender<Given<C, R>>,
    ) -> Placed<C> {
        let mut state = self.state();
        let key = key(&command, state.next_command);
        match state.choose(&self.instance, among, gone, context, &command.name, &key) {
            None => Placed::Nowhere,
            Some(Chosen::Here(connection)) => Placed::Here(state.give(connection, command, moves, reply)),
            Some(Chosen::There(handler)) => {
                let handler = handler.clone();
                // The order of commands spreads those without a key or an identifier.
                state.next_command += 1;
                Placed::There(handler, command)
            }
        }
    }
}

/// What was made of a command that was dispatched.
enum Placed<C> {
    /// It has no handler.
    Nowhere,
    /// It waits for a handler connected to this bus.
    Here(Place),
    /// Its handler is on another node, where the caller is to send it.
    There(Elsewhere, Command<C>),
}

/// A connected handler's side of the bus. Dropping it disconnects the handler.
pub struct Handler<C, R> {
    bus: Arc<Commands<C, R>>,
    connection: u64,
}

impl<C, R> fmt::Debug for Handler<C, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handler")
            .field("connection", &self.connection)
            .finish_non_exhaustive()
    }
}

impl<C, R> Handler<C, R> {
    /// Records what the handler calls itself.
    ///
    /// The name is what its senders are told when it leaves, and what routing keys are
    /// matched with: a handler that connects again under its name gets its keys back.
    pub fn name(&self, client: &str) {
        let mut state = self.bus.state();
        if let Some(handler) = state.handlers.get_mut(&self.connection)
            && handler.client != client
        {
            client.clone_into(&mut handler.client);
            self.bus.changed();
        }
    }

    /// Subscribes the handler to the commands named `name`, with the share of them `load`
    /// asks for relative to the other handlers; zero asks for the usual share.
    ///
    /// Subscribing again changes the load factor and nothing else.
    pub fn subscribe(&self, name: &str, load: u32) {
        let load = if load == 0 { DEFAULT_LOAD } else { load };
        let mut state = self.bus.state();
        let Some(context) = state
            .handlers
            .get(&self.connection)
            .map(|handler| handler.context.clone())
        else {
            return;
        };
        let subscribers = state
            .subscribers
            .entry(context)
            .or_default()
            .entry(name.to_owned())
            .or_default();
        match subscribers
            .iter_mut()
            .find(|subscriber| subscriber.connection == self.connection)
        {
            Some(subscriber) => subscriber.load = load,
            None => subscribers.push(Subscriber {
                connection: self.connection,
                load,
            }),
        }
        self.bus.changed();
    }

    /// Ends the handler's subscription to the commands named `name`.
    ///
    /// The commands it was given already stay with it, those that still wait included.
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
            subscribed.retain(|subscriber| subscriber.connection != self.connection);
            if subscribed.is_empty() {
                names.remove(name);
            }
        }
        if names.is_empty() {
            subscribers.remove(&handler.context);
        }
        self.bus.changed();
    }

    /// Lets the bus send the handler `permits` more commands.
    pub fn permit(&self, permits: u64) {
        let mut state = self.bus.state();
        if let Some(handler) = state.handlers.get_mut(&self.connection) {
            handler.permits = handler.permits.saturating_add(permits);
            handler.deliver();
        }
    }

    /// Passes the handler's answer to the command `id` on to its sender.
    ///
    /// An answer to a command the handler does not hold is dropped.
    pub fn answer(&self, id: &str, answer: R) {
        let mut state = self.bus.state();
        let Some(handler) = state.handlers.get_mut(&self.connection) else {
            return;
        };
        let Some(open) = handler.open.get_mut(id) else {
            return;
        };
        let reply = open.pop_front();
        if open.is_empty() {
            handler.open.remove(id);
        }
        if let Some(reply) = reply {
            // A sender that stopped waiting is not told.
            let _gone = reply.send(Given::Over(Outcome::Answered(answer)));
        }
    }
}

impl<C, R> Drop for Handler<C, R> {
    /// Disconnects the handler: its subscriptions end, every command it was sent and has not
    /// answered is answered as lost, and those that still waited for it go to other handlers.
    fn drop(&mut self) {
        let mut state = self.bus.state();
        let Some(handler) = state.handlers.remove(&self.connection) else {
            return;
        };
        if let Some(names) = state.subscribers.get_mut(&handler.context) {
            names.retain(|_, subscribed| {
                subscribed.retain(|subscriber| subscriber.connection != self.connection);
                !subscribed.is_empty()
            });
            if names.is_empty() {
                state.subscribers.remove(&handler.context);
            }
        }
        state.move_on(&self.bus.instance, &handler.context, handler.waiting);
        drop(state);
        self.bus.changed();
        for reply in handler.open.into_values().flatten() {
            let _gone = reply.send(Given::Over(Outcome::HandlerLost {
                client: handler.client.clone(),
            }));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use tokio::time::{Instant, timeout};

    use super::{Command, Commands, Elsewhere, Given, Handler, MAX_WAITING, Outcome, Queue, Subscription, score};

    type Bus = Commands<&'static str, &'static str>;

    fn command(id: &str, name: &str) -> Command<&'static str> {
        Command {
            id: id.to_owned(),
            name: name.to_owned(),
            routing_key: None,
            priority: 0,
            body: "body",
            sent_by: None,
        }
    }

    fn keyed(key: &str, name: &str) -> Command<&'static str> {
        Command {
            routing_key: Some(key.to_owned()),
            ..command(key, name)
        }
    }

    /// Connects a handler named `client` that is subscribed to `name` and has `permits`.
    fn handler(
        bus: &Arc<Bus>,
        client: &str,
        name: &str,
        permits: u64,
    ) -> (
        Handler<&'static str, &'static str>,
        tokio::sync::mpsc::UnboundedReceiver<&'static str>,
    ) {
        let (handler, commands) = bus.connect("context");
        handler.name(client);
        handler.subscribe(name, 0);
        handler.permit(permits);
        (handler, commands)
    }

    /// Dispatches `command` on `bus`, all of whose handlers are its own.
    async fn dispatch(bus: &Bus, context: &str, command: Command<&'static str>) -> Outcome<&'static str> {
        bus.dispatch(
            context,
            command,
            |handler, _| async move { panic!("sent to {handler:?}") },
        )
        .await
    }

    /// Polls a dispatch once, which is what gives the command to its handler.
    fn started<F: Future>(future: std::pin::Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }

    /// A handler of `name` in the context `context` on another node.
    fn on_another_node(client: &str, name: &str) -> Elsewhere {
        Elsewhere {
            endpoint: "http://another:8124".to_owned(),
            subscription: Subscription {
                connection: format!("another-{client}"),
                context: "context".to_owned(),
                name: name.to_owned(),
                client: client.to_owned(),
                load: 1_000_000,
            },
        }
    }

    #[tokio::test]
    async fn a_command_for_this_node_goes_to_a_handler_connected_here_or_to_none() {
        let bus = Arc::new(Bus::new());
        // It would get every command that is dispatched among all handlers.
        bus.know(vec![
            on_another_node("there", "name"),
            on_another_node("there", "other"),
        ]);
        let (handler, mut commands) = handler(&bus, "here", "name", 1);

        let mut dispatched = pin!(bus.offer_here("context", command("c-1", "name")));
        assert!(started(dispatched.as_mut()).is_pending());
        assert_eq!(commands.recv().await, Some("body"));
        handler.answer("c-1", "done");

        assert_eq!(dispatched.await, Given::Over(Outcome::Answered("done")));
        assert_eq!(
            bus.offer_here("context", command("c-2", "other")).await,
            Given::Over(Outcome::NoHandler)
        );
    }

    #[tokio::test]
    async fn a_queue_holds_what_waits_for_the_handlers_connected_here() {
        let bus = Arc::new(Bus::new());
        let queue = |name: &str, handlers, waiting| Queue {
            context: "context".to_owned(),
            name: name.to_owned(),
            handlers,
            waiting,
        };
        bus.know(vec![on_another_node("there", "other")]);
        assert_eq!(bus.queues(), []);

        let (first, _commands) = handler(&bus, "first", "name", 0);
        first.subscribe("idle", 0);
        let (second, _more) = handler(&bus, "second", "name", 0);
        let mut one = Box::pin(dispatch(&bus, "context", command("c-1", "name")));
        let mut two = Box::pin(dispatch(&bus, "context", command("c-2", "name")));
        assert!(started(one.as_mut()).is_pending());
        assert!(started(two.as_mut()).is_pending());
        assert_eq!(bus.queues(), [queue("idle", 1, 0), queue("name", 2, 2)]);

        // What its sender gave up waits for nobody, and what was sent waits no longer.
        drop(one);
        assert_eq!(bus.queues(), [queue("idle", 1, 0), queue("name", 2, 1)]);
        // A command stays with its handler when that unsubscribes.
        first.unsubscribe("name");
        second.unsubscribe("name");
        assert_eq!(bus.queues(), [queue("idle", 1, 0), queue("name", 0, 1)]);
        first.permit(2);
        second.permit(2);
        assert_eq!(bus.queues(), [queue("idle", 1, 0)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_command_is_taken_back_when_its_handler_has_no_permit_for_it_in_time() {
        let bus = Arc::new(Bus::new());
        let (handler, mut commands) = handler(&bus, "slow", "name", 1);
        let second = Duration::from_secs(1);
        let within = |seconds, id: &str| Command {
            sent_by: Some(Instant::now() + second * seconds),
            ..command(id, "name")
        };
        let too_late = second * 60;

        // The first is sent in time, so it stays with its handler for as long as that takes.
        let mut first = pin!(dispatch(&bus, "context", within(1, "c-1")));
        assert!(started(first.as_mut()).is_pending());
        assert_eq!(commands.recv().await, Some("body"));
        // The second has no permit by its time. It is taken back, here and for a handler
        // another node chose, and the handler is never sent it.
        let unsent = Outcome::Unsent {
            client: "slow".to_owned(),
        };
        let waited = timeout(too_late, dispatch(&bus, "context", within(2, "c-2"))).await;
        assert_eq!(waited, Ok(unsent.clone()));
        let waited = timeout(too_late, bus.offer_here("context", within(2, "c-3"))).await;
        assert_eq!(waited, Ok(Given::Over(unsent.clone())));
        let connection = bus.subscriptions().remove(0).connection;
        let waited = timeout(too_late, bus.deliver("context", &connection, within(2, "c-4"))).await;
        assert_eq!(waited, Ok(Given::Over(unsent)));

        handler.permit(5);
        // Its time has passed long ago, and its handler has it: it is not taken back.
        assert!(started(first.as_mut()).is_pending());
        handler.answer("c-1", "done");
        assert_eq!(first.await, Outcome::Answered("done"));
        assert!(commands.try_recv().is_err(), "a command that was taken back was sent");
        // One that gets its permit in time is sent, and no later time takes it back.
        let mut last = pin!(dispatch(&bus, "context", within(1, "c-5")));
        assert!(started(last.as_mut()).is_pending());
        assert_eq!(commands.recv().await, Some("body"));
        tokio::time::sleep(too_late).await;
        assert!(started(last.as_mut()).is_pending());
        handler.answer("c-5", "late");
        assert_eq!(last.await, Outcome::Answered("late"));
    }

    #[tokio::test]
    async fn who_waits_for_a_handler_hears_of_one_on_any_node() {
        let bus = Arc::new(Bus::new());
        let mut changes = bus.handler_changes();
        assert!(!changes.has_changed().unwrap());

        bus.know(vec![on_another_node("there", "name")]);
        assert!(changes.has_changed().unwrap(), "one on another node");
        changes.mark_unchanged();
        // Read again every so often, the same handlers are no news.
        bus.know(vec![on_another_node("there", "name")]);
        assert!(!changes.has_changed().unwrap(), "the same handlers");

        let (_handler, _commands) = handler(&bus, "here", "name", 1);
        assert!(changes.has_changed().unwrap(), "one connected here");
    }

    #[tokio::test]
    async fn a_command_has_a_handler_where_one_subscribes_to_its_name_in_its_context() {
        let bus = Arc::new(Bus::new());
        assert!(!bus.handles("context", "name"));

        bus.know(vec![on_another_node("there", "name")]);
        assert!(bus.handles("context", "name"), "one on another node");
        assert!(!bus.handles_here("context", "name"), "none connected here");

        let (handler, _commands) = handler(&bus, "here", "name", 1);
        assert!(bus.handles_here("context", "name"), "one connected here");
        assert!(!bus.handles_here("context", "other"));
        assert!(!bus.handles_here("elsewhere", "name"));
        assert!(!bus.handles("elsewhere", "name"));

        drop(handler);
        assert!(!bus.handles_here("context", "name"), "it left");
        assert!(bus.handles("context", "name"));
    }

    #[tokio::test]
    async fn a_command_nobody_subscribed_to_has_no_handler() {
        let bus = Arc::new(Bus::new());
        let (_handler, _commands) = handler(&bus, "one", "known", 1);

        assert_eq!(
            dispatch(&bus, "context", command("c", "unknown")).await,
            Outcome::NoHandler
        );
        assert_eq!(
            dispatch(&bus, "elsewhere", command("c", "known")).await,
            Outcome::NoHandler
        );
    }

    #[tokio::test]
    async fn a_handler_gets_the_command_and_its_answer_reaches_the_sender() {
        let bus = Arc::new(Bus::new());
        let (handler, mut commands) = handler(&bus, "one", "name", 1);

        let mut dispatch = pin!(dispatch(&bus, "context", command("c-1", "name")));
        assert!(started(dispatch.as_mut()).is_pending());
        assert_eq!(commands.recv().await, Some("body"));
        handler.answer("c-1", "done");

        assert_eq!(dispatch.await, Outcome::Answered("done"));
    }

    #[tokio::test]
    async fn commands_wait_for_permits_by_priority_and_then_in_order() {
        let bus = Arc::new(Bus::new());
        let (handler, mut commands) = handler(&bus, "one", "name", 0);
        let prioritized = |body: &'static str, priority| Command {
            priority,
            body,
            ..command(body, "name")
        };
        let mut low = pin!(dispatch(&bus, "context", prioritized("low", -5)));
        let mut high = pin!(dispatch(&bus, "context", prioritized("high", 10)));
        let mut middle = pin!(dispatch(&bus, "context", prioritized("middle", 0)));
        let mut later = pin!(dispatch(&bus, "context", prioritized("high later", 10)));
        for dispatch in [low.as_mut(), high.as_mut(), middle.as_mut(), later.as_mut()] {
            assert!(started(dispatch).is_pending());
        }
        assert!(commands.try_recv().is_err(), "nothing is sent without a permit");

        handler.permit(1);
        assert_eq!(commands.try_recv(), Ok("high"));
        assert!(commands.try_recv().is_err(), "one permit is one command");
        handler.permit(5);

        assert_eq!(commands.try_recv(), Ok("high later"));
        assert_eq!(commands.try_recv(), Ok("middle"));
        assert_eq!(commands.try_recv(), Ok("low"));
    }

    #[tokio::test]
    async fn a_handler_that_leaves_loses_what_it_was_sent_and_nothing_that_waited() {
        let bus = Arc::new(Bus::new());
        let (handler, mut commands) = handler(&bus, "one", "name", 1);
        let mut sent = pin!(dispatch(&bus, "context", command("sent", "name")));
        let mut waiting = pin!(dispatch(&bus, "context", command("waiting", "name")));
        assert!(started(sent.as_mut()).is_pending());
        assert!(started(waiting.as_mut()).is_pending());
        assert!(commands.recv().await.is_some());

        drop(handler);

        let lost = Outcome::HandlerLost {
            client: "one".to_owned(),
        };
        assert_eq!(sent.await, lost);
        assert_eq!(waiting.await, Outcome::NoHandler, "it was sent to nobody");
        assert_eq!(
            dispatch(&bus, "context", command("late", "name")).await,
            Outcome::NoHandler
        );
    }

    /// A command that waits by `priority`, with its identifier as its body.
    fn prioritized(body: &'static str, priority: i64) -> Command<&'static str> {
        Command {
            priority,
            body,
            ..command(body, "name")
        }
    }

    #[tokio::test]
    async fn what_waited_for_a_handler_that_leaves_waits_for_another_in_its_old_place() {
        let bus = Arc::new(Bus::new());
        let (leaving, mut left) = handler(&bus, "leaving", "name", 0);
        let mut waiting = Vec::new();
        let mut wait = |command| {
            let mut dispatch = Box::pin(dispatch(&bus, "context", command));
            assert!(started(dispatch.as_mut()).is_pending());
            waiting.push(dispatch);
        };
        wait(prioritized("low", -5));
        wait(prioritized("high", 10));
        wait(prioritized("middle", 0));
        wait(prioritized("high later", 10));
        let (staying, mut commands) = handler(&bus, "staying", "name", 1);
        assert!(commands.try_recv().is_err(), "a handler that comes takes nothing over");

        drop(leaving);

        wait(prioritized("after", 0));
        assert_eq!(
            commands.try_recv(),
            Ok("high"),
            "the one permit is for the first of them"
        );
        assert!(commands.try_recv().is_err(), "one permit is one command");
        assert_eq!(bus.queues()[0].waiting, 4);
        staying.permit(10);
        let sent: Vec<_> = std::iter::from_fn(|| commands.try_recv().ok()).collect();
        assert_eq!(sent, ["high later", "middle", "after", "low"]);
        assert!(left.try_recv().is_err(), "the handler that left was sent nothing");
        for (dispatch, id) in waiting
            .into_iter()
            .zip(["low", "high", "middle", "high later", "after"])
        {
            staying.answer(id, id);
            assert_eq!(dispatch.await, Outcome::Answered(id));
        }
    }

    #[tokio::test]
    async fn what_waited_for_a_handler_that_leaves_is_shared_by_key_among_the_others() {
        let bus = Arc::new(Bus::new());
        let (leaving, _left) = handler(&bus, "leaving", "name", 0);
        let mut waiting = Vec::new();
        for key in 0..100 {
            let body = Box::leak(format!("key-{key}").into_boxed_str());
            let mut dispatch = Box::pin(dispatch(
                &bus,
                "context",
                Command {
                    body,
                    ..keyed(body, "name")
                },
            ));
            assert!(started(dispatch.as_mut()).is_pending());
            waiting.push(dispatch);
        }
        let (_one, mut first) = handler(&bus, "one", "name", 1000);
        let (_two, mut second) = handler(&bus, "two", "name", 1000);

        drop(leaving);

        let moved = std::iter::from_fn(|| first.try_recv().ok()).collect::<Vec<_>>();
        let others = std::iter::from_fn(|| second.try_recv().ok()).count();
        assert_eq!(moved.len() + others, 100);
        assert!((30..=70).contains(&moved.len()), "{} of 100", moved.len());
        // Where a key went is where its next command goes.
        for key in &moved {
            let mut next = Box::pin(dispatch(&bus, "context", keyed(key, "name")));
            assert!(started(next.as_mut()).is_pending());
            assert_eq!(first.try_recv(), Ok("body"), "{key}");
        }
    }

    #[tokio::test]
    async fn what_waited_for_a_handler_that_leaves_is_refused_by_a_full_one() {
        let bus = Arc::new(Bus::new());
        let (leaving, _left) = handler(&bus, "leaving", "name", 0);
        let mut moved = Box::pin(dispatch(&bus, "context", command("moved", "name")));
        assert!(started(moved.as_mut()).is_pending());
        leaving.unsubscribe("name");
        let (_full, _commands) = handler(&bus, "full", "name", 0);
        let mut waiting = Vec::new();
        for _ in 0..MAX_WAITING {
            let mut dispatch = Box::pin(dispatch(&bus, "context", command("c", "name")));
            assert!(started(dispatch.as_mut()).is_pending());
            waiting.push(dispatch);
        }

        drop(leaving);

        let client = "full".to_owned();
        assert_eq!(moved.await, Outcome::Overloaded { client });
    }

    #[tokio::test(start_paused = true)]
    async fn a_command_that_moved_is_still_taken_back_in_time() {
        let bus = Arc::new(Bus::new());
        let (leaving, _left) = handler(&bus, "leaving", "name", 0);
        let mut moved = pin!(dispatch(
            &bus,
            "context",
            Command {
                sent_by: Some(Instant::now() + Duration::from_secs(1)),
                ..command("c", "name")
            }
        ));
        assert!(started(moved.as_mut()).is_pending());
        let (staying, mut commands) = handler(&bus, "staying", "name", 0);

        drop(leaving);

        let client = "staying".to_owned();
        let waited = timeout(Duration::from_secs(60), moved).await;
        assert_eq!(waited, Ok(Outcome::Unsent { client }));
        staying.permit(1);
        assert!(commands.try_recv().is_err(), "a command that was taken back was sent");
    }

    #[tokio::test]
    async fn what_waited_for_a_handler_that_leaves_goes_to_one_on_another_node() {
        let bus = Arc::new(Bus::new());
        let (leaving, _left) = handler(&bus, "leaving", "name", 0);
        let mut sent = Vec::new();
        let mut anywhere = Box::pin(
            bus.dispatch("context", command("anywhere", "name"), |handler, command| {
                sent.push((handler.subscription.client, command));
                async { Given::Over(Outcome::Answered("there")) }
            }),
        );
        assert!(started(anywhere.as_mut()).is_pending());
        bus.know(vec![on_another_node("there", "name")]);

        drop(leaving);

        assert_eq!(anywhere.await, Outcome::Answered("there"));
        assert_eq!(sent, [("there".to_owned(), command("anywhere", "name"))]);
    }

    #[tokio::test]
    async fn a_command_that_was_offered_is_returned_when_its_handler_leaves() {
        let bus = Arc::new(Bus::new());
        let (leaving, _left) = handler(&bus, "leaving", "name", 0);
        let nowhere_else = |handler: Elsewhere, _| async move { panic!("sent to {handler:?}") };
        let mut gone = Vec::new();
        let mut anywhere = Box::pin(bus.offer(&mut gone, "context", prioritized("anywhere", 3), nowhere_else));
        let mut here = pin!(bus.offer_here("context", prioritized("here", 0)));
        assert!(started(anywhere.as_mut()).is_pending());
        assert!(started(here.as_mut()).is_pending());
        let (staying, mut commands) = handler(&bus, "staying", "name", 1);

        drop(leaving);

        assert_eq!(anywhere.as_mut().await, Given::Returned(prioritized("anywhere", 3)));
        drop(anywhere);
        assert_eq!(here.await, Given::Returned(prioritized("here", 0)));
        assert!(
            commands.try_recv().is_err(),
            "whoever offered it decides what becomes of it"
        );

        // Offered again, it goes to a handler on another node, for as long as that one doesn't
        // return it: one that had too much to do, or was lost, may take it the next time.
        bus.know(vec![on_another_node("there", "name")]);
        let busy = Given::Over(Outcome::Overloaded {
            client: "there".to_owned(),
        });
        for _ in 0..2 {
            let refused = bus.offer(&mut gone, "context", prioritized("again", 0), |_, _| async {
                busy.clone()
            });
            assert_eq!(started(pin!(refused)), Poll::Ready(busy.clone()));
        }
        let returned = bus
            .offer(&mut gone, "context", prioritized("again", 0), |_, command| async {
                Given::Returned(command)
            })
            .await;
        assert_eq!(returned, Given::Returned(prioritized("again", 0)));
        assert_eq!(gone, ["another-there"]);
        let mut again = Box::pin(bus.offer(&mut gone, "context", prioritized("again", 0), nowhere_else));
        assert!(started(again.as_mut()).is_pending());
        assert_eq!(commands.try_recv(), Ok("again"));
        staying.answer("again", "done");
        assert_eq!(again.await, Given::Over(Outcome::Answered("done")));
    }

    #[tokio::test]
    async fn a_command_another_node_returns_is_given_to_each_other_handler_once() {
        let bus = Arc::new(Bus::new());
        // Known for a while after they left, or left with the command waiting.
        bus.know(vec![on_another_node("one", "name"), on_another_node("two", "name")]);
        let (handler, mut commands) = handler(&bus, "here", "name", 1);
        let mut asked = Vec::new();
        {
            let mut dispatch = pin!(bus.dispatch("context", command("c", "name"), |handler, command| {
                asked.push(handler.subscription.client);
                async { Given::Returned(command) }
            }));
            assert!(started(dispatch.as_mut()).is_pending());
            assert_eq!(commands.try_recv(), Ok("body"));
            handler.answer("c", "done");
            assert_eq!(dispatch.await, Outcome::Answered("done"));
        };
        asked.sort();
        assert_eq!(asked, ["one", "two"]);

        drop(handler);
        let nobody = bus.dispatch("context", command("c", "name"), |_, command| async {
            Given::Returned(command)
        });
        assert_eq!(nobody.await, Outcome::NoHandler);
    }

    #[tokio::test]
    async fn a_command_from_another_node_is_returned_if_it_still_waits_when_its_handler_leaves() {
        let bus = Arc::new(Bus::new());
        let (leaving, _left) = handler(&bus, "leaving", "name", 1);
        let connection = bus.subscriptions().remove(0).connection;
        let mut sent = pin!(bus.deliver("context", &connection, command("sent", "name")));
        let mut waiting = pin!(bus.deliver("context", &connection, prioritized("waiting", 3)));
        assert!(started(sent.as_mut()).is_pending());
        assert!(started(waiting.as_mut()).is_pending());
        let (_staying, mut commands) = handler(&bus, "staying", "name", 1);

        drop(leaving);

        let client = "leaving".to_owned();
        assert_eq!(sent.await, Given::Over(Outcome::HandlerLost { client }));
        assert_eq!(waiting.await, Given::Returned(prioritized("waiting", 3)));
        assert!(
            commands.try_recv().is_err(),
            "the node it was sent to chooses its handler"
        );
    }

    #[tokio::test]
    async fn a_handler_that_unsubscribed_keeps_what_it_was_given_and_gets_nothing_new() {
        let bus = Arc::new(Bus::new());
        let (handler, mut commands) = handler(&bus, "one", "name", 1);
        let mut held = pin!(dispatch(&bus, "context", command("held", "name")));
        assert!(started(held.as_mut()).is_pending());
        assert!(commands.recv().await.is_some());

        handler.unsubscribe("name");
        handler.unsubscribe("never subscribed");

        assert_eq!(
            dispatch(&bus, "context", command("new", "name")).await,
            Outcome::NoHandler
        );
        handler.answer("held", "done");
        assert_eq!(held.await, Outcome::Answered("done"));
    }

    #[tokio::test]
    async fn a_handler_subscribed_twice_gets_a_command_once() {
        let bus = Arc::new(Bus::new());
        let (handler, mut commands) = handler(&bus, "one", "name", 5);
        handler.subscribe("name", 0);

        let mut dispatch = pin!(dispatch(&bus, "context", command("c", "name")));
        assert!(started(dispatch.as_mut()).is_pending());

        assert_eq!(commands.try_recv(), Ok("body"));
        assert!(commands.try_recv().is_err(), "the command is sent once");
    }

    #[tokio::test]
    async fn commands_of_one_identifier_are_answered_in_the_order_they_were_sent() {
        let bus = Arc::new(Bus::new());
        let (handler, _commands) = handler(&bus, "one", "name", 2);
        let mut first = pin!(dispatch(&bus, "context", command("same", "name")));
        let mut second = pin!(dispatch(&bus, "context", command("same", "name")));
        assert!(started(first.as_mut()).is_pending());
        assert!(started(second.as_mut()).is_pending());

        handler.answer("same", "first answer");
        handler.answer("same", "second answer");
        handler.answer("same", "an answer to nothing");
        handler.answer("unknown", "an answer to nothing");

        assert_eq!(first.await, Outcome::Answered("first answer"));
        assert_eq!(second.await, Outcome::Answered("second answer"));
    }

    #[tokio::test]
    async fn a_command_whose_sender_stopped_waiting_costs_no_permit() {
        let bus = Arc::new(Bus::new());
        let (handler, mut commands) = handler(&bus, "one", "name", 0);
        let abandoned = dispatch(
            &bus,
            "context",
            Command {
                body: "abandoned",
                ..command("a", "name")
            },
        );
        let mut abandoned = Box::pin(abandoned);
        assert!(started(abandoned.as_mut()).is_pending());
        drop(abandoned);
        let mut kept = pin!(dispatch(
            &bus,
            "context",
            Command {
                body: "kept",
                ..command("k", "name")
            }
        ));
        assert!(started(kept.as_mut()).is_pending());

        handler.permit(1);

        assert_eq!(commands.try_recv(), Ok("kept"));
    }

    #[tokio::test]
    async fn a_handler_with_too_many_commands_waiting_is_given_no_more() {
        let bus = Arc::new(Bus::new());
        let (_handler, _commands) = handler(&bus, "one", "name", 0);
        let mut waiting = Vec::new();
        for _ in 0..MAX_WAITING {
            let mut dispatch = Box::pin(dispatch(&bus, "context", command("c", "name")));
            assert!(started(dispatch.as_mut()).is_pending());
            waiting.push(dispatch);
        }

        let outcome = dispatch(&bus, "context", command("one too many", "name")).await;

        assert_eq!(
            outcome,
            Outcome::Overloaded {
                client: "one".to_owned()
            }
        );
    }

    #[tokio::test]
    async fn commands_of_one_key_reach_one_handler_and_keys_are_shared() {
        let bus = Arc::new(Bus::new());
        let (_one, mut first) = handler(&bus, "one", "name", 1000);
        let (_two, mut second) = handler(&bus, "two", "name", 1000);
        let mut dispatches = Vec::new();
        for _round in 0..3 {
            for key in 0..100 {
                let mut dispatch = Box::pin(dispatch(&bus, "context", keyed(&format!("key-{key}"), "name")));
                assert!(started(dispatch.as_mut()).is_pending());
                dispatches.push(dispatch);
            }
        }

        let count = |commands: &mut tokio::sync::mpsc::UnboundedReceiver<&'static str>| {
            std::iter::from_fn(|| commands.try_recv().ok()).count()
        };
        let (first, second) = (count(&mut first), count(&mut second));

        assert_eq!(first + second, 300);
        assert_eq!(first % 3, 0, "a key that went to a handler once went there three times");
        assert!(
            (90..=210).contains(&first),
            "two equal handlers share 100 keys, not {first}"
        );
    }

    #[test]
    fn a_handler_draws_keys_in_proportion_to_its_load_factor() {
        let heavy = (0..3000)
            .filter(|key| {
                let key = format!("key-{key}");
                score(&key, "heavy", 300) > score(&key, "light", 100)
            })
            .count();

        // Three quarters of 3000 keys, give or take what chance does to them.
        assert!((2100..=2400).contains(&heavy), "{heavy}");
    }

    #[test]
    fn a_handler_that_joins_takes_keys_and_moves_none_between_the_others() {
        let winner = |key: &str, clients: &[&str]| {
            clients
                .iter()
                .copied()
                .max_by(|left, right| score(key, left, 100).total_cmp(&score(key, right, 100)))
                .map(str::to_owned)
        };
        for key in 0..500 {
            let key = format!("key-{key}");
            let before = winner(&key, &["one", "two"]);
            let after = winner(&key, &["one", "two", "three"]);
            assert!(after == before || after.as_deref() == Some("three"), "{key}");
        }
    }

    /// The subscriptions of `bus` as a node reached at `endpoint` is known for them.
    fn at(endpoint: &str, bus: &Bus) -> Vec<Elsewhere> {
        bus.subscriptions()
            .into_iter()
            .map(|subscription| Elsewhere {
                endpoint: endpoint.to_owned(),
                subscription,
            })
            .collect()
    }

    /// Returns the client the command of `key` is for, as `bus` sees it.
    fn chosen(bus: &Bus, key: &str, own: &mut tokio::sync::mpsc::UnboundedReceiver<&'static str>) -> String {
        let sent = std::cell::RefCell::new(None);
        {
            let mut dispatch = pin!(bus.dispatch("context", keyed(key, "name"), |handler, _| {
                *sent.borrow_mut() = Some(handler.subscription.client);
                async { Given::Over(Outcome::NoHandler) }
            }));
            let _pending_or_sent = started(dispatch.as_mut());
        }
        let sent = sent.into_inner();
        sent.unwrap_or_else(|| {
            own.try_recv().expect("the command went to the handler here");
            "here".to_owned()
        })
    }

    #[tokio::test]
    async fn nodes_that_know_the_same_handlers_pick_the_same_one() {
        let (one, two) = (Arc::new(Bus::new()), Arc::new(Bus::new()));
        // The second pair share a name, so only their connections tell them apart.
        for (first, second) in [("one", "two"), ("same", "same")] {
            let (_first, mut to_first) = handler(&one, first, "name", 1000);
            let (_second, mut to_second) = handler(&two, second, "name", 1000);
            one.know(at("two", &two));
            two.know(at("one", &one));
            let mut here = 0;
            for key in 0..50 {
                let key = format!("key-{key}");
                let from_one = chosen(&one, &key, &mut to_first);
                let from_two = chosen(&two, &key, &mut to_second);
                assert_ne!(
                    from_one == "here",
                    from_two == "here",
                    "{key}: {from_one} from the one, {from_two} from the other"
                );
                here += usize::from(from_one == "here");
            }
            if first != second {
                assert!(
                    (10..=40).contains(&here),
                    "the handlers share the keys, not {here} of 50"
                );
            }
        }
    }

    #[tokio::test]
    async fn a_command_sent_from_another_node_goes_to_the_handler_it_names_or_to_none() {
        let bus = Arc::new(Bus::new());
        let (one, mut commands) = handler(&bus, "one", "name", 1);
        let (_two, mut others) = handler(&bus, "two", "name", 1);
        let subscriptions = bus.subscriptions();
        let named = subscriptions
            .iter()
            .find(|subscription| subscription.client == "one")
            .expect("the first handler");

        for unknown in ["", "1", "another-node-0", &format!("{}9", named.connection)] {
            let outcome = bus.deliver("context", unknown, command("c", "name")).await;
            assert_eq!(outcome, Given::Returned(command("c", "name")), "{unknown}");
        }
        // A sender is let into one context, and names a handler of no other.
        {
            let mut elsewhere = pin!(bus.deliver("another", &named.connection, command("c", "name")));
            let refused = Poll::Ready(Given::Returned(command("c", "name")));
            assert_eq!(started(elsewhere.as_mut()), refused);
        };
        let mut delivery = pin!(bus.deliver("context", &named.connection, command("c", "name")));
        assert!(started(delivery.as_mut()).is_pending());
        assert_eq!(commands.try_recv(), Ok("body"));
        assert_eq!(others.try_recv(), Err(tokio::sync::mpsc::error::TryRecvError::Empty));
        one.answer("c", "done");
        assert_eq!(delivery.await, Given::Over(Outcome::Answered("done")));
    }

    #[tokio::test]
    async fn what_other_nodes_are_told_follows_the_subscriptions() {
        let bus = Arc::new(Bus::new());
        let mut changes = bus.subscription_changes();
        let told = |bus: &Bus| -> Vec<(String, String, u32)> {
            let mut told: Vec<_> = bus
                .subscriptions()
                .into_iter()
                .map(|Subscription { name, client, load, .. }| (name, client, load))
                .collect();
            told.sort();
            told
        };
        let (handler, _commands) = bus.connect("context");
        assert!(
            !changes.has_changed().unwrap(),
            "a handler without a subscription is none"
        );

        handler.subscribe("a", 0);
        assert!(changes.has_changed().unwrap());
        changes.mark_unchanged();
        handler.name("one");
        assert!(changes.has_changed().unwrap());
        handler.subscribe("b", 7);
        assert_eq!(
            told(&bus),
            [
                ("a".to_owned(), "one".to_owned(), 100),
                ("b".to_owned(), "one".to_owned(), 7)
            ]
        );
        changes.mark_unchanged();
        handler.unsubscribe("a");
        assert!(changes.has_changed().unwrap());
        assert_eq!(told(&bus), [("b".to_owned(), "one".to_owned(), 7)]);
        changes.mark_unchanged();
        drop(handler);
        assert!(changes.has_changed().unwrap());
        assert_eq!(told(&bus), []);
    }
}

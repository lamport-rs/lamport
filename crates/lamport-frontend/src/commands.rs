//! The command service: handlers subscribe on a stream, and a dispatched command reaches
//! one of them through this node's command bus and is answered through it.
//!
//! The bus decides who handles a command and when it is sent. This module translates: a
//! handler's instructions into calls on the bus, and what the bus made of a command into
//! the answer Axon Server's clients know for it. A command that could not be handled is
//! answered, with an error code, and never refused: senders tell the two apart.
//!
//! A command is named by its message identifier, and one that was answered with success is
//! remembered under it: the answer is recorded, and the command, sent again, is answered
//! from the record and not handled again. One sent again while it still runs on this node
//! waits for the answer of the first. A command that failed changed nothing, so nothing is
//! recorded and sending it again runs it again. The records are rows of the database, which
//! every node reads, and are removed once they are older than the retention.
//!
//! An identifier is one command's. Another one, told by its name, is refused under it.
//!
//! A command has a time limit, from when its node receives it. It ends the wait of the sender
//! and never the work of a handler: a command that still waits for a permit is taken back then,
//! and one that is with its handler goes on, so that a success that comes later is recorded.
//!
//! The handler may be connected to another node. The command is sent there in Lamport's own
//! protocol (`lamport_gateway::proto`), which that node serves here as well, and is under
//! way on both: the events its handler appends are named after it on the handler's node.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use lamport_eventstore::{EventStore, Leaders};
use lamport_gateway::proto::command_handlers_client::CommandHandlersClient;
use lamport_gateway::proto::command_handlers_server::CommandHandlers;
use lamport_gateway::proto::{self as between, CommandCall, CommandOutcome, command_outcome};
use lamport_gateway::{Elsewhere, Given, Handler, Outcome};
use lamport_persistence::CommandRecord;
use prost::Message as _;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;
use tonic::metadata::MetadataMap;
use tonic::transport::ClientTlsConfig;
use tonic::{Extensions, Request, Response, Status, Streaming};
use tracing::Instrument as _;
use uuid::Uuid;

use crate::gateway::{MAX_BETWEEN_NODES, acknowledgement, unknown_instruction};
use crate::limits::{Limits, Names};
use crate::metrics::{COMMAND, Operation};
use crate::proto::compat::{
    COMMAND_DISPATCH_ERROR_CODE, COMMAND_DUPLICATED_CODE, COMMAND_EXECUTION_ERROR_CODE, COMMAND_HANDLER_LOST_CODE,
    ERROR_CODE_METADATA_KEY, INVALID_TOKEN_CODE, NO_HANDLER_FOR_COMMAND_CODE, NO_HANDLER_FOR_COMMAND_START,
};
use crate::proto::grpc::command::command_provider_inbound::Request as ToHandler;
use crate::proto::grpc::command::command_provider_outbound::Request as FromHandler;
use crate::proto::grpc::command::command_service_server::CommandService;
use crate::proto::grpc::command::{
    Command, CommandProviderInbound, CommandProviderOutbound, CommandResponse, CommandSubscription,
};
use crate::proto::grpc::meta_data_value::Data;
use crate::proto::grpc::{ErrorMessage, InstructionAck, ProcessingKey};
use crate::route::{Nodes, never_sent, passed_on};
use crate::{ReplyStream, context_of, reply_channel};

/// This node's command bus, for the commands and answers of Axon Server's protocol.
pub(crate) type Bus = lamport_gateway::Commands<Command, CommandResponse>;

/// Most command records a node removes in one statement.
const PRUNE_BATCH_ROWS: i64 = 5_000;

/// Pause after each such statement, which sets the pace the database takes a removal at.
const PRUNE_PAUSE: Duration = Duration::from_millis(20);

/// How often a node looks for command records to remove, at most.
const PRUNE_INTERVAL: Duration = Duration::from_secs(60);

/// How long a node waits after a failure to remove command records before it tries again.
const PRUNE_AFTER_FAILURE: Duration = Duration::from_secs(5);

/// Pause before an answer that could not be recorded is recorded again. It doubles each time.
const RECORD_PAUSE: Duration = Duration::from_millis(100);

/// The longest that pause gets.
const LONGEST_RECORD_PAUSE: Duration = Duration::from_secs(2);

/// How long commands may take, and how they are remembered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommandSettings {
    /// How long the answer of a command is kept at least, for the command to be answered
    /// with when it is sent again. With zero, commands are not remembered: each is handled
    /// as often as it is sent.
    pub retention: Duration,
    /// How long a command may take from when a node receives it. Its sender is answered then at
    /// the latest, and it is given to no handler that has not been sent it. One that has can go
    /// on, and its success is still recorded.
    pub timeout: Duration,
}

impl Default for CommandSettings {
    fn default() -> Self {
        Self {
            retention: Duration::from_hours(24),
            timeout: Duration::from_mins(5),
        }
    }
}

/// A command as it is remembered: its context and its message identifier.
type Key = (String, String);

/// The remembered commands that are under way on this node.
type Running = Mutex<HashMap<Key, UnderWay>>;

/// A remembered command that is under way on this node.
#[derive(Debug)]
struct UnderWay {
    /// The name of the command.
    name: String,
    /// Where its answer will be.
    answer: watch::Receiver<Option<CommandResponse>>,
}

/// The commands other nodes sent to handlers connected to this one, each with how many of
/// them are under way.
type Visiting = Mutex<HashMap<Key, usize>>;

/// Where the commands of a node are handled: by handlers connected to it, and by handlers
/// connected to the other nodes.
#[derive(Debug)]
struct Handling {
    bus: Arc<Bus>,
    /// The name of this node, which the answers it makes itself say they come from.
    node: Arc<str>,
    /// Connections to the other nodes. A command takes as long as its handler does, so
    /// calls on them are not limited; a connection that broke ends them.
    nodes: Nodes,
}

/// The call that sent a command, as far as the nodes the command is sent on to see it.
struct Call {
    /// The metadata of the call. It goes with the command to another node, which looks at
    /// who sends it as this node did.
    metadata: MetadataMap,
    /// When the time of the command is up, unless that is beyond what the clock can tell.
    deadline: Option<Instant>,
    /// Set when another node did not take the call's token. A token that was good when the
    /// command was sent expires while the command waits for a handler.
    refused: AtomicBool,
}

impl Call {
    fn new(metadata: MetadataMap, deadline: Option<Instant>) -> Self {
        Self {
            metadata,
            deadline,
            refused: AtomicBool::new(false),
        }
    }

    /// Returns whether another node refused the command because it takes the token of this
    /// call no longer.
    fn is_refused(&self) -> bool {
        self.refused.load(Ordering::Acquire)
    }
}

/// The nodes there was no way to with one command, by their endpoints.
///
/// Nobody there was given the command, so it goes to a handler on another node or on this one. A
/// node is tried once for a command, however many handlers it has: one whose host is gone costs
/// some seconds each time.
#[derive(Default)]
struct Unreached(Mutex<Vec<String>>);

impl Unreached {
    fn nodes(&self) -> MutexGuard<'_, Vec<String>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What a node knows of the commands that are remembered.
#[derive(Debug)]
struct Memory {
    events: Arc<EventStore>,
    running: Running,
    visiting: Visiting,
}

impl Memory {
    /// Returns whether another node sent the command `key` to a handler connected to this
    /// one, and it is under way.
    fn visited(&self, key: &Key) -> bool {
        self.visiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(key)
    }

    /// Records `answer` as that of the command `key`, a command named `name`, and tries again
    /// until the database takes it or the node stops. An answer that the database can never take
    /// is given up.
    async fn recorded_at_last(&self, key: &Key, name: &str, answer: &[u8]) {
        let (context, id) = key;
        let mut stopping = self.events.stopping();
        let mut pause = RECORD_PAUSE;
        while let Err(error) = self.events.store().record_command(context, id, name, answer).await {
            if error.is_refusal_of_data() {
                tracing::warn!(name: "commands.record.refused", context, error = %error, "the database cannot keep a command's answer");
                return;
            }
            tracing::warn!(name: "commands.record.unwritten", context, error = %error, "cannot record a command's answer, and tries again");
            tokio::select! {
                _stopped = stopping.wait_for(Option::is_some) => return,
                () = tokio::time::sleep(pause) => {}
            }
            pause = (pause * 2).min(LONGEST_RECORD_PAUSE);
        }
    }
}

/// The commands of one node: the bus its handlers are connected to, and the record of the
/// commands that were answered.
#[derive(Debug)]
pub(crate) struct Commands {
    /// Which contexts there are, for the metrics.
    leaders: Arc<Leaders>,
    handling: Arc<Handling>,
    memory: Arc<Memory>,
    settings: CommandSettings,
    limits: Limits,
}

impl Commands {
    /// Creates the command bus of the node of `leaders`, which remembers answered commands in the
    /// database of `events` as `settings` says.
    ///
    /// It speaks TLS to the other nodes with `internode`, if given.
    pub(crate) fn new(
        events: Arc<EventStore>,
        leaders: Arc<Leaders>,
        internode: Option<ClientTlsConfig>,
        settings: CommandSettings,
        limits: Limits,
    ) -> Self {
        let node = Arc::from(leaders.node());
        Self {
            leaders,
            handling: Arc::new(Handling {
                bus: Arc::new(Bus::new()),
                node,
                nodes: Nodes::new(internode, None),
            }),
            memory: Arc::new(Memory {
                events,
                running: Running::default(),
                visiting: Visiting::default(),
            }),
            settings,
            limits,
        }
    }

    pub(crate) fn bus(&self) -> &Bus {
        &self.handling.bus
    }

    /// Returns whether this node remembers commands. Where it does not, no append records
    /// one either.
    pub(crate) fn remembers(&self) -> bool {
        !self.settings.retention.is_zero()
    }

    /// Returns whether the command `id` of `context` is under way on this node: sent to it
    /// or to a handler connected to it, under an identifier, where commands are remembered,
    /// and not answered yet.
    pub(crate) fn under_way(&self, context: &str, id: &str) -> bool {
        let key = (context.to_owned(), id.to_owned());
        self.memory
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(&key)
            || self.memory.visited(&key)
    }

    /// Removes the records of commands that are older than the retention, a bounded number at a
    /// time, until `shutdown` completes.
    ///
    /// Every node does this. Nodes that look at the same time remove different records.
    pub(crate) async fn prune(&self, shutdown: impl Future<Output = ()>) {
        let retention = self.settings.retention;
        if retention.is_zero() {
            return shutdown.await;
        }
        tokio::pin!(shutdown);
        loop {
            let rest = loop {
                match self.prune_some().await {
                    Ok(true) => {}
                    Ok(false) => break PRUNE_INTERVAL.min(retention / 2),
                    Err(error) => {
                        tracing::warn!(name: "commands.records.unpruned", error = %error, "cannot remove old command records");
                        break PRUNE_AFTER_FAILURE;
                    }
                }
                tokio::select! {
                    () = &mut shutdown => return,
                    () = tokio::time::sleep(PRUNE_PAUSE) => {}
                }
            };
            tokio::select! {
                () = &mut shutdown => return,
                () = tokio::time::sleep(rest) => {}
            }
        }
    }

    /// Removes some of what is to be removed. Returns whether there may be more.
    async fn prune_some(&self) -> lamport_persistence::Result<bool> {
        let store = self.memory.events.store();
        let records = store.prune_commands(self.settings.retention, PRUNE_BATCH_ROWS).await?;
        Ok(records >= PRUNE_BATCH_ROWS.unsigned_abs())
    }
}

impl Handling {
    /// Returns what metrics call the command `name` of `context`: its name if it has a
    /// handler, or nothing.
    fn shown<'a>(&self, context: &str, name: &'a str) -> &'a str {
        if self.bus.handles(context, name) { name } else { "" }
    }

    /// Builds the answer to the command `id` named `name` whose identifier is that of a command
    /// named `other`. It is given to no handler, and must not have the other's answer.
    fn another(&self, id: String, name: &str, other: &str) -> CommandResponse {
        let message = format!("the command {name} was sent under the identifier of the command {other}");
        failed(id, COMMAND_DUPLICATED_CODE, message, &self.node)
    }

    /// Returns the answer to the command `id` named `name` for what became of it: its
    /// handler's, or the one clients know for a command that no handler answered.
    fn answer_for(&self, id: String, name: &str, outcome: Outcome<CommandResponse>) -> CommandResponse {
        match outcome {
            Outcome::Answered(response) => response,
            Outcome::NoHandler => failed(
                id,
                NO_HANDLER_FOR_COMMAND_CODE,
                format!("{NO_HANDLER_FOR_COMMAND_START}{name}"),
                &self.node,
            ),
            Outcome::HandlerLost { client } => failed(
                id,
                COMMAND_HANDLER_LOST_CODE,
                format!("{} disconnected before it answered the command {name}", named(&client)),
                &self.node,
            ),
            Outcome::Overloaded { client } => failed(
                id,
                COMMAND_DISPATCH_ERROR_CODE,
                format!("too many commands wait for {}", named(&client)),
                &self.node,
            ),
            Outcome::Unsent { client } => failed(
                id,
                COMMAND_EXECUTION_ERROR_CODE,
                format!(
                    "{} took no more commands before the time of the command {name} was up",
                    named(&client)
                ),
                &self.node,
            ),
        }
    }

    /// Gives `command`, which `call` sent, to a handler of its name and returns the answer to it.
    ///
    /// The command is taken back from a handler that has not been sent it by the deadline of the
    /// call. One that has is waited for.
    async fn handled(&self, context: &str, call: &Call, command: Command) -> CommandResponse {
        let (id, name) = (command.message_identifier.clone(), command.name.clone());
        let command = routed(command, call.deadline);
        let unreached = Unreached::default();
        let outcome = self
            .bus
            .dispatch(context, command, |handler, command| {
                self.sent_on(handler, call, &unreached, command)
            })
            .await;
        if matches!(outcome, Outcome::NoHandler) && call.is_refused() {
            return failed(
                id,
                COMMAND_DISPATCH_ERROR_CODE,
                format!("the node of the handler of the command {name} takes the token it was sent with no longer"),
                &self.node,
            );
        }
        if matches!(outcome, Outcome::NoHandler) && !unreached.nodes().is_empty() {
            return failed(
                id,
                COMMAND_HANDLER_LOST_CODE,
                format!("there is no way to the node of any handler of the command {name}"),
                &self.node,
            );
        }
        self.answer_for(id, &name, outcome)
    }

    /// Sends `command` to the node its handler is connected to and returns what became of
    /// it there, or the command if its handler left before it was sent it.
    ///
    /// A call that fails says nothing of how far the command got, so its handler counts as
    /// lost, as one does that left this node. It is not sent again: it may have been
    /// executed. A call the other node refused for its token gave the handler nothing: the
    /// command is returned, and `call` marked as refused. No other node is asked with that
    /// token then.
    ///
    /// Without a connection nothing was sent. The command is returned then, and the node
    /// noted in `unreached`, where it is found if another handler there is chosen next.
    async fn sent_on(
        &self,
        handler: Elsewhere,
        call: &Call,
        unreached: &Unreached,
        command: lamport_gateway::Command<Command>,
    ) -> Given<Command, CommandResponse> {
        let Elsewhere { endpoint, subscription } = handler;
        if call.is_refused() || unreached.nodes().contains(&endpoint) {
            return Given::Returned(command);
        }
        let lost = || {
            Given::Over(Outcome::HandlerLost {
                client: subscription.client.clone(),
            })
        };
        // That the node cannot be reached is logged where the connections are made.
        let not_sent = |command| {
            unreached.nodes().push(endpoint.clone());
            Given::Returned(command)
        };
        let Ok(connection) = self.nodes.connection(&endpoint).await else {
            return not_sent(command);
        };
        if command.sent_by.is_some_and(|sent_by| sent_by <= Instant::now()) {
            return Given::Over(Outcome::Unsent {
                client: subscription.client.clone(),
            });
        }
        let sent = CommandCall {
            connection: subscription.connection.clone(),
            id: command.id.clone(),
            name: command.name.clone(),
            priority: command.priority,
            body: command.body.encode_to_vec(),
            sent_within_ms: command.sent_by.map_or(0, |sent_by| {
                let left = sent_by.saturating_duration_since(Instant::now());
                // Zero would say that there is no limit.
                u64::try_from(left.as_millis()).unwrap_or(u64::MAX).max(1)
            }),
        };
        let sent = Request::from_parts(passed_on(&call.metadata), Extensions::default(), sent);
        let answered = connection
            .call(async |channel| {
                CommandHandlersClient::new(channel)
                    .max_decoding_message_size(MAX_BETWEEN_NODES)
                    .handle_command(sent)
                    .await
            })
            .await;
        match answered.map(|outcome| outcome.into_inner().outcome) {
            Ok(Some(command_outcome::Outcome::Answered(response))) => CommandResponse::decode(response.as_slice())
                .map_or_else(|_| lost(), |response| Given::Over(Outcome::Answered(response))),
            Ok(Some(command_outcome::Outcome::Overloaded(handler))) => {
                Given::Over(Outcome::Overloaded { client: handler.client })
            }
            Ok(Some(command_outcome::Outcome::Unsent(handler))) => {
                Given::Over(Outcome::Unsent { client: handler.client })
            }
            Ok(Some(command_outcome::Outcome::Returned(_))) => Given::Returned(command),
            Ok(Some(command_outcome::Outcome::Lost(_)) | None) => lost(),
            // The node answered, so the connection is good: it is the sender's token it takes
            // no longer.
            Err(status)
                if status
                    .metadata()
                    .get(ERROR_CODE_METADATA_KEY)
                    .is_some_and(|code| code.as_bytes() == INVALID_TOKEN_CODE.as_bytes()) =>
            {
                call.refused.store(true, Ordering::Release);
                Given::Returned(command)
            }
            Err(error) => {
                self.nodes.disconnect(&connection, &error);
                if never_sent(&error) {
                    return not_sent(command);
                }
                tracing::warn!(
                    name: "commands.node.unanswered",
                    endpoint = endpoint.as_str(),
                    error = &error as &(dyn std::error::Error + 'static),
                    "the node at {{endpoint}} did not answer for its handler",
                );
                lost()
            }
        }
    }
}

/// Builds the answer to the command `id` whose events are stored and whose handler did not
/// answer: success, without a result.
fn done_without_result(id: &str) -> CommandResponse {
    CommandResponse {
        message_identifier: Uuid::new_v4().to_string(),
        request_identifier: id.to_owned(),
        ..CommandResponse::default()
    }
}

/// One remembered command under way on this node. It runs apart from the call that sent
/// the command, so that the answer is recorded whether or not its sender still waits.
struct Remembered {
    handling: Arc<Handling>,
    memory: Arc<Memory>,
    call: Call,
    key: Key,
}

impl Remembered {
    /// Answers `command` and tells whoever waits for it.
    async fn run(self, command: Command, done: watch::Sender<Option<CommandResponse>>) {
        let response = self.answer(command, &done).await;
        // Under way no longer, now that its record is written: whoever sends the command
        // from here on finds the record.
        drop(self);
        let _nobody_waits = done.send(Some(response));
    }

    /// Returns the recorded answer of `command`, or has it handled and records the answer
    /// if it reports success. An answer the database does not take at once is in `done` before
    /// it is recorded.
    async fn answer(&self, command: Command, done: &watch::Sender<Option<CommandResponse>>) -> CommandResponse {
        let (context, id) = &self.key;
        let record = match self.memory.events.store().command(context, id).await {
            Ok(record) => record,
            Err(error) => {
                // Handling it now could handle it a second time.
                tracing::warn!(name: "commands.record.unread", context, error = %error, "cannot tell whether a command was answered before");
                return self.unknown(id, "the database does not say whether it was answered before");
            }
        };
        let Some(record) = record else {
            return self.handled_once(command, done).await;
        };
        if let CommandRecord::Answered { name: other, .. } = &record
            && *other != command.name
        {
            return self.handling.another(id.clone(), &command.name, other);
        }
        let name = self.handling.shown(context, &command.name);
        crate::metrics::recalled(&self.handling.node, context, name);
        self.recorded(record)
    }

    /// Gives `command` to one handler, once, and records its answer if it reports success.
    async fn handled_once(&self, command: Command, done: &watch::Sender<Option<CommandResponse>>) -> CommandResponse {
        let (context, id) = &self.key;
        let store = self.memory.events.store();
        let name = command.name.clone();
        let response = self.handling.handled(context, &self.call, command).await;
        if response.error_code.is_empty() {
            let answer = response.encode_to_vec();
            if let Err(error) = store.record_command(context, id, &name, &answer).await {
                tracing::warn!(name: "commands.record.unwritten", context, error = %error, "cannot record a command's answer");
                // Whoever waits needs no record. Its sender may have been told by now that the time
                // was up, so the command stays under way until the record is there: sent again, it
                // is answered and not handled again.
                done.send_replace(Some(response.clone()));
                self.memory.recorded_at_last(&self.key, &name, &answer).await;
            }
        } else if response.error_code == COMMAND_HANDLER_LOST_CODE
            && matches!(store.command(context, id).await, Ok(Some(CommandRecord::Appended)))
        {
            // Its handler stopped after it had appended.
            return done_without_result(id);
        }
        response
    }

    /// Returns the answer to the command that `record` makes of it.
    ///
    /// A command whose events are stored is done, whatever became of its handler: it is
    /// answered with success, without a result, since none was recorded.
    fn recorded(&self, record: CommandRecord) -> CommandResponse {
        let (context, id) = &self.key;
        match record {
            CommandRecord::Appended => done_without_result(id),
            CommandRecord::Answered { answer, .. } => CommandResponse::decode(answer.as_slice()).unwrap_or_else(|error| {
                tracing::error!(name: "commands.record.unreadable", context, error = %error, "a command's recorded answer cannot be read");
                self.unknown(id, "its recorded answer cannot be read")
            }),
        }
    }

    /// Builds the answer to the command `id` when it cannot be told whether it was answered
    /// before, for the `reason` given.
    fn unknown(&self, id: &str, reason: &str) -> CommandResponse {
        failed(
            id.to_owned(),
            COMMAND_DISPATCH_ERROR_CODE,
            format!("the command was not given to a handler: {reason}"),
            &self.handling.node,
        )
    }
}

impl Drop for Remembered {
    /// Takes the command off what is under way on this node.
    fn drop(&mut self) {
        self.memory
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.key);
    }
}

/// Returns the value of the first processing instruction of `command` under `key`.
fn instruction(command: &Command, key: ProcessingKey) -> Option<&Data> {
    command
        .processing_instructions
        .iter()
        .find(|instruction| instruction.key == i32::from(key))
        .and_then(|instruction| instruction.value.as_ref()?.data.as_ref())
}

/// Returns the routing key of `command`, if it has one that can be compared as text.
fn routing_key(command: &Command) -> Option<String> {
    match instruction(command, ProcessingKey::RoutingKey)? {
        Data::TextValue(key) => Some(key.clone()),
        Data::NumberValue(key) => Some(key.to_string()),
        Data::BooleanValue(_) | Data::DoubleValue(_) | Data::BytesValue(_) => None,
    }
}

/// Returns `command` as the bus takes it, to be sent to its handler by `sent_by` if given.
fn routed(command: Command, sent_by: Option<Instant>) -> lamport_gateway::Command<Command> {
    lamport_gateway::Command {
        id: command.message_identifier.clone(),
        name: command.name.clone(),
        routing_key: routing_key(&command),
        priority: priority(&command),
        body: command,
        sent_by,
    }
}

/// Returns the priority of `command`: the number it gives, or zero.
fn priority(command: &Command) -> i64 {
    match instruction(command, ProcessingKey::Priority) {
        Some(Data::NumberValue(priority)) => *priority,
        _ => 0,
    }
}

/// Builds the answer to the command `id` that this node gives in place of a handler.
fn failed(id: String, code: &str, message: String, location: &str) -> CommandResponse {
    CommandResponse {
        message_identifier: Uuid::new_v4().to_string(),
        error_code: code.to_owned(),
        error_message: Some(ErrorMessage {
            message,
            location: location.to_owned(),
            details: Vec::new(),
            error_code: String::new(),
        }),
        request_identifier: id,
        ..CommandResponse::default()
    }
}

/// Returns what the handler `client` is called in a message, which says so if it gave no name.
fn named(client: &str) -> &str {
    if client.is_empty() {
        "a handler that gave no name"
    } else {
        client
    }
}

#[tonic::async_trait]
impl CommandService for Commands {
    type OpenStreamStream = ReplyStream<CommandProviderInbound>;

    /// Connects a command handler: takes its subscriptions, permits, and answers, and sends
    /// it the commands the bus gives it.
    ///
    /// The handler is connected until its stream ends. A command it was sent and had not
    /// answered by then counts as lost. One that still waited for it goes to another handler.
    async fn open_stream(
        &self,
        request: Request<Streaming<CommandProviderOutbound>>,
    ) -> Result<Response<Self::OpenStreamStream>, Status> {
        let context = context_of(&request);
        let names = Names::new(self.limits);
        let client = names.of_client(request.metadata())?;
        let (handler, commands) = self.handling.bus.connect(&context);
        if let Some(client) = &client {
            handler.name(client);
        }
        let (replies, stream) = reply_channel();
        let connection = Connection {
            handler,
            named: client.is_some(),
            names,
            node: Arc::clone(&self.handling.node),
            replies,
        };
        // The task ends with the handler's stream, which a node that stops closes.
        tokio::spawn(connection.serve(request.into_inner(), commands));
        Ok(Response::new(stream))
    }

    /// Gives a command to a handler of its name and returns the handler's answer, or the
    /// answer recorded for the command if it was answered with success before.
    ///
    /// A command nobody handles, one whose handler left after it was sent it, and one whose
    /// handler has too many waiting are answered with an error code. So is one that was not
    /// answered in time, and one of which the database does not
    /// say whether it was answered before.
    async fn dispatch(&self, request: Request<Command>) -> Result<Response<CommandResponse>, Status> {
        let context = context_of(&request);
        let (metadata, _, command) = request.into_parts();
        let name = command.name.clone();
        let measured = Operation::start(&COMMAND, Arc::<Leaders>::clone(&self.leaders), &context);
        // A handler that comes or goes meanwhile makes the name one that has a handler too.
        let handled = self.handling.bus.handles(&context, &name);
        let response = self.answered(context.clone(), metadata, command).await;
        let code = &response.error_code;
        if handled || self.handling.bus.handles(&context, &name) {
            measured.answered(&name, code);
        } else {
            measured.unhandled(code);
        }
        Ok(Response::new(response))
    }
}

impl Commands {
    /// Returns the answer to `command`, which was sent in `context` by a call with `metadata`,
    /// or that its time is up.
    async fn answered(&self, context: String, metadata: MetadataMap, command: Command) -> CommandResponse {
        let (id, name) = (command.message_identifier.clone(), command.name.clone());
        let timeout = self.settings.timeout;
        // A time beyond what the clock can tell is as good as none.
        let deadline = Instant::now().checked_add(timeout);
        let answer = self.answer(context, metadata, deadline, command);
        let Some(deadline) = deadline else {
            return answer.await;
        };
        tokio::time::timeout_at(deadline, answer).await.unwrap_or_else(|_| {
            failed(
                id,
                COMMAND_EXECUTION_ERROR_CODE,
                format!("the command {name} was not answered within {} ms", timeout.as_millis()),
                &self.handling.node,
            )
        })
    }

    /// Returns the answer to `command` as [`Commands::answered`] does, however long that takes.
    /// It goes to no handler after `deadline`.
    ///
    /// A remembered command goes on if this is dropped, and any other is given up.
    async fn answer(
        &self,
        context: String,
        metadata: MetadataMap,
        deadline: Option<Instant>,
        command: Command,
    ) -> CommandResponse {
        let call = Call::new(metadata, deadline);
        if !self.remembers() || command.message_identifier.is_empty() {
            return self.handling.handled(&context, &call, command).await;
        }
        let id = command.message_identifier.clone();
        let name = command.name.clone();
        let mut answer = match self.under_way_or_started((context, id.clone()), call, command) {
            Ok(answer) => answer,
            Err(other) => return self.handling.another(id, &name, &other),
        };
        let answered = answer.wait_for(Option::is_some).await;
        answered.ok().and_then(|answered| answered.clone()).unwrap_or_else(|| {
            failed(
                id,
                COMMAND_DISPATCH_ERROR_CODE,
                "the command was given up before it was answered".to_owned(),
                &self.handling.node,
            )
        })
    }

    /// Returns where the answer of the command `key` will be. If the command is not under way
    /// on this node, it is started: `command`, sent by `call`.
    ///
    /// # Errors
    ///
    /// Returns the name of the command that is under way under `key` if it is another one.
    fn under_way_or_started(
        &self,
        key: Key,
        call: Call,
        command: Command,
    ) -> Result<watch::Receiver<Option<CommandResponse>>, String> {
        let mut running = self.memory.running.lock().unwrap_or_else(PoisonError::into_inner);
        match running.entry(key.clone()) {
            Entry::Occupied(running) => {
                let UnderWay { name, answer } = running.get();
                if *name == command.name {
                    Ok(answer.clone())
                } else {
                    Err(name.clone())
                }
            }
            Entry::Vacant(free) => {
                let (done, answer) = watch::channel(None);
                free.insert(UnderWay {
                    name: command.name.clone(),
                    answer: answer.clone(),
                });
                let remembered = Remembered {
                    handling: Arc::clone(&self.handling),
                    memory: Arc::clone(&self.memory),
                    call,
                    key,
                };
                // The task ends when the command is answered, which it is at the latest when
                // the node stops: that ends its handler's stream.
                tokio::spawn(remembered.run(command, done).in_current_span());
                Ok(answer)
            }
        }
    }
}

/// A command another node sent to a handler connected to this one, for as long as it is
/// under way here.
struct Visit {
    memory: Arc<Memory>,
    key: Key,
}

impl Visit {
    fn new(memory: &Arc<Memory>, key: Key) -> Self {
        *memory
            .visiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(key.clone())
            .or_default() += 1;
        Self {
            memory: Arc::clone(memory),
            key,
        }
    }
}

impl Drop for Visit {
    fn drop(&mut self) {
        let mut visiting = self.memory.visiting.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(visits) = visiting.get_mut(&self.key) {
            *visits -= 1;
            if *visits == 0 {
                visiting.remove(&self.key);
            }
        }
    }
}

fn outcome_between_nodes(given: Given<Command, CommandResponse>) -> CommandOutcome {
    let handler = |client| between::Handler { client };
    let outcome = match given {
        Given::Over(outcome) => outcome,
        Given::Returned(_) => {
            return CommandOutcome {
                outcome: Some(command_outcome::Outcome::Returned(between::Returned {})),
            };
        }
    };
    CommandOutcome {
        outcome: Some(match outcome {
            Outcome::Answered(response) => command_outcome::Outcome::Answered(response.encode_to_vec()),
            Outcome::Overloaded { client } => command_outcome::Outcome::Overloaded(handler(client)),
            Outcome::Unsent { client } => command_outcome::Outcome::Unsent(handler(client)),
            Outcome::HandlerLost { client } => command_outcome::Outcome::Lost(handler(client)),
            Outcome::NoHandler => command_outcome::Outcome::Lost(handler(String::new())),
        }),
    }
}

#[tonic::async_trait]
impl CommandHandlers for Commands {
    /// Gives a command that another node was sent to the handler that node chose for it.
    ///
    /// A command that is remembered stays with its handler if the other node goes away: its
    /// events must still be named after it, and its answer is recorded here then. A command is
    /// taken back when the handler has no permit for it in the time the call names.
    async fn handle_command(&self, request: Request<CommandCall>) -> Result<Response<CommandOutcome>, Status> {
        let context = context_of(&request);
        let call = request.into_inner();
        let body = Command::decode(call.body.as_slice())
            .map_err(|error| Status::invalid_argument(format!("the command cannot be read: {error}")))?;
        let (id, name) = (call.id.clone(), call.name.clone());
        let command = lamport_gateway::Command {
            id: call.id,
            name: call.name,
            routing_key: None,
            priority: call.priority,
            body,
            sent_by: (call.sent_within_ms > 0)
                .then(|| Instant::now().checked_add(Duration::from_millis(call.sent_within_ms)))
                .flatten(),
        };
        if !self.remembers() || id.is_empty() {
            let given = self.handling.bus.deliver(&context, &call.connection, command).await;
            return Ok(Response::new(outcome_between_nodes(given)));
        }
        let visit = Visit::new(&self.memory, (context, id));
        let bus = Arc::clone(&self.handling.bus);
        let (reply, given) = oneshot::channel();
        // The task ends when the handler answers or its stream ends, as it does when the
        // node stops.
        tokio::spawn(
            async move {
                let given = bus.deliver(&visit.key.0, &call.connection, command).await;
                let success = match &given {
                    Given::Over(Outcome::Answered(response)) if response.error_code.is_empty() => {
                        Some(response.encode_to_vec())
                    }
                    _ => None,
                };
                if reply.send(given).is_err()
                    && let Some(answer) = &success
                {
                    // The other node is gone, and with it whoever would record the answer.
                    visit.memory.recorded_at_last(&visit.key, &name, answer).await;
                }
            }
            .in_current_span(),
        );
        let given = given
            .await
            .unwrap_or(Given::Over(Outcome::HandlerLost { client: String::new() }));
        Ok(Response::new(outcome_between_nodes(given)))
    }
}

fn acknowledged(acknowledgement: InstructionAck) -> CommandProviderInbound {
    CommandProviderInbound {
        request: Some(ToHandler::Ack(acknowledgement)),
        instruction_id: String::new(),
    }
}

/// One handler's stream.
struct Connection {
    handler: Handler<Command, CommandResponse>,
    /// Whether the handler has been named on the bus.
    named: bool,
    names: Names,
    node: Arc<str>,
    replies: mpsc::Sender<Result<CommandProviderInbound, Status>>,
}

impl Connection {
    /// Serves the handler until its stream ends or it stops reading. Dropping the
    /// connection then disconnects it from the bus.
    async fn serve(
        mut self,
        mut instructions: Streaming<CommandProviderOutbound>,
        mut commands: mpsc::UnboundedReceiver<Command>,
    ) {
        loop {
            let reply = tokio::select! {
                instruction = instructions.message() => match instruction {
                    Ok(Some(instruction)) => match self.take(instruction) {
                        Ok(Some(acknowledgement)) => acknowledgement,
                        Ok(None) => continue,
                        Err(refusal) => {
                            let _gone = self.replies.send(Err(refusal)).await;
                            return;
                        }
                    },
                    Ok(None) | Err(_) => return,
                },
                Some(command) = commands.recv() => CommandProviderInbound {
                    request: Some(ToHandler::Command(command)),
                    instruction_id: String::new(),
                },
            };
            if self.replies.send(Ok(reply)).await.is_err() {
                return;
            }
        }
    }

    /// Names the handler on the bus the first time it says who it is.
    fn name(&mut self, client: &str) {
        if !self.named && !client.is_empty() {
            self.handler.name(client);
            self.named = true;
        }
    }

    /// Does what an instruction of the handler asks, and returns the acknowledgement it
    /// asked for by giving the instruction an identifier.
    ///
    /// # Errors
    ///
    /// Returns the refusal of an instruction that asked for no acknowledgement, which ends the
    /// handler's stream: it would not hear otherwise that it gets no commands.
    fn take(&mut self, instruction: CommandProviderOutbound) -> Result<Option<CommandProviderInbound>, Status> {
        let done = match instruction.request {
            Some(FromHandler::Subscribe(subscription)) => self.subscribe(&subscription),
            Some(FromHandler::Unsubscribe(subscription)) => {
                self.names.unsubscribe(&subscription.command);
                self.handler.unsubscribe(&subscription.command);
                Ok(())
            }
            Some(FromHandler::FlowControl(permits)) => self.names.check(&permits.client_id).map(|()| {
                self.name(&permits.client_id);
                self.handler.permit(u64::try_from(permits.permits).unwrap_or(0));
            }),
            Some(FromHandler::CommandResponse(response)) => {
                let id = response.request_identifier.clone();
                self.handler.answer(&id, response);
                Ok(())
            }
            Some(FromHandler::Ack(_)) => Ok(()),
            None => return Ok(unknown_instruction(instruction.instruction_id, &self.node).map(acknowledged)),
        };
        Ok(acknowledgement(instruction.instruction_id, done, &self.node)?.map(acknowledged))
    }

    fn subscribe(&mut self, subscription: &CommandSubscription) -> Result<(), Status> {
        self.names.check(&subscription.client_id)?;
        self.names.check(&subscription.component_name)?;
        self.names.subscribe(&subscription.command)?;
        self.name(&subscription.client_id);
        // A negative load factor asks for nothing the bus knows, so it gets the usual share.
        let load = u32::try_from(subscription.load_factor).unwrap_or(0);
        self.handler.subscribe(&subscription.command, load);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use lamport_gateway::{Elsewhere, Subscription};
    use tonic::metadata::MetadataMap;

    use super::{Bus, Call, Handling, priority, routing_key};
    use crate::proto::compat::COMMAND_HANDLER_LOST_CODE;
    use crate::proto::grpc::command::{Command, CommandResponse};
    use crate::proto::grpc::meta_data_value::Data;
    use crate::proto::grpc::{MetaDataValue, ProcessingInstruction, ProcessingKey};
    use crate::route::Nodes;

    /// A node that knows two handlers of the commands named `place` on a node that is gone. They
    /// ask for so many commands that either is chosen before a handler that is connected here.
    fn beside_a_node_that_is_gone() -> Handling {
        let bus = Arc::new(Bus::new());
        let gone = |client: &str| Elsewhere {
            // Nobody listens there, and the system says so at once.
            endpoint: "http://127.0.0.1:1".to_owned(),
            subscription: Subscription {
                connection: format!("gone-{client}"),
                context: "orders".to_owned(),
                name: "place".to_owned(),
                client: client.to_owned(),
                load: u32::MAX,
            },
        };
        bus.know(vec![gone("handler-1"), gone("handler-2")]);
        Handling {
            bus,
            node: "node".into(),
            nodes: Nodes::new(None, None),
        }
    }

    fn placed(id: &str) -> Command {
        Command {
            message_identifier: id.to_owned(),
            name: "place".to_owned(),
            ..Command::default()
        }
    }

    fn call() -> Call {
        Call::new(MetadataMap::new(), None)
    }

    #[tokio::test]
    async fn a_command_goes_to_another_handler_when_the_node_of_its_own_cannot_be_reached() {
        let handling = beside_a_node_that_is_gone();
        let (handler, mut commands) = handling.bus.connect("orders");
        handler.subscribe("place", 1);
        handler.permit(10);
        tokio::spawn(async move {
            while let Some(command) = commands.recv().await {
                let answer = CommandResponse {
                    request_identifier: command.message_identifier.clone(),
                    ..CommandResponse::default()
                };
                handler.answer(&command.message_identifier, answer);
            }
        });

        for id in ["c-1", "c-2", "c-3"] {
            let answer = handling.handled("orders", &call(), placed(id)).await;
            assert_eq!(answer.error_code, "", "{answer:?}");
            assert_eq!(answer.request_identifier, id);
        }
    }

    #[tokio::test]
    async fn a_command_no_other_handler_can_take_is_answered_as_lost() {
        let handling = beside_a_node_that_is_gone();
        // There are handlers, so it would be wrong to say that there is none.
        let answer = handling.handled("orders", &call(), placed("c-1")).await;
        assert_eq!(answer.error_code, COMMAND_HANDLER_LOST_CODE, "{answer:?}");
    }

    fn with(instructions: Vec<(ProcessingKey, Data)>) -> Command {
        Command {
            processing_instructions: instructions
                .into_iter()
                .map(|(key, data)| ProcessingInstruction {
                    key: key.into(),
                    value: Some(MetaDataValue { data: Some(data) }),
                })
                .collect(),
            ..Command::default()
        }
    }

    #[test]
    fn a_command_is_routed_by_the_key_it_gives_as_text_or_as_a_number() {
        let text = with(vec![(ProcessingKey::RoutingKey, Data::TextValue("order-1".to_owned()))]);
        let number = with(vec![(ProcessingKey::RoutingKey, Data::NumberValue(42))]);
        let neither = with(vec![(ProcessingKey::RoutingKey, Data::BooleanValue(true))]);

        assert_eq!(routing_key(&text).as_deref(), Some("order-1"));
        assert_eq!(routing_key(&number).as_deref(), Some("42"));
        assert_eq!(routing_key(&neither), None);
        assert_eq!(routing_key(&Command::default()), None);
    }

    #[test]
    fn a_command_has_the_priority_it_gives_as_a_number_and_zero_otherwise() {
        let given = with(vec![
            (ProcessingKey::RoutingKey, Data::TextValue("order-1".to_owned())),
            (ProcessingKey::Priority, Data::NumberValue(-3)),
        ]);
        let text = with(vec![(ProcessingKey::Priority, Data::TextValue("high".to_owned()))]);

        assert_eq!(priority(&given), -3);
        assert_eq!(priority(&text), 0);
        assert_eq!(priority(&Command::default()), 0);
    }
}

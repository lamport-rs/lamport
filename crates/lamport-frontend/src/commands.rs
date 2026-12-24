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
//! The handler may be connected to another node. The command is sent there in Lamport's own
//! protocol (`lamport_gateway::proto`), which that node serves here as well, and is under
//! way on both: the events its handler appends are named after it on the handler's node.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use lamport_eventstore::EventStore;
use lamport_gateway::proto::command_handlers_client::CommandHandlersClient;
use lamport_gateway::proto::command_handlers_server::CommandHandlers;
use lamport_gateway::proto::{self as between, CommandCall, CommandOutcome, command_outcome};
use lamport_gateway::{Elsewhere, Handler, Outcome};
use lamport_persistence::CommandRecord;
use prost::Message as _;
use tokio::sync::{mpsc, oneshot, watch};
use tonic::metadata::MetadataMap;
use tonic::transport::ClientTlsConfig;
use tonic::{Extensions, Request, Response, Status, Streaming};
use tracing::Instrument as _;
use uuid::Uuid;

use crate::proto::compat::{
    CLIENT_ID_METADATA_KEY, COMMAND_DISPATCH_ERROR_CODE, COMMAND_HANDLER_LOST_CODE, NO_HANDLER_FOR_COMMAND_CODE,
    NO_HANDLER_FOR_COMMAND_START, UNSUPPORTED_INSTRUCTION_CODE,
};
use crate::proto::grpc::command::command_provider_inbound::Request as ToHandler;
use crate::proto::grpc::command::command_provider_outbound::Request as FromHandler;
use crate::proto::grpc::command::command_service_server::CommandService;
use crate::proto::grpc::command::{Command, CommandProviderInbound, CommandProviderOutbound, CommandResponse};
use crate::proto::grpc::meta_data_value::Data;
use crate::proto::grpc::{ErrorMessage, InstructionAck, ProcessingKey};
use crate::route::{Nodes, passed_on};
use crate::{ReplyStream, context_of, registry, reply_channel};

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

/// How commands are remembered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommandSettings {
    /// How long the answer of a command is kept at least, for the command to be answered
    /// with when it is sent again. With zero, commands are not remembered: each is handled
    /// as often as it is sent.
    pub retention: Duration,
}

impl Default for CommandSettings {
    fn default() -> Self {
        Self {
            retention: Duration::from_hours(24),
        }
    }
}

/// A command as it is remembered: its context and its message identifier.
type Key = (String, String);

/// The remembered commands that are under way on this node, each with where its answer
/// will be.
type Running = Mutex<HashMap<Key, watch::Receiver<Option<CommandResponse>>>>;

/// The commands other nodes sent to handlers connected to this one, each with how many of
/// them are under way.
type Visiting = Mutex<HashMap<Key, usize>>;

/// Largest message of the protocol between nodes. A command a client may send is at most
/// half of it, so one is never too large to be sent on.
pub(crate) const MAX_BETWEEN_NODES: usize = 8 * 1024 * 1024;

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

/// The commands of one node: the bus its handlers are connected to, and the record of the
/// commands that were answered.
#[derive(Debug)]
pub struct Commands {
    handling: Arc<Handling>,
    /// Where the other nodes reach this one.
    endpoint: String,
    events: Arc<EventStore>,
    settings: CommandSettings,
    running: Arc<Running>,
    visiting: Arc<Visiting>,
}

impl Commands {
    /// Creates the command bus of the node `node`, which remembers answered commands in the
    /// database of `events` as `settings` says.
    ///
    /// The other nodes reach this one at `endpoint`, and this one speaks TLS to them with
    /// `internode`, if given.
    #[must_use]
    pub fn new(
        events: Arc<EventStore>,
        node: &str,
        endpoint: String,
        internode: Option<ClientTlsConfig>,
        settings: CommandSettings,
    ) -> Self {
        Self {
            handling: Arc::new(Handling {
                bus: Arc::new(Bus::new()),
                node: Arc::from(node),
                nodes: Nodes::new(internode, None),
            }),
            endpoint,
            events,
            settings,
            running: Arc::default(),
            visiting: Arc::default(),
        }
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
        self.running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains_key(&key)
            || self
                .visiting
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .contains_key(&key)
    }

    /// Keeps the handlers of this node and those of the others known to each other, and
    /// removes old records of commands, until `shutdown` completes.
    pub async fn run(&self, shutdown: impl Future<Output = ()>) {
        let (stop, stopped) = watch::channel(false);
        let stopping = |mut stopped: watch::Receiver<bool>| async move {
            // The sender lives until this function returns.
            let _stopped = stopped.wait_for(|stopped| *stopped).await;
        };
        tokio::join!(
            async {
                shutdown.await;
                stop.send_replace(true);
            },
            registry::follow(
                &self.events,
                &self.handling.node,
                &self.endpoint,
                &self.handling.bus,
                stopping(stopped.clone()),
            ),
            self.prune(stopping(stopped.clone())),
        );
    }

    /// Removes the records of commands that are older than the retention, a bounded number
    /// at a time, until `shutdown` completes.
    ///
    /// Every node does this. Nodes that look at the same time remove different records.
    async fn prune(&self, shutdown: impl Future<Output = ()>) {
        let retention = self.settings.retention;
        if retention.is_zero() {
            return shutdown.await;
        }
        tokio::pin!(shutdown);
        loop {
            let rest = loop {
                match self.events.store().prune_commands(retention, PRUNE_BATCH_ROWS).await {
                    Ok(removed) if removed < PRUNE_BATCH_ROWS.unsigned_abs() => {
                        break PRUNE_INTERVAL.min(retention / 2);
                    }
                    Ok(_) => {}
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
}

impl Handling {
    /// Gives `command` to a handler of its name and returns the handler's answer, or the
    /// answer clients know for a command that no handler answered.
    ///
    /// `metadata` is that of the call that sent the command. It goes with the command to
    /// another node, which looks at who sends it as this one did.
    async fn handled(&self, context: &str, metadata: &MetadataMap, command: Command) -> CommandResponse {
        let (id, name) = (command.message_identifier.clone(), command.name.clone());
        let routed = lamport_gateway::Command {
            id: id.clone(),
            name: name.clone(),
            routing_key: routing_key(&command),
            priority: priority(&command),
            body: command,
        };
        let outcome = self
            .bus
            .dispatch(context, routed, |handler, command| {
                self.sent_on(handler, metadata, command)
            })
            .await;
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
        }
    }

    /// Sends `command` to the node its handler is connected to and returns what became of
    /// it there.
    ///
    /// A call that fails says nothing of how far the command got, so its handler counts as
    /// lost, as one does that left this node. It is not sent again: it may have been
    /// executed.
    async fn sent_on(
        &self,
        handler: Elsewhere,
        metadata: &MetadataMap,
        command: lamport_gateway::Command<Command>,
    ) -> Outcome<CommandResponse> {
        let Elsewhere { endpoint, subscription } = handler;
        let lost = || Outcome::HandlerLost {
            client: subscription.client.clone(),
        };
        let failure = |error: &(dyn std::error::Error + 'static)| {
            tracing::warn!(
                name: "commands.node.unanswered",
                endpoint = endpoint.as_str(),
                error,
                "the node at {{endpoint}} did not answer for its handler",
            );
            self.nodes.disconnect(&endpoint);
            lost()
        };
        let channel = match self.nodes.channel(&endpoint).await {
            Ok(channel) => channel,
            Err(error) => return failure(&error),
        };
        let call = CommandCall {
            connection: subscription.connection.clone(),
            id: command.id,
            name: command.name,
            priority: command.priority,
            body: command.body.encode_to_vec(),
        };
        let call = Request::from_parts(passed_on(metadata), Extensions::default(), call);
        let answered = CommandHandlersClient::new(channel)
            .max_decoding_message_size(MAX_BETWEEN_NODES)
            .handle_command(call)
            .await;
        match answered.map(|outcome| outcome.into_inner().outcome) {
            Ok(Some(command_outcome::Outcome::Answered(response))) => {
                CommandResponse::decode(response.as_slice()).map_or_else(|_| lost(), Outcome::Answered)
            }
            Ok(Some(command_outcome::Outcome::Overloaded(handler))) => Outcome::Overloaded { client: handler.client },
            Ok(Some(command_outcome::Outcome::Lost(_)) | None) => lost(),
            Err(error) => failure(&error),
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
    /// The metadata of the call that sent the command.
    metadata: MetadataMap,
    events: Arc<EventStore>,
    running: Arc<Running>,
    key: Key,
}

impl Remembered {
    /// Answers `command` and tells whoever waits for it.
    async fn run(self, command: Command, done: watch::Sender<Option<CommandResponse>>) {
        let response = self.answer(command).await;
        // Under way no longer, now that its record is written: whoever sends the command
        // from here on finds the record.
        drop(self);
        let _nobody_waits = done.send(Some(response));
    }

    /// Returns the recorded answer of `command`, or has it handled and records the answer
    /// if it reports success.
    ///
    /// A command whose events are stored is done, whatever became of its handler: it is
    /// answered with success, without a result, since none was recorded.
    async fn answer(&self, command: Command) -> CommandResponse {
        let (context, id) = &self.key;
        let store = self.events.store();
        match store.command(context, id).await {
            Ok(Some(CommandRecord::Appended)) => return done_without_result(id),
            Ok(Some(CommandRecord::Answered(recorded))) => {
                return CommandResponse::decode(recorded.as_slice()).unwrap_or_else(|error| {
                    tracing::error!(name: "commands.record.unreadable", context, error = %error, "a command's recorded answer cannot be read");
                    self.unknown(id, "its recorded answer cannot be read")
                });
            }
            Ok(None) => {}
            Err(error) => {
                // Handling it now could handle it a second time.
                tracing::warn!(name: "commands.record.unread", context, error = %error, "cannot tell whether a command was answered before");
                return self.unknown(id, "the database does not say whether it was answered before");
            }
        }
        let name = command.name.clone();
        let response = self.handling.handled(context, &self.metadata, command).await;
        if response.error_code.is_empty() {
            let recorded = store
                .record_command(context, id, &name, &response.encode_to_vec())
                .await;
            if let Err(error) = recorded {
                tracing::warn!(name: "commands.record.unwritten", context, error = %error, "cannot record a command's answer");
            }
        } else if response.error_code == COMMAND_HANDLER_LOST_CODE
            && matches!(store.command(context, id).await, Ok(Some(CommandRecord::Appended)))
        {
            // Its handler stopped after it had appended.
            return done_without_result(id);
        }
        response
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
    fn drop(&mut self) {
        self.running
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
    /// The handler is connected until its stream ends. What it had not answered by then is
    /// answered as lost.
    async fn open_stream(
        &self,
        request: Request<Streaming<CommandProviderOutbound>>,
    ) -> Result<Response<Self::OpenStreamStream>, Status> {
        let context = context_of(&request);
        let client = request
            .metadata()
            .get(CLIENT_ID_METADATA_KEY)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let (handler, commands) = self.handling.bus.connect(&context);
        if let Some(client) = &client {
            handler.name(client);
        }
        let (replies, stream) = reply_channel();
        let connection = Connection {
            handler,
            named: client.is_some(),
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
    /// A command nobody handles, one whose handler left, and one whose handler has too many
    /// waiting are answered with an error code. So is one of which the database does not
    /// say whether it was answered before.
    async fn dispatch(&self, request: Request<Command>) -> Result<Response<CommandResponse>, Status> {
        let context = context_of(&request);
        let (metadata, _, command) = request.into_parts();
        if self.settings.retention.is_zero() || command.message_identifier.is_empty() {
            let response = self.handling.handled(&context, &metadata, command).await;
            return Ok(Response::new(response));
        }
        let id = command.message_identifier.clone();
        let key = (context, id.clone());
        let mut answer = match self
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(key.clone())
        {
            Entry::Occupied(running) => running.get().clone(),
            Entry::Vacant(free) => {
                let (done, answer) = watch::channel(None);
                free.insert(answer.clone());
                let remembered = Remembered {
                    handling: Arc::clone(&self.handling),
                    metadata,
                    events: Arc::clone(&self.events),
                    running: Arc::clone(&self.running),
                    key,
                };
                // The task ends when the command is answered, which it is at the latest
                // when its handler's stream ends, as it does when the node stops.
                tokio::spawn(remembered.run(command, done).in_current_span());
                answer
            }
        };
        let response = match answer.wait_for(Option::is_some).await {
            Ok(answered) => answered.clone(),
            Err(_) => None,
        };
        Ok(Response::new(response.unwrap_or_else(|| {
            failed(
                id,
                COMMAND_DISPATCH_ERROR_CODE,
                "the command was given up before it was answered".to_owned(),
                &self.handling.node,
            )
        })))
    }
}

/// A command another node sent to a handler connected to this one, for as long as it is
/// under way here.
struct Visit {
    visiting: Arc<Visiting>,
    key: Key,
}

impl Visit {
    fn new(visiting: &Arc<Visiting>, key: Key) -> Self {
        *visiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(key.clone())
            .or_default() += 1;
        Self {
            visiting: Arc::clone(visiting),
            key,
        }
    }
}

impl Drop for Visit {
    fn drop(&mut self) {
        let mut visiting = self.visiting.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(visits) = visiting.get_mut(&self.key) {
            *visits -= 1;
            if *visits == 0 {
                visiting.remove(&self.key);
            }
        }
    }
}

fn outcome_between_nodes(outcome: Outcome<CommandResponse>) -> CommandOutcome {
    let handler = |client| between::Handler { client };
    CommandOutcome {
        outcome: Some(match outcome {
            Outcome::Answered(response) => command_outcome::Outcome::Answered(response.encode_to_vec()),
            Outcome::Overloaded { client } => command_outcome::Outcome::Overloaded(handler(client)),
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
    /// events must still be named after it, and its answer is recorded here then.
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
        };
        if !self.remembers() || id.is_empty() {
            let outcome = self.handling.bus.deliver(&context, &call.connection, command).await;
            return Ok(Response::new(outcome_between_nodes(outcome)));
        }
        let visit = Visit::new(&self.visiting, (context, id));
        let (bus, events) = (Arc::clone(&self.handling.bus), Arc::clone(&self.events));
        let (reply, outcome) = oneshot::channel();
        // The task ends when the handler answers or its stream ends, as it does when the
        // node stops.
        tokio::spawn(
            async move {
                let outcome = bus.deliver(&visit.key.0, &call.connection, command).await;
                let Err(Outcome::Answered(response)) = reply.send(outcome) else {
                    return;
                };
                // The other node is gone, and with it whoever would record the answer.
                let (context, id) = &visit.key;
                if response.error_code.is_empty()
                    && let Err(error) = events
                        .store()
                        .record_command(context, id, &name, &response.encode_to_vec())
                        .await
                {
                    tracing::warn!(name: "commands.record.unwritten", context, error = %error, "cannot record a command's answer");
                }
            }
            .in_current_span(),
        );
        let outcome = outcome.await.unwrap_or(Outcome::HandlerLost { client: String::new() });
        Ok(Response::new(outcome_between_nodes(outcome)))
    }
}

/// One handler's stream.
struct Connection {
    handler: Handler<Command, CommandResponse>,
    /// Whether the handler has been named on the bus.
    named: bool,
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
                        Some(acknowledgement) => acknowledgement,
                        None => continue,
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
    fn take(&mut self, instruction: CommandProviderOutbound) -> Option<CommandProviderInbound> {
        let known = match instruction.request {
            Some(FromHandler::Subscribe(subscription)) => {
                self.name(&subscription.client_id);
                // A negative load factor asks for nothing the bus knows, so it gets the usual share.
                let load = u32::try_from(subscription.load_factor).unwrap_or(0);
                self.handler.subscribe(&subscription.command, load);
                true
            }
            Some(FromHandler::Unsubscribe(subscription)) => {
                self.handler.unsubscribe(&subscription.command);
                true
            }
            Some(FromHandler::FlowControl(permits)) => {
                self.name(&permits.client_id);
                self.handler.permit(u64::try_from(permits.permits).unwrap_or(0));
                true
            }
            Some(FromHandler::CommandResponse(response)) => {
                let id = response.request_identifier.clone();
                self.handler.answer(&id, response);
                true
            }
            Some(FromHandler::Ack(_)) => true,
            None => false,
        };
        if instruction.instruction_id.is_empty() {
            return None;
        }
        let error = (!known).then(|| ErrorMessage {
            message: "the instruction is none this server knows".to_owned(),
            location: self.node.to_string(),
            details: Vec::new(),
            error_code: UNSUPPORTED_INSTRUCTION_CODE.to_owned(),
        });
        Some(CommandProviderInbound {
            request: Some(ToHandler::Ack(InstructionAck {
                instruction_id: instruction.instruction_id,
                success: known,
                error,
            })),
            instruction_id: String::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{priority, routing_key};
    use crate::proto::grpc::command::Command;
    use crate::proto::grpc::meta_data_value::Data;
    use crate::proto::grpc::{MetaDataValue, ProcessingInstruction, ProcessingKey};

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

//! The command service: handlers subscribe on a stream, and a dispatched command reaches
//! one of them through this node's command bus and is answered through it.
//!
//! The bus decides who handles a command and when it is sent. This module translates: a
//! handler's instructions into calls on the bus, and what the bus made of a command into
//! the answer Axon Server's clients know for it. A command that could not be handled is
//! answered, with an error code, and never refused: senders tell the two apart.

use std::sync::Arc;

use lamport_gateway::{Handler, Outcome};
use tokio::sync::mpsc;
use tonic::{Request, Response, Status, Streaming};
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
use crate::{ReplyStream, context_of, reply_channel};

/// This node's command bus, for the commands and answers of Axon Server's protocol.
pub(crate) type Bus = lamport_gateway::Commands<Command, CommandResponse>;

/// The command service of one node.
pub(crate) struct Commands {
    bus: Arc<Bus>,
    /// The name of this node, which the answers it makes itself say they come from.
    node: Arc<str>,
}

impl Commands {
    pub(crate) fn new(bus: Arc<Bus>, node: &str) -> Self {
        Self {
            bus,
            node: Arc::from(node),
        }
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
        let (handler, commands) = self.bus.connect(&context);
        if let Some(client) = &client {
            handler.name(client);
        }
        let (replies, stream) = reply_channel();
        let connection = Connection {
            handler,
            named: client.is_some(),
            node: Arc::clone(&self.node),
            replies,
        };
        // The task ends with the handler's stream, which a node that stops closes.
        tokio::spawn(connection.serve(request.into_inner(), commands));
        Ok(Response::new(stream))
    }

    /// Gives a command to a handler of its name and returns the handler's answer.
    ///
    /// A command nobody handles, one whose handler left, and one whose handler has too many
    /// waiting are answered with an error code.
    async fn dispatch(&self, request: Request<Command>) -> Result<Response<CommandResponse>, Status> {
        let context = context_of(&request);
        let command = request.into_inner();
        let (id, name) = (command.message_identifier.clone(), command.name.clone());
        let routed = lamport_gateway::Command {
            id: id.clone(),
            name: name.clone(),
            routing_key: routing_key(&command),
            priority: priority(&command),
            body: command,
        };
        let response = match self.bus.dispatch(&context, routed).await {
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
        };
        Ok(Response::new(response))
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

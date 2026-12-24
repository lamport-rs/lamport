//! The command bus on one node: handlers subscribe on a stream and say how many commands
//! they take, and a dispatched command reaches one of them and is answered through the
//! server. Every test asserts what Axon Server answers, as the probe's `commands` scenario
//! recorded it; run them against Axon Server with `LAMPORT_TEST_SERVER`.
//!
//! The connector's `CommandChannelIntegrationTest` runs unchanged in the connector harness.
//! Its scenarios that a server can be seen to take part in are named here.

use lamport_tests as common;

use std::collections::BTreeMap;
use std::time::Duration;

use common::{ContextChannel, QUIET, Subscription, Target, subscribe};
use lamport_frontend::proto::grpc::command::command_provider_inbound::Request as Inbound;
use lamport_frontend::proto::grpc::command::command_provider_outbound::Request as Outbound;
use lamport_frontend::proto::grpc::command::command_service_client::CommandServiceClient;
use lamport_frontend::proto::grpc::command::{
    Command, CommandProviderInbound, CommandProviderOutbound, CommandResponse, CommandSubscription,
};
use lamport_frontend::proto::grpc::meta_data_value::Data;
use lamport_frontend::proto::grpc::{
    ErrorMessage, FlowControl, InstructionAck, MetaDataValue, ProcessingInstruction, ProcessingKey, SerializedObject,
};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Response, Status};

/// How long a server gets to take in a subscription that it was not asked to acknowledge,
/// or a handler's departure.
const SETTLE: Duration = Duration::from_millis(300);

/// Error code of a command nobody handles.
const NO_HANDLER: &str = "AXONIQ-4000";

/// Error code of a command whose handler left before answering.
const HANDLER_LOST: &str = "AXONIQ-4001";

/// Error code a handler reports for a command it could not execute.
const EXECUTION_ERROR: &str = "AXONIQ-4002";

/// Error code of an instruction the server does not know.
const UNSUPPORTED_INSTRUCTION: &str = "AXONIQ-1002";

/// A command handler's stream as a test drives it.
struct Handler {
    client: String,
    inbound: Subscription<CommandProviderInbound>,
    requests: Option<mpsc::Sender<CommandProviderOutbound>>,
    instructions: u32,
}

impl Handler {
    /// Opens the command stream of the application instance `client`.
    fn connect(channel: ContextChannel, client: &str) -> Self {
        let (requests, outbound) = mpsc::channel(64);
        let inbound = subscribe(async move {
            CommandServiceClient::new(channel)
                .open_stream(ReceiverStream::new(outbound))
                .await
        });
        Self {
            client: client.to_owned(),
            inbound,
            requests: Some(requests),
            instructions: 0,
        }
    }

    async fn send(&self, request: Option<Outbound>, instruction_id: &str) {
        let message = CommandProviderOutbound {
            request,
            instruction_id: instruction_id.to_owned(),
        };
        self.requests
            .as_ref()
            .expect("the handler has not hung up")
            .send(message)
            .await
            .expect("the stream is open");
    }

    fn subscription(&self, command: &str, load_factor: i32) -> CommandSubscription {
        CommandSubscription {
            message_id: format!("subscription-{}-{command}", self.client),
            command: command.to_owned(),
            component_name: "tests".to_owned(),
            client_id: self.client.clone(),
            load_factor,
        }
    }

    /// Sends `request` under a new instruction identifier and returns its acknowledgement.
    async fn acknowledged(&mut self, request: Option<Outbound>) -> InstructionAck {
        self.instructions += 1;
        let instruction_id = format!("{}-instruction-{}", self.client, self.instructions);
        self.send(request, &instruction_id).await;
        loop {
            if let Some(Inbound::Ack(ack)) = self.inbound.next().await.request {
                assert_eq!(ack.instruction_id, instruction_id);
                return ack;
            }
        }
    }

    /// Subscribes to `command` and waits for the acknowledgement.
    async fn subscribe(&mut self, command: &str) {
        let subscription = self.subscription(command, 100);
        let ack = self.acknowledged(Some(Outbound::Subscribe(subscription))).await;
        assert!(ack.success, "{ack:?}");
    }

    /// Unsubscribes from `command` and waits for the acknowledgement.
    async fn unsubscribe(&mut self, command: &str) {
        let subscription = self.subscription(command, 0);
        let ack = self.acknowledged(Some(Outbound::Unsubscribe(subscription))).await;
        assert!(ack.success, "{ack:?}");
    }

    /// Lets the server send `permits` more commands.
    async fn permit(&self, permits: i64) {
        let permits = FlowControl {
            client_id: self.client.clone(),
            permits,
        };
        self.send(Some(Outbound::FlowControl(permits)), "").await;
    }

    /// Returns the next command the server sends.
    async fn command(&mut self) -> Command {
        loop {
            if let Some(Inbound::Command(command)) = self.inbound.next().await.request {
                return command;
            }
        }
    }

    /// Returns the command the server sends within the quiet period, if it sends one.
    async fn command_soon(&mut self) -> Option<Command> {
        loop {
            if let Some(Inbound::Command(command)) = self.inbound.next_within(QUIET).await?.request {
                return Some(command);
            }
        }
    }

    async fn respond(&self, response: CommandResponse) {
        self.send(Some(Outbound::CommandResponse(response)), "").await;
    }

    /// Answers `command` with a result that names this handler.
    async fn answer(&self, command: &Command) {
        self.respond(CommandResponse {
            message_identifier: format!("answer-to-{}", command.message_identifier),
            payload: Some(payload(&self.client)),
            request_identifier: command.message_identifier.clone(),
            ..CommandResponse::default()
        })
        .await;
    }

    /// Closes the stream from the handler's side.
    fn hang_up(&mut self) {
        self.requests = None;
    }
}

fn payload(text: &str) -> SerializedObject {
    SerializedObject {
        r#type: "string".to_owned(),
        revision: String::new(),
        data: text.as_bytes().to_vec(),
    }
}

fn text_of(payload: Option<&SerializedObject>) -> String {
    String::from_utf8(payload.expect("a payload").data.clone()).expect("text")
}

fn command(id: &str, name: &str) -> Command {
    Command {
        message_identifier: id.to_owned(),
        name: name.to_owned(),
        timestamp: 1_700_000_000_000,
        payload: Some(payload(id)),
        client_id: "sender".to_owned(),
        component_name: "tests".to_owned(),
        ..Command::default()
    }
}

fn instruction(key: ProcessingKey, data: Data) -> ProcessingInstruction {
    ProcessingInstruction {
        key: key.into(),
        value: Some(MetaDataValue { data: Some(data) }),
    }
}

fn routed(id: &str, name: &str, key: &str) -> Command {
    Command {
        processing_instructions: vec![instruction(ProcessingKey::RoutingKey, Data::TextValue(key.to_owned()))],
        ..command(id, name)
    }
}

fn prioritized(id: &str, name: &str, priority: i64) -> Command {
    Command {
        processing_instructions: vec![instruction(ProcessingKey::Priority, Data::NumberValue(priority))],
        ..command(id, name)
    }
}

/// Dispatches `command` and returns its answer.
async fn dispatch(channel: &ContextChannel, command: Command) -> CommandResponse {
    tokio::time::timeout(
        common::EVENTUALLY,
        CommandServiceClient::new(channel.clone()).dispatch(command),
    )
    .await
    .expect("the command is answered in time")
    .expect("a dispatched command is answered, never refused")
    .into_inner()
}

/// Dispatches `command` without waiting for its answer.
fn start(channel: &ContextChannel, command: Command) -> JoinHandle<Result<Response<CommandResponse>, Status>> {
    let mut client = CommandServiceClient::new(channel.clone());
    tokio::spawn(async move { client.dispatch(command).await })
}

/// Returns the answer of a dispatch that was started earlier.
async fn answer_of(dispatch: JoinHandle<Result<Response<CommandResponse>, Status>>) -> CommandResponse {
    tokio::time::timeout(common::EVENTUALLY, dispatch)
        .await
        .expect("the command is answered in time")
        .expect("the dispatch was not aborted")
        .expect("a dispatched command is answered, never refused")
        .into_inner()
}

/// Asserts that `response` says nobody handles the command `id` named `name`.
fn assert_no_handler(response: &CommandResponse, id: &str, name: &str) {
    assert_eq!(response.error_code, NO_HANDLER, "{response:?}");
    let error = response.error_message.as_ref().expect("an error message");
    // The connector's tests compare this text.
    assert_eq!(error.message, format!("No Handler for command: {name}"));
    assert_eq!(response.request_identifier, id);
    assert!(
        !response.message_identifier.is_empty(),
        "the answer is a message of its own"
    );
    assert!(response.payload.is_none());
}

#[tokio::test]
async fn a_command_nobody_handles_is_answered_with_no_handler() {
    let target = Target::start().await;
    let channel = target.channel().await;

    let response = dispatch(&channel, command("c-1", "commands.nobody")).await;

    assert_no_handler(&response, "c-1", "commands.nobody");
}

#[tokio::test]
async fn a_handler_receives_the_command_as_it_was_sent_and_its_answer_reaches_the_sender() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::connect(channel.clone(), "handler-1");
    handler.permit(10).await;
    handler.subscribe("commands.whole").await;
    let mut sent = routed("c-1", "commands.whole", "key-1");
    sent.processing_instructions
        .push(instruction(ProcessingKey::Priority, Data::NumberValue(7)));
    sent.meta_data.insert(
        "trace".to_owned(),
        MetaDataValue {
            data: Some(Data::TextValue("t-1".to_owned())),
        },
    );

    let pending = start(&channel, sent.clone());
    let received = handler.command().await;
    handler.answer(&received).await;
    let response = answer_of(pending).await;

    assert_eq!(received, sent);
    assert_eq!(
        response,
        CommandResponse {
            message_identifier: "answer-to-c-1".to_owned(),
            payload: Some(payload("handler-1")),
            request_identifier: "c-1".to_owned(),
            ..CommandResponse::default()
        }
    );
}

#[tokio::test]
async fn an_error_of_the_handler_reaches_the_sender_unchanged() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::connect(channel.clone(), "handler-1");
    handler.permit(10).await;
    handler.subscribe("commands.refused").await;
    let refusal = CommandResponse {
        message_identifier: "refusal-1".to_owned(),
        error_code: EXECUTION_ERROR.to_owned(),
        error_message: Some(ErrorMessage {
            message: "the handler refuses".to_owned(),
            location: "handler-1".to_owned(),
            details: vec!["a detail".to_owned()],
            error_code: EXECUTION_ERROR.to_owned(),
        }),
        request_identifier: "c-1".to_owned(),
        ..CommandResponse::default()
    };

    let pending = start(&channel, command("c-1", "commands.refused"));
    handler.command().await;
    handler.respond(refusal.clone()).await;

    assert_eq!(answer_of(pending).await, refusal);
}

#[tokio::test]
async fn instructions_are_acknowledged_when_they_carry_an_identifier() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::connect(channel.clone(), "handler-1");
    handler.permit(10).await;

    // Subscribing twice, unsubscribing from what was never subscribed to, and an answer to
    // a command nobody sent are all acknowledged as done.
    handler.subscribe("commands.acknowledged").await;
    handler.subscribe("commands.acknowledged").await;
    handler.unsubscribe("commands.never").await;
    let stray = CommandResponse {
        request_identifier: "nobody-sent-this".to_owned(),
        ..CommandResponse::default()
    };
    let ack = handler.acknowledged(Some(Outbound::CommandResponse(stray))).await;
    assert!(ack.success, "{ack:?}");

    // An instruction that is none is refused.
    let ack = handler.acknowledged(None).await;
    assert!(!ack.success, "{ack:?}");
    assert_eq!(ack.error.expect("an error").error_code, UNSUPPORTED_INSTRUCTION);

    // Without an identifier a subscription is taken in and not acknowledged, and the
    // handler subscribed twice gets a command once.
    let quiet = handler.subscription("commands.quiet", 100);
    handler.send(Some(Outbound::Subscribe(quiet)), "").await;
    tokio::time::sleep(SETTLE).await;
    let pending = start(&channel, command("c-quiet", "commands.quiet"));
    let received = handler.command().await;
    assert_eq!(received.message_identifier, "c-quiet");
    handler.answer(&received).await;
    answer_of(pending).await;
    let pending = start(&channel, command("c-once", "commands.acknowledged"));
    let received = handler.command().await;
    handler.answer(&received).await;
    answer_of(pending).await;
    assert_eq!(handler.command_soon().await, None);
}

#[tokio::test]
async fn a_command_waits_until_its_handler_gives_a_permit() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::connect(channel.clone(), "handler-1");
    handler.subscribe("commands.metered").await;

    // No permits yet: the command waits.
    let first = start(&channel, command("c-1", "commands.metered"));
    assert_eq!(handler.command_soon().await, None);

    // Two permits let two commands through, and the third waits for the next.
    handler.permit(2).await;
    let second = start(&channel, command("c-2", "commands.metered"));
    let received = [handler.command().await, handler.command().await];
    assert_eq!(received[0].message_identifier, "c-1");
    assert_eq!(received[1].message_identifier, "c-2");
    let third = start(&channel, command("c-3", "commands.metered"));
    assert_eq!(handler.command_soon().await, None);
    handler.permit(1).await;
    let last = handler.command().await;
    assert_eq!(last.message_identifier, "c-3");

    for command in received.iter().chain([&last]) {
        handler.answer(command).await;
    }
    for pending in [first, second, third] {
        assert_eq!(answer_of(pending).await.error_code, "");
    }
}

/// Connector scenarios: `CommandChannelIntegrationTest#testUnsubscribedHandlersDoesNotReceiveCommands`
/// and `#unsubscribingHandlerReturnsUnknownHandlerForCommand`.
#[tokio::test]
async fn a_handler_that_unsubscribed_receives_no_commands() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::connect(channel.clone(), "handler-1");
    handler.permit(10).await;
    handler.subscribe("commands.left").await;
    let pending = start(&channel, command("c-before", "commands.left"));
    let received = handler.command().await;
    handler.answer(&received).await;
    let before = answer_of(pending).await;
    assert_eq!(before.error_code, "");
    assert_eq!(before.error_message, None);

    handler.unsubscribe("commands.left").await;
    let after = dispatch(&channel, command("c-after", "commands.left")).await;

    assert_no_handler(&after, "c-after", "commands.left");
    assert_eq!(handler.command_soon().await, None);
}

#[tokio::test]
async fn commands_with_one_routing_key_reach_one_handler() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handlers = [
        Handler::connect(channel.clone(), "handler-1"),
        Handler::connect(channel.clone(), "handler-2"),
    ];
    for handler in &mut handlers {
        handler.permit(100).await;
        handler.subscribe("commands.shared").await;
    }

    // Each key is sent three times, and each answer names the handler.
    let mut handled_by: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for round in 0..3 {
        for key in 0..16 {
            let key = format!("key-{key}");
            let pending = start(&channel, routed(&format!("c-{round}-{key}"), "commands.shared", &key));
            let response = loop {
                for handler in &mut handlers {
                    if let Some(command) = handler.inbound.next_within(Duration::from_millis(20)).await
                        && let Some(Inbound::Command(command)) = command.request
                    {
                        handler.answer(&command).await;
                    }
                }
                if pending.is_finished() {
                    break answer_of(pending).await;
                }
            };
            handled_by
                .entry(key)
                .or_default()
                .push(text_of(response.payload.as_ref()));
        }
    }

    for (key, handlers) in &handled_by {
        assert!(
            handlers.iter().all(|handler| handler == &handlers[0]),
            "{key} went to {handlers:?}"
        );
    }
    let first_handler = handled_by
        .values()
        .filter(|handlers| handlers[0] == "handler-1")
        .count();
    assert!(
        (1..16).contains(&first_handler),
        "16 keys are shared by both handlers, and handler-1 got {first_handler}"
    );
}

#[tokio::test]
async fn waiting_commands_are_delivered_by_priority_and_then_in_order() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::connect(channel.clone(), "handler-1");
    handler.subscribe("commands.ordered").await;
    let mut pending = Vec::new();
    for (id, priority) in [("c-low", -5), ("c-high", 10), ("c-middle", 0), ("c-high-later", 10)] {
        pending.push(start(&channel, prioritized(id, "commands.ordered", priority)));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    handler.permit(10).await;
    let mut order = Vec::new();
    for _ in 0..4 {
        let command = handler.command().await;
        handler.answer(&command).await;
        order.push(command.message_identifier);
    }

    assert_eq!(order, ["c-high", "c-high-later", "c-middle", "c-low"]);
    for pending in pending {
        answer_of(pending).await;
    }
}

#[tokio::test]
async fn a_handler_that_leaves_fails_the_commands_it_had_not_answered() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::connect(channel.clone(), "handler-1");
    handler.subscribe("commands.orphaned").await;
    handler.permit(1).await;
    let delivered = start(&channel, command("c-delivered", "commands.orphaned"));
    handler.command().await;
    let waiting = start(&channel, command("c-waiting", "commands.orphaned"));
    tokio::time::sleep(SETTLE).await;

    handler.hang_up();

    for (pending, id) in [(delivered, "c-delivered"), (waiting, "c-waiting")] {
        let response = answer_of(pending).await;
        assert_eq!(response.error_code, HANDLER_LOST, "{response:?}");
        assert_eq!(response.request_identifier, id);
        assert!(response.error_message.is_some());
    }
    tokio::time::sleep(SETTLE).await;
    let response = dispatch(&channel, command("c-late", "commands.orphaned")).await;
    assert_no_handler(&response, "c-late", "commands.orphaned");
}

/// Connector scenario: `CommandChannelIntegrationTest#testSubscribedHandlersReconnectAfterConnectionFailure`.
#[tokio::test]
async fn a_handler_that_connects_again_is_served_again() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::connect(channel.clone(), "handler-1");
    handler.permit(10).await;
    handler.subscribe("commands.again").await;
    handler.hang_up();
    tokio::time::sleep(SETTLE).await;

    let mut handler = Handler::connect(channel.clone(), "handler-1");
    handler.permit(10).await;
    handler.subscribe("commands.again").await;
    let pending = start(&channel, command("c-1", "commands.again"));
    let received = handler.command().await;
    handler.answer(&received).await;

    assert_eq!(answer_of(pending).await.error_code, "");
}

/// Connector scenarios: `CommandChannelIntegrationTest#testReconnectWaitsForCommandsInTransitToFinish`
/// and `#testDisconnectFinishesCommandsInTransit`.
#[tokio::test]
async fn a_handler_that_unsubscribes_still_answers_the_commands_it_holds() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::connect(channel.clone(), "handler-1");
    handler.permit(100).await;
    handler.subscribe("commands.in_transit").await;
    let pending: Vec<_> = (0..10)
        .map(|number| start(&channel, command(&format!("c-{number}"), "commands.in_transit")))
        .collect();
    let mut held = Vec::new();
    for _ in 0..10 {
        held.push(handler.command().await);
    }

    handler.unsubscribe("commands.in_transit").await;
    for command in &held {
        handler.answer(command).await;
    }

    for pending in pending {
        let response = answer_of(pending).await;
        assert_eq!(response.error_code, "", "{response:?}");
    }
    handler.hang_up();
}

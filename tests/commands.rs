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

use common::{ContextChannel, Fixture, Proxy, QUIET, Subscription, Target, subscribe};
use lamport_frontend::proto::COMMAND_ID_METADATA_KEY;
use lamport_frontend::proto::grpc::command::command_provider_inbound::Request as Inbound;
use lamport_frontend::proto::grpc::command::command_provider_outbound::Request as Outbound;
use lamport_frontend::proto::grpc::command::command_service_client::CommandServiceClient;
use lamport_frontend::proto::grpc::command::{
    Command, CommandProviderInbound, CommandProviderOutbound, CommandResponse, CommandSubscription,
};
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::{
    AppendEventsRequest, AppendEventsResponse, Event as TaggedBody, GetHeadRequest, TaggedEvent,
};
use lamport_frontend::proto::grpc::meta_data_value::Data;
use lamport_frontend::proto::grpc::{
    ErrorMessage, FlowControl, InstructionAck, MetaDataValue, ProcessingInstruction, ProcessingKey, SerializedObject,
};
use lamport_server::Access;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataValue;
use tonic::{Code, Request, Response, Status};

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

    /// Returns the next command the server sends, however long it takes.
    async fn command_or_wait(&mut self) -> Command {
        loop {
            if let Some(command) = self.command_soon().await {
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

/// Sends 500 commands named `name` over one connection, has `handler` receive all of them
/// before it answers any, and checks that each is answered.
async fn have_many_under_way(sending: &ContextChannel, handler: &mut Handler, name: &str) {
    handler.permit(1_000).await;
    let sent: Vec<_> = (0..500)
        .map(|index| start(sending, command(&format!("many-{index}"), name)))
        .collect();
    let mut received = Vec::new();
    while received.len() < sent.len() {
        let next = tokio::time::timeout(common::EVENTUALLY, handler.command_or_wait()).await;
        received.push(next.unwrap_or_else(|_| panic!("only {} commands are under way", received.len())));
    }
    for command in &received {
        handler.answer(command).await;
    }
    for pending in sent {
        assert_eq!(answer_of(pending).await.error_code, "");
    }
}

#[tokio::test]
async fn hundreds_of_commands_of_one_connection_are_under_way_at_once() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::connect(channel.clone(), "handler-1");
    handler.subscribe("commands.many").await;

    have_many_under_way(&channel, &mut handler, "commands.many").await;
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

// ---- Commands that are remembered -------------------------------------------------------
//
// What follows is Lamport's own: Axon Server runs a command as often as it is sent. A
// command that was answered with success is not handled again when it is sent again under
// its identifier; it is answered as the first time.

/// A handler of `name` on `channel` that takes ten commands.
async fn handler_of(channel: &ContextChannel, name: &str) -> Handler {
    let mut handler = Handler::connect(channel.clone(), "handler-1");
    handler.permit(10).await;
    handler.subscribe(name).await;
    handler
}

#[tokio::test]
async fn a_command_sent_again_is_answered_as_the_first_time_and_not_handled_again() {
    let target = Target::start().await;
    if !target.in_process() {
        return;
    }
    let channel = target.channel().await;
    let mut handler = handler_of(&channel, "commands.remembered").await;
    let pending = start(&channel, command("c-1", "commands.remembered"));
    let received = handler.command().await;
    handler.answer(&received).await;
    let first = answer_of(pending).await;

    let again = start(&channel, command("c-1", "commands.remembered"));
    assert_eq!(handler.command_soon().await, None);
    assert_eq!(answer_of(again).await, first);
    assert_eq!(text_of(first.payload.as_ref()), "handler-1");

    // The answer is the record's, so it needs no handler, and another command does.
    handler.hang_up();
    tokio::time::sleep(SETTLE).await;
    assert_eq!(dispatch(&channel, command("c-1", "commands.remembered")).await, first);
    let other = dispatch(&channel, command("c-2", "commands.remembered")).await;
    assert_no_handler(&other, "c-2", "commands.remembered");
}

#[tokio::test]
async fn a_command_that_failed_is_handled_again_when_it_is_sent_again() {
    let target = Target::start().await;
    if !target.in_process() {
        return;
    }
    let channel = target.channel().await;

    // Nobody handles it, its handler refuses it, its handler leaves: each time it changed
    // nothing, and the next time it is run.
    let unhandled = dispatch(&channel, command("c-1", "commands.retried")).await;
    assert_no_handler(&unhandled, "c-1", "commands.retried");
    let mut handler = handler_of(&channel, "commands.retried").await;
    let pending = start(&channel, command("c-1", "commands.retried"));
    handler.command().await;
    handler
        .respond(CommandResponse {
            message_identifier: "refusal-1".to_owned(),
            error_code: EXECUTION_ERROR.to_owned(),
            request_identifier: "c-1".to_owned(),
            ..CommandResponse::default()
        })
        .await;
    assert_eq!(answer_of(pending).await.error_code, EXECUTION_ERROR);
    let pending = start(&channel, command("c-1", "commands.retried"));
    handler.command().await;
    handler.hang_up();
    assert_eq!(answer_of(pending).await.error_code, HANDLER_LOST);

    let mut handler = handler_of(&channel, "commands.retried").await;
    let pending = start(&channel, command("c-1", "commands.retried"));
    let received = handler.command().await;
    handler.answer(&received).await;
    let succeeded = answer_of(pending).await;
    assert_eq!(succeeded.error_code, "");

    let again = start(&channel, command("c-1", "commands.retried"));
    assert_eq!(handler.command_soon().await, None);
    assert_eq!(answer_of(again).await, succeeded);
}

#[tokio::test]
async fn a_command_sent_again_while_it_runs_waits_for_the_same_answer() {
    let target = Target::start().await;
    if !target.in_process() {
        return;
    }
    let channel = target.channel().await;
    let mut handler = handler_of(&channel, "commands.joined").await;
    let first = start(&channel, command("c-1", "commands.joined"));
    let received = handler.command().await;

    let second = start(&channel, command("c-1", "commands.joined"));
    assert_eq!(handler.command_soon().await, None);
    handler.answer(&received).await;

    let first = answer_of(first).await;
    assert_eq!(first.error_code, "");
    assert_eq!(answer_of(second).await, first);
}

#[tokio::test]
async fn the_answer_a_sender_did_not_wait_for_is_there_when_it_sends_the_command_again() {
    let target = Target::start().await;
    if !target.in_process() {
        return;
    }
    let channel = target.channel().await;
    let mut handler = handler_of(&channel, "commands.abandoned").await;
    let impatient = start(&channel, command("c-1", "commands.abandoned"));
    let received = handler.command().await;
    impatient.abort();
    tokio::time::sleep(SETTLE).await;

    handler.answer(&received).await;
    let again = start(&channel, command("c-1", "commands.abandoned"));

    assert_eq!(handler.command_soon().await, None);
    let answer = answer_of(again).await;
    assert_eq!(answer.message_identifier, "answer-to-c-1");
    assert_eq!(text_of(answer.payload.as_ref()), "handler-1");
}

/// Starts a server that keeps the answer of a command for `retention`, with a handler of
/// `name` connected to it.
async fn remembering_for(retention: Duration, name: &str) -> (Fixture, ContextChannel, Handler) {
    let mut fixture = Fixture::without_servers("node", Access::open()).await;
    fixture.remember_commands_for(retention);
    fixture.add_server().await;
    let channel = fixture.context("default").await;
    let handler = handler_of(&channel, name).await;
    (fixture, channel, handler)
}

/// Dispatches the command `id` named `name`, has `handler` answer it, and returns the answer.
async fn handled_by(handler: &mut Handler, channel: &ContextChannel, id: &str, name: &str) -> CommandResponse {
    let pending = start(channel, command(id, name));
    let received = handler.command().await;
    handler.answer(&received).await;
    answer_of(pending).await
}

#[tokio::test]
async fn a_command_is_handled_again_once_its_answer_is_older_than_the_retention() {
    let retention = Duration::from_millis(200);
    let (_fixture, channel, mut handler) = remembering_for(retention, "commands.forgotten").await;
    let first = handled_by(&mut handler, &channel, "c-1", "commands.forgotten").await;
    assert_eq!(dispatch(&channel, command("c-1", "commands.forgotten")).await, first);

    // The node looks for old records twice in a retention.
    tokio::time::sleep(retention * 4).await;

    let pending = start(&channel, command("c-1", "commands.forgotten"));
    let received = handler.command_soon().await.expect("the command is handled again");
    handler.answer(&received).await;
    assert_eq!(answer_of(pending).await, first);
}

#[tokio::test]
async fn commands_are_handled_as_often_as_they_are_sent_where_none_is_remembered() {
    let (_fixture, channel, mut handler) = remembering_for(Duration::ZERO, "commands.repeated").await;
    let first = handled_by(&mut handler, &channel, "c-1", "commands.repeated").await;

    let pending = start(&channel, command("c-1", "commands.repeated"));
    let received = handler.command_soon().await.expect("the command is handled again");
    handler.answer(&received).await;
    assert_eq!(answer_of(pending).await, first);
}

// ---- Commands whose events are appended once --------------------------------------------
//
// The append a handler makes while it handles a command belongs to that command, and
// records it in the transaction that stores the events. Axon Framework 5 says which command
// that is in every event it publishes, as the event's cause.

/// Appends one event named `name`, caused by the message `cause` as Axon Framework says
/// it, and naming the command `header` in Lamport's own request metadata if given.
async fn append(
    channel: &ContextChannel,
    name: &str,
    cause: Option<&str>,
    header: Option<&str>,
) -> Result<AppendEventsResponse, Status> {
    let event = TaggedEvent {
        event: Some(TaggedBody {
            identifier: format!("event-{name}"),
            timestamp: 1_700_000_000_000,
            name: name.to_owned(),
            version: "1".to_owned(),
            payload: name.as_bytes().to_vec(),
            metadata: cause
                .map(|cause| ("causationId".to_owned(), cause.to_owned()))
                .into_iter()
                .collect(),
        }),
        tag: Vec::new(),
    };
    let part = AppendEventsRequest {
        condition: None,
        event: vec![event],
    };
    let mut call = Request::new(tokio_stream::iter(vec![part]));
    if let Some(command) = header {
        call.metadata_mut().insert(
            COMMAND_ID_METADATA_KEY,
            MetadataValue::try_from(command).expect("a header value"),
        );
    }
    DcbEventStoreClient::new(channel.clone())
        .append(call)
        .await
        .map(Response::into_inner)
}

/// Returns the number of events the context holds.
async fn events_stored(channel: &ContextChannel) -> i64 {
    DcbEventStoreClient::new(channel.clone())
        .get_head(GetHeadRequest {})
        .await
        .expect("the head is read")
        .into_inner()
        .sequence
}

/// Asserts that `response` reports the success of the command `id` without a result: what
/// a command is answered with whose events are stored and whose handler never answered.
fn assert_done_without_result(response: &CommandResponse, id: &str) {
    assert_eq!(response.error_code, "", "{response:?}");
    assert_eq!(response.request_identifier, id);
    assert!(response.payload.is_none(), "{response:?}");
    assert_ne!(response.message_identifier, "");
}

#[tokio::test]
async fn a_handler_that_stops_after_its_append_leaves_one_set_of_events_however_often_the_command_is_sent() {
    let target = Target::start().await;
    if !target.in_process() {
        return;
    }
    let channel = target.channel().await;
    let mut handler = handler_of(&channel, "commands.appending").await;
    let pending = start(&channel, command("c-1", "commands.appending"));
    let received = handler.command().await;
    append(&channel, "placed", Some(&received.message_identifier), None)
        .await
        .expect("the handler's events are stored");

    // The handler stops before it answers. Its events are stored, so the command is done.
    handler.hang_up();
    assert_done_without_result(&answer_of(pending).await, "c-1");

    let mut handler = handler_of(&channel, "commands.appending").await;
    for _ in 0..2 {
        let again = start(&channel, command("c-1", "commands.appending"));
        assert_eq!(handler.command_soon().await, None);
        assert_done_without_result(&answer_of(again).await, "c-1");
    }
    assert_eq!(events_stored(&channel).await, 1);
}

#[tokio::test]
async fn a_command_appends_its_events_once_and_its_answer_joins_them() {
    let target = Target::start().await;
    if !target.in_process() {
        return;
    }
    let channel = target.channel().await;
    let mut handler = handler_of(&channel, "commands.once").await;
    let pending = start(&channel, command("c-1", "commands.once"));
    let received = handler.command().await;
    append(&channel, "placed", Some("c-1"), None)
        .await
        .expect("the handler's events are stored");

    // Handled a second time, by this handler or another, it stores nothing more.
    let refused = append(&channel, "placed again", Some("c-1"), None).await.unwrap_err();
    assert_eq!(refused.code(), Code::AlreadyExists, "{refused:?}");
    assert_eq!(events_stored(&channel).await, 1);

    handler.answer(&received).await;
    let first = answer_of(pending).await;
    assert_eq!(text_of(first.payload.as_ref()), "handler-1");
    assert_eq!(dispatch(&channel, command("c-1", "commands.once")).await, first);
    assert_eq!(handler.command_soon().await, None);
}

#[tokio::test]
async fn an_append_names_its_command_itself_where_its_events_do_not() {
    let target = Target::start().await;
    if !target.in_process() {
        return;
    }
    let channel = target.channel().await;

    append(&channel, "placed", None, Some("c-1"))
        .await
        .expect("the events are stored");
    let refused = append(&channel, "placed again", None, Some("c-1")).await.unwrap_err();
    assert_eq!(refused.code(), Code::AlreadyExists, "{refused:?}");
    let unusable = append(&channel, "placed", None, Some("")).await.unwrap_err();
    assert_eq!(unusable.code(), Code::InvalidArgument, "{unusable:?}");

    // The command is done, whoever sends it and whether or not anyone handles it.
    assert_done_without_result(&dispatch(&channel, command("c-1", "commands.named")).await, "c-1");
    assert_eq!(events_stored(&channel).await, 1);
}

#[tokio::test]
async fn an_append_records_no_command_where_none_is_remembered() {
    let (_fixture, channel, mut handler) = remembering_for(Duration::ZERO, "commands.unrecorded").await;

    append(&channel, "placed", None, Some("c-1"))
        .await
        .expect("the events are stored");
    append(&channel, "placed again", None, Some("c-1"))
        .await
        .expect("the events are stored again");

    // Nothing says the command is done, so it is handled.
    let pending = start(&channel, command("c-1", "commands.unrecorded"));
    let received = handler.command_soon().await.expect("the command is handled");
    handler.answer(&received).await;
    assert_eq!(answer_of(pending).await.error_code, "");
    assert_eq!(events_stored(&channel).await, 2);
}

#[tokio::test]
async fn events_caused_by_anything_but_a_command_under_way_are_appended_as_ever() {
    let target = Target::start().await;
    if !target.in_process() {
        return;
    }
    let channel = target.channel().await;
    let mut handler = handler_of(&channel, "commands.elsewhere").await;

    // An event's cause is another event, or a command this node is not running.
    for name in ["first", "second"] {
        append(&channel, name, Some("event-17"), None)
            .await
            .expect("the events are stored");
    }
    assert_eq!(events_stored(&channel).await, 2);
    let pending = start(&channel, command("event-17", "commands.elsewhere"));
    let received = handler.command_soon().await.expect("the command is handled");
    handler.answer(&received).await;
    assert_eq!(answer_of(pending).await.error_code, "");
}

/// The node a handler is connected to names its append, and the leader of the context,
/// which writes it, records the command: on whichever of two nodes the handler is.
#[tokio::test]
async fn an_append_sent_on_to_the_leader_still_belongs_to_its_command() {
    if common::embedded() {
        // One node is all the development engine serves.
        return;
    }
    let mut fixture = Fixture::start().await;
    fixture.add_server().await;
    fixture.context("default").await;

    for server in 0..2 {
        let channel = fixture.channel_to(server, "default").await;
        let id = format!("c-{server}");
        let mut handler = handler_of(&channel, "commands.forwarded").await;
        let pending = start(&channel, command(&id, "commands.forwarded"));
        let received = handler.command().await;
        append(
            &channel,
            &format!("placed-{server}"),
            Some(&received.message_identifier),
            None,
        )
        .await
        .expect("the handler's events are stored");

        let refused = append(&channel, "placed again", Some(&id), None).await.unwrap_err();
        assert_eq!(
            refused.code(),
            Code::AlreadyExists,
            "through server {server}: {refused:?}"
        );
        handler.hang_up();
        assert_done_without_result(&answer_of(pending).await, &id);
    }
    assert_eq!(events_stored(&fixture.channel("default").await).await, 2);
}

// ---- Commands between nodes ---------------------------------------------------------------
//
// A command reaches a handler whichever node each of the two is connected to. The other
// nodes hear of a subscription a moment after it was acknowledged.

/// Starts `servers` nodes that share a database, unless the engine serves one node only.
async fn nodes(prefix: &str, servers: usize) -> Option<Fixture> {
    if common::embedded() {
        return None;
    }
    let mut fixture = Fixture::start_as(prefix, Access::open()).await;
    for _ in 1..servers {
        fixture.add_server().await;
    }
    fixture.context("default").await;
    Some(fixture)
}

/// Starts two nodes, the second of which the first reaches through a relay only, and
/// returns the index of the second and the relay.
async fn node_behind_a_relay(prefix: &str) -> Option<(Fixture, usize, Proxy)> {
    let mut fixture = nodes(prefix, 1).await?;
    let relay = Proxy::unbound().await;
    let node = fixture
        .add_server_with(Fixture::leader_settings(), Some(relay.port()))
        .await;
    relay.forward_to(&fixture.grpc(node));
    Some((fixture, node, relay))
}

/// Dispatches `command` without waiting for its answer, again for as long as the node that
/// is asked has not heard of its handler.
fn start_once_known(channel: &ContextChannel, command: Command) -> JoinHandle<CommandResponse> {
    let channel = channel.clone();
    tokio::spawn(async move {
        loop {
            let response = CommandServiceClient::new(channel.clone())
                .dispatch(command.clone())
                .await
                .expect("a dispatched command is answered, never refused")
                .into_inner();
            if response.error_code != NO_HANDLER {
                return response;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
}

async fn finished(dispatch: JoinHandle<CommandResponse>) -> CommandResponse {
    tokio::time::timeout(common::EVENTUALLY, dispatch)
        .await
        .expect("the command is answered in time")
        .expect("the dispatch goes well")
}

/// How long the nodes may take to notice that one of them died: its registration goes
/// stale after 10 seconds, and the others look every 5.
const DEATH_NOTICED: Duration = Duration::from_secs(25);

/// Waits until `channel`'s node answers that nobody handles `name`.
async fn until_nobody_handles(channel: &ContextChannel, name: &str) {
    tokio::time::timeout(DEATH_NOTICED, async {
        for attempt in 0.. {
            let response = dispatch(channel, command(&format!("gone-{attempt}"), name)).await;
            if response.error_code == NO_HANDLER {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the node hears that the handler left");
}

#[tokio::test]
async fn a_command_reaches_a_handler_on_another_node_and_its_answer_comes_back() {
    let Some(fixture) = nodes("between", 2).await else {
        return;
    };
    let handling = fixture.channel_to(0, "default").await;
    let sending = fixture.channel_to(1, "default").await;
    let mut handler = handler_of(&handling, "commands.between").await;
    let sent = routed("c-1", "commands.between", "key-1");

    let pending = start_once_known(&sending, sent.clone());
    let received = handler.command().await;
    handler.answer(&received).await;

    assert_eq!(received, sent);
    let answer = finished(pending).await;
    assert_eq!(text_of(answer.payload.as_ref()), "handler-1");
    // Sent again to the other node, it is answered from its record.
    assert_eq!(dispatch(&handling, sent).await, answer);
    assert_eq!(handler.command_soon().await, None);
    // Another context has no such handler.
    let other = fixture.channel_to(1, "another").await;
    assert_no_handler(
        &dispatch(&other, command("c-2", "commands.between")).await,
        "c-2",
        "commands.between",
    );
}

#[tokio::test]
async fn a_routing_key_reaches_the_same_handler_from_every_node() {
    let Some(fixture) = nodes("keys", 3).await else { return };
    let mut tasks = Vec::new();
    for server in 0..2 {
        let channel = fixture.channel_to(server, "default").await;
        let mut handler = Handler::connect(channel, &format!("handler-{server}"));
        handler.permit(1_000).await;
        handler.subscribe("commands.keys").await;
        tasks.push(tokio::spawn(async move {
            loop {
                let received = handler.command_or_wait().await;
                handler.answer(&received).await;
            }
        }));
    }
    let mut channels = Vec::new();
    for server in 0..3 {
        channels.push(fixture.channel_to(server, "default").await);
    }
    // Every node knows both handlers once each has sent something to both.
    for (server, channel) in channels.iter().enumerate() {
        let mut seen = std::collections::BTreeSet::new();
        for attempt in 0.. {
            let response = dispatch(channel, command(&format!("w-{server}-{attempt}"), "commands.keys")).await;
            if response.error_code.is_empty() {
                seen.insert(text_of(response.payload.as_ref()));
            }
            if seen.len() == 2 {
                break;
            }
            assert!(attempt < 2_000, "server {server} knows only {seen:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    let mut handlers = std::collections::BTreeSet::new();
    for key in 0..20 {
        let mut answers = std::collections::BTreeSet::new();
        for (server, channel) in channels.iter().enumerate() {
            let sent = routed(&format!("c-{key}-{server}"), "commands.keys", &format!("key-{key}"));
            answers.insert(text_of(dispatch(channel, sent).await.payload.as_ref()));
        }
        assert_eq!(answers.len(), 1, "key {key} reached {answers:?}");
        handlers.extend(answers);
    }
    assert_eq!(handlers.len(), 2, "both handlers get keys");
    for task in tasks {
        task.abort();
    }
}

#[tokio::test]
async fn a_command_whose_handler_leaves_another_node_is_answered_as_lost() {
    let Some(fixture) = nodes("leaves", 2).await else {
        return;
    };
    let handling = fixture.channel_to(0, "default").await;
    let sending = fixture.channel_to(1, "default").await;
    let mut handler = handler_of(&handling, "commands.leaving").await;
    let pending = start_once_known(&sending, command("c-1", "commands.leaving"));
    handler.command().await;

    handler.hang_up();

    let answer = finished(pending).await;
    assert_eq!(answer.error_code, HANDLER_LOST, "{answer:?}");
    let message = &answer.error_message.as_ref().expect("an error message").message;
    assert!(message.contains("handler-1"), "{message}");
    until_nobody_handles(&sending, "commands.leaving").await;
}

#[tokio::test]
async fn a_command_whose_handlers_node_dies_is_answered_as_lost() {
    let Some((mut fixture, node, relay)) = node_behind_a_relay("dies").await else {
        return;
    };
    let sending = fixture.channel_to(0, "default").await;
    let handling = fixture.channel_to(node, "default").await;
    let mut handler = handler_of(&handling, "commands.dying").await;
    let pending = start_once_known(&sending, command("c-1", "commands.dying"));
    handler.command().await;

    // As a host that loses power: nothing is closed, and nothing is heard from it again.
    relay.stall();
    fixture.crash(node);

    let answer = tokio::time::timeout(DEATH_NOTICED, pending)
        .await
        .expect("the command is answered once the node is known to be gone")
        .expect("the dispatch goes well");
    assert_eq!(answer.error_code, HANDLER_LOST, "{answer:?}");
    // Its handlers are forgotten once the node's registration is no longer refreshed.
    until_nobody_handles(&sending, "commands.dying").await;
}

#[tokio::test]
async fn a_command_waits_on_another_node_for_a_permit_and_is_taken_back_when_its_sender_leaves() {
    let Some(mut fixture) = nodes("waits", 1).await else {
        return;
    };
    // Without records a command is given up with the call that sent it.
    fixture.remember_commands_for(Duration::ZERO);
    let (first, second) = (fixture.add_server().await, fixture.add_server().await);
    let handling = fixture.channel_to(first, "default").await;
    let sending = fixture.channel_to(second, "default").await;
    let mut handler = Handler::connect(handling, "handler-1");
    handler.subscribe("commands.waiting").await;

    let given_up = start_once_known(&sending, command("given-up", "commands.waiting"));
    tokio::time::sleep(SETTLE).await;
    given_up.abort();
    let kept = start_once_known(&sending, command("kept", "commands.waiting"));
    tokio::time::sleep(SETTLE).await;
    handler.permit(10).await;

    let received = handler.command().await;
    assert_eq!(received.message_identifier, "kept");
    handler.answer(&received).await;
    assert_eq!(finished(kept).await.error_code, "");
}

#[tokio::test]
async fn a_handler_on_another_node_than_the_sender_appends_its_events_once() {
    let Some(fixture) = nodes("appends", 3).await else {
        return;
    };
    let handling = fixture.channel_to(0, "default").await;
    let sending = fixture.channel_to(1, "default").await;
    let elsewhere = fixture.channel_to(2, "default").await;
    let mut handler = handler_of(&handling, "commands.appended").await;
    let pending = start_once_known(&sending, command("c-1", "commands.appended"));
    let received = handler.command().await;

    // The node of the handler, not of the sender, sees the append and names its command.
    append(&handling, "placed", Some(&received.message_identifier), None)
        .await
        .expect("the handler's events are stored");
    let refused = append(&handling, "placed again", Some("c-1"), None).await.unwrap_err();
    assert_eq!(refused.code(), Code::AlreadyExists, "{refused:?}");
    handler.hang_up();

    assert_done_without_result(&finished(pending).await, "c-1");
    assert_done_without_result(&dispatch(&elsewhere, command("c-1", "commands.appended")).await, "c-1");
    assert_eq!(events_stored(&sending).await, 1);
}

#[tokio::test]
async fn a_command_whose_sender_is_cut_off_from_its_handler_keeps_its_answer() {
    let Some((fixture, node, relay)) = node_behind_a_relay("cut-off").await else {
        return;
    };
    let sending = fixture.channel_to(0, "default").await;
    let handling = fixture.channel_to(node, "default").await;
    let mut handler = handler_of(&handling, "commands.cut").await;
    let pending = start_once_known(&sending, command("c-1", "commands.cut"));
    let received = handler.command().await;

    relay.disable();

    let answer = finished(pending).await;
    assert_eq!(answer.error_code, HANDLER_LOST, "{answer:?}");
    // The handler goes on: its events are named after the command, and its answer is kept.
    append(&handling, "placed", Some("c-1"), None)
        .await
        .expect("the handler's events are stored");
    let refused = append(&handling, "placed again", Some("c-1"), None).await.unwrap_err();
    assert_eq!(refused.code(), Code::AlreadyExists, "{refused:?}");
    handler.answer(&received).await;
    tokio::time::sleep(SETTLE).await;
    let again = dispatch(&sending, command("c-1", "commands.cut")).await;
    assert_eq!(text_of(again.payload.as_ref()), "handler-1", "{again:?}");
}

#[tokio::test]
async fn hundreds_of_commands_are_under_way_at_once_between_two_nodes() {
    let Some(fixture) = nodes("many", 2).await else {
        return;
    };
    let handling = fixture.channel_to(0, "default").await;
    let sending = fixture.channel_to(1, "default").await;
    let mut handler = handler_of(&handling, "commands.many").await;
    let pending = start_once_known(&sending, command("first", "commands.many"));
    let first = handler.command().await;
    handler.answer(&first).await;
    finished(pending).await;

    have_many_under_way(&sending, &mut handler, "commands.many").await;
}

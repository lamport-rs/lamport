//! The command bus on one node: handlers subscribe on a stream and say how many commands
//! they take, and a dispatched command reaches one of them and is answered through the
//! server. Every test asserts what Axon Server answers, as recorded from it; run them against Axon Server with `LAMPORT_TEST_SERVER`.
//!
//! The connector's `CommandChannelIntegrationTest` is run unchanged against Lamport's image.
//! Its scenarios that a server can be seen to take part in are named here.

use lamport_tests as common;

use std::collections::BTreeMap;
use std::time::Duration;

use common::commands::{
    Handler, answer_of, append, assert_done_without_result, command, dispatch, events_stored, handler_of,
    node_behind_a_relay, nodes, payload, start, start_once_known, text_of, until_known,
};
use common::{ContextChannel, DEATH_NOTICED, Fixture, Target};
use lamport_frontend::proto::grpc::command::command_provider_inbound::Request as Inbound;
use lamport_frontend::proto::grpc::command::command_provider_outbound::Request as Outbound;
use lamport_frontend::proto::grpc::command::{Command, CommandResponse};
use lamport_frontend::proto::grpc::meta_data_value::Data;
use lamport_frontend::proto::grpc::{ErrorMessage, MetaDataValue, ProcessingInstruction, ProcessingKey};
use lamport_server::Access;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tonic::Code;

/// How long a server gets to take in a subscription that it was not asked to acknowledge,
/// or a handler's departure.
const SETTLE: Duration = Duration::from_millis(300);

/// Error code of a command nobody handles.
const NO_HANDLER: &str = "AXONIQ-4000";

/// Error code of a command whose handler left before answering.
const HANDLER_LOST: &str = "AXONIQ-4001";

/// Error code a handler reports for a command it could not execute.
const EXECUTION_ERROR: &str = "AXONIQ-4002";

/// Error code of a command under the identifier of another.
const NOT_THAT_COMMAND: &str = "AXONIQ-4005";

/// Error code of an instruction the server does not know.
const UNSUPPORTED_INSTRUCTION: &str = "AXONIQ-1002";

fn instruction(key: ProcessingKey, data: Data) -> ProcessingInstruction {
    ProcessingInstruction {
        key: key.into(),
        value: Some(MetaDataValue { data: Some(data) }),
    }
}

/// A handler of `name` on `channel` that goes by the name `client` and takes ten commands.
async fn handler_named(channel: &ContextChannel, client: &str, name: &str) -> Handler {
    let mut handler = Handler::connect(channel.clone(), client);
    handler.permit(10).await;
    handler.subscribe(name).await;
    handler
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
async fn a_handler_that_leaves_fails_the_commands_it_was_sent_and_not_those_that_waited() {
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

    let response = answer_of(delivered).await;
    assert_eq!(response.error_code, HANDLER_LOST, "{response:?}");
    assert_eq!(response.request_identifier, "c-delivered");
    assert!(response.error_message.is_some());
    // It was sent to nobody, and nobody is left to send it to.
    assert_no_handler(&answer_of(waiting).await, "c-waiting", "commands.orphaned");
    tokio::time::sleep(SETTLE).await;
    let response = dispatch(&channel, command("c-late", "commands.orphaned")).await;
    assert_no_handler(&response, "c-late", "commands.orphaned");
}

#[tokio::test]
async fn commands_that_waited_for_a_handler_that_leaves_go_to_another_in_their_order() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut leaving = Handler::connect(channel.clone(), "handler-1");
    leaving.subscribe("commands.moved").await;
    let mut pending = Vec::new();
    for (id, priority) in [("c-low", -5), ("c-high", 10), ("c-middle", 0), ("c-high-later", 10)] {
        pending.push(start(&channel, prioritized(id, "commands.moved", priority)));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut staying = Handler::connect(channel.clone(), "handler-2");
    staying.subscribe("commands.moved").await;

    leaving.hang_up();
    tokio::time::sleep(SETTLE).await;
    let mut order = Vec::new();
    for _ in 0..4 {
        staying.permit(1).await;
        let command = staying.command().await;
        staying.answer(&command).await;
        order.push(command.message_identifier);
    }

    assert_eq!(order, ["c-high", "c-high-later", "c-middle", "c-low"]);
    for pending in pending {
        assert_eq!(text_of(answer_of(pending).await.payload.as_ref()), "handler-2");
    }
}

#[tokio::test]
async fn commands_that_wait_stay_with_a_handler_that_unsubscribes() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut leaving = Handler::connect(channel.clone(), "handler-1");
    leaving.subscribe("commands.kept").await;
    let waiting = start(&channel, command("c-waiting", "commands.kept"));
    tokio::time::sleep(SETTLE).await;
    let mut other = handler_named(&channel, "handler-2", "commands.kept").await;

    leaving.unsubscribe("commands.kept").await;

    assert_eq!(other.command_soon().await, None);
    leaving.permit(1).await;
    let received = leaving.command().await;
    leaving.answer(&received).await;
    assert_eq!(text_of(answer_of(waiting).await.payload.as_ref()), "handler-1");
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

/// Asserts that `response` refuses the command named `name` because its identifier is that of
/// one named `other`.
fn assert_another_command(response: &CommandResponse, name: &str, other: &str) {
    assert_eq!(response.error_code, NOT_THAT_COMMAND, "{response:?}");
    assert_eq!(response.request_identifier, "c-1");
    let message = &response
        .error_message
        .as_ref()
        .expect("a refusal has a message")
        .message;
    assert!(message.contains(name) && message.contains(other), "{message}");
}

/// Answered with the result of the other command, its sender would take that for its own.
#[tokio::test]
async fn a_command_under_the_identifier_of_another_is_refused() {
    let target = Target::start().await;
    if !target.in_process() {
        return;
    }
    let (book, cancel) = ("commands.book", "commands.cancel");
    let channel = target.channel().await;
    let mut booking = handler_of(&channel, book).await;
    let mut cancelling = handler_of(&channel, cancel).await;

    // While the other command runs, and once it is answered.
    let pending = start(&channel, command("c-1", book));
    let received = booking.command().await;
    let refused = dispatch(&channel, command("c-1", cancel)).await;
    assert_another_command(&refused, cancel, book);
    booking.answer(&received).await;
    let booked = answer_of(pending).await;
    let refused = dispatch(&channel, command("c-1", cancel)).await;
    assert_another_command(&refused, cancel, book);
    assert_eq!(cancelling.command_soon().await, None);

    // The command itself is answered as ever, whatever it carries.
    let mut again = command("c-1", book);
    again.payload = Some(payload("another"));
    assert_eq!(dispatch(&channel, again).await, booked);
    assert_eq!(booking.command_soon().await, None);
}

/// An identifier is only taken once something changed under it.
#[tokio::test]
async fn a_command_that_failed_leaves_its_identifier_to_another() {
    let target = Target::start().await;
    if !target.in_process() {
        return;
    }
    let channel = target.channel().await;
    let unhandled = dispatch(&channel, command("c-1", "commands.nobody")).await;
    assert_no_handler(&unhandled, "c-1", "commands.nobody");
    let mut handler = handler_of(&channel, "commands.somebody").await;
    let answer = handled_by(&mut handler, &channel, "c-1", "commands.somebody").await;
    assert_eq!(answer.error_code, "");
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

/// PostgreSQL takes no key that long. The node must not try to record it for ever.
#[tokio::test]
async fn a_command_whose_identifier_is_too_long_to_keep_is_handled_as_often_as_it_is_sent() {
    let target = Target::start().await;
    if !target.in_process() || common::embedded() {
        return;
    }
    let channel = target.channel().await;
    let mut handler = handler_of(&channel, "commands.long").await;
    // Nothing repeats in it, or the database would make it short enough.
    let id: String = (0..300).map(|_| uuid::Uuid::new_v4().simple().to_string()).collect();
    let first = handled_by(&mut handler, &channel, &id, "commands.long").await;
    assert_eq!(first.error_code, "");
    tokio::time::sleep(SETTLE).await;

    let pending = start(&channel, command(&id, "commands.long"));
    let received = handler.command_soon().await.expect("the command is handled again");
    handler.answer(&received).await;
    assert_eq!(answer_of(pending).await.error_code, "");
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
    // The append named the command by its identifier only, so no name is another's.
    let named = dispatch(&channel, command("c-1", "commands.renamed")).await;
    assert_done_without_result(&named, "c-1");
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
        // A name for each server: the second may not have heard yet that the handler of the
        // first left, and would give it the command.
        let name = format!("commands.forwarded-{server}");
        let mut handler = handler_of(&channel, &name).await;
        let pending = start(&channel, command(&id, &name));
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

async fn finished(dispatch: JoinHandle<CommandResponse>) -> CommandResponse {
    tokio::time::timeout(common::EVENTUALLY, dispatch)
        .await
        .expect("the command is answered in time")
        .expect("the dispatch goes well")
}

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
async fn commands_that_waited_for_a_handler_that_leaves_go_to_one_on_another_node() {
    let Some(fixture) = nodes("moves", 3).await else {
        return;
    };
    let mut channels = Vec::new();
    for server in 0..3 {
        channels.push(fixture.channel_to(server, "default").await);
    }
    let mut leaving = Handler::connect(channels[0].clone(), "handler-1");
    leaving.subscribe("commands.moving").await;
    until_known(&fixture, 0, "commands.moving").await;
    // Through every node: that of the handler, that of the one that is left, and a third.
    let mut pending = Vec::new();
    for (server, channel) in channels.iter().enumerate() {
        pending.push(start(channel, command(&format!("c-{server}"), "commands.moving")));
    }
    tokio::time::sleep(SETTLE).await;
    let mut staying = handler_named(&channels[1], "handler-2", "commands.moving").await;
    until_known(&fixture, 1, "commands.moving").await;

    leaving.hang_up();

    for _ in 0..3 {
        let received = staying.command().await;
        staying.answer(&received).await;
    }
    for pending in pending {
        let answer = answer_of(pending).await;
        assert_eq!(answer.error_code, "", "{answer:?}");
        assert_eq!(text_of(answer.payload.as_ref()), "handler-2");
    }
    assert_eq!(staying.command_soon().await, None);
    // And nobody is left for one that waits for the last.
    let mut last = Handler::connect(channels[0].clone(), "handler-3");
    last.subscribe("commands.last").await;
    until_known(&fixture, 0, "commands.last").await;
    let waiting = start(&channels[2], command("c-last", "commands.last"));
    tokio::time::sleep(SETTLE).await;
    last.hang_up();
    assert_no_handler(&answer_of(waiting).await, "c-last", "commands.last");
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

/// Nobody there was given the command, so another may have it. That is how it is for some 15
/// seconds after a node is gone, and for as long as two nodes are cut off from each other.
#[tokio::test]
async fn a_command_goes_to_another_handler_when_the_node_of_its_own_cannot_be_reached() {
    let Some((fixture, node, mut relay)) = node_behind_a_relay("unreached").await else {
        return;
    };
    // Before any command goes there: there is no connection that could break under one.
    relay.refuse().await;
    let sending = fixture.channel_to(0, "default").await;
    let cut_off = fixture.channel_to(node, "default").await;
    let mut there = Handler::connect(cut_off, "there");
    there.subscribe("commands.unreached").await;
    there.subscribe("commands.only-there").await;
    until_known(&fixture, node, "commands.unreached").await;
    until_known(&fixture, node, "commands.only-there").await;
    let mut here = handler_named(&sending, "here", "commands.unreached").await;
    here.permit(100).await;
    tokio::spawn(async move {
        loop {
            let command = here.command_or_wait().await;
            here.answer(&command).await;
        }
    });

    for number in 0..20 {
        let sent = routed(&format!("c-{number}"), "commands.unreached", &format!("order-{number}"));
        let answer = dispatch(&sending, sent).await;
        assert_eq!(answer.error_code, "", "{answer:?}");
        assert_eq!(text_of(answer.payload.as_ref()), "here");
    }
    // There is a handler, only no way to it.
    let answer = dispatch(&sending, command("c-only-there", "commands.only-there")).await;
    assert_eq!(answer.error_code, HANDLER_LOST, "{answer:?}");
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

/// Waits until the answer of the command `c-1` is in the database.
async fn until_recorded(fixture: &Fixture) {
    let recorded = "SELECT count(*) FROM commands WHERE id = 'c-1' AND answer IS NOT NULL";
    tokio::time::timeout(common::EVENTUALLY, async {
        while fixture.in_database(recorded).await != "1" {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the answer is recorded");
}

/// Nobody else has that answer: whoever sent the command was told that its handler is lost.
#[tokio::test]
async fn an_answer_nobody_waits_for_is_recorded_once_the_database_takes_it() {
    let Some((fixture, node, relay)) = node_behind_a_relay("unwritten").await else {
        return;
    };
    let sending = fixture.channel_to(0, "default").await;
    let handling = fixture.channel_to(node, "default").await;
    let mut handler = handler_of(&handling, "commands.unwritten").await;
    let pending = start_once_known(&sending, command("c-1", "commands.unwritten"));
    let received = handler.command().await;
    relay.disable();
    assert_eq!(finished(pending).await.error_code, HANDLER_LOST);

    fixture
        .in_database("ALTER TABLE commands RENAME COLUMN answer TO not_there")
        .await;
    handler.answer(&received).await;
    tokio::time::sleep(SETTLE).await;
    fixture
        .in_database("ALTER TABLE commands RENAME COLUMN not_there TO answer")
        .await;

    until_recorded(&fixture).await;
    let again = dispatch(&handling, command("c-1", "commands.unwritten")).await;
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

// ---- The time limit of a command ----------------------------------------------------------
//
// Axon Server ends a command after 5 minutes, too long to wait for here. These start Lamport
// nodes of their own with a short limit.

/// The limit of the servers that [`limited`] starts.
const LIMIT: Duration = Duration::from_secs(2);

/// Starts nodes that give a command [`LIMIT`] and remember answers for `retention`: one to
/// send commands to, and the one the handlers are connected to, which is the same if `servers`
/// is 1. Returns a channel to each. There is nothing to start on an engine that serves fewer nodes.
async fn limited(prefix: &str, servers: usize, retention: Duration) -> Option<(Fixture, [ContextChannel; 2])> {
    if servers > 1 && common::embedded() {
        return None;
    }
    let mut fixture = Fixture::without_servers(prefix, Access::open()).await;
    fixture.answer_commands_within(LIMIT);
    fixture.remember_commands_for(retention);
    for _ in 0..servers {
        fixture.add_server().await;
    }
    let sending = fixture.context("default").await;
    let handling = fixture.channel_to(servers - 1, "default").await;
    Some((fixture, [sending, handling]))
}

/// How long the servers of [`limited`] remember an answer.
const REMEMBERED: Duration = Duration::from_hours(1);

/// Asserts that `response` ends the command `id` for want of an answer in time.
fn assert_timed_out(response: &CommandResponse, id: &str) {
    assert_eq!(response.error_code, EXECUTION_ERROR, "{response:?}");
    assert_eq!(response.request_identifier, id);
    assert!(response.payload.is_none(), "{response:?}");
}

/// Waits until the first node has heard of the handler of `name` that is connected to `node`.
async fn until_heard_of(fixture: &Fixture, node: usize, name: &str) {
    if node > 0 {
        until_known(fixture, node, name).await;
    }
}

#[tokio::test]
async fn a_success_after_the_limit_is_what_the_command_sent_again_is_answered_with() {
    for servers in [1, 2] {
        let prefix = format!("late-{servers}");
        let Some((fixture, [sending, handling])) = limited(&prefix, servers, REMEMBERED).await else {
            return;
        };
        let mut handler = handler_of(&handling, "commands.late").await;
        until_heard_of(&fixture, servers - 1, "commands.late").await;

        let began = Instant::now();
        let pending = start(&sending, command("c-1", "commands.late"));
        let received = handler.command().await;
        assert_timed_out(&answer_of(pending).await, "c-1");
        assert!(began.elapsed() >= LIMIT, "{:?}", began.elapsed());

        // The handler is still at it. Whoever sends the command again waits for the same answer,
        // for as long as anybody does.
        let again = dispatch(&sending, command("c-1", "commands.late")).await;
        assert_timed_out(&again, "c-1");
        assert_eq!(handler.command_soon().await, None, "it was sent the command twice");

        handler.answer(&received).await;
        tokio::time::sleep(SETTLE).await;
        let again = dispatch(&sending, command("c-1", "commands.late")).await;
        assert_eq!(again.message_identifier, "answer-to-c-1", "{again:?}");
        assert_eq!(text_of(again.payload.as_ref()), "handler-1");
        assert_eq!(handler.command_soon().await, None, "it was sent the command twice");
    }
}

/// Nobody else has that answer: the sender was told that the time was up.
#[tokio::test]
async fn a_success_after_the_limit_is_recorded_once_the_database_takes_it() {
    if common::embedded() {
        return;
    }
    let Some((fixture, [channel, _])) = limited("late-unwritten", 1, REMEMBERED).await else {
        return;
    };
    let mut handler = handler_of(&channel, "commands.outage").await;
    let pending = start(&channel, command("c-1", "commands.outage"));
    let received = handler.command().await;
    assert_timed_out(&answer_of(pending).await, "c-1");

    fixture
        .in_database("ALTER TABLE commands RENAME COLUMN answer TO not_there")
        .await;
    handler.answer(&received).await;
    tokio::time::sleep(SETTLE).await;
    // The node has the answer, so whoever asks for it meanwhile need not wait for the database.
    let meanwhile = dispatch(&channel, command("c-1", "commands.outage")).await;
    fixture
        .in_database("ALTER TABLE commands RENAME COLUMN not_there TO answer")
        .await;
    assert_eq!(meanwhile.error_code, "", "{meanwhile:?}");
    assert_eq!(text_of(meanwhile.payload.as_ref()), "handler-1");

    until_recorded(&fixture).await;
    assert_eq!(dispatch(&channel, command("c-1", "commands.outage")).await, meanwhile);
    assert_eq!(handler.command_soon().await, None, "it was sent the command twice");
}

#[tokio::test]
async fn a_command_without_a_permit_at_the_limit_never_reaches_its_handler() {
    for (servers, retention) in [
        (1, REMEMBERED),
        (1, Duration::ZERO),
        (2, REMEMBERED),
        (2, Duration::ZERO),
    ] {
        let prefix = format!("unsent-{servers}-{}", retention.as_secs());
        let Some((fixture, [sending, handling])) = limited(&prefix, servers, retention).await else {
            return;
        };
        let mut handler = Handler::connect(handling, "handler-1");
        handler.subscribe("commands.unsent").await;
        until_heard_of(&fixture, servers - 1, "commands.unsent").await;

        let began = Instant::now();
        assert_timed_out(&dispatch(&sending, command("c-1", "commands.unsent")).await, "c-1");
        assert!(began.elapsed() >= LIMIT, "{:?}", began.elapsed());
        // The node of the handler takes it back by a clock of its own.
        tokio::time::sleep(SETTLE).await;

        handler.permit(10).await;
        assert_eq!(handler.command_soon().await, None, "{prefix}: sent though it had ended");
        // It was not handled, so it is when it is sent again.
        let answer = handled_by(&mut handler, &sending, "c-1", "commands.unsent").await;
        assert_eq!(text_of(answer.payload.as_ref()), "handler-1");
    }
}

#[tokio::test]
async fn a_command_without_an_identifier_ends_at_the_limit_and_leaves_nothing() {
    for servers in [1, 2] {
        let prefix = format!("nameless-{servers}");
        let Some((fixture, [sending, handling])) = limited(&prefix, servers, REMEMBERED).await else {
            return;
        };
        let mut handler = handler_of(&handling, "commands.nameless").await;
        until_heard_of(&fixture, servers - 1, "commands.nameless").await;

        let pending = start(&sending, command("", "commands.nameless"));
        let received = handler.command().await;
        assert_timed_out(&answer_of(pending).await, "");
        handler.answer(&received).await;
        tokio::time::sleep(SETTLE).await;

        if !common::embedded() {
            assert_eq!(fixture.in_database("SELECT count(*) FROM commands").await, "0");
        }
        // The next one is another command, with an answer of its own.
        let pending = start(&sending, command("", "commands.nameless"));
        let received = handler.command().await;
        handler.answer(&received).await;
        assert_eq!(text_of(answer_of(pending).await.payload.as_ref()), "handler-1");
    }
}

#[tokio::test]
async fn a_command_sent_again_while_it_runs_has_a_limit_of_its_own() {
    let Some((_fixture, [channel, _])) = limited("own-limit", 1, REMEMBERED).await else {
        return;
    };
    let mut handler = handler_of(&channel, "commands.copied").await;
    let first = start(&channel, command("c-1", "commands.copied"));
    let received = handler.command().await;
    tokio::time::sleep(LIMIT * 3 / 4).await;
    let second = start(&channel, command("c-1", "commands.copied"));

    assert_timed_out(&answer_of(first).await, "c-1");
    handler.answer(&received).await;

    assert_eq!(text_of(answer_of(second).await.payload.as_ref()), "handler-1");
}

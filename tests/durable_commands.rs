//! Durable commands: in a context that accepts commands, a command is stored before it is
//! given to a handler, and is given to one until it succeeds, a handler answers it with an
//! error, or its deadline passes. This is Lamport's own, so nothing here is held against
//! Axon Server.

use lamport_tests as common;

use std::fmt::Write as _;
use std::time::{Duration, Instant};

use common::commands::{
    Handler, answer_of, append, assert_done_without_result, command, dispatch, events_stored, handler_of,
    node_behind_a_relay, nodes, start, text_of,
};
use common::identity::Issuer;
use common::{DEATH_NOTICED, EVENTUALLY, Fixture};
use lamport_frontend::proto::compat::{ACCESS_TOKEN_METADATA_KEY, CONTEXT_METADATA_KEY};
use lamport_frontend::proto::grpc::command::command_provider_inbound::Request as ToHandler;
use lamport_frontend::proto::grpc::command::command_provider_outbound::Request as FromHandler;
use lamport_frontend::proto::grpc::command::command_service_client::CommandServiceClient;
use lamport_frontend::proto::grpc::command::{Command, CommandProviderOutbound, CommandResponse, CommandSubscription};
use lamport_frontend::proto::grpc::{ErrorMessage, FlowControl};
use lamport_server::Access;
use reqwest::StatusCode;
use serde_json::{Value, json};
use tonic::Request;
use tonic::metadata::{MetadataMap, MetadataValue};

/// Error code of a command nobody handles.
const NO_HANDLER: &str = "AXONIQ-4000";

/// Error code of a command whose handler left before answering.
const HANDLER_LOST: &str = "AXONIQ-4001";

/// Error code a handler reports for a command it could not execute.
const EXECUTION_ERROR: &str = "AXONIQ-4002";

/// Error code of a command that was not given to a handler, or is this node's no longer.
const NOT_DISPATCHED: &str = "AXONIQ-4003";

/// A deadline no test reaches.
const HOUR: Duration = Duration::from_hours(1);

/// How long the servers get to take in what a test just did.
const SETTLE: Duration = Duration::from_millis(300);

/// How long a node waits after a command lost its first handler, and reads its state then.
const FIRST_PAUSE: Duration = Duration::from_secs(1);

/// How often a node looks for commands to claim.
const CLAIM_INTERVAL: Duration = Duration::from_secs(5);

/// How long a node takes at most to notice a command under its name that it does not see
/// through, and to give it to a handler: it looks every 30 seconds.
const STRAYS_NOTICED: Duration = Duration::from_secs(40);

/// Returns the next command `handler` is sent within the time a lost one takes to be
/// given to another.
async fn redelivered(handler: &mut Handler) -> Command {
    tokio::time::timeout(EVENTUALLY, handler.command_or_wait())
        .await
        .expect("the command is given to another handler")
}

/// Waits until the database answers `sql` with `expected`.
async fn until_stored(fixture: &Fixture, sql: &str, expected: &str) {
    let stored = async {
        while fixture.in_database(sql).await.trim() != expected {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    tokio::time::timeout(EVENTUALLY, stored)
        .await
        .unwrap_or_else(|_| panic!("`{sql}` did not come to {expected}"));
}

/// Waits until the database answers `sql` with `expected`, however long that takes.
async fn until_stored_whenever(fixture: &Fixture, sql: &str, expected: &str) {
    while fixture.in_database(sql).await.trim() != expected {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Waits until a node has the accepted command `id`.
async fn until_accepted(fixture: &Fixture, id: &str) {
    let held = format!("SELECT count(*) FROM accepted_commands WHERE id = '{id}' AND node IS NOT NULL");
    until_stored(fixture, &held, "1").await;
}

/// Waits until the answer of the command `id` is recorded and the command has ended.
async fn until_finished(fixture: &Fixture, id: &str) {
    let recorded = format!("SELECT count(*) FROM commands WHERE id = '{id}' AND answer IS NOT NULL");
    until_stored(fixture, &recorded, "1").await;
    let accepted = format!("SELECT count(*) FROM accepted_commands WHERE id = '{id}'");
    until_stored(fixture, &accepted, "0").await;
}

/// Waits until no accepted command `id` is stored any more, where the tests can look.
async fn until_ended(fixture: &Fixture, id: &str) {
    if !common::embedded() {
        let accepted = format!("SELECT count(*) FROM accepted_commands WHERE id = '{id}'");
        until_stored(fixture, &accepted, "0").await;
    }
}

/// Waits until a node has the accepted command `id`, or for as long as that takes at most
/// where the tests cannot look.
async fn until_taken_in(fixture: &Fixture, id: &str) {
    if common::embedded() {
        tokio::time::sleep(SETTLE).await;
    } else {
        until_accepted(fixture, id).await;
    }
}

/// The error a handler answers `id` with when it could not execute it.
fn failure_of(id: &str) -> CommandResponse {
    CommandResponse {
        message_identifier: "failure".to_owned(),
        error_code: EXECUTION_ERROR.to_owned(),
        error_message: Some(ErrorMessage::default()),
        request_identifier: id.to_owned(),
        ..CommandResponse::default()
    }
}

/// Has the context `context` accept commands with `deadline`, or accept none if it is null.
async fn accept_commands(fixture: &Fixture, context: &str, deadline: Value) -> StatusCode {
    reqwest::Client::new()
        .put(format!("{}/api/v1/contexts/{context}/commands", fixture.http(0)))
        .json(&json!({ "deadlineMs": deadline }))
        .send()
        .await
        .expect("the request is sent")
        .status()
}

/// Starts a server whose context `default` accepts commands with `deadline`.
async fn accepting(deadline: Duration) -> Fixture {
    let fixture = Fixture::start().await;
    fixture.context("default").await;
    let deadline = json!(u64::try_from(deadline.as_millis()).unwrap());
    assert_eq!(accept_commands(&fixture, "default", deadline).await, 204);
    fixture
}

#[tokio::test]
async fn a_command_sent_before_there_is_a_handler_runs_once_one_connects() {
    let fixture = accepting(HOUR).await;
    let channel = fixture.channel("default").await;
    let pending = start(&channel, command("c-1", "durable.early"));
    let given_up = start(&channel, command("c-2", "durable.early"));
    until_taken_in(&fixture, "c-1").await;
    until_taken_in(&fixture, "c-2").await;
    assert!(!pending.is_finished(), "the command waits for a handler");
    // A command stays accepted when its sender leaves.
    given_up.abort();

    let mut handler = handler_of(&channel, "durable.early").await;
    let mut received = [handler.command().await, handler.command().await];
    received.sort_by(|left, right| left.message_identifier.cmp(&right.message_identifier));
    for command in &received {
        handler.answer(command).await;
    }

    assert_eq!(
        received,
        [command("c-1", "durable.early"), command("c-2", "durable.early")]
    );
    assert_eq!(text_of(answer_of(pending).await.payload.as_ref()), "handler-1");
    let again = dispatch(&channel, command("c-2", "durable.early")).await;
    assert_eq!(text_of(again.payload.as_ref()), "handler-1");
    assert_eq!(handler.command_soon().await, None);
}

#[tokio::test]
async fn a_command_whose_handler_leaves_is_given_to_another() {
    let fixture = accepting(HOUR).await;
    let channel = fixture.channel("default").await;
    let mut first = handler_of(&channel, "durable.leaves").await;
    let pending = start(&channel, command("c-1", "durable.leaves"));
    first.command().await;

    first.hang_up();
    let mut second = Handler::connect(channel.clone(), "handler-2");
    second.permit(10).await;
    second.subscribe("durable.leaves").await;

    let received = redelivered(&mut second).await;
    assert_eq!(received, command("c-1", "durable.leaves"));
    second.answer(&received).await;
    assert_eq!(text_of(answer_of(pending).await.payload.as_ref()), "handler-2");
}

/// Has the accepted command `id` be another node's, as a living one takes it that took the node
/// that has it for gone.
async fn take(fixture: &Fixture, id: &str) {
    let another = "INSERT INTO nodes (name, host_name, grpc_port, http_port, seen_at) \
                   VALUES ('another', 'another', 1, 1, now() + interval '1 hour')";
    assert_eq!(fixture.in_database(another).await.trim(), "INSERT 0 1");
    let taken = format!("UPDATE accepted_commands SET node = 'another', hold = hold + 1000 WHERE id = '{id}'");
    assert_eq!(fixture.in_database(&taken).await.trim(), "UPDATE 1");
}

/// Has a command wait for the first of two handlers, which gives no permit, and returns both
/// with the sender's call.
async fn waiting_for_the_first(
    fixture: &Fixture,
    channel: &common::ContextChannel,
    name: &str,
) -> (
    Handler,
    Handler,
    tokio::task::JoinHandle<Result<tonic::Response<CommandResponse>, tonic::Status>>,
) {
    let mut first = Handler::connect(channel.clone(), "handler-1");
    // It draws nearly every command, so this one too, whichever of them is there by then.
    let subscription = first.subscription(name, 1_000_000);
    let subscribed = first.acknowledged(Some(FromHandler::Subscribe(subscription))).await;
    assert!(subscribed.success, "{subscribed:?}");
    let pending = start(channel, command("c-1", name));
    until_taken_in(fixture, "c-1").await;
    // From there it is given to the handler.
    tokio::time::sleep(SETTLE).await;
    let mut second = Handler::connect(channel.clone(), "handler-2");
    second.permit(10).await;
    second.subscribe(name).await;
    (first, second, pending)
}

#[tokio::test]
async fn a_command_that_waited_for_a_handler_that_leaves_is_given_to_another_at_once() {
    let fixture = accepting(HOUR).await;
    let channel = fixture.channel("default").await;
    let (mut first, mut second, pending) = waiting_for_the_first(&fixture, &channel, "durable.waited").await;

    first.hang_up();

    // It was sent to nobody, so there is no lost handler to give time to.
    let received = tokio::time::timeout(FIRST_PAUSE * 9 / 10, second.command())
        .await
        .expect("the command is given to the other handler without a pause");
    second.answer(&received).await;
    assert_eq!(text_of(answer_of(pending).await.payload.as_ref()), "handler-2");
}

#[tokio::test]
async fn a_command_that_waited_is_given_to_no_other_handler_once_another_node_has_it() {
    if common::embedded() {
        return;
    }
    let fixture = accepting(HOUR).await;
    let channel = fixture.channel("default").await;
    let (mut first, mut second, pending) = waiting_for_the_first(&fixture, &channel, "durable.taken").await;
    take(&fixture, "c-1").await;

    first.hang_up();

    assert_eq!(answer_of(pending).await.error_code, NOT_DISPATCHED);
    assert_eq!(second.command_soon().await, None);
}

#[tokio::test]
async fn a_command_whose_only_handler_leaves_is_let_go_once_another_node_has_it() {
    if common::embedded() {
        return;
    }
    let fixture = accepting(HOUR).await;
    let channel = fixture.channel("default").await;
    let mut only = Handler::connect(channel.clone(), "handler-1");
    only.subscribe("durable.alone").await;
    let pending = start(&channel, command("c-1", "durable.alone"));
    until_accepted(&fixture, "c-1").await;
    // From there it is given to the handler, which has no permit for it.
    tokio::time::sleep(SETTLE).await;
    take(&fixture, "c-1").await;

    only.hang_up();

    // Its sender is not left to wait for a handler that this node would not give it to.
    assert_eq!(answer_of(pending).await.error_code, NOT_DISPATCHED);
}

#[tokio::test]
async fn a_command_a_handler_on_another_node_was_not_there_for_is_given_to_the_next() {
    if common::embedded() {
        return;
    }
    let mut fixture = accepting(HOUR).await;
    let other = fixture.add_server().await;
    let channel = fixture.channel("default").await;
    let mut handler = handler_of(&channel, "durable.stale").await;
    // A handler that has left and still counts as there: the node it was on is asked for it,
    // and returns what is sent to it. It draws nearly every command.
    let stale = format!(
        "WITH node AS (INSERT INTO nodes (name, host_name, grpc_port, http_port, seen_at) \
           VALUES ('stale', 'stale', 1, 1, now() + interval '1 hour')) \
         INSERT INTO request_handlers (connection, kind, name, context, client_id, component, load, node, endpoint) \
           VALUES ('stale-0', 'command', 'durable.stale', 'default', 'gone', 'tests', 1000000, 'stale', '{}')",
        fixture.grpc(other)
    );
    assert_eq!(fixture.in_database(&stale).await.trim(), "INSERT 0 1");
    fixture.in_database("NOTIFY lamport_handlers").await;
    tokio::time::sleep(SETTLE).await;

    let pending = start(&channel, command("c-1", "durable.stale"));

    let received = tokio::time::timeout(FIRST_PAUSE * 9 / 10, handler.command())
        .await
        .expect("the command is given to the handler that is there without a pause");
    handler.answer(&received).await;
    assert_eq!(text_of(answer_of(pending).await.payload.as_ref()), "handler-1");
}

#[tokio::test]
async fn a_command_whose_events_are_stored_is_given_to_no_other_handler() {
    let fixture = accepting(HOUR).await;
    let channel = fixture.channel("default").await;
    let mut first = handler_of(&channel, "durable.stored").await;
    let mut second = Handler::connect(channel.clone(), "handler-2");
    second.permit(10).await;
    let pending = start(&channel, command("c-1", "durable.stored"));
    first.command().await;
    second.subscribe("durable.stored").await;

    append(&channel, "placed", Some("c-1"), None)
        .await
        .expect("the handler's events are stored");
    first.hang_up();

    assert_done_without_result(&answer_of(pending).await, "c-1");
    assert_eq!(second.command_soon().await, None);
    assert_eq!(events_stored(&channel).await, 1);
}

#[tokio::test]
async fn an_error_of_the_handler_ends_an_accepted_command() {
    let fixture = accepting(HOUR).await;
    let channel = fixture.channel("default").await;
    let mut handler = handler_of(&channel, "durable.fails").await;
    let pending = start(&channel, command("c-1", "durable.fails"));
    handler.command().await;

    handler.respond(failure_of("c-1")).await;

    assert_eq!(answer_of(pending).await.error_code, EXECUTION_ERROR);
    until_ended(&fixture, "c-1").await;
    // It is not tried again by the server, and runs again when it is sent again.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(handler.command_soon().await, None);
    let pending = start(&channel, command("c-1", "durable.fails"));
    let received = handler.command().await;
    handler.answer(&received).await;
    assert_eq!(answer_of(pending).await.error_code, "");
}

#[tokio::test]
async fn a_command_is_answered_with_its_last_failure_once_its_deadline_passes() {
    let deadline = Duration::from_millis(1_500);
    let fixture = accepting(deadline).await;
    let channel = fixture.channel("default").await;
    let mut leaving = handler_of(&channel, "durable.lost").await;
    let sent = Instant::now();
    let unhandled = start(&channel, command("c-1", "durable.late"));
    let lost = start(&channel, command("c-2", "durable.lost"));
    leaving.command().await;
    // Lost near its deadline, it is not tried again within it.
    tokio::time::sleep(Duration::from_millis(800)).await;
    leaving.hang_up();

    assert_eq!(answer_of(unhandled).await.error_code, NO_HANDLER);
    assert_eq!(answer_of(lost).await.error_code, HANDLER_LOST);
    assert!(sent.elapsed() >= deadline, "{:?}", sent.elapsed());
    // It is over: a handler that connects now does not get it.
    until_ended(&fixture, "c-1").await;
    until_ended(&fixture, "c-2").await;
    let mut late = handler_of(&channel, "durable.late").await;
    assert_eq!(late.command_soon().await, None);
}

#[tokio::test]
async fn a_command_its_handler_has_no_permit_for_is_answered_at_its_deadline() {
    let deadline = Duration::from_millis(1_500);
    let fixture = accepting(deadline).await;
    let channel = fixture.channel("default").await;
    // Subscribed, and taking nothing: an application that is stuck.
    let mut handler = Handler::connect(channel.clone(), "handler-1");
    handler.subscribe("durable.busy").await;
    let sent = Instant::now();

    let answer = dispatch(&channel, command("c-1", "durable.busy")).await;

    assert_eq!(answer.error_code, NOT_DISPATCHED, "{answer:?}");
    assert!(sent.elapsed() >= deadline, "{:?}", sent.elapsed());
    // It was taken back, so a permit that comes now brings nothing.
    until_ended(&fixture, "c-1").await;
    handler.permit(10).await;
    assert_eq!(handler.command_soon().await, None);
}

#[tokio::test]
async fn a_command_a_handler_on_another_node_has_no_permit_for_is_answered_at_its_deadline() {
    let Some(fixture) = nodes("durable-busy", 2).await else {
        return;
    };
    let deadline = Duration::from_millis(1_500);
    assert_eq!(accept_commands(&fixture, "default", json!(1_500)).await, 204);
    let handling = fixture.channel_to(0, "default").await;
    let sending = fixture.channel_to(1, "default").await;
    let mut handler = Handler::connect(handling.clone(), "handler-1");
    handler.subscribe("durable.busy").await;
    // Until the other node knows the handler, the command would wait there for one.
    let known = format!(
        "SELECT count(*) FROM request_handlers WHERE node = '{}'",
        fixture.node(0)
    );
    until_stored(&fixture, &known, "1").await;
    tokio::time::sleep(SETTLE).await;
    let sent = Instant::now();

    let answer = dispatch(&sending, command("c-1", "durable.busy")).await;

    assert_eq!(answer.error_code, NOT_DISPATCHED, "{answer:?}");
    assert!(
        answer
            .error_message
            .is_some_and(|error| error.message.contains("handler-1"))
    );
    assert!(sent.elapsed() >= deadline, "{:?}", sent.elapsed());
    until_ended(&fixture, "c-1").await;
    handler.permit(10).await;
    assert_eq!(handler.command_soon().await, None);
}

#[tokio::test]
async fn an_error_of_a_handler_is_dropped_when_the_events_of_the_command_are_stored() {
    let fixture = accepting(HOUR).await;
    let channel = fixture.channel("default").await;
    let mut handler = handler_of(&channel, "durable.half").await;
    let pending = start(&channel, command("c-1", "durable.half"));
    handler.command().await;

    append(&channel, "placed", Some("c-1"), None)
        .await
        .expect("the handler's events are stored");
    handler.respond(failure_of("c-1")).await;

    // What it changed is stored, so the command is done, whatever went wrong after.
    assert_done_without_result(&answer_of(pending).await, "c-1");
    assert_done_without_result(&dispatch(&channel, command("c-1", "durable.half")).await, "c-1");
    assert_eq!(handler.command_soon().await, None);
    assert_eq!(events_stored(&channel).await, 1);
}

#[tokio::test]
async fn a_command_that_waits_in_a_context_that_is_deleted_is_given_to_nobody() {
    let fixture = accepting(HOUR).await;
    let channel = fixture.channel("default").await;
    let pending = start(&channel, command("c-1", "durable.gone"));
    until_taken_in(&fixture, "c-1").await;
    assert!(!pending.is_finished(), "the command waits for a handler");

    let deleted = reqwest::Client::new()
        .delete(format!("{}/v1/context/default", fixture.http(0)))
        .send()
        .await
        .expect("the request is sent");
    assert!(deleted.status().is_success(), "{deleted:?}");
    // The context of that name is another one from here on.
    let channel = fixture.context("default").await;
    let mut handler = handler_of(&channel, "durable.gone").await;

    assert_eq!(answer_of(pending).await.error_code, NOT_DISPATCHED);
    assert_eq!(handler.command_soon().await, None);
}

#[tokio::test]
async fn a_context_accepts_commands_from_when_it_is_told_to_until_it_is_told_not_to() {
    let fixture = accepting(HOUR).await;
    let channel = fixture.channel("default").await;
    let other = fixture.context("other").await;

    let elsewhere = dispatch(&other, command("c-1", "durable.nobody")).await;
    assert_eq!(elsewhere.error_code, NO_HANDLER);

    assert_eq!(accept_commands(&fixture, "default", Value::Null).await, 204);
    let answer = dispatch(&channel, command("c-1", "durable.nobody")).await;
    assert_eq!(answer.error_code, NO_HANDLER);

    // What does not say how long is refused, and so is a context that is not there.
    for deadline in [json!(0), json!(-1), json!("soon")] {
        assert_eq!(accept_commands(&fixture, "default", deadline).await, 400);
    }
    assert_eq!(accept_commands(&fixture, "nowhere", json!(1_000)).await, 404);
}

#[tokio::test]
async fn nothing_is_accepted_where_no_command_is_remembered() {
    let mut fixture = Fixture::start_as("durable-forgets", Access::open()).await;
    if common::embedded() {
        return;
    }
    fixture.context("default").await;
    assert_eq!(accept_commands(&fixture, "default", json!(3_600_000)).await, 204);
    fixture.remember_commands_for(Duration::ZERO);
    let node = fixture.add_server().await;
    let channel = fixture.channel_to(node, "default").await;

    let answer = dispatch(&channel, command("c-1", "durable.nobody")).await;

    assert_eq!(answer.error_code, NO_HANDLER);
}

/// Stores `command` as one that the first node of `fixture` has accepted, which no task of the
/// node sees through.
async fn leave_under_name(fixture: &Fixture, command: &Command) {
    let mut body = String::new();
    for byte in prost::Message::encode_to_vec(command) {
        write!(body, "{byte:02x}").expect("a string takes what is written to it");
    }
    let accepted = format!(
        "INSERT INTO accepted_commands (context_id, id, name, body, node, hold, deadline_at) \
         SELECT id, '{}', '{}', decode('{body}', 'hex'), '{}', nextval('accepted_command_holds'), \
           now() + interval '1 hour' FROM contexts WHERE name = 'default'",
        command.message_identifier,
        command.name,
        fixture.node(0)
    );
    fixture.in_database(&accepted).await;
}

/// Starts `servers` nodes whose context `default` accepts commands, unless the tests run
/// on an engine with one node only.
async fn nodes_accepting(prefix: &str, servers: usize) -> Option<Fixture> {
    let fixture = nodes(prefix, servers).await?;
    assert_eq!(accept_commands(&fixture, "default", json!(3_600_000)).await, 204);
    Some(fixture)
}

#[tokio::test]
async fn a_command_whose_node_dies_is_finished_by_another() {
    let Some(mut fixture) = nodes_accepting("durable-dies", 2).await else {
        return;
    };
    let dying = fixture.channel_to(1, "default").await;
    let living = fixture.channel_to(0, "default").await;
    let mut lost = handler_of(&dying, "durable.dies").await;
    let _unanswered = start(&dying, command("c-1", "durable.dies"));
    lost.command().await;

    fixture.crash(1);
    let mut handler = Handler::connect(living.clone(), "handler-2");
    handler.permit(10).await;
    handler.subscribe("durable.dies").await;

    let received = tokio::time::timeout(DEATH_NOTICED, handler.command_or_wait())
        .await
        .expect("the command is claimed once its node is known to be gone");
    assert_eq!(received, command("c-1", "durable.dies"));
    append(&living, "placed", Some("c-1"), None)
        .await
        .expect("the handler's events are stored");
    // Its events are named after it where it is handled now.
    append(&living, "placed again", Some("c-1"), None).await.unwrap_err();
    handler.answer(&received).await;
    until_finished(&fixture, "c-1").await;
    let answer = dispatch(&living, command("c-1", "durable.dies")).await;
    assert_eq!(text_of(answer.payload.as_ref()), "handler-2");
    assert_eq!(events_stored(&living).await, 1);
}

/// A clock that ran ahead and was set right leaves times that are yet to come.
#[tokio::test]
async fn a_command_is_finished_by_another_node_after_the_clock_of_the_database_went_back() {
    let Some(mut fixture) = nodes_accepting("durable-clock", 2).await else {
        return;
    };
    let dying = fixture.channel_to(1, "default").await;
    let living = fixture.channel_to(0, "default").await;
    let _unanswered = start(&dying, command("c-1", "durable.clock"));
    until_accepted(&fixture, "c-1").await;
    let ahead = "UPDATE nodes SET seen_at = seen_at + interval '1 h', steady_since = steady_since + interval '1 h'";
    assert_eq!(fixture.in_database(ahead).await, "UPDATE 2");
    let refreshed = "SELECT count(*) FROM nodes WHERE seen_at <= now()";
    tokio::time::timeout(EVENTUALLY, async {
        while fixture.in_database(refreshed).await != "2" {}
    })
    .await
    .expect("both nodes say again that they are there");

    fixture.crash(1);
    let mut handler = handler_of(&living, "durable.clock").await;

    let received = tokio::time::timeout(DEATH_NOTICED, handler.command_or_wait())
        .await
        .expect("the command is claimed once its node is known to be gone");
    assert_eq!(received, command("c-1", "durable.clock"));
    handler.answer(&received).await;
    until_finished(&fixture, "c-1").await;
}

#[tokio::test]
async fn a_node_that_stops_gives_its_commands_back() {
    let Some(mut fixture) = nodes_accepting("durable-stops", 2).await else {
        return;
    };
    let stopping = fixture.channel_to(1, "default").await;
    let staying = fixture.channel_to(0, "default").await;
    let unanswered = start(&stopping, command("c-1", "durable.stops"));
    until_accepted(&fixture, "c-1").await;

    fixture.stop(1).await;
    // Its sender is told to ask again, not that nobody handles it: it stays accepted.
    assert_eq!(answer_of(unanswered).await.error_code, NOT_DISPATCHED);
    // Given back, not left to be found once the node is known to be gone.
    let given_back = "SELECT count(*) FROM accepted_commands WHERE id = 'c-1' AND node IS NULL";
    assert_eq!(fixture.in_database(given_back).await.trim(), "1");
    let mut handler = handler_of(&staying, "durable.stops").await;

    let received = tokio::time::timeout(EVENTUALLY / 2, handler.command_or_wait())
        .await
        .expect("the command is claimed");
    assert_eq!(received, command("c-1", "durable.stops"));
    handler.answer(&received).await;
    until_finished(&fixture, "c-1").await;
}

/// While the database is away no node can say that it is there, and each is still at its commands.
#[tokio::test]
async fn a_command_under_way_stays_with_its_node_after_the_database_was_away() {
    let Some(fixture) = nodes_accepting("durable-outage", 2).await else {
        return;
    };
    let first = fixture.channel_to(0, "default").await;
    let second = fixture.channel_to(1, "default").await;
    let mut working = handler_of(&first, "durable.outage").await;
    let sent = start(&first, command("c-1", "durable.outage"));
    let received = working.command().await;
    let mut idle = handler_of(&second, "durable.outage").await;

    let away = "UPDATE nodes SET seen_at = seen_at - interval '15 s'";
    assert_eq!(fixture.in_database(away).await, "UPDATE 2");
    let again = start(&second, command("c-1", "durable.outage"));
    assert_eq!(idle.command_soon().await, None);
    assert_eq!(working.command_soon().await, None);

    working.answer(&received).await;
    let answer = answer_of(sent).await;
    assert_eq!(text_of(answer.payload.as_ref()), "handler-1");
    assert_eq!(answer_of(again).await, answer);
    assert_eq!(idle.command_soon().await, None);
}

#[tokio::test]
async fn a_node_that_starts_again_gives_back_what_it_had() {
    let Some(mut fixture) = nodes_accepting("durable-again", 2).await else {
        return;
    };
    let dying = fixture.channel_to(1, "default").await;
    let staying = fixture.channel_to(0, "default").await;
    let _unanswered = start(&dying, command("c-1", "durable.again"));
    until_accepted(&fixture, "c-1").await;

    // The node lives on by its name, but not what it was doing.
    fixture.crash(1);
    fixture.start_again(1).await;
    let mut handler = handler_of(&staying, "durable.again").await;

    let received = redelivered(&mut handler).await;
    assert_eq!(received, command("c-1", "durable.again"));
    handler.answer(&received).await;
    until_finished(&fixture, "c-1").await;
}

#[tokio::test]
async fn a_claimed_command_follows_its_handler_to_another_node() {
    let Some(mut fixture) = nodes_accepting("durable-moves", 3).await else {
        return;
    };
    let stopping = fixture.channel_to(2, "default").await;
    let _unanswered = start(&stopping, command("c-1", "durable.moves"));
    until_accepted(&fixture, "c-1").await;
    fixture.stop(2).await;
    let mut handler = handler_of(&fixture.channel_to(0, "default").await, "durable.moves").await;
    redelivered(&mut handler).await;

    handler.hang_up();
    let mut handler = handler_of(&fixture.channel_to(1, "default").await, "durable.moves").await;

    let received = redelivered(&mut handler).await;
    assert_eq!(received, command("c-1", "durable.moves"));
    handler.answer(&received).await;
    until_finished(&fixture, "c-1").await;
}

/// Starts two nodes whose context `default` accepts commands, with a handler of `name` on
/// the second, which the first reaches through a relay, and a command `c-1` that was sent
/// to the first and is with that handler. Then the first node dies as a host that loses
/// power does: nothing is closed, and nothing is heard from it again. Its tasks live on in
/// this process, cut off from the other node.
///
/// Returns the fixture, a channel to the node that is left, the handler, and the command
/// it was given.
async fn handler_whose_senders_node_died(
    prefix: &str,
    name: &str,
) -> Option<(Fixture, common::ContextChannel, Handler, Command)> {
    let (mut fixture, node, relay) = node_behind_a_relay(prefix).await?;
    assert_eq!(accept_commands(&fixture, "default", json!(3_600_000)).await, 204);
    let handling = fixture.channel_to(node, "default").await;
    let sending = fixture.channel_to(0, "default").await;
    let mut handler = handler_of(&handling, name).await;
    let _unanswered = start(&sending, command("c-1", name));
    let received = handler.command().await;
    relay.stall();
    fixture.crash(0);
    // The relay stays as it is for as long as the test runs.
    std::mem::forget(relay);
    Some((fixture, handling, handler, received))
}

#[tokio::test]
async fn the_answer_of_a_handler_is_kept_when_the_senders_node_died_without_a_word() {
    let Some((fixture, handling, mut handler, received)) =
        handler_whose_senders_node_died("durable-still", "durable.still").await
    else {
        return;
    };

    // The handler's node cannot know yet that the other is gone. The answer is recorded all
    // the same, and ends the command.
    handler.answer(&received).await;
    until_finished(&fixture, "c-1").await;

    let again = tokio::time::timeout(DEATH_NOTICED, handler.command_or_wait()).await;
    assert!(again.is_err(), "{again:?}");
    let answer = dispatch(&handling, command("c-1", "durable.still")).await;
    assert_eq!(text_of(answer.payload.as_ref()), "handler-1");
    assert_eq!(handler.command_soon().await, None);
}

#[tokio::test]
async fn a_sender_that_asks_again_after_its_node_died_gets_the_answer_of_the_handler_still_at_it() {
    let Some((fixture, handling, mut handler, received)) =
        handler_whose_senders_node_died("durable-asks", "durable.asks").await
    else {
        return;
    };

    let asked_again = start(&handling, command("c-1", "durable.asks"));

    // The node that is left takes the command over once the other is known to be gone, and
    // waits for the handler that is still at it.
    let taken_over = format!(
        "SELECT count(*) FROM accepted_commands WHERE id = 'c-1' AND node = '{}'",
        fixture.node(1)
    );
    tokio::time::timeout(DEATH_NOTICED, until_stored_whenever(&fixture, &taken_over, "1"))
        .await
        .expect("the command is taken over");
    assert_eq!(handler.command_soon().await, None);
    handler.answer(&received).await;
    assert_eq!(text_of(answer_of(asked_again).await.payload.as_ref()), "handler-1");
    assert_eq!(handler.command_soon().await, None);
    until_finished(&fixture, "c-1").await;
}

#[tokio::test]
async fn a_handler_still_at_a_command_is_waited_for_past_the_deadline() {
    let Some(mut fixture) = nodes("durable-works", 2).await else {
        return;
    };
    let deadline = Duration::from_millis(1_500);
    assert_eq!(accept_commands(&fixture, "default", json!(1_500)).await, 204);
    let handling = fixture.channel_to(0, "default").await;
    let sending = fixture.channel_to(1, "default").await;
    let mut handler = handler_of(&handling, "durable.works").await;
    let _unanswered = start(&sending, command("c-1", "durable.works"));
    let received = handler.command().await;

    // The node the command was sent to stops, and its sender asks the other one, which the
    // handler is connected to.
    fixture.stop(1).await;
    let asked_again = start(&handling, command("c-1", "durable.works"));
    tokio::time::sleep(deadline * 2).await;

    // The deadline ends the attempts, not a handler at work.
    assert!(!asked_again.is_finished(), "the handler is waited for");
    handler.answer(&received).await;
    assert_eq!(text_of(answer_of(asked_again).await.payload.as_ref()), "handler-1");
    assert_eq!(handler.command_soon().await, None);
}

/// The metadata of a call in the context `orders` that presents `token`.
fn presenting(token: &str) -> MetadataMap {
    let mut metadata = MetadataMap::new();
    metadata.insert(CONTEXT_METADATA_KEY, MetadataValue::from_static("orders"));
    metadata.insert(ACCESS_TOKEN_METADATA_KEY, MetadataValue::try_from(token).unwrap());
    metadata
}

#[tokio::test]
async fn a_command_reaches_a_handler_on_another_node_after_the_token_of_its_sender_expired() {
    if common::embedded() {
        return;
    }
    let issuer = Issuer::new();
    let mut fixture = Fixture::start_as("durable-token", issuer.access().await).await;
    let second = fixture.add_server().await;
    let admin = issuer.token("operator", &["lamport-system:admin"]);
    let http = reqwest::Client::new();
    let created = http
        .post(format!("{}/api/v1/contexts", fixture.http(0)))
        .bearer_auth(&admin)
        .json(&json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    let accepting = http
        .put(format!("{}/api/v1/contexts/orders/commands", fixture.http(0)))
        .bearer_auth(&admin)
        .json(&json!({ "deadlineMs": 3_600_000 }))
        .send()
        .await
        .unwrap();
    assert_eq!(accepting.status(), 204);
    let connect = async |server| {
        CommandServiceClient::connect(fixture.grpc(server))
            .await
            .expect("the server accepts")
    };
    let place = |id: &str| Command {
        message_identifier: id.to_owned(),
        name: "place".to_owned(),
        ..Command::default()
    };

    // Sent with a token that is good for a moment, to a node without a handler for it.
    let lifetime = 6;
    let brief = issuer.sign(&json!({
        "sub": "orders-service", "exp": common::identity::now() + lifetime, "permissions": ["orders:write"],
    }));
    let mut sender = connect(second).await;
    let sent = Request::from_parts(presenting(&brief), tonic::Extensions::default(), place("c-1"));
    let unanswered = tokio::spawn(async move { sender.dispatch(sent).await });
    until_accepted(&fixture, "c-1").await;
    tokio::time::sleep(Duration::from_secs(lifetime + 1)).await;

    // A handler connects to the other node, which takes the sender's token no longer.
    let token = issuer.token("orders-service", &["orders:write"]);
    let (requests, outbound) = tokio::sync::mpsc::channel(8);
    let from_handler = |request| CommandProviderOutbound {
        request: Some(request),
        ..CommandProviderOutbound::default()
    };
    for request in [
        FromHandler::Subscribe(CommandSubscription {
            command: "place".to_owned(),
            client_id: "handler".to_owned(),
            load_factor: 100,
            ..CommandSubscription::default()
        }),
        FromHandler::FlowControl(FlowControl {
            client_id: "handler".to_owned(),
            permits: 10,
        }),
    ] {
        requests.send(from_handler(request)).await.unwrap();
    }
    let stream = Request::from_parts(
        presenting(&token),
        tonic::Extensions::default(),
        tokio_stream::wrappers::ReceiverStream::new(outbound),
    );
    let mut commands = connect(0).await.open_stream(stream).await.unwrap().into_inner();
    let received = tokio::time::timeout(EVENTUALLY * 2, async {
        loop {
            let message = commands.message().await.expect("the stream is open");
            if let Some(ToHandler::Command(command)) = message.expect("the stream goes on").request {
                return command;
            }
        }
    })
    .await
    .expect("the handler's node claims the command, and gives it to the handler");
    assert_eq!(received.message_identifier, "c-1");
    let answer = FromHandler::CommandResponse(CommandResponse {
        request_identifier: received.message_identifier,
        ..CommandResponse::default()
    });
    requests.send(from_handler(answer)).await.unwrap();
    until_finished(&fixture, "c-1").await;

    // The call that sent it is told to ask again, and is answered when it does.
    let first = tokio::time::timeout(EVENTUALLY, unanswered)
        .await
        .expect("the first call is answered")
        .expect("the dispatch goes well")
        .expect("a dispatched command is answered, never refused")
        .into_inner();
    assert_eq!(first.error_code, NOT_DISPATCHED, "{first:?}");
    let again = Request::from_parts(presenting(&token), tonic::Extensions::default(), place("c-1"));
    let answer = connect(second).await.dispatch(again).await.unwrap().into_inner();
    assert_eq!(answer.error_code, "", "{answer:?}");
}

#[tokio::test]
async fn a_command_sent_to_another_node_meanwhile_waits_for_the_same_answer() {
    let Some(fixture) = nodes_accepting("durable-twice", 2).await else {
        return;
    };
    let first = fixture.channel_to(0, "default").await;
    let second = fixture.channel_to(1, "default").await;
    let mut handler = handler_of(&first, "durable.twice").await;
    let one = start(&first, command("c-1", "durable.twice"));
    let received = handler.command().await;
    let two = start(&second, command("c-1", "durable.twice"));

    assert_eq!(handler.command_soon().await, None);
    handler.answer(&received).await;

    let answer = answer_of(one).await;
    assert_eq!(answer_of(two).await, answer);
    assert_eq!(handler.command_soon().await, None);
}

#[tokio::test]
async fn a_copy_that_waited_on_another_node_is_answered_from_the_record_made_meanwhile() {
    let Some(fixture) = nodes_accepting("durable-copy", 2).await else {
        return;
    };
    let first = fixture.channel_to(1, "default").await;
    let second = fixture.channel_to(0, "default").await;
    // Nobody handles it, so the node it was sent to has it and waits.
    let _unanswered = start(&first, command("c-1", "durable.copy"));
    let held = |node: usize| {
        format!(
            "SELECT count(*) FROM accepted_commands WHERE id = 'c-1' AND node = '{}'",
            fixture.node(node)
        )
    };
    until_stored(&fixture, &held(1), "1").await;
    let copy = start(&second, command("c-1", "durable.copy"));
    tokio::time::sleep(SETTLE).await;
    assert!(!copy.is_finished(), "the copy waits for the node that has the command");

    // The command ends with a record, as the node of a handler writes it, and its handler
    // is gone by the time the other node looks again.
    let finished = "WITH ended AS (DELETE FROM accepted_commands WHERE id = 'c-1' RETURNING context_id, id, name) \
                    INSERT INTO commands (context_id, id, name) SELECT context_id, id, name FROM ended";
    fixture.in_database(finished).await;

    // The copy is answered from the record, though no handler is in reach to give it to.
    assert_done_without_result(&answer_of(copy).await, "c-1");
    until_ended(&fixture, "c-1").await;
}

#[tokio::test]
async fn a_command_that_a_node_has_and_does_not_see_through_is_given_back_after_a_claim_that_failed() {
    let Some(fixture) = nodes_accepting("durable-stray", 1).await else {
        return;
    };
    let channel = fixture.channel("default").await;
    let mut handler = handler_of(&channel, "durable.stray").await;
    // The node has accepted one command, so what an earlier run had is given back by now.
    let pending = start(&channel, command("c-0", "durable.stray"));
    let received = handler.command().await;
    handler.answer(&received).await;
    assert_eq!(answer_of(pending).await.error_code, "");

    // Another command waits here, and is this node's to see through all along.
    let _waits = start(&channel, command("c-2", "durable.waits"));
    until_accepted(&fixture, "c-2").await;
    let held = "SELECT node, hold FROM accepted_commands WHERE id = 'c-2'";
    let hold = fixture.in_database(held).await;

    // A claim that the database made and the node never heard of: the command is the
    // node's by its row, and no task of the node sees it through.
    leave_under_name(&fixture, &command("c-1", "durable.stray")).await;
    // Nothing gives it to the handler: a living node has it.
    assert_eq!(handler.command_soon().await, None);

    // The next claims fail: for as long as the column has another name, at least one is made.
    fixture
        .in_database("ALTER TABLE accepted_commands RENAME COLUMN deadline_at TO renamed")
        .await;
    tokio::time::sleep(CLAIM_INTERVAL + Duration::from_secs(1)).await;
    fixture
        .in_database("ALTER TABLE accepted_commands RENAME COLUMN renamed TO deadline_at")
        .await;

    // After a claim whose outcome it does not know, the node gives back what it has and does
    // not see through, and claims it as any other.
    let received = redelivered(&mut handler).await;
    assert_eq!(received, command("c-1", "durable.stray"));
    handler.answer(&received).await;
    until_finished(&fixture, "c-1").await;
    assert_eq!(
        fixture.in_database(held).await,
        hold,
        "what the node sees through stays its own"
    );
}

/// A process that was replaced while it stood still may accept a command under its name before
/// it finds that out. Its successor has the name, and nobody sees that command through.
#[tokio::test]
async fn a_command_that_another_process_left_under_the_name_of_a_node_is_given_back() {
    let Some(fixture) = nodes_accepting("durable-left", 1).await else {
        return;
    };
    let channel = fixture.channel("default").await;
    let mut handler = handler_of(&channel, "durable.left").await;
    // The node has accepted one command, so what an earlier run had is given back by now.
    let pending = start(&channel, command("c-0", "durable.left"));
    let received = handler.command().await;
    handler.answer(&received).await;
    assert_eq!(answer_of(pending).await.error_code, "");

    leave_under_name(&fixture, &command("c-1", "durable.left")).await;

    let received = tokio::time::timeout(STRAYS_NOTICED, handler.command_or_wait())
        .await
        .expect("the command is given to a handler");
    assert_eq!(received, command("c-1", "durable.left"));
    handler.answer(&received).await;
    until_finished(&fixture, "c-1").await;
}

/// Records the accepted command `id` as one whose events are stored, as the append of a
/// handler does that the node which has the command hears nothing more of.
async fn record_behind_its_back(fixture: &Fixture, id: &str) {
    let recorded = format!(
        "INSERT INTO commands (context_id, id, name) SELECT context_id, id, name FROM accepted_commands \
         WHERE id = '{id}'"
    );
    fixture.in_database(&recorded).await;
}

#[tokio::test]
async fn a_record_made_while_a_command_waited_is_its_answer_at_the_deadline() {
    let Some(fixture) = nodes("durable-recorded", 1).await else {
        return;
    };
    assert_eq!(accept_commands(&fixture, "default", json!(6_000)).await, 204);
    let channel = fixture.channel("default").await;
    let pending = start(&channel, command("c-1", "durable.recorded"));
    until_accepted(&fixture, "c-1").await;

    record_behind_its_back(&fixture, "c-1").await;

    // No handler comes, so nothing has the node look before the deadline. It looks then,
    // and does not tell the sender of a command that is done that nobody handled it.
    assert_done_without_result(&answer_of(pending).await, "c-1");
    until_ended(&fixture, "c-1").await;
}

#[tokio::test]
async fn a_record_made_after_the_handler_was_lost_is_found_without_another_handler() {
    let Some(fixture) = nodes_accepting("durable-after", 1).await else {
        return;
    };
    let channel = fixture.channel("default").await;
    let mut handler = handler_of(&channel, "durable.after").await;
    let pending = start(&channel, command("c-1", "durable.after"));
    handler.command().await;
    handler.hang_up();
    // The node has seen the handler leave, paused, and found nothing recorded.
    tokio::time::sleep(FIRST_PAUSE + SETTLE * 2).await;
    assert!(!pending.is_finished(), "the command waits for another handler");

    record_behind_its_back(&fixture, "c-1").await;

    // A handler that counts as lost may still have been at it, so the node looks again
    // from time to time, long before the deadline.
    assert_done_without_result(&answer_of(pending).await, "c-1");
    until_ended(&fixture, "c-1").await;
}

#[tokio::test]
async fn a_record_made_after_the_handler_was_lost_is_found_while_other_handlers_come_and_go() {
    let Some(fixture) = nodes_accepting("durable-churn", 1).await else {
        return;
    };
    let channel = fixture.channel("default").await;
    let mut handler = handler_of(&channel, "durable.churn").await;
    let pending = start(&channel, command("c-1", "durable.churn"));
    handler.command().await;
    handler.hang_up();
    // Handlers of another command change all the time, more often than the node looks.
    let other = channel.clone();
    let churn = tokio::spawn(async move {
        let mut handler = Handler::connect(other, "handler-2");
        loop {
            handler.subscribe("durable.other").await;
            tokio::time::sleep(SETTLE).await;
            handler.unsubscribe("durable.other").await;
            tokio::time::sleep(SETTLE).await;
        }
    });
    tokio::time::sleep(FIRST_PAUSE + SETTLE * 2).await;
    assert!(!pending.is_finished(), "the command waits for another handler");

    record_behind_its_back(&fixture, "c-1").await;

    assert_done_without_result(&answer_of(pending).await, "c-1");
    churn.abort();
}

#[tokio::test]
async fn a_command_is_not_given_up_at_its_deadline_while_its_state_cannot_be_read() {
    let Some(fixture) = nodes("durable-unread", 1).await else {
        return;
    };
    let deadline = Duration::from_secs(6);
    assert_eq!(accept_commands(&fixture, "default", json!(6_000)).await, 204);
    let channel = fixture.channel("default").await;
    let pending = start(&channel, command("c-1", "durable.unread"));
    until_accepted(&fixture, "c-1").await;
    record_behind_its_back(&fixture, "c-1").await;
    // Reading the state fails for as long as the column has another name.
    fixture
        .in_database("ALTER TABLE commands RENAME COLUMN answer TO renamed")
        .await;

    tokio::time::sleep(deadline + SETTLE).await;
    assert!(!pending.is_finished(), "whether the command is done is not known");
    fixture
        .in_database("ALTER TABLE commands RENAME COLUMN renamed TO answer")
        .await;

    assert_done_without_result(&answer_of(pending).await, "c-1");
    until_ended(&fixture, "c-1").await;
}

#[tokio::test]
async fn an_error_of_a_handler_waits_until_it_is_known_whether_the_events_are_stored() {
    let Some(fixture) = nodes_accepting("durable-doubt", 1).await else {
        return;
    };
    let channel = fixture.channel("default").await;
    let mut handler = handler_of(&channel, "durable.doubt").await;
    let pending = start(&channel, command("c-1", "durable.doubt"));
    handler.command().await;
    append(&channel, "placed", Some("c-1"), None)
        .await
        .expect("the handler's events are stored");
    // Reading the record fails for as long as the column has another name.
    fixture
        .in_database("ALTER TABLE commands RENAME COLUMN answer TO renamed")
        .await;

    handler.respond(failure_of("c-1")).await;

    tokio::time::sleep(SETTLE * 2).await;
    assert!(!pending.is_finished(), "whether the command is done is not known");
    fixture
        .in_database("ALTER TABLE commands RENAME COLUMN renamed TO answer")
        .await;
    assert_done_without_result(&answer_of(pending).await, "c-1");
    until_ended(&fixture, "c-1").await;
}

#[tokio::test]
async fn a_command_that_lost_a_handler_is_not_said_to_have_reached_none() {
    let fixture = accepting(Duration::from_secs(4)).await;
    let channel = fixture.channel("default").await;
    let mut first = handler_of(&channel, "durable.partly").await;
    let pending = start(&channel, command("c-1", "durable.partly"));
    first.command().await;
    first.hang_up();
    // The next one never takes it, for want of a permit.
    let mut second = Handler::connect(channel.clone(), "handler-2");
    second.subscribe("durable.partly").await;

    // The first may have done part of its work, which is what the sender has to know.
    assert_eq!(answer_of(pending).await.error_code, HANDLER_LOST);
}

#[tokio::test]
async fn a_command_that_a_node_does_not_see_through_is_given_back_after_an_accept_that_failed() {
    let Some(fixture) = nodes_accepting("durable-late", 1).await else {
        return;
    };
    let channel = fixture.channel("default").await;
    // The node has accepted one command, so what an earlier run had is given back by now.
    let _waits = start(&channel, command("c-0", "durable.late"));
    until_accepted(&fixture, "c-0").await;
    // An accept that the database made after the node had given up on it.
    let stray = format!(
        "INSERT INTO accepted_commands (context_id, id, name, body, node, hold, deadline_at) \
         SELECT id, 'c-1', 'durable.late', '', '{}', nextval('accepted_command_holds'), \
           now() + interval '1 hour' FROM contexts WHERE name = 'default'",
        fixture.node(0)
    );
    fixture.in_database(&stray).await;

    // No handler is connected, so the node makes no claim: only its accept fails.
    fixture
        .in_database("ALTER TABLE accepted_commands RENAME COLUMN deadline_at TO renamed")
        .await;
    let _accepted_late = start(&channel, command("c-2", "durable.late"));
    tokio::time::sleep(SETTLE * 2).await;
    fixture
        .in_database("ALTER TABLE accepted_commands RENAME COLUMN renamed TO deadline_at")
        .await;

    let held = "SELECT string_agg(id, ',' ORDER BY id) FROM accepted_commands WHERE node IS NOT NULL";
    until_stored(&fixture, held, "c-0,c-2").await;
}

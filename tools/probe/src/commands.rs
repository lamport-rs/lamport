//! The command scenario: scripted handlers subscribe on the command stream, and commands are
//! dispatched at them in every way a sender and a handler can meet or miss each other.
//!
//! Identifiers the server generates differ from run to run and are printed as `<id>`. What
//! each handler received is printed after the dispatch that caused it, handler by handler.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use lamport_frontend::proto::grpc::command::command_provider_inbound::Request as Inbound;
use lamport_frontend::proto::grpc::command::command_provider_outbound::Request as Outbound;
use lamport_frontend::proto::grpc::command::command_service_client::CommandServiceClient;
use lamport_frontend::proto::grpc::command::{Command, CommandProviderOutbound, CommandResponse, CommandSubscription};
use lamport_frontend::proto::grpc::meta_data_value::Data;
use lamport_frontend::proto::grpc::{
    ErrorMessage, FlowControl, InstructionAck, MetaDataValue, ProcessingInstruction, ProcessingKey, SerializedObject,
};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Response, Status};

use crate::processors::stable;
use crate::{Intercepted, QUIET};

/// How long the probe gives the server to take in a subscription or a handler's departure.
const SETTLE: Duration = Duration::from_millis(500);

/// Error code a handler reports for a command it could not execute.
const EXECUTION_ERROR: &str = "AXONIQ-4002";

/// How a scripted handler answers a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    /// With a result.
    Success,
    /// With an error.
    Failure,
    /// Not at all.
    Silence,
}

/// What a scripted handler does, shared with the task that plays it.
#[derive(Debug)]
struct Script {
    answer: Answer,
    /// What the handler received since it was last printed.
    received: Vec<String>,
}

/// A scripted application instance that handles commands.
struct Handler {
    name: &'static str,
    script: Arc<Mutex<Script>>,
    requests: Option<mpsc::Sender<CommandProviderOutbound>>,
}

fn text(value: &str) -> MetaDataValue {
    MetaDataValue {
        data: Some(Data::TextValue(value.to_owned())),
    }
}

pub(crate) fn number(value: i64) -> MetaDataValue {
    MetaDataValue {
        data: Some(Data::NumberValue(value)),
    }
}

pub(crate) fn instruction(key: ProcessingKey, value: MetaDataValue) -> ProcessingInstruction {
    ProcessingInstruction {
        key: key.into(),
        value: Some(value),
    }
}

pub(crate) fn payload(value: &str) -> SerializedObject {
    SerializedObject {
        r#type: "string".to_owned(),
        revision: String::new(),
        data: value.as_bytes().to_vec(),
    }
}

/// Builds a command of the sender `probe-sender`, identified by `id`.
fn command(id: &str, name: &str, instructions: Vec<ProcessingInstruction>) -> Command {
    Command {
        message_identifier: id.to_owned(),
        name: name.to_owned(),
        timestamp: 1_700_000_000_000,
        payload: Some(payload(id)),
        processing_instructions: instructions,
        client_id: "probe-sender".to_owned(),
        component_name: "probe-app".to_owned(),
        ..Command::default()
    }
}

fn outbound(request: Outbound, instruction_id: &str) -> CommandProviderOutbound {
    CommandProviderOutbound {
        request: Some(request),
        instruction_id: instruction_id.to_owned(),
    }
}

impl Handler {
    fn connect(channel: Intercepted, name: &'static str) -> Self {
        let (requests, inbound) = mpsc::channel(64);
        let script = Arc::new(Mutex::new(Script {
            answer: Answer::Success,
            received: Vec::new(),
        }));
        // The server sends no response headers before its first message, so the stream is
        // opened by the task that reads it.
        let (weak, played) = (requests.downgrade(), Arc::clone(&script));
        tokio::spawn(async move {
            let opened = CommandServiceClient::new(channel)
                .open_stream(ReceiverStream::new(inbound))
                .await;
            match opened {
                Ok(response) => play(name, response.into_inner(), weak, played).await,
                Err(status) => {
                    let mut script = played.lock().unwrap_or_else(PoisonError::into_inner);
                    script.received.push(format!(
                        "OPEN-ERR code={:?} message={:?} metadata={:?}",
                        status.code(),
                        status.message(),
                        status.metadata()
                    ));
                }
            }
        });
        Self {
            name,
            script,
            requests: Some(requests),
        }
    }

    fn script(&self) -> std::sync::MutexGuard<'_, Script> {
        self.script.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn send(&self, request: Outbound, instruction_id: &str) {
        if let Some(requests) = &self.requests {
            let _ignored = requests.send(outbound(request, instruction_id)).await;
        }
    }

    fn subscription(&self, command: &str, load_factor: i32) -> CommandSubscription {
        CommandSubscription {
            message_id: format!("sub-{}-{command}", self.name),
            command: command.to_owned(),
            component_name: "probe-app".to_owned(),
            client_id: self.name.to_owned(),
            load_factor,
        }
    }

    /// Subscribes to `command`, asking for an acknowledgement under `instruction_id` unless it is empty.
    async fn subscribe(&self, command: &str, load_factor: i32, instruction_id: &str) {
        self.send(
            Outbound::Subscribe(self.subscription(command, load_factor)),
            instruction_id,
        )
        .await;
    }

    async fn unsubscribe(&self, command: &str, instruction_id: &str) {
        self.send(Outbound::Unsubscribe(self.subscription(command, 0)), instruction_id)
            .await;
    }

    async fn permit(&self, permits: i64) {
        let permits = FlowControl {
            client_id: self.name.to_owned(),
            permits,
        };
        self.send(Outbound::FlowControl(permits), "").await;
    }

    fn answer_with(&self, answer: Answer) {
        self.script().answer = answer;
    }

    fn hang_up(&mut self) {
        self.requests = None;
    }

    /// Prints what the handler received since the last time, under `label`.
    fn show_received(&self, label: &str) {
        let received = std::mem::take(&mut self.script().received);
        println!("## {label}: received by {}", self.name);
        for line in &received {
            println!("RECEIVED {line}");
        }
        println!();
    }
}

/// Plays a handler until it hangs up or the server ends its stream: notes everything it
/// receives and answers each command as scripted.
async fn play(
    name: &'static str,
    mut inbound: tonic::Streaming<lamport_frontend::proto::grpc::command::CommandProviderInbound>,
    requests: mpsc::WeakSender<CommandProviderOutbound>,
    script: Arc<Mutex<Script>>,
) {
    loop {
        let received = match inbound.message().await {
            Ok(Some(received)) => received,
            Ok(None) => {
                let mut script = script.lock().unwrap_or_else(PoisonError::into_inner);
                script
                    .received
                    .push("END-OK (the server completed the stream)".to_owned());
                return;
            }
            Err(status) => {
                let mut script = script.lock().unwrap_or_else(PoisonError::into_inner);
                script.received.push(format!(
                    "END-ERR code={:?} message={:?} metadata={:?}",
                    status.code(),
                    status.message(),
                    status.metadata()
                ));
                return;
            }
        };
        let answer = {
            let mut script = script.lock().unwrap_or_else(PoisonError::into_inner);
            script.received.push(stable(&format!("{received:?}")));
            script.answer
        };
        let Some(requests) = requests.upgrade() else { return };
        if !received.instruction_id.is_empty() {
            let acknowledged = InstructionAck {
                instruction_id: received.instruction_id.clone(),
                success: true,
                error: None,
            };
            let _ignored = requests.send(outbound(Outbound::Ack(acknowledged), "")).await;
        }
        let Some(Inbound::Command(command)) = received.request else {
            continue;
        };
        let response = match answer {
            Answer::Silence => continue,
            Answer::Success => CommandResponse {
                message_identifier: format!("answer-to-{}", command.message_identifier),
                payload: Some(payload(&format!("{name} handled {}", command.message_identifier))),
                request_identifier: command.message_identifier,
                ..CommandResponse::default()
            },
            Answer::Failure => CommandResponse {
                message_identifier: format!("answer-to-{}", command.message_identifier),
                error_code: EXECUTION_ERROR.to_owned(),
                error_message: Some(ErrorMessage {
                    message: "the probe refuses".to_owned(),
                    location: name.to_owned(),
                    details: vec!["a detail".to_owned()],
                    error_code: EXECUTION_ERROR.to_owned(),
                }),
                request_identifier: command.message_identifier,
                ..CommandResponse::default()
            },
        };
        let _ignored = requests.send(outbound(Outbound::CommandResponse(response), "")).await;
    }
}

fn shown(label: &str, result: &Result<Response<CommandResponse>, Status>) {
    match result {
        Ok(response) => println!(
            "## {label}\nOK {}\n",
            stable(&format!("{:?} metadata={:?}", response.get_ref(), response.metadata()))
        ),
        Err(status) => println!(
            "## {label}\nERR code={:?} message={:?} metadata={:?}\n",
            status.code(),
            status.message(),
            status.metadata()
        ),
    }
}

/// A dispatch that is still under way.
struct Pending {
    label: String,
    call: JoinHandle<Result<Response<CommandResponse>, Status>>,
}

/// Dispatches `command` without waiting for its answer.
fn start(channel: &Intercepted, label: &str, command: Command) -> Pending {
    let mut client = CommandServiceClient::new(channel.clone());
    Pending {
        label: label.to_owned(),
        call: tokio::spawn(async move { client.dispatch(command).await }),
    }
}

impl Pending {
    /// Prints the answer if there is one within the quiet period, and gives the dispatch
    /// back if there is none yet.
    async fn settle(mut self, when: &str) -> Option<Self> {
        let label = format!("{} ({when})", self.label);
        match tokio::time::timeout(QUIET, &mut self.call).await {
            Ok(Ok(result)) => {
                shown(&label, &result);
                None
            }
            Ok(Err(joined)) => {
                println!("## {label}\nABORTED {joined}\n");
                None
            }
            Err(_) => {
                println!("## {label}\nQUIET (no answer yet)\n");
                Some(self)
            }
        }
    }

    /// Gives the dispatch up, as a sender that stops waiting does.
    fn cancel(self) {
        self.call.abort();
    }
}

/// Dispatches `command` and prints its answer, or that there is none yet.
async fn dispatch(channel: &Intercepted, label: &str, command: Command) -> Option<Pending> {
    start(channel, label, command).settle("at once").await
}

/// Runs the command scenario.
#[allow(clippy::too_many_lines, reason = "a linear script reads best in one place")]
pub(crate) async fn commands(channel: Intercepted) {
    let routed = |key: &str| vec![instruction(ProcessingKey::RoutingKey, text(key))];

    // Nobody handles anything yet.
    dispatch(
        &channel,
        "no_handler.dispatch",
        command("c-none", "probe.none", Vec::new()),
    )
    .await;
    dispatch(
        &channel,
        "no_handler.dispatch(empty identifier and name)",
        Command::default(),
    )
    .await;

    // A handler subscribes, and gives permits only afterwards.
    let mut first = Handler::connect(channel.clone(), "probe-handler-1");
    first.subscribe("probe.one", 100, "i-subscribe-1").await;
    tokio::time::sleep(SETTLE).await;
    first.show_received("subscribe(with an instruction identifier)");
    let waiting = dispatch(
        &channel,
        "no_permits.dispatch",
        command("c-wait", "probe.one", Vec::new()),
    )
    .await;
    first.permit(100).await;
    if let Some(waiting) = waiting {
        waiting.settle("after permits were given").await;
    }
    first.show_received("no_permits");

    // Answers: a result, an error, and what the handler is shown of a command.
    dispatch(
        &channel,
        "success.dispatch",
        command("c-success", "probe.one", Vec::new()),
    )
    .await;
    let mut full = command(
        "c-full",
        "probe.one",
        vec![
            instruction(ProcessingKey::RoutingKey, text("key-1")),
            instruction(ProcessingKey::Priority, number(7)),
            instruction(ProcessingKey::Timeout, number(5000)),
        ],
    );
    full.meta_data.insert("trace".to_owned(), text("t-1"));
    dispatch(
        &channel,
        "full.dispatch(routing key, priority, timeout, metadata)",
        full,
    )
    .await;
    first.show_received("success and full");
    first.answer_with(Answer::Failure);
    dispatch(
        &channel,
        "failure.dispatch",
        command("c-failure", "probe.one", Vec::new()),
    )
    .await;
    first.answer_with(Answer::Success);
    first.show_received("failure");

    // The same identifier twice.
    dispatch(
        &channel,
        "twice.dispatch(first)",
        command("c-twice", "probe.one", Vec::new()),
    )
    .await;
    dispatch(
        &channel,
        "twice.dispatch(second)",
        command("c-twice", "probe.one", Vec::new()),
    )
    .await;
    first.show_received("twice");

    // An answer nobody asked for, and an instruction that is none.
    first
        .send(
            Outbound::CommandResponse(CommandResponse {
                message_identifier: "answer-to-nothing".to_owned(),
                request_identifier: "c-unknown".to_owned(),
                ..CommandResponse::default()
            }),
            "i-stray-answer",
        )
        .await;
    if let Some(requests) = &first.requests {
        let _ignored = requests
            .send(CommandProviderOutbound {
                request: None,
                instruction_id: "i-empty".to_owned(),
            })
            .await;
    }
    first.subscribe("probe.quiet", 100, "").await;
    tokio::time::sleep(SETTLE).await;
    first.show_received("stray answer, empty instruction, subscribe(without an instruction identifier)");
    dispatch(
        &channel,
        "quiet_subscription.dispatch",
        command("c-quiet", "probe.quiet", Vec::new()),
    )
    .await;
    first.show_received("quiet subscription");

    // The same handler subscribes to the same command again.
    first.subscribe("probe.one", 100, "i-subscribe-again").await;
    tokio::time::sleep(SETTLE).await;
    dispatch(
        &channel,
        "subscribed_twice.dispatch",
        command("c-again", "probe.one", Vec::new()),
    )
    .await;
    first.show_received("subscribed twice");

    // A handler that never answers: a timeout the sender asked for, a sender that gives up,
    // and a handler that leaves.
    first.answer_with(Answer::Silence);
    let timed = dispatch(
        &channel,
        "silent.dispatch(timeout 1000 ms)",
        command(
            "c-timed",
            "probe.one",
            vec![instruction(ProcessingKey::Timeout, number(1000))],
        ),
    )
    .await;
    if let Some(timed) = timed {
        tokio::time::sleep(Duration::from_millis(1000)).await;
        if let Some(timed) = timed.settle("after the timeout").await {
            timed.cancel();
        }
    }
    if let Some(abandoned) = dispatch(
        &channel,
        "silent.dispatch(given up)",
        command("c-given-up", "probe.one", Vec::new()),
    )
    .await
    {
        abandoned.cancel();
    }
    tokio::time::sleep(SETTLE).await;
    first.show_received("silent, and the sender that gave up");
    let orphan = dispatch(
        &channel,
        "handler_leaves.dispatch",
        command("c-orphan", "probe.one", Vec::new()),
    )
    .await;
    first.hang_up();
    if let Some(orphan) = orphan {
        orphan.settle("after the handler hung up").await;
    }
    dispatch(
        &channel,
        "handler_left.dispatch",
        command("c-left", "probe.one", Vec::new()),
    )
    .await;

    // Unsubscribing.
    let second = Handler::connect(channel.clone(), "probe-handler-2");
    second.permit(100).await;
    second.subscribe("probe.two", 100, "i-subscribe-2").await;
    tokio::time::sleep(SETTLE).await;
    dispatch(
        &channel,
        "before_unsubscribe.dispatch",
        command("c-before", "probe.two", Vec::new()),
    )
    .await;
    second.unsubscribe("probe.two", "i-unsubscribe-2").await;
    second.unsubscribe("probe.never", "i-unsubscribe-unknown").await;
    tokio::time::sleep(SETTLE).await;
    dispatch(
        &channel,
        "after_unsubscribe.dispatch",
        command("c-after", "probe.two", Vec::new()),
    )
    .await;
    second.show_received("unsubscribe");

    // Two handlers of one command: who gets which routing key, and whether a key stays.
    let third = Handler::connect(channel.clone(), "probe-handler-3");
    third.permit(100).await;
    second.subscribe("probe.shared", 100, "i-shared-2").await;
    third.subscribe("probe.shared", 100, "i-shared-3").await;
    tokio::time::sleep(SETTLE).await;
    for round in ["first", "second"] {
        for key in 0..8 {
            let label = format!("shared.dispatch(key-{key}, {round} round)");
            let id = format!("c-shared-{round}-{key}");
            dispatch(
                &channel,
                &label,
                command(&id, "probe.shared", routed(&format!("key-{key}"))),
            )
            .await;
        }
    }
    for number in 0..4 {
        let id = format!("c-unkeyed-{number}");
        dispatch(
            &channel,
            "shared.dispatch(no routing key)",
            command(&id, "probe.shared", Vec::new()),
        )
        .await;
    }
    second.show_received("shared");
    third.show_received("shared");

    // Permits run out: two permits, three commands.
    let fourth = Handler::connect(channel.clone(), "probe-handler-4");
    fourth.subscribe("probe.metered", 100, "i-metered").await;
    fourth.permit(2).await;
    tokio::time::sleep(SETTLE).await;
    dispatch(
        &channel,
        "metered.dispatch(1 of 2 permits)",
        command("c-metered-1", "probe.metered", Vec::new()),
    )
    .await;
    dispatch(
        &channel,
        "metered.dispatch(2 of 2 permits)",
        command("c-metered-2", "probe.metered", Vec::new()),
    )
    .await;
    let over = dispatch(
        &channel,
        "metered.dispatch(no permit left)",
        command("c-metered-3", "probe.metered", Vec::new()),
    )
    .await;
    fourth.permit(1).await;
    if let Some(over) = over {
        over.settle("after one more permit").await;
    }
    fourth.show_received("metered");

    // Priorities: three commands wait for permits, then all are let through.
    let fifth = Handler::connect(channel.clone(), "probe-handler-5");
    fifth.subscribe("probe.ordered", 100, "i-ordered").await;
    tokio::time::sleep(SETTLE).await;
    let mut queued = Vec::new();
    for (id, priority) in [("c-low", -5), ("c-high", 10), ("c-middle", 0), ("c-high-later", 10)] {
        let prioritized = vec![instruction(ProcessingKey::Priority, number(priority))];
        let label = format!("ordered.dispatch(priority {priority})");
        queued.push(start(&channel, &label, command(id, "probe.ordered", prioritized)));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    fifth.permit(1).await;
    tokio::time::sleep(SETTLE).await;
    fifth.show_received("ordered, one permit");
    fifth.permit(10).await;
    tokio::time::sleep(SETTLE).await;
    fifth.show_received("ordered, ten more permits");
    for pending in queued {
        pending.settle("after permits were given").await;
    }

    // A handler leaves while a command waits for its permits.
    let mut sixth = Handler::connect(channel.clone(), "probe-handler-6");
    sixth.subscribe("probe.stranded", 100, "i-stranded").await;
    tokio::time::sleep(SETTLE).await;
    let stranded = dispatch(
        &channel,
        "stranded.dispatch",
        command("c-stranded", "probe.stranded", Vec::new()),
    )
    .await;
    sixth.hang_up();
    if let Some(stranded) = stranded {
        stranded.settle("after the handler hung up").await;
    }
}

//! The query scenario: scripted handlers subscribe on the query stream, and queries of every
//! kind are sent at them: answered once, by several applications, as a stream, and as a
//! subscription with updates.
//!
//! Identifiers the server generates differ from run to run and are printed as `<id>`. What
//! each handler and each subscriber received is printed after the call that caused it.

#![allow(
    deprecated,
    reason = "the contract deprecates asking a subscription for its initial result, and clients still do it"
)]

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use lamport_frontend::proto::grpc::meta_data_value::Data;
use lamport_frontend::proto::grpc::query::query_provider_inbound::Request as Inbound;
use lamport_frontend::proto::grpc::query::query_provider_outbound::Request as Outbound;
use lamport_frontend::proto::grpc::query::query_service_client::QueryServiceClient;
use lamport_frontend::proto::grpc::query::subscription_query_request::Request as Subscriber;
use lamport_frontend::proto::grpc::query::subscription_query_response::Response as Update;
use lamport_frontend::proto::grpc::query::{
    QueryComplete, QueryProviderInbound, QueryProviderOutbound, QueryRequest, QueryResponse, QuerySubscription,
    QueryUpdate, QueryUpdateComplete, SubscriptionQuery, SubscriptionQueryRequest, SubscriptionQueryResponse,
};
use lamport_frontend::proto::grpc::{ErrorMessage, FlowControl, InstructionAck, MetaDataValue, ProcessingKey};
use tokio::sync::mpsc;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::ReceiverStream;

use crate::commands::{instruction, number, payload};
use crate::processors::stable;
use crate::{Intercepted, QUIET, drain};

/// How long the probe gives the server to take in a subscription or a departure.
const SETTLE: Duration = Duration::from_millis(500);

/// Error code a handler reports for a query it could not execute.
const EXECUTION_ERROR: &str = "AXONIQ-5001";

/// How a scripted handler answers a query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Answer {
    /// How many responses it sends.
    responses: usize,
    /// Whether the responses are errors.
    failing: bool,
    /// Whether it says that it has sent all its responses.
    completing: bool,
}

const ONCE: Answer = Answer {
    responses: 1,
    failing: false,
    completing: true,
};

const SILENCE: Answer = Answer {
    responses: 0,
    failing: false,
    completing: false,
};

/// What one end of a stream received since it was last printed.
#[derive(Debug, Clone, Default)]
struct Received(Arc<Mutex<Vec<String>>>);

impl Received {
    fn note(&self, line: String) {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).push(line);
    }

    /// Prints what was received since the last time, under `label`.
    fn show(&self, label: &str, by: &str) {
        let received = std::mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner));
        println!("## {label}: received by {by}");
        for line in &received {
            println!("RECEIVED {line}");
        }
        println!();
    }
}

fn ended(status: &tonic::Status) -> String {
    format!(
        "END-ERR code={:?} message={:?} metadata={:?}",
        status.code(),
        status.message(),
        status.metadata()
    )
}

/// A scripted application instance that handles queries.
struct Handler {
    name: &'static str,
    component: &'static str,
    answer: Arc<Mutex<Answer>>,
    received: Received,
    requests: Option<mpsc::Sender<QueryProviderOutbound>>,
}

fn boolean(value: bool) -> MetaDataValue {
    MetaDataValue {
        data: Some(Data::BooleanValue(value)),
    }
}

/// Builds a query of the sender `probe-sender`, identified by `id`.
fn query(
    id: &str,
    name: &str,
    instructions: Vec<lamport_frontend::proto::grpc::ProcessingInstruction>,
) -> QueryRequest {
    QueryRequest {
        message_identifier: id.to_owned(),
        query: name.to_owned(),
        timestamp: 1_700_000_000_000,
        payload: Some(payload(id)),
        processing_instructions: instructions,
        client_id: "probe-sender".to_owned(),
        component_name: "probe-app".to_owned(),
        ..QueryRequest::default()
    }
}

fn outbound(request: Outbound, instruction_id: &str) -> QueryProviderOutbound {
    QueryProviderOutbound {
        request: Some(request),
        instruction_id: instruction_id.to_owned(),
    }
}

/// Builds the response number `number` of the handler `name` to the query `request_id`.
fn response(name: &str, request_id: &str, number: usize, failing: bool) -> QueryResponse {
    let message_identifier = format!("answer-{number}-of-{name}-to-{request_id}");
    if failing {
        return QueryResponse {
            message_identifier,
            error_code: EXECUTION_ERROR.to_owned(),
            error_message: Some(ErrorMessage {
                message: "the probe refuses".to_owned(),
                location: name.to_owned(),
                details: vec!["a detail".to_owned()],
                error_code: EXECUTION_ERROR.to_owned(),
            }),
            request_identifier: request_id.to_owned(),
            ..QueryResponse::default()
        };
    }
    QueryResponse {
        message_identifier,
        payload: Some(payload(&format!("{name} answers {request_id} ({number})"))),
        request_identifier: request_id.to_owned(),
        ..QueryResponse::default()
    }
}

impl Handler {
    fn connect(channel: Intercepted, name: &'static str, component: &'static str) -> Self {
        let (requests, inbound) = mpsc::channel(64);
        let answer = Arc::new(Mutex::new(ONCE));
        let received = Received::default();
        // The server sends no response headers before its first message, so the stream is
        // opened by the task that reads it.
        let (weak, played, noted) = (requests.downgrade(), Arc::clone(&answer), received.clone());
        tokio::spawn(async move {
            let opened = QueryServiceClient::new(channel)
                .open_stream(ReceiverStream::new(inbound))
                .await;
            match opened {
                Ok(response) => play(name, response.into_inner(), weak, played, noted).await,
                Err(status) => noted.note(format!("OPEN-{}", ended(&status))),
            }
        });
        Self {
            name,
            component,
            answer,
            received,
            requests: Some(requests),
        }
    }

    async fn send(&self, request: Outbound, instruction_id: &str) {
        if let Some(requests) = &self.requests {
            let _ignored = requests.send(outbound(request, instruction_id)).await;
        }
    }

    fn subscription(&self, query: &str) -> QuerySubscription {
        QuerySubscription {
            message_id: format!("sub-{}-{query}", self.name),
            query: query.to_owned(),
            result_name: "string".to_owned(),
            component_name: self.component.to_owned(),
            client_id: self.name.to_owned(),
        }
    }

    async fn subscribe(&self, query: &str, instruction_id: &str) {
        self.send(Outbound::Subscribe(self.subscription(query)), instruction_id)
            .await;
    }

    async fn unsubscribe(&self, query: &str, instruction_id: &str) {
        self.send(Outbound::Unsubscribe(self.subscription(query)), instruction_id)
            .await;
    }

    async fn permit(&self, permits: i64) {
        let permits = FlowControl {
            client_id: self.name.to_owned(),
            permits,
        };
        self.send(Outbound::FlowControl(permits), "").await;
    }

    /// Sends an update, or the end, of the subscription query `subscription`.
    async fn update(&self, subscription: &str, update: Update) {
        let response = SubscriptionQueryResponse {
            message_identifier: format!("update-of-{}", self.name),
            subscription_identifier: subscription.to_owned(),
            response: Some(update),
        };
        self.send(Outbound::SubscriptionQueryResponse(response), "").await;
    }

    fn changed(&self, number: usize) -> Update {
        Update::Update(QueryUpdate {
            message_identifier: format!("change-{number}-of-{}", self.name),
            payload: Some(payload(&format!("change {number}"))),
            client_id: self.name.to_owned(),
            component_name: self.component.to_owned(),
            ..QueryUpdate::default()
        })
    }

    fn answer_with(&self, answer: Answer) {
        *self.answer.lock().unwrap_or_else(PoisonError::into_inner) = answer;
    }

    fn hang_up(&mut self) {
        self.requests = None;
    }

    fn show_received(&self, label: &str) {
        self.received.show(label, self.name);
    }
}

/// Plays a handler until it hangs up or the server ends its stream: notes everything it
/// receives, answers each query as scripted, and gives the initial result of a subscription
/// query when asked for it.
async fn play(
    name: &'static str,
    mut inbound: tonic::Streaming<QueryProviderInbound>,
    requests: mpsc::WeakSender<QueryProviderOutbound>,
    answer: Arc<Mutex<Answer>>,
    received: Received,
) {
    loop {
        let message = match inbound.message().await {
            Ok(Some(message)) => message,
            Ok(None) => return received.note("END-OK (the server completed the stream)".to_owned()),
            Err(status) => return received.note(ended(&status)),
        };
        received.note(stable(&format!("{message:?}")));
        let answer = *answer.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(requests) = requests.upgrade() else { return };
        if !message.instruction_id.is_empty() {
            let acknowledged = InstructionAck {
                instruction_id: message.instruction_id.clone(),
                success: true,
                error: None,
            };
            let _ignored = requests.send(outbound(Outbound::Ack(acknowledged), "")).await;
        }
        match message.request {
            Some(Inbound::Query(query)) => {
                for number in 1..=answer.responses {
                    let response = response(name, &query.message_identifier, number, answer.failing);
                    let _ignored = requests.send(outbound(Outbound::QueryResponse(response), "")).await;
                }
                if answer.completing {
                    let complete = QueryComplete {
                        message_id: format!("complete-of-{name}"),
                        request_id: query.message_identifier,
                    };
                    let _ignored = requests.send(outbound(Outbound::QueryComplete(complete), "")).await;
                }
            }
            Some(Inbound::SubscriptionQueryRequest(SubscriptionQueryRequest {
                request: Some(Subscriber::GetInitialResult(subscription)),
            })) if answer.responses > 0 => {
                let id = subscription.query_request.map(|query| query.message_identifier);
                let initial = response(name, id.as_deref().unwrap_or_default(), 1, answer.failing);
                let reply = SubscriptionQueryResponse {
                    message_identifier: initial.message_identifier.clone(),
                    subscription_identifier: subscription.subscription_identifier,
                    response: Some(Update::InitialResult(initial)),
                };
                let _ignored = requests
                    .send(outbound(Outbound::SubscriptionQueryResponse(reply), ""))
                    .await;
            }
            _ => {}
        }
    }
}

/// The sender's side of a subscription query.
struct Subscription {
    id: String,
    query: QueryRequest,
    received: Received,
    requests: Option<mpsc::Sender<SubscriptionQueryRequest>>,
}

impl Subscription {
    /// Opens the stream of a subscription query for `query`, without subscribing yet.
    fn open(channel: Intercepted, query: QueryRequest) -> Self {
        let (requests, outbound) = mpsc::channel(64);
        let received = Received::default();
        let noted = received.clone();
        tokio::spawn(async move {
            let opened = QueryServiceClient::new(channel)
                .subscription(ReceiverStream::new(outbound))
                .await;
            let mut updates = match opened {
                Ok(response) => response.into_inner(),
                Err(status) => return noted.note(format!("OPEN-{}", ended(&status))),
            };
            loop {
                match updates.next().await {
                    Some(Ok(update)) => noted.note(stable(&format!("{update:?}"))),
                    Some(Err(status)) => return noted.note(ended(&status)),
                    None => return noted.note("END-OK (the server completed the stream)".to_owned()),
                }
            }
        });
        Self {
            id: query.message_identifier.clone(),
            query,
            received,
            requests: Some(requests),
        }
    }

    fn body(&self, permits: i64) -> SubscriptionQuery {
        SubscriptionQuery {
            subscription_identifier: self.id.clone(),
            number_of_permits: permits,
            query_request: Some(self.query.clone()),
            ..SubscriptionQuery::default()
        }
    }

    async fn send(&self, request: Subscriber) {
        if let Some(requests) = &self.requests {
            let _ignored = requests.send(SubscriptionQueryRequest { request: Some(request) }).await;
        }
    }

    /// Subscribes the way the connector does: permits first, in a message that names no
    /// subscription, then the subscription. Without `permits`, the subscription only.
    async fn subscribe(&self, permits: i64) {
        if permits > 0 {
            let permits = SubscriptionQuery {
                number_of_permits: permits,
                ..SubscriptionQuery::default()
            };
            self.send(Subscriber::FlowControl(permits)).await;
        }
        self.send(Subscriber::Subscribe(self.body(0))).await;
    }

    async fn initial_result(&self) {
        self.send(Subscriber::GetInitialResult(self.body(0))).await;
    }

    async fn permit(&self, permits: i64) {
        self.send(Subscriber::FlowControl(self.body(permits))).await;
    }

    async fn unsubscribe(&self) {
        self.send(Subscriber::Unsubscribe(self.body(0))).await;
    }

    fn hang_up(&mut self) {
        self.requests = None;
    }

    fn show_received(&self, label: &str) {
        self.received.show(label, "the subscriber");
    }
}

/// Sends `request` and prints its responses until the stream ends or stays quiet.
async fn ask(channel: &Intercepted, label: &str, request: QueryRequest) {
    let mut client = QueryServiceClient::new(channel.clone());
    drain(label, client.query(request)).await;
}

/// Sends `request`, reads `count` responses, and gives the query up.
async fn ask_and_give_up(channel: &Intercepted, label: &str, request: QueryRequest, count: usize) {
    let mut client = QueryServiceClient::new(channel.clone());
    println!("## {label}");
    match tokio::time::timeout(QUIET, client.query(request)).await {
        Ok(Ok(response)) => {
            let mut responses = response.into_inner();
            for _ in 0..count {
                match tokio::time::timeout(QUIET, responses.next()).await {
                    Ok(Some(response)) => println!("MSG {response:?}"),
                    Ok(None) => println!("END-OK"),
                    Err(_) => println!("QUIET (stream still open)"),
                }
            }
            println!("GIVEN UP\n");
        }
        Ok(Err(status)) => println!("OPEN-{}\n", ended(&status)),
        Err(_) => println!("QUIET (no response headers yet), GIVEN UP\n"),
    }
}

/// Runs the query scenario.
#[allow(clippy::too_many_lines, reason = "a linear script reads best in one place")]
pub(crate) async fn queries(channel: Intercepted) {
    let results = |count: i64| vec![instruction(ProcessingKey::NrOfResults, number(count))];
    let streaming = || vec![instruction(ProcessingKey::ClientSupportsStreaming, boolean(true))];

    // Nobody handles anything yet.
    ask(&channel, "no_handler.query", query("q-none", "probe.none", Vec::new())).await;

    // A handler subscribes, and gives permits only afterwards.
    let mut first = Handler::connect(channel.clone(), "probe-handler-1", "probe-app-a");
    first.subscribe("probe.one", "i-subscribe-1").await;
    tokio::time::sleep(SETTLE).await;
    first.show_received("subscribe(with an instruction identifier)");
    ask(&channel, "no_permits.query", query("q-wait", "probe.one", Vec::new())).await;
    first.permit(100).await;
    tokio::time::sleep(SETTLE).await;
    first.show_received("no_permits, then permits");

    // Answers: one, one without saying it was the last, several, an error.
    ask(&channel, "one_answer.query", query("q-one", "probe.one", Vec::new())).await;
    first.answer_with(Answer {
        completing: false,
        ..ONCE
    });
    ask(
        &channel,
        "answer_without_completion.query",
        query("q-open", "probe.one", Vec::new()),
    )
    .await;
    first.answer_with(Answer { responses: 3, ..ONCE });
    ask(
        &channel,
        "three_answers.query",
        query("q-three", "probe.one", Vec::new()),
    )
    .await;
    ask(
        &channel,
        "three_answers.query(one result asked for)",
        query("q-three-one", "probe.one", results(1)),
    )
    .await;
    ask(
        &channel,
        "three_answers.query(sender supports streaming)",
        query("q-three-streamed", "probe.one", streaming()),
    )
    .await;
    first.answer_with(Answer { responses: 0, ..ONCE });
    ask(
        &channel,
        "completion_without_answer.query",
        query("q-empty", "probe.one", Vec::new()),
    )
    .await;
    first.answer_with(Answer { failing: true, ..ONCE });
    ask(&channel, "failure.query", query("q-failure", "probe.one", Vec::new())).await;
    first.answer_with(ONCE);
    first.show_received("answers");

    // A sender that gives up, a handler that never answers, and a timeout the sender asked for.
    first.answer_with(Answer { responses: 3, ..ONCE });
    ask_and_give_up(
        &channel,
        "given_up.query(after one of three answers, sender supports streaming)",
        query("q-given-up", "probe.one", streaming()),
        1,
    )
    .await;
    first.answer_with(SILENCE);
    ask_and_give_up(
        &channel,
        "given_up.query(unanswered)",
        query("q-abandoned", "probe.one", Vec::new()),
        0,
    )
    .await;
    tokio::time::sleep(SETTLE).await;
    first.show_received("the senders that gave up");
    ask(
        &channel,
        "silent.query(timeout 1000 ms)",
        query(
            "q-timed",
            "probe.one",
            vec![instruction(ProcessingKey::Timeout, number(1000))],
        ),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(1000)).await;
    first.show_received("silent, after the timeout");

    // Several applications handle one query, one of them with two instances.
    first.answer_with(ONCE);
    let mut second = Handler::connect(channel.clone(), "probe-handler-2", "probe-app-a");
    let mut third = Handler::connect(channel.clone(), "probe-handler-3", "probe-app-b");
    for handler in [&first, &second, &third] {
        handler.permit(100).await;
        handler.subscribe("probe.shared", "i-shared").await;
    }
    tokio::time::sleep(SETTLE).await;
    ask(&channel, "shared.query", query("q-shared", "probe.shared", Vec::new())).await;
    ask(
        &channel,
        "shared.query(again)",
        query("q-shared-again", "probe.shared", Vec::new()),
    )
    .await;
    ask(
        &channel,
        "shared.query(one result asked for)",
        query("q-shared-one", "probe.shared", results(1)),
    )
    .await;
    ask(
        &channel,
        "shared.query(all results asked for)",
        query("q-shared-all", "probe.shared", results(-1)),
    )
    .await;
    third.answer_with(Answer { failing: true, ..ONCE });
    ask(
        &channel,
        "shared.query(one application fails)",
        query("q-shared-failing", "probe.shared", results(-1)),
    )
    .await;
    third.answer_with(SILENCE);
    ask(
        &channel,
        "shared.query(one application is silent)",
        query("q-shared-silent", "probe.shared", results(-1)),
    )
    .await;
    third.answer_with(ONCE);
    for handler in [&first, &second, &third] {
        handler.show_received("shared");
    }

    // Instructions: unsubscribing, an instruction that is none, a subscription without an identifier.
    second.unsubscribe("probe.shared", "i-unsubscribe-2").await;
    second.unsubscribe("probe.never", "i-unsubscribe-unknown").await;
    second
        .send(
            Outbound::QueryComplete(QueryComplete {
                message_id: "stray".to_owned(),
                request_id: "q-unknown".to_owned(),
            }),
            "i-stray",
        )
        .await;
    if let Some(requests) = &second.requests {
        let _ignored = requests
            .send(QueryProviderOutbound {
                request: None,
                instruction_id: "i-empty".to_owned(),
            })
            .await;
    }
    second.subscribe("probe.quiet", "").await;
    tokio::time::sleep(SETTLE).await;
    second.show_received("unsubscribe, stray completion, empty instruction, subscribe(without an identifier)");
    ask(
        &channel,
        "quiet_subscription.query",
        query("q-quiet", "probe.quiet", Vec::new()),
    )
    .await;
    second.unsubscribe("probe.quiet", "i-unsubscribe-quiet").await;
    tokio::time::sleep(SETTLE).await;
    ask(
        &channel,
        "after_unsubscribe.query",
        query("q-after", "probe.quiet", Vec::new()),
    )
    .await;

    // A handler leaves while it holds a query.
    let mut fourth = Handler::connect(channel.clone(), "probe-handler-4", "probe-app-c");
    fourth.permit(100).await;
    fourth.subscribe("probe.orphaned", "i-orphaned").await;
    fourth.answer_with(SILENCE);
    tokio::time::sleep(SETTLE).await;
    let orphaned = {
        let channel = channel.clone();
        tokio::spawn(async move {
            let mut client = QueryServiceClient::new(channel);
            let request = query("q-orphan", "probe.orphaned", Vec::new());
            drain("handler_leaves.query", client.query(request)).await;
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    fourth.hang_up();
    let _ignored = orphaned.await;

    // A subscription query nobody handles.
    let mut unhandled = Subscription::open(channel.clone(), query("s-none", "probe.none", Vec::new()));
    unhandled.subscribe(10).await;
    tokio::time::sleep(SETTLE).await;
    unhandled.show_received("subscription_no_handler.subscribe");
    unhandled.initial_result().await;
    tokio::time::sleep(SETTLE).await;
    unhandled.show_received("subscription_no_handler.get_initial_result");
    unhandled.hang_up();

    // A subscription query that gave no permits, and the permits a subscription itself names.
    second.subscribe("probe.shared", "i-shared-again").await;
    tokio::time::sleep(SETTLE).await;
    let mut unpermitted = Subscription::open(channel.clone(), query("s-0", "probe.shared", Vec::new()));
    unpermitted.subscribe(0).await;
    tokio::time::sleep(SETTLE).await;
    unpermitted.show_received("subscription_without_permits.subscribe");
    first.update("s-0", first.changed(0)).await;
    tokio::time::sleep(SETTLE).await;
    unpermitted.show_received("subscription_without_permits.update");
    unpermitted.hang_up();
    let mut named = Subscription::open(channel.clone(), query("s-named", "probe.shared", Vec::new()));
    named.send(Subscriber::Subscribe(named.body(2))).await;
    tokio::time::sleep(SETTLE).await;
    first.update("s-named", first.changed(0)).await;
    tokio::time::sleep(SETTLE).await;
    named.show_received("subscription_naming_its_permits.update");
    named.hang_up();
    tokio::time::sleep(SETTLE).await;
    for handler in [&first, &second, &third] {
        handler.show_received("subscriptions without permits");
    }

    // A subscription query: updates before and after the initial result, permits, both ends.
    let mut subscription = Subscription::open(channel.clone(), query("s-1", "probe.shared", Vec::new()));
    subscription.subscribe(100).await;
    tokio::time::sleep(SETTLE).await;
    subscription.show_received("subscription.subscribe(100 permits)");
    for handler in [&first, &second, &third] {
        handler.show_received("subscription.subscribe");
    }
    first.update("s-1", first.changed(1)).await;
    tokio::time::sleep(SETTLE).await;
    subscription.show_received("subscription.update(1)");
    subscription.initial_result().await;
    tokio::time::sleep(SETTLE).await;
    subscription.show_received("subscription.get_initial_result");
    for handler in [&first, &second, &third] {
        handler.show_received("subscription.get_initial_result");
    }
    first.update("s-1", first.changed(2)).await;
    first.update("s-1", first.changed(3)).await;
    third.update("s-1", third.changed(4)).await;
    tokio::time::sleep(SETTLE).await;
    subscription.show_received("subscription.updates(2, 3, 4)");
    subscription.permit(10).await;
    tokio::time::sleep(SETTLE).await;
    subscription.show_received("subscription.flow_control(10 more permits)");
    for handler in [&first, &second, &third] {
        handler.show_received("subscription.flow_control");
    }
    third
        .update(
            "s-1",
            Update::Complete(QueryUpdateComplete {
                client_id: third.name.to_owned(),
                component_name: third.component.to_owned(),
            }),
        )
        .await;
    tokio::time::sleep(SETTLE).await;
    subscription.show_received("subscription.complete(by one handler)");
    first.update("s-1", first.changed(5)).await;
    tokio::time::sleep(SETTLE).await;
    subscription.show_received("subscription.update(5, after the other handler completed)");
    subscription.unsubscribe().await;
    tokio::time::sleep(SETTLE).await;
    subscription.show_received("subscription.unsubscribe");
    for handler in [&first, &second, &third] {
        handler.show_received("subscription.unsubscribe");
    }
    first.update("s-1", first.changed(6)).await;
    tokio::time::sleep(SETTLE).await;
    subscription.show_received("subscription.update(6, after unsubscribing)");
    subscription.hang_up();

    // A subscriber that hangs up without unsubscribing, and a handler that leaves a subscription.
    let mut dropped = Subscription::open(channel.clone(), query("s-2", "probe.shared", Vec::new()));
    dropped.subscribe(10).await;
    tokio::time::sleep(SETTLE).await;
    dropped.hang_up();
    tokio::time::sleep(SETTLE).await;
    first.show_received("subscription.subscriber_hangs_up");
    let left = Subscription::open(channel.clone(), query("s-3", "probe.shared", Vec::new()));
    left.subscribe(10).await;
    tokio::time::sleep(SETTLE).await;
    first.hang_up();
    tokio::time::sleep(SETTLE).await;
    left.show_received("subscription.one_handler_hangs_up");
    second.hang_up();
    third.hang_up();
    tokio::time::sleep(SETTLE).await;
    left.show_received("subscription.handlers_hang_up");
}

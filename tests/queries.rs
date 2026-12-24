//! Queries: handlers subscribe on a stream and say how many queries they take,
//! and a query reaches one handler of each application that handles its name and is
//! answered through the server. Every test asserts what Axon Server answers, as the probe's
//! `queries` scenario recorded it; run them against Axon Server with `LAMPORT_TEST_SERVER`.
//! The tests under "Queries between nodes" hold several nodes of Lamport to the same.
//!
//! The connector's query tests run unchanged in the connector harness.

use lamport_tests as common;

use std::time::Duration;

use common::{ContextChannel, Fixture, Proxy, QUIET, Subscription, Target, subscribe};
use lamport_frontend::proto::grpc::meta_data_value::Data;
use lamport_frontend::proto::grpc::query::query_provider_inbound::Request as Inbound;
use lamport_frontend::proto::grpc::query::query_provider_outbound::Request as Outbound;
use lamport_frontend::proto::grpc::query::query_service_client::QueryServiceClient;
use lamport_frontend::proto::grpc::query::subscription_query_request::Request as Said;
use lamport_frontend::proto::grpc::query::subscription_query_response::Response as Sent;
use lamport_frontend::proto::grpc::query::{
    QueryComplete, QueryProviderInbound, QueryProviderOutbound, QueryRequest, QueryResponse, QuerySubscription,
    QueryUpdate, QueryUpdateComplete, SubscriptionQuery, SubscriptionQueryRequest, SubscriptionQueryResponse,
};
use lamport_frontend::proto::grpc::{
    ErrorMessage, FlowControl, InstructionAck, MetaDataValue, ProcessingInstruction, ProcessingKey, SerializedObject,
};
use lamport_server::Access;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;

/// How long a server gets to take in a subscription that it was not asked to acknowledge,
/// or a handler's departure.
const SETTLE: Duration = Duration::from_millis(300);

/// Error code of a query nobody handles.
const NO_HANDLER: &str = "AXONIQ-5000";

/// Error code of a query whose handler left before completing it.
const HANDLER_LOST: &str = "AXONIQ-4001";

/// Error code a handler reports for a query it could not execute.
const EXECUTION_ERROR: &str = "AXONIQ-5001";

/// Error code of an instruction the server does not know.
const UNSUPPORTED_INSTRUCTION: &str = "AXONIQ-1002";

/// Number of responses a handler is allowed with a query.
const FIRST_RESPONSES: i64 = 32;

/// A query handler's stream as a test drives it.
struct Handler {
    client: String,
    component: String,
    inbound: Subscription<QueryProviderInbound>,
    requests: Option<mpsc::Sender<QueryProviderOutbound>>,
    instructions: u32,
}

impl Handler {
    /// Opens the query stream of the instance `client` of the application `component`.
    fn connect(channel: ContextChannel, client: &str, component: &str) -> Self {
        let (requests, outbound) = mpsc::channel(256);
        let inbound = subscribe(async move {
            QueryServiceClient::new(channel)
                .open_stream(ReceiverStream::new(outbound))
                .await
        });
        Self {
            client: client.to_owned(),
            component: component.to_owned(),
            inbound,
            requests: Some(requests),
            instructions: 0,
        }
    }

    /// Opens the stream of a handler that takes queries named `query`.
    async fn of(channel: &ContextChannel, client: &str, component: &str, query: &str) -> Self {
        let mut handler = Self::connect(channel.clone(), client, component);
        handler.permit(100).await;
        handler.subscribe(query).await;
        handler
    }

    async fn send(&self, request: Option<Outbound>, instruction_id: &str) {
        let message = QueryProviderOutbound {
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

    fn subscription(&self, query: &str) -> QuerySubscription {
        QuerySubscription {
            message_id: format!("subscription-{}-{query}", self.client),
            query: query.to_owned(),
            result_name: "string".to_owned(),
            component_name: self.component.clone(),
            client_id: self.client.clone(),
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

    /// Subscribes to `query` and waits for the acknowledgement.
    async fn subscribe(&mut self, query: &str) {
        let subscription = self.subscription(query);
        let ack = self.acknowledged(Some(Outbound::Subscribe(subscription))).await;
        assert!(ack.success, "{ack:?}");
    }

    /// Unsubscribes from `query` and waits for the acknowledgement.
    async fn unsubscribe(&mut self, query: &str) {
        let subscription = self.subscription(query);
        let ack = self.acknowledged(Some(Outbound::Unsubscribe(subscription))).await;
        assert!(ack.success, "{ack:?}");
    }

    /// Lets the server send `permits` more queries.
    async fn permit(&self, permits: i64) {
        let permits = FlowControl {
            client_id: self.client.clone(),
            permits,
        };
        self.send(Some(Outbound::FlowControl(permits)), "").await;
    }

    /// Returns the next query the server sends.
    async fn query(&mut self) -> QueryRequest {
        loop {
            if let Some(Inbound::Query(query)) = self.inbound.next().await.request {
                return query;
            }
        }
    }

    /// Returns the query the server sends within the quiet period, if it sends one.
    async fn query_soon(&mut self) -> Option<QueryRequest> {
        loop {
            if let Some(Inbound::Query(query)) = self.inbound.next_within(QUIET).await?.request {
                return Some(query);
            }
        }
    }

    /// Returns the next thing the server sends that is no acknowledgement.
    async fn told(&mut self) -> Inbound {
        loop {
            match self.inbound.next().await.request {
                Some(Inbound::Ack(_)) | None => {}
                Some(told) => return told,
            }
        }
    }

    /// Waits until the server allows more responses to the query `id`, and returns how many.
    async fn allowed(&mut self, id: &str) -> i64 {
        loop {
            if let Inbound::QueryFlowControl(allowed) = self.told().await {
                assert_eq!(allowed.query_reference.expect("a query").request_id, id);
                return allowed.permits;
            }
        }
    }

    /// Waits until the server says that the sender of the query `id` no longer waits.
    async fn cancelled(&mut self, id: &str) {
        loop {
            if let Inbound::QueryCancel(cancelled) = self.told().await {
                assert_eq!(cancelled.request_id, id);
                return;
            }
        }
    }

    /// Sends the response number `number` to `query`, with a text that names this handler.
    async fn respond(&self, query: &QueryRequest, number: u32) {
        let response = self.response(query, number);
        self.send(Some(Outbound::QueryResponse(response)), "").await;
    }

    fn response(&self, query: &QueryRequest, number: u32) -> QueryResponse {
        QueryResponse {
            message_identifier: format!("answer-{number}-of-{}-to-{}", self.client, query.message_identifier),
            payload: Some(payload(&format!("{} ({number})", self.client))),
            request_identifier: query.message_identifier.clone(),
            ..QueryResponse::default()
        }
    }

    /// Answers `query` with an error.
    async fn refuse(&self, query: &QueryRequest) {
        let response = self.refusal(query);
        self.send(Some(Outbound::QueryResponse(response)), "").await;
    }

    fn refusal(&self, query: &QueryRequest) -> QueryResponse {
        QueryResponse {
            message_identifier: format!("refusal-of-{}-to-{}", self.client, query.message_identifier),
            error_code: EXECUTION_ERROR.to_owned(),
            error_message: Some(ErrorMessage {
                message: "the handler refuses".to_owned(),
                location: self.client.clone(),
                details: vec!["a detail".to_owned()],
                error_code: EXECUTION_ERROR.to_owned(),
            }),
            request_identifier: query.message_identifier.clone(),
            ..QueryResponse::default()
        }
    }

    /// Says that `query` gets no more responses.
    async fn complete(&self, query: &QueryRequest) {
        let completion = QueryComplete {
            message_id: format!("completion-of-{}", query.message_identifier),
            request_id: query.message_identifier.clone(),
        };
        self.send(Some(Outbound::QueryComplete(completion)), "").await;
    }

    /// Answers `query` once and completes it.
    async fn answer(&self, query: &QueryRequest) {
        self.respond(query, 1).await;
        self.complete(query).await;
    }

    /// Returns what a subscriber says next about a subscription query.
    async fn said(&mut self) -> Said {
        loop {
            if let Inbound::SubscriptionQueryRequest(request) = self.told().await {
                return request.request.expect("something said");
            }
        }
    }

    /// Returns what a subscriber says within the quiet period, if anything.
    async fn said_soon(&mut self) -> Option<Said> {
        loop {
            if let Some(Inbound::SubscriptionQueryRequest(request)) = self.inbound.next_within(QUIET).await?.request {
                return request.request;
            }
        }
    }

    /// The update number `number` of this handler to the subscription query `id`.
    fn update(&self, id: &str, number: u32) -> SubscriptionQueryResponse {
        SubscriptionQueryResponse {
            message_identifier: format!("update-{number}-of-{}", self.client),
            subscription_identifier: id.to_owned(),
            response: Some(Sent::Update(QueryUpdate {
                message_identifier: format!("change-{number}-of-{}", self.client),
                payload: Some(payload(&format!("{} changes ({number})", self.client))),
                client_id: self.client.clone(),
                component_name: self.component.clone(),
                ..QueryUpdate::default()
            })),
        }
    }

    /// Sends `message` for a subscription query.
    async fn publish(&self, message: SubscriptionQueryResponse) {
        self.send(Some(Outbound::SubscriptionQueryResponse(message)), "").await;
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

fn text_of(response: &QueryResponse) -> String {
    String::from_utf8(response.payload.as_ref().expect("a payload").data.clone()).expect("text")
}

fn query(id: &str, name: &str) -> QueryRequest {
    QueryRequest {
        message_identifier: id.to_owned(),
        query: name.to_owned(),
        timestamp: 1_700_000_000_000,
        payload: Some(payload(id)),
        client_id: "sender".to_owned(),
        component_name: "tests".to_owned(),
        ..QueryRequest::default()
    }
}

fn instruction(key: ProcessingKey, data: Data) -> ProcessingInstruction {
    ProcessingInstruction {
        key: key.into(),
        value: Some(MetaDataValue { data: Some(data) }),
    }
}

/// A query that asks for `results` results: one, or all there are with `-1`.
fn asking_for(id: &str, name: &str, results: i64) -> QueryRequest {
    QueryRequest {
        processing_instructions: vec![instruction(ProcessingKey::NrOfResults, Data::NumberValue(results))],
        ..query(id, name)
    }
}

/// What `query` carries under `key`.
fn carried(query: &QueryRequest, key: ProcessingKey) -> Option<Data> {
    query
        .processing_instructions
        .iter()
        .find(|instruction| instruction.key == i32::from(key))
        .and_then(|instruction| instruction.value.clone()?.data)
}

/// Sends `query` and returns the stream of its responses.
fn ask(channel: &ContextChannel, query: QueryRequest) -> Subscription<QueryResponse> {
    let channel = channel.clone();
    subscribe(async move { QueryServiceClient::new(channel).query(query).await })
}

/// Asserts that the query's stream ends without a failure.
async fn assert_ended(responses: &mut Subscription<QueryResponse>) {
    let failure = responses.ended().await;
    assert!(failure.is_none(), "{failure:?}");
}

#[tokio::test]
async fn a_query_nobody_handles_is_answered_with_an_error_and_ends() {
    let target = Target::start().await;
    let channel = target.channel().await;

    let mut responses = ask(&channel, query("q-1", "queries.nobody"));

    let response = responses.next().await;
    assert_eq!(response.error_code, NO_HANDLER, "{response:?}");
    let error = response.error_message.as_ref().expect("an error message");
    assert!(error.message.contains("queries.nobody"), "{error:?}");
    assert_eq!(response.request_identifier, "q-1");
    assert!(response.payload.is_none());
    assert_ended(&mut responses).await;
}

#[tokio::test]
async fn a_response_is_passed_on_unchanged_and_the_query_ends_when_its_handler_completes_it() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::of(&channel, "handler-1", "app", "queries.one").await;

    let mut responses = ask(&channel, query("q-1", "queries.one"));
    let received = handler.query().await;
    handler.respond(&received, 1).await;

    assert_eq!(responses.next().await, handler.response(&received, 1));
    // Without a completion the handler may have more to say.
    responses.assert_quiet().await;
    handler.complete(&received).await;
    assert_ended(&mut responses).await;
}

#[tokio::test]
async fn a_handler_receives_the_query_with_what_is_left_of_its_time_and_whether_responses_stream() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::of(&channel, "handler-1", "app", "queries.seen").await;
    let mut hurried = query("q-2", "queries.seen");
    hurried.processing_instructions = vec![
        instruction(ProcessingKey::ClientSupportsStreaming, Data::BooleanValue(true)),
        instruction(ProcessingKey::Timeout, Data::NumberValue(1_000)),
    ];
    let sent = query("q-1", "queries.seen");

    let _plain = ask(&channel, sent.clone());
    let plain = handler.query().await;
    assert_eq!(handler.allowed("q-1").await, FIRST_RESPONSES);
    let _streamed = ask(&channel, hurried);
    let streamed = handler.query().await;
    assert_eq!(handler.allowed("q-2").await, FIRST_RESPONSES);

    let Some(Data::NumberValue(left)) = carried(&plain, ProcessingKey::Timeout) else {
        panic!("no time left in {plain:?}");
    };
    assert!((4_000..=5_000).contains(&left), "{left}");
    assert_eq!(
        carried(&plain, ProcessingKey::ServerSupportsStreaming),
        Some(Data::BooleanValue(false))
    );
    assert_eq!(
        QueryRequest {
            processing_instructions: Vec::new(),
            ..plain
        },
        sent
    );
    let Some(Data::NumberValue(left)) = carried(&streamed, ProcessingKey::Timeout) else {
        panic!("no time left in {streamed:?}");
    };
    assert!((1..=1_000).contains(&left), "{left}");
    assert_eq!(
        carried(&streamed, ProcessingKey::ServerSupportsStreaming),
        Some(Data::BooleanValue(true))
    );
}

#[tokio::test]
async fn every_response_of_a_handler_is_passed_on_whatever_number_was_asked_for() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::of(&channel, "handler-1", "app", "queries.three").await;

    let mut responses = ask(&channel, asking_for("q-1", "queries.three", 1));
    let received = handler.query().await;
    for number in 1..=3 {
        handler.respond(&received, number).await;
    }
    handler.complete(&received).await;

    let texts: Vec<String> = responses.drain().await.iter().map(text_of).collect();
    assert_eq!(texts, ["handler-1 (1)", "handler-1 (2)", "handler-1 (3)"]);
}

#[tokio::test]
async fn a_completion_without_a_response_ends_the_query_with_no_message() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::of(&channel, "handler-1", "app", "queries.empty").await;

    let mut responses = ask(&channel, query("q-1", "queries.empty"));
    let received = handler.query().await;
    handler.complete(&received).await;

    assert_eq!(responses.drain().await, Vec::new());
}

#[tokio::test]
async fn an_error_of_the_handler_reaches_the_sender_unchanged() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::of(&channel, "handler-1", "app", "queries.failing").await;

    let mut responses = ask(&channel, query("q-1", "queries.failing"));
    let received = handler.query().await;
    handler.refuse(&received).await;
    handler.complete(&received).await;

    assert_eq!(responses.drain().await, vec![handler.refusal(&received)]);
}

#[tokio::test]
async fn a_query_waits_for_a_permit_and_is_not_sent_once_its_sender_gave_up() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::connect(channel.clone(), "handler-1", "app");
    handler.subscribe("queries.waiting").await;

    let given_up = ask(&channel, query("q-gone", "queries.waiting"));
    let mut waiting = ask(&channel, query("q-1", "queries.waiting"));
    assert_eq!(handler.query_soon().await, None);
    drop(given_up);
    tokio::time::sleep(SETTLE).await;
    handler.permit(5).await;

    let received = handler.query().await;
    assert_eq!(received.message_identifier, "q-1");
    handler.answer(&received).await;
    assert_eq!(responses_of(&mut waiting).await, ["handler-1 (1)"]);
    assert_eq!(handler.query_soon().await, None);
}

/// Reads the query's stream to its end and returns the texts of its responses.
async fn responses_of(responses: &mut Subscription<QueryResponse>) -> Vec<String> {
    responses.drain().await.iter().map(text_of).collect()
}

#[tokio::test]
async fn a_handler_is_told_when_the_sender_of_a_query_no_longer_waits() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::of(&channel, "handler-1", "app", "queries.left").await;

    // Whether the query came to its end,
    let mut answered = ask(&channel, query("q-1", "queries.left"));
    let received = handler.query().await;
    handler.answer(&received).await;
    assert_eq!(responses_of(&mut answered).await, ["handler-1 (1)"]);
    handler.cancelled("q-1").await;

    // or its sender hung up.
    let abandoned = ask(&channel, query("q-2", "queries.left"));
    let received = handler.query().await;
    assert_eq!(received.message_identifier, "q-2");
    drop(abandoned);
    handler.cancelled("q-2").await;
}

#[tokio::test]
async fn a_handler_is_allowed_more_responses_as_the_sender_takes_them() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::of(&channel, "handler-1", "app", "queries.long").await;
    let mut streamed = query("q-1", "queries.long");
    streamed.processing_instructions = vec![instruction(
        ProcessingKey::ClientSupportsStreaming,
        Data::BooleanValue(true),
    )];

    let mut responses = ask(&channel, streamed);
    let received = handler.query().await;
    let mut allowed = 0;
    for number in 1..=100 {
        while allowed == 0 {
            allowed += handler.allowed("q-1").await;
        }
        handler.respond(&received, number).await;
        allowed -= 1;
    }
    handler.complete(&received).await;

    let expected: Vec<String> = (1..=100).map(|number| format!("handler-1 ({number})")).collect();
    assert_eq!(responses_of(&mut responses).await, expected);
}

#[tokio::test]
async fn a_query_reaches_one_handler_of_each_application() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut first = Handler::of(&channel, "handler-a1", "app-a", "queries.shared").await;
    let mut second = Handler::of(&channel, "handler-a2", "app-a", "queries.shared").await;
    let mut other = Handler::of(&channel, "handler-b1", "app-b", "queries.shared").await;

    let mut responses = ask(&channel, asking_for("q-1", "queries.shared", -1));
    let received = other.query().await;
    other.answer(&received).await;
    let mut asked_of_a = 0;
    for handler in [&mut first, &mut second] {
        if let Some(received) = handler.query_soon().await {
            handler.answer(&received).await;
            asked_of_a += 1;
        }
    }

    assert_eq!(asked_of_a, 1, "one instance of the application is asked");
    let mut texts = responses_of(&mut responses).await;
    texts.sort();
    assert_eq!(texts.len(), 2, "{texts:?}");
    assert!(texts[0].starts_with("handler-a"), "{texts:?}");
    assert_eq!(texts[1], "handler-b1 (1)");
}

#[tokio::test]
async fn a_query_for_one_result_reaches_one_handler() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut first = Handler::of(&channel, "handler-a1", "app-a", "queries.direct").await;
    let mut other = Handler::of(&channel, "handler-b1", "app-b", "queries.direct").await;

    let mut responses = ask(&channel, asking_for("q-1", "queries.direct", 1));
    let mut asked = 0;
    for handler in [&mut first, &mut other] {
        if let Some(received) = handler.query_soon().await {
            handler.answer(&received).await;
            asked += 1;
        }
    }

    assert_eq!(asked, 1);
    assert_eq!(responses_of(&mut responses).await.len(), 1);
}

#[tokio::test]
async fn an_error_is_kept_back_until_every_handler_completed_the_query() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::of(&channel, "handler-1", "app", "queries.kept").await;

    let mut responses = ask(&channel, query("q-1", "queries.kept"));
    let received = handler.query().await;
    handler.refuse(&received).await;
    responses.assert_quiet().await;
    handler.complete(&received).await;

    assert_eq!(responses.drain().await, vec![handler.refusal(&received)]);
}

#[tokio::test]
async fn an_error_is_dropped_when_another_application_answers_after_it() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut failing = Handler::of(&channel, "handler-a1", "app-a", "queries.mixed").await;
    let mut other = Handler::of(&channel, "handler-b1", "app-b", "queries.mixed").await;

    let mut responses = ask(&channel, asking_for("q-1", "queries.mixed", -1));
    let received = failing.query().await;
    failing.refuse(&received).await;
    failing.complete(&received).await;
    // Long enough for the error to arrive before the answer does.
    tokio::time::sleep(SETTLE).await;
    let received = other.query().await;
    other.answer(&received).await;

    assert_eq!(responses_of(&mut responses).await, ["handler-b1 (1)"]);
}

#[tokio::test]
async fn an_error_that_follows_an_answer_is_passed_on_when_the_query_ends() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut failing = Handler::of(&channel, "handler-a1", "app-a", "queries.late").await;
    let mut other = Handler::of(&channel, "handler-b1", "app-b", "queries.late").await;

    let mut responses = ask(&channel, asking_for("q-1", "queries.late", -1));
    let answered = other.query().await;
    other.respond(&answered, 1).await;
    assert_eq!(text_of(&responses.next().await), "handler-b1 (1)");
    let refused = failing.query().await;
    failing.refuse(&refused).await;
    failing.complete(&refused).await;
    responses.assert_quiet().await;
    other.complete(&answered).await;

    assert_eq!(responses.drain().await, vec![failing.refusal(&refused)]);
}

#[tokio::test]
async fn of_the_errors_of_two_applications_the_later_one_is_passed_on() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut first = Handler::of(&channel, "handler-a1", "app-a", "queries.refused").await;
    let mut last = Handler::of(&channel, "handler-b1", "app-b", "queries.refused").await;

    let mut responses = ask(&channel, asking_for("q-1", "queries.refused", -1));
    let to_first = first.query().await;
    let to_last = last.query().await;
    first.refuse(&to_first).await;
    tokio::time::sleep(SETTLE).await;
    last.refuse(&to_last).await;
    last.complete(&to_last).await;
    tokio::time::sleep(SETTLE).await;
    first.complete(&to_first).await;

    assert_eq!(responses.drain().await, vec![last.refusal(&to_last)]);
}

#[tokio::test]
async fn a_query_stays_open_while_an_application_has_not_completed_it() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut silent = Handler::of(&channel, "handler-a1", "app-a", "queries.slow").await;
    let mut other = Handler::of(&channel, "handler-b1", "app-b", "queries.slow").await;

    let mut responses = ask(&channel, asking_for("q-1", "queries.slow", -1));
    let received = other.query().await;
    other.answer(&received).await;
    let held = silent.query().await;

    assert_eq!(text_of(&responses.next().await), "handler-b1 (1)");
    responses.assert_quiet().await;
    silent.complete(&held).await;
    assert_ended(&mut responses).await;
}

#[tokio::test]
async fn a_query_whose_handler_leaves_is_answered_with_an_error_that_names_the_handler() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::of(&channel, "handler-1", "app", "queries.orphaned").await;

    let mut responses = ask(&channel, query("q-1", "queries.orphaned"));
    let _received = handler.query().await;
    handler.hang_up();

    let response = responses.next().await;
    assert_eq!(response.error_code, HANDLER_LOST, "{response:?}");
    let error = response.error_message.as_ref().expect("an error message");
    assert!(error.message.contains("handler-1"), "{error:?}");
    assert_eq!(response.request_identifier, "q-1");
    assert_ended(&mut responses).await;
}

#[tokio::test]
async fn a_handler_that_unsubscribed_is_asked_no_more() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::of(&channel, "handler-1", "app", "queries.ended").await;

    handler.unsubscribe("queries.ended").await;
    handler.unsubscribe("queries.unknown").await;
    let mut responses = ask(&channel, query("q-1", "queries.ended"));

    assert_eq!(responses.next().await.error_code, NO_HANDLER);
    assert_eq!(handler.query_soon().await, None);
}

#[tokio::test]
async fn instructions_are_acknowledged_when_they_carry_an_identifier() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::connect(channel.clone(), "handler-1", "app");
    handler.permit(10).await;

    // A subscription without an identifier takes effect and is not acknowledged.
    let quiet = handler.subscription("queries.unacknowledged");
    handler.send(Some(Outbound::Subscribe(quiet)), "").await;
    tokio::time::sleep(SETTLE).await;
    let mut responses = ask(&channel, query("q-1", "queries.unacknowledged"));
    let received = handler.query().await;
    handler.answer(&received).await;
    assert_eq!(responses_of(&mut responses).await, ["handler-1 (1)"]);

    // A completion of a query the handler does not hold is acknowledged all the same.
    let stray = QueryComplete {
        message_id: "stray".to_owned(),
        request_id: "q-unknown".to_owned(),
    };
    let ack = handler.acknowledged(Some(Outbound::QueryComplete(stray))).await;
    assert!(ack.success, "{ack:?}");

    // An instruction that says nothing is not one the server knows.
    let ack = handler.acknowledged(None).await;
    assert!(!ack.success, "{ack:?}");
    assert_eq!(
        ack.error.expect("an error").error_code,
        UNSUPPORTED_INSTRUCTION,
        "an empty instruction"
    );
}

// ---- Subscription queries ---------------------------------------------------------------

/// Message of the status a subscription query nobody handles fails with.
const NO_HANDLER_STATUS: &str = "AXONIQ-5000";

/// A subscription query's stream as a test drives it.
struct Subscriber {
    id: String,
    name: String,
    updates: Subscription<SubscriptionQueryResponse>,
    requests: mpsc::Sender<SubscriptionQueryRequest>,
}

impl Subscriber {
    /// Opens the stream of the subscription query `id` to the queries named `name`, and
    /// says nothing on it yet.
    fn connect(channel: &ContextChannel, id: &str, name: &str) -> Self {
        let (requests, outbound) = mpsc::channel(64);
        let channel = channel.clone();
        let updates = subscribe(async move {
            QueryServiceClient::new(channel)
                .subscription(ReceiverStream::new(outbound))
                .await
        });
        Self {
            id: id.to_owned(),
            name: name.to_owned(),
            updates,
            requests,
        }
    }

    /// Opens the stream as the connector does: permits first, then the subscription.
    async fn subscribed(channel: &ContextChannel, id: &str, name: &str, permits: i64) -> Self {
        let subscriber = Self::connect(channel, id, name);
        subscriber.permit(permits).await;
        subscriber.subscribe().await;
        subscriber
    }

    fn subscription(&self, permits: i64) -> SubscriptionQuery {
        SubscriptionQuery {
            subscription_identifier: self.id.clone(),
            number_of_permits: permits,
            query_request: Some(query(&self.id, &self.name)),
            ..SubscriptionQuery::default()
        }
    }

    async fn say(&self, said: Said) {
        self.requests
            .send(SubscriptionQueryRequest { request: Some(said) })
            .await
            .expect("the stream is open");
    }

    /// Gives `permits` permits. These name no subscription: they are the stream's.
    async fn permit(&self, permits: i64) {
        let permits = SubscriptionQuery {
            number_of_permits: permits,
            ..SubscriptionQuery::default()
        };
        self.say(Said::FlowControl(permits)).await;
    }

    async fn subscribe(&self) {
        self.say(Said::Subscribe(self.subscription(0))).await;
    }

    async fn unsubscribe(&self) {
        self.say(Said::Unsubscribe(self.subscription(0))).await;
    }

    #[expect(deprecated, reason = "clients still ask for an initial result this way")]
    async fn ask_initial_result(&self) {
        self.say(Said::GetInitialResult(self.subscription(0))).await;
    }
}

/// The identifier of the subscription `said` is about, if it begins one.
fn begun(said: &Said) -> Option<&str> {
    match said {
        Said::Subscribe(subscription) => Some(&subscription.subscription_identifier),
        _ => None,
    }
}

/// The identifier of the subscription `said` is about, if it ends one.
fn ended(said: &Said) -> Option<&str> {
    match said {
        Said::Unsubscribe(subscription) => Some(&subscription.subscription_identifier),
        _ => None,
    }
}

#[tokio::test]
async fn a_subscription_query_nobody_handles_fails_with_the_code_for_no_handler() {
    let target = Target::start().await;
    let channel = target.channel().await;

    let mut subscriber = Subscriber::subscribed(&channel, "s-1", "queries.unwatched", 10).await;

    let failure = subscriber.updates.ended().await.expect("a failure");
    assert_eq!(failure.code(), Code::Cancelled, "{failure:?}");
    assert_eq!(failure.message(), NO_HANDLER_STATUS);
}

#[tokio::test]
async fn a_subscription_query_is_told_to_every_handler_and_passes_on_what_they_send() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut first = Handler::of(&channel, "handler-a1", "app-a", "queries.watched").await;
    let mut second = Handler::of(&channel, "handler-a2", "app-a", "queries.watched").await;
    let mut other = Handler::of(&channel, "handler-b1", "app-b", "queries.watched").await;

    let mut subscriber = Subscriber::subscribed(&channel, "s-1", "queries.watched", 10).await;
    for handler in [&mut first, &mut second, &mut other] {
        let said = handler.said().await;
        assert_eq!(begun(&said), Some("s-1"), "{said:?}");
        let Said::Subscribe(subscription) = said else {
            unreachable!()
        };
        assert_eq!(subscription.query_request, Some(query("s-1", "queries.watched")));
    }

    // Updates come in the order they arrive, from whichever handler.
    first.publish(first.update("s-1", 1)).await;
    assert_eq!(subscriber.updates.next().await, first.update("s-1", 1));
    other.publish(other.update("s-1", 2)).await;
    assert_eq!(subscriber.updates.next().await, other.update("s-1", 2));

    // One handler's completion is passed on, and the others' updates still come.
    let completion = SubscriptionQueryResponse {
        message_identifier: "completion-of-handler-b1".to_owned(),
        subscription_identifier: "s-1".to_owned(),
        response: Some(Sent::Complete(QueryUpdateComplete {
            client_id: "handler-b1".to_owned(),
            component_name: "app-b".to_owned(),
        })),
    };
    other.publish(completion.clone()).await;
    assert_eq!(subscriber.updates.next().await, completion);
    second.publish(second.update("s-1", 3)).await;
    assert_eq!(subscriber.updates.next().await, second.update("s-1", 3));

    // Handlers that leave are not the subscriber's concern.
    first.hang_up();
    second.hang_up();
    other.hang_up();
    subscriber.updates.assert_quiet().await;
}

#[tokio::test]
async fn an_initial_result_is_asked_of_one_handler_of_each_application() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut first = Handler::of(&channel, "handler-a1", "app-a", "queries.initial").await;
    let mut second = Handler::of(&channel, "handler-a2", "app-a", "queries.initial").await;
    let mut other = Handler::of(&channel, "handler-b1", "app-b", "queries.initial").await;
    let mut subscriber = Subscriber::subscribed(&channel, "s-1", "queries.initial", 10).await;
    for handler in [&mut first, &mut second, &mut other] {
        assert_eq!(begun(&handler.said().await), Some("s-1"));
    }

    subscriber.ask_initial_result().await;
    let mut answers = Vec::new();
    for handler in [&mut first, &mut second, &mut other] {
        let Some(said) = handler.said_soon().await else {
            continue;
        };
        #[expect(deprecated, reason = "clients still ask for an initial result this way")]
        let Said::GetInitialResult(asked) = said else {
            panic!("{said:?}");
        };
        let request = asked.query_request.expect("the query");
        let answer = SubscriptionQueryResponse {
            message_identifier: format!("initial-of-{}", handler.client),
            subscription_identifier: "s-1".to_owned(),
            response: Some(Sent::InitialResult(handler.response(&request, 1))),
        };
        handler.publish(answer.clone()).await;
        answers.push(answer);
    }

    assert_eq!(answers.len(), 2, "one instance of app-a, and app-b");
    let mut received = subscriber.updates.take(2).await;
    received.sort_by(|left, right| left.message_identifier.cmp(&right.message_identifier));
    answers.sort_by(|left, right| left.message_identifier.cmp(&right.message_identifier));
    assert_eq!(received, answers);
}

#[tokio::test]
async fn a_subscription_query_fails_at_the_first_update_its_subscriber_gave_no_permit_for() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::of(&channel, "handler-1", "app", "queries.unpermitted").await;

    // The permits a subscription names grant nothing; only the stream's own do.
    let mut subscriber = Subscriber::connect(&channel, "s-1", "queries.unpermitted");
    subscriber.say(Said::Subscribe(subscriber.subscription(5))).await;
    assert_eq!(begun(&handler.said().await), Some("s-1"));
    handler.publish(handler.update("s-1", 1)).await;

    let failure = subscriber.updates.ended().await.expect("a failure");
    assert_eq!(failure.code(), Code::Cancelled, "{failure:?}");
    assert_eq!(ended(&handler.said().await), Some("s-1"));

    // With one permit, one update is passed on, and the next ends the subscription.
    let mut subscriber = Subscriber::subscribed(&channel, "s-2", "queries.unpermitted", 1).await;
    assert_eq!(begun(&handler.said().await), Some("s-2"));
    handler.publish(handler.update("s-2", 1)).await;
    handler.publish(handler.update("s-2", 2)).await;
    assert_eq!(subscriber.updates.next().await, handler.update("s-2", 1));
    let failure = subscriber.updates.ended().await.expect("a failure");
    assert_eq!(failure.code(), Code::Cancelled, "{failure:?}");
    assert_eq!(ended(&handler.said().await), Some("s-2"));
}

#[tokio::test]
async fn a_subscription_query_that_ends_is_ended_at_its_handlers_and_passes_nothing_on() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let mut handler = Handler::of(&channel, "handler-1", "app", "queries.ending").await;

    // Ended by its subscriber, the stream stays open and silent.
    let mut subscriber = Subscriber::subscribed(&channel, "s-1", "queries.ending", 10).await;
    assert_eq!(begun(&handler.said().await), Some("s-1"));
    subscriber.unsubscribe().await;
    assert_eq!(ended(&handler.said().await), Some("s-1"));
    handler.publish(handler.update("s-1", 1)).await;
    subscriber.updates.assert_quiet().await;
    // The handler is told again that it ended, as it is of a subscription that never was.
    assert_eq!(ended(&handler.said().await), Some("s-1"));
    handler.publish(handler.update("s-unknown", 1)).await;
    let unknown = SubscriptionQuery {
        subscription_identifier: "s-unknown".to_owned(),
        ..SubscriptionQuery::default()
    };
    assert_eq!(handler.said().await, Said::Unsubscribe(unknown));

    // A subscriber that hangs up ends it as well.
    let subscriber = Subscriber::subscribed(&channel, "s-2", "queries.ending", 10).await;
    assert_eq!(begun(&handler.said().await), Some("s-2"));
    drop(subscriber);
    let said = handler.said().await;
    assert_eq!(ended(&said), Some("s-2"), "{said:?}");
}

// ---- Queries between nodes ----------------------------------------------------------------
//
// A query reaches its handlers whichever nodes they and its sender are connected to, and
// everything the tests above assert holds between nodes as well. The other nodes hear of a
// subscription a moment after it was acknowledged.

/// How long the nodes may take to notice that one of them died: its registration goes
/// stale after 10 seconds, and the others look every 5.
const DEATH_NOTICED: Duration = Duration::from_secs(25);

/// How long a handler is given to be sent a query it may not be asked.
const MOMENT: Duration = Duration::from_millis(100);

/// Starts `servers` nodes that share a database, and returns a channel to each, unless the
/// engine serves one node only.
async fn nodes(prefix: &str, servers: usize) -> Option<(Fixture, Vec<ContextChannel>)> {
    if common::embedded() {
        return None;
    }
    let mut fixture = Fixture::start_as(prefix, Access::open()).await;
    for _ in 1..servers {
        fixture.add_server().await;
    }
    fixture.context("default").await;
    let mut channels = Vec::new();
    for server in 0..servers {
        channels.push(fixture.channel_to(server, "default").await);
    }
    Some((fixture, channels))
}

/// Has the node of `sending` ask each of `handlers` at least one query named `name`, so
/// that it is known to have heard of them all, and reads what they were sent for it.
async fn introduce(sending: &ContextChannel, name: &str, handlers: &mut [&mut Handler]) {
    let mut unknown: std::collections::BTreeSet<String> =
        handlers.iter().map(|handler| handler.client.clone()).collect();
    for attempt in 0..100 {
        let _responses = ask(sending, query(&format!("introduction-{attempt}"), name));
        for handler in &mut *handlers {
            while let Some(message) = handler.inbound.next_within(MOMENT).await {
                if let Some(Inbound::Query(query)) = message.request {
                    handler.answer(&query).await;
                    unknown.remove(&handler.client);
                }
            }
        }
        if unknown.is_empty() {
            for handler in &mut *handlers {
                while handler.inbound.next_within(MOMENT).await.is_some() {}
            }
            return;
        }
    }
    panic!("the node has not heard of {unknown:?}");
}

#[tokio::test]
async fn a_query_reaches_one_handler_of_each_application_whatever_its_node() {
    let Some((_fixture, channels)) = nodes("scattered", 3).await else {
        return;
    };
    let name = "queries.scattered";
    let mut first = Handler::of(&channels[0], "handler-a1", "app-a", name).await;
    let mut second = Handler::of(&channels[1], "handler-a2", "app-a", name).await;
    let mut other = Handler::of(&channels[1], "handler-b1", "app-b", name).await;
    introduce(&channels[2], name, &mut [&mut first, &mut second, &mut other]).await;

    let mut asked = std::collections::BTreeSet::new();
    for attempt in 0..4 {
        let sent = asking_for(&format!("q-{attempt}"), name, -1);
        let mut responses = ask(&channels[2], sent.clone());
        let received = other.query().await;
        assert_eq!(received.payload, sent.payload);
        let Some(Data::NumberValue(left)) = carried(&received, ProcessingKey::Timeout) else {
            panic!("no time left in {received:?}");
        };
        assert!((4_000..=5_000).contains(&left), "{left}");
        other.answer(&received).await;
        // The instances of an application take turns, on whatever node each is.
        let instance = if let Ok(query) = tokio::time::timeout(QUIET, first.query()).await {
            first.answer(&query).await;
            assert_eq!(second.query_soon().await, None);
            "handler-a1 (1)"
        } else {
            let query = second.query().await;
            second.answer(&query).await;
            "handler-a2 (1)"
        };
        asked.insert(instance);
        let mut answers = responses_of(&mut responses).await;
        answers.sort();
        assert_eq!(answers, [instance, "handler-b1 (1)"]);
    }
    assert_eq!(asked.len(), 2, "both instances take turns: {asked:?}");
}

#[tokio::test]
async fn a_handler_on_another_node_is_allowed_more_responses_only_as_the_sender_takes_them() {
    let Some((_fixture, channels)) = nodes("streamed", 2).await else {
        return;
    };
    let name = "queries.long";
    let mut handler = Handler::of(&channels[0], "handler-1", "app", name).await;
    introduce(&channels[1], name, &mut [&mut handler]).await;

    let mut responses = ask(&channels[1], query("q-1", name));
    let received = handler.query().await;
    let mut allowed = 0;
    for number in 1..=100 {
        while allowed == 0 {
            allowed += handler.allowed("q-1").await;
        }
        handler.respond(&received, number).await;
        allowed -= 1;
    }
    handler.complete(&received).await;

    let expected: Vec<String> = (1..=100).map(|number| format!("handler-1 ({number})")).collect();
    assert_eq!(responses_of(&mut responses).await, expected);
    handler.cancelled("q-1").await;
}

#[tokio::test]
async fn a_handler_on_another_node_is_told_when_the_sender_of_a_query_no_longer_waits() {
    let Some((_fixture, channels)) = nodes("cancelled", 2).await else {
        return;
    };
    let name = "queries.left";
    let mut handler = Handler::of(&channels[0], "handler-1", "app", name).await;
    introduce(&channels[1], name, &mut [&mut handler]).await;

    let abandoned = ask(&channels[1], query("q-1", name));
    assert_eq!(handler.query().await.message_identifier, "q-1");
    drop(abandoned);
    handler.cancelled("q-1").await;

    // One that still waited for a permit is not sent.
    let mut idle = Handler::connect(channels[0].clone(), "handler-2", "app");
    idle.subscribe("queries.idle").await;
    idle.permit(1).await;
    introduce(&channels[1], "queries.idle", &mut [&mut idle]).await;
    let abandoned = ask(&channels[1], query("q-2", "queries.idle"));
    tokio::time::sleep(SETTLE).await;
    drop(abandoned);
    tokio::time::sleep(SETTLE).await;
    let _waiting = ask(&channels[1], query("q-3", "queries.idle"));
    idle.permit(1).await;
    assert_eq!(idle.query().await.message_identifier, "q-3");
}

#[tokio::test]
async fn an_error_from_another_node_is_kept_back_and_dropped_when_an_application_answers_after_it() {
    let Some((_fixture, channels)) = nodes("errors", 3).await else {
        return;
    };
    let name = "queries.mixed";
    let mut failing = Handler::of(&channels[0], "handler-a1", "app-a", name).await;
    let mut other = Handler::of(&channels[1], "handler-b1", "app-b", name).await;
    introduce(&channels[2], name, &mut [&mut failing, &mut other]).await;

    // The error comes first, though its handler completes the query last.
    let mut responses = ask(&channels[2], asking_for("q-1", name, -1));
    let refused = failing.query().await;
    failing.refuse(&refused).await;
    tokio::time::sleep(SETTLE).await;
    let received = other.query().await;
    other.answer(&received).await;
    assert_eq!(responses.next().await, other.response(&received, 1));
    failing.complete(&refused).await;
    assert_ended(&mut responses).await;

    // Followed by no answer it is passed on last, unchanged.
    let mut responses = ask(&channels[2], asking_for("q-2", name, -1));
    let received = other.query().await;
    other.answer(&received).await;
    assert_eq!(responses.next().await, other.response(&received, 1));
    let refused = failing.query().await;
    failing.refuse(&refused).await;
    failing.complete(&refused).await;
    assert_eq!(responses.next().await, failing.refusal(&refused));
    assert_ended(&mut responses).await;
}

#[tokio::test]
async fn a_query_whose_handler_leaves_another_node_is_answered_with_an_error_that_names_it() {
    let Some((_fixture, channels)) = nodes("leaving", 2).await else {
        return;
    };
    let name = "queries.leaving";
    let mut handler = Handler::of(&channels[0], "handler-1", "app", name).await;
    introduce(&channels[1], name, &mut [&mut handler]).await;

    let mut responses = ask(&channels[1], query("q-1", name));
    let received = handler.query().await;
    handler.respond(&received, 1).await;
    assert_eq!(responses.next().await, handler.response(&received, 1));
    handler.hang_up();

    let lost = responses.next().await;
    assert_eq!(lost.error_code, HANDLER_LOST, "{lost:?}");
    assert!(lost.error_message.expect("a message").message.contains("handler-1"));
    assert_ended(&mut responses).await;
    // The other node hears that nobody is left.
    tokio::time::timeout(common::EVENTUALLY, async {
        while ask(&channels[1], query("q-2", name)).next().await.error_code != NO_HANDLER {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the node hears that the handler left");
}

#[tokio::test]
async fn a_query_whose_handlers_node_dies_is_answered_with_an_error() {
    let Some((mut fixture, channels)) = nodes("dying", 1).await else {
        return;
    };
    let relay = Proxy::unbound().await;
    let node = fixture
        .add_server_with(Fixture::leader_settings(), Some(relay.port()))
        .await;
    relay.forward_to(&fixture.grpc(node));
    let name = "queries.dying";
    let mut handler = Handler::of(&fixture.channel_to(node, "default").await, "handler-1", "app", name).await;
    introduce(&channels[0], name, &mut [&mut handler]).await;
    let mut responses = ask(&channels[0], query("q-1", name));
    handler.query().await;

    // As a host that loses power: nothing is closed, and nothing is heard from it again.
    relay.stall();
    fixture.crash(node);

    let lost = responses.next_within(DEATH_NOTICED).await.expect("an answer");
    assert_eq!(lost.error_code, HANDLER_LOST, "{lost:?}");
    assert!(lost.error_message.expect("a message").message.contains("handler-1"));
    assert_ended(&mut responses).await;
}

#[tokio::test]
async fn a_subscription_query_is_told_to_the_handlers_on_every_node_and_passes_on_what_they_send() {
    let Some((_fixture, channels)) = nodes("watched", 3).await else {
        return;
    };
    let name = "queries.watched";
    let mut first = Handler::of(&channels[0], "handler-a1", "app-a", name).await;
    // Two handlers on one node, which name the subscription alike.
    let mut second = Handler::of(&channels[1], "handler-a2", "app-a", name).await;
    let mut other = Handler::of(&channels[1], "handler-b1", "app-b", name).await;
    introduce(&channels[2], name, &mut [&mut first, &mut second, &mut other]).await;

    let mut subscriber = Subscriber::subscribed(&channels[2], "s-1", name, 6).await;
    for handler in [&mut first, &mut second, &mut other] {
        let said = handler.said().await;
        assert_eq!(said, Said::Subscribe(subscriber.subscription(0)));
    }
    for (number, handler) in [(1, &first), (2, &second), (3, &other)] {
        handler.publish(handler.update("s-1", number)).await;
        assert_eq!(subscriber.updates.next().await, handler.update("s-1", number));
    }

    // An initial result is asked of one handler of each application.
    subscriber.ask_initial_result().await;
    let mut asked = 0;
    for handler in [&mut first, &mut second, &mut other] {
        if let Some(said) = handler.said_soon().await {
            #[expect(deprecated, reason = "clients still ask for an initial result this way")]
            let expected = Said::GetInitialResult(subscriber.subscription(0));
            assert_eq!(said, expected);
            handler.publish(handler.update("s-1", 4)).await;
            assert_eq!(subscriber.updates.next().await, handler.update("s-1", 4));
            asked += 1;
        }
    }
    assert_eq!(asked, 2, "one instance of app-a, and app-b");

    // A handler that leaves is not the subscriber's concern, and the others go on.
    second.hang_up();
    other.publish(other.update("s-1", 5)).await;
    assert_eq!(subscriber.updates.next().await, other.update("s-1", 5));
    // That was the last permit.
    first.publish(first.update("s-1", 6)).await;
    let failure = subscriber.updates.ended().await.expect("a failure");
    assert_eq!(failure.code(), Code::Cancelled, "{failure:?}");
    for handler in [&mut first, &mut other] {
        assert_eq!(ended(&handler.said().await), Some("s-1"));
    }
}

#[tokio::test]
async fn a_subscription_query_that_ends_is_ended_at_its_handlers_on_other_nodes() {
    let Some((_fixture, channels)) = nodes("ending", 2).await else {
        return;
    };
    let name = "queries.ending";
    let mut handler = Handler::of(&channels[0], "handler-1", "app", name).await;
    introduce(&channels[1], name, &mut [&mut handler]).await;

    // Ended by its subscriber, the stream stays open and silent.
    let mut subscriber = Subscriber::subscribed(&channels[1], "s-1", name, 10).await;
    assert_eq!(begun(&handler.said().await), Some("s-1"));
    subscriber.unsubscribe().await;
    assert_eq!(ended(&handler.said().await), Some("s-1"));
    handler.publish(handler.update("s-1", 1)).await;
    subscriber.updates.assert_quiet().await;
    assert_eq!(ended(&handler.said().await), Some("s-1"));

    // A subscriber that hangs up ends it as well.
    let subscriber = Subscriber::subscribed(&channels[1], "s-2", name, 10).await;
    assert_eq!(begun(&handler.said().await), Some("s-2"));
    drop(subscriber);
    assert_eq!(ended(&handler.said().await), Some("s-2"));
}

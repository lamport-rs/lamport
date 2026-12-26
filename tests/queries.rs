//! Queries: handlers subscribe on a stream and say how many queries they take,
//! and a query reaches one handler of each application that handles its name and is
//! answered through the server. Every test asserts what Axon Server answers, as recorded
//! from it; run them against Axon Server with `LAMPORT_TEST_SERVER`.
//! The tests under "Queries between nodes" hold several nodes of Lamport to the same. Those under
//! "The time limit of a query" are of Lamport only, which ends queries that Axon Server leaves open.
//!
//! The connector's query tests are run unchanged against Lamport's image.

use lamport_tests as common;

use std::time::Duration;

use common::commands::until_known;
use common::identity::Issuer;
use common::log::Log;
use common::queries::{Handler, ask, asking_for, carried, instruction, query, text_of};
use common::{ContextChannel, DEATH_NOTICED, Fixture, Proxy, QUIET, Subscription, Target, subscribe};
use lamport_frontend::proto::grpc::ProcessingKey;
use lamport_frontend::proto::grpc::meta_data_value::Data;
use lamport_frontend::proto::grpc::query::query_provider_inbound::Request as Inbound;
use lamport_frontend::proto::grpc::query::query_provider_outbound::Request as Outbound;
use lamport_frontend::proto::grpc::query::query_service_client::QueryServiceClient;
use lamport_frontend::proto::grpc::query::subscription_query_request::Request as Said;
use lamport_frontend::proto::grpc::query::subscription_query_response::Response as Sent;
use lamport_frontend::proto::grpc::query::{
    QueryComplete, QueryRequest, QueryResponse, QueryUpdateComplete, SubscriptionQuery, SubscriptionQueryRequest,
    SubscriptionQueryResponse,
};
use lamport_server::Access;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;

/// How long a server gets to take in a subscription that it was not asked to acknowledge,
/// or a handler's departure.
const SETTLE: Duration = Duration::from_millis(300);

/// Error code of a query nobody handles.
const NO_HANDLER: &str = "AXONIQ-5000";

/// Error code of a query whose handler left before completing it.
const HANDLER_LOST: &str = "AXONIQ-4001";

/// Error code of a query that was not answered in time.
const TIMED_OUT: &str = "AXONIQ-5006";

/// Error code of an instruction the server does not know.
const UNSUPPORTED_INSTRUCTION: &str = "AXONIQ-1002";

/// Number of responses a handler is allowed with a query.
const FIRST_RESPONSES: i64 = 32;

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
async fn a_handler_that_connects_later_is_told_of_the_subscription_queries_that_are_open() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let name = "queries.joined";
    let mut first = Handler::of(&channel, "handler-a1", "app-a", name).await;
    let mut subscriber = Subscriber::subscribed(&channel, "s-1", name, 100).await;
    assert_eq!(begun(&first.said().await), Some("s-1"));
    let over = Subscriber::subscribed(&channel, "s-2", name, 100).await;
    assert_eq!(begun(&first.said().await), Some("s-2"));
    over.unsubscribe().await;
    assert_eq!(ended(&first.said().await), Some("s-2"));

    // Another instance, and another application, once each. Not of one that is over, though its
    // subscriber is still there.
    let mut second = Handler::of(&channel, "handler-a2", "app-a", name).await;
    let mut other = Handler::of(&channel, "handler-b1", "app-b", name).await;
    for handler in [&mut second, &mut other] {
        assert_eq!(handler.said().await, Said::Subscribe(subscriber.subscription(0)));
        assert_eq!(handler.said_soon().await, None);
        handler.publish(handler.update("s-1", 1)).await;
        assert_eq!(subscriber.updates.next().await, handler.update("s-1", 1));
    }
    assert_eq!(first.said_soon().await, None);

    // One that comes back to the name still has the subscription, and is not told twice.
    second.unsubscribe(name).await;
    second.publish(second.update("s-1", 2)).await;
    assert_eq!(subscriber.updates.next().await, second.update("s-1", 2));
    second.subscribe(name).await;
    assert_eq!(second.said_soon().await, None);
    second.publish(second.update("s-1", 3)).await;
    assert_eq!(subscriber.updates.next().await, second.update("s-1", 3));

    // An initial result is asked of the later ones as well.
    subscriber.ask_initial_result().await;
    #[expect(deprecated, reason = "clients still ask for an initial result this way")]
    let expected = Said::GetInitialResult(subscriber.subscription(0));
    assert_eq!(other.said().await, expected);

    // And they are told that it has ended.
    drop(subscriber);
    assert_eq!(ended(&other.said().await), Some("s-1"));
}

#[tokio::test]
async fn a_subscription_query_outlives_its_handlers_and_goes_on_with_the_next() {
    let target = Target::start().await;
    let channel = target.channel().await;
    let name = "queries.restarted";
    let mut handler = Handler::of(&channel, "handler-1", "app", name).await;
    let mut subscriber = Subscriber::subscribed(&channel, "s-1", name, 100).await;
    assert_eq!(begun(&handler.said().await), Some("s-1"));

    // As when its only handler is deployed anew.
    handler.hang_up();
    subscriber.updates.assert_quiet().await;
    let mut restarted = Handler::of(&channel, "handler-1", "app", name).await;

    assert_eq!(restarted.said().await, Said::Subscribe(subscriber.subscription(0)));
    restarted.publish(restarted.update("s-1", 1)).await;
    assert_eq!(subscriber.updates.next().await, restarted.update("s-1", 1));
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
async fn queries_of_two_names_asked_in_turn_are_each_shared_by_the_instances_of_an_application() {
    let Some((_fixture, channels)) = nodes("turns", 2).await else {
        return;
    };
    let names = ["queries.turns.list", "queries.turns.find"];
    let mut first = Handler::of(&channels[0], "handler-a1", "app-a", names[0]).await;
    let mut second = Handler::of(&channels[1], "handler-a2", "app-a", names[0]).await;
    for handler in [&mut first, &mut second] {
        handler.permit(100).await;
        handler.subscribe(names[1]).await;
    }
    for name in names {
        introduce(&channels[0], name, &mut [&mut first, &mut second]).await;
    }

    // As a page that loads with two queries asks them.
    let mut asked = std::collections::BTreeMap::new();
    for attempt in 0..10 {
        for name in names {
            let mut responses = ask(&channels[0], asking_for(&format!("{name}-{attempt}"), name, 1));
            let instance = tokio::select! {
                query = first.query() => {
                    first.answer(&query).await;
                    0
                }
                query = second.query() => {
                    second.answer(&query).await;
                    1
                }
            };
            assert_eq!(responses_of(&mut responses).await.len(), 1);
            *asked.entry((name, instance)).or_insert(0) += 1;
        }
    }
    let shares: Vec<_> = asked.into_values().collect();
    assert_eq!(shares, [5, 5, 5, 5]);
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

/// Has `handler`, which was just told of the subscription query `subscriber` began, send update
/// `number` for it, and reads it there.
async fn takes_part(handler: &Handler, subscriber: &mut Subscriber, number: u32) {
    let update = handler.update(&subscriber.id, number);
    handler.publish(update.clone()).await;
    assert_eq!(subscriber.updates.next().await, update);
}

#[tokio::test]
async fn a_handler_that_connects_to_another_node_later_is_told_of_the_open_subscription_queries() {
    let Some((_fixture, channels)) = nodes("joined", 2).await else {
        return;
    };
    let name = "queries.joined";
    let mut first = Handler::of(&channels[0], "handler-1", "app-a", name).await;
    let mut subscriber = Subscriber::subscribed(&channels[0], "s-1", name, 10).await;
    assert_eq!(begun(&first.said().await), Some("s-1"));

    let mut later = Handler::of(&channels[1], "handler-2", "app-a", name).await;
    assert_eq!(later.said().await, Said::Subscribe(subscriber.subscription(0)));
    takes_part(&later, &mut subscriber, 1).await;

    // One more, which has the subscriber's node look at all of them again.
    let mut last = Handler::of(&channels[1], "handler-3", "app-b", name).await;
    assert_eq!(begun(&last.said().await), Some("s-1"));
    assert_eq!(first.said_soon().await, None, "it was told when the subscription began");
    assert_eq!(later.said_soon().await, None, "it was told when it connected");
    for (number, handler) in [(2, &first), (3, &later), (4, &last)] {
        takes_part(handler, &mut subscriber, number).await;
    }
    subscriber.updates.assert_quiet().await;

    subscriber.unsubscribe().await;
    for handler in [&mut first, &mut later, &mut last] {
        assert_eq!(ended(&handler.said().await), Some("s-1"));
    }
    let mut after = Handler::of(&channels[1], "handler-4", "app-b", name).await;
    assert_eq!(after.said_soon().await, None, "the subscription is over");
}

#[tokio::test]
async fn a_handler_that_moves_between_nodes_goes_on_with_the_open_subscription_queries() {
    let Some((_fixture, channels)) = nodes("moving", 3).await else {
        return;
    };
    let name = "queries.moving";
    let mut handler = Handler::of(&channels[1], "handler-1", "app", name).await;
    introduce(&channels[0], name, &mut [&mut handler]).await;
    let mut subscriber = Subscriber::subscribed(&channels[0], "s-1", name, 10).await;
    assert_eq!(begun(&handler.said().await), Some("s-1"));

    // To a third node, to the subscriber's own, and back to where it was.
    for (number, node) in [(1, 2), (2, 0), (3, 1)] {
        handler.hang_up();
        handler = Handler::of(&channels[node], "handler-1", "app", name).await;
        assert_eq!(begun(&handler.said().await), Some("s-1"), "on node {node}");
        takes_part(&handler, &mut subscriber, number).await;
    }
    subscriber.updates.assert_quiet().await;
}

/// Starts two nodes, the second of which the first reaches through a relay only, with a
/// channel to each.
async fn node_behind_a_relay(prefix: &str) -> Option<(Fixture, [ContextChannel; 2], Proxy)> {
    let (fixture, node, relay) = common::commands::node_behind_a_relay(prefix).await?;
    let channels = [
        fixture.channel_to(0, "default").await,
        fixture.channel_to(node, "default").await,
    ];
    Some((fixture, channels, relay))
}

/// Has `handler` answer every query it is sent from here on.
fn answering(mut handler: Handler) {
    tokio::spawn(async move {
        loop {
            if let Some(message) = handler.inbound.next_within(Duration::from_secs(60)).await
                && let Some(Inbound::Query(query)) = message.request
            {
                handler.answer(&query).await;
            }
        }
    });
}

/// Nobody there was given the query, so another instance may have it. That is how it is for some
/// 15 seconds after a node is gone, and for as long as two nodes are cut off from each other.
#[tokio::test]
async fn a_query_goes_to_another_instance_when_the_node_of_its_own_cannot_be_reached() {
    let Some((fixture, node, mut relay)) = common::commands::node_behind_a_relay("unreached").await else {
        return;
    };
    // Before any query goes there: there is no connection that could break under one.
    relay.refuse().await;
    let asking = fixture.channel_to(0, "default").await;
    let cut_off = fixture.channel_to(node, "default").await;
    let (name, only_there) = ("queries.unreached", "queries.only-there");
    let mut there = Handler::of(&cut_off, "there", "app", name).await;
    there.subscribe(only_there).await;
    until_known(&fixture, node, name).await;
    until_known(&fixture, node, only_there).await;
    answering(Handler::of(&asking, "here", "app", name).await);

    for number in 0..6 {
        // Of each application, and of one handler in all.
        for results in [-1, 1] {
            let mut responses = ask(&asking, asking_for(&format!("q-{number}-{results}"), name, results));
            assert_eq!(responses_of(&mut responses).await, ["here (1)"]);
        }
    }
    // There is a handler, only no way to it.
    let mut responses = ask(&asking, query("q-only-there", only_there));
    let response = responses.next().await;
    assert_eq!(response.error_code, HANDLER_LOST, "{response:?}");
    assert_ended(&mut responses).await;
}

/// Has the first node take a handler of the queries `names` for one of the second, which has left
/// it: that node is asked for it. The second node puts that right when it next says which
/// handlers it has, every 5 seconds.
async fn leave_behind(fixture: &Fixture, names: &[&str]) {
    let stale = format!(
        "INSERT INTO request_handlers (connection, kind, name, context, client_id, component, load, node, endpoint) \
           SELECT 'stale-0', 'query', name, 'default', 'gone', 'app', 0, '{}', '{}' \
             FROM unnest(ARRAY['{}']) AS name \
           ON CONFLICT DO NOTHING",
        fixture.node(1),
        fixture.grpc(1),
        names.join("', '")
    );
    fixture.in_database(&stale).await;
    fixture.in_database("NOTIFY lamport_handlers").await;
    tokio::time::sleep(SETTLE).await;
}

#[tokio::test]
async fn a_query_goes_to_another_instance_when_its_own_has_left_the_node_it_was_on() {
    let Some((fixture, channels)) = nodes("stale", 2).await else {
        return;
    };
    answering(Handler::of(&channels[0], "here", "app", "queries.stale").await);

    let mut lost = false;
    for number in 0..10 {
        leave_behind(&fixture, &["queries.stale", "queries.gone"]).await;
        let mut responses = ask(&channels[0], query(&format!("q-{number}"), "queries.stale"));
        assert_eq!(responses_of(&mut responses).await, ["here (1)"]);
        // One that nobody else handles is lost with it, as long as it counts as there.
        let mut responses = ask(&channels[0], query(&format!("gone-{number}"), "queries.gone"));
        lost |= responses.next().await.error_code == HANDLER_LOST;
    }
    assert!(lost, "the first node never knew of the handler that left");
}

#[tokio::test]
async fn an_initial_result_is_asked_of_another_instance_when_its_own_has_left_the_node_it_was_on() {
    let Some((fixture, channels)) = nodes("stale-initial", 2).await else {
        return;
    };
    let name = "queries.initial.stale";
    let mut handler = Handler::of(&channels[0], "here", "app", name).await;
    for number in 0..10 {
        leave_behind(&fixture, &[name]).await;
        let id = format!("s-{number}");
        let subscriber = Subscriber::connect(&channels[0], &id, name);
        subscriber.subscribe().await;
        // One for each of the two instances.
        subscriber.ask_initial_result().await;
        subscriber.ask_initial_result().await;

        assert_eq!(begun(&handler.said().await), Some(id.as_str()));
        #[expect(deprecated, reason = "clients still ask for an initial result this way")]
        let initial = Said::GetInitialResult(subscriber.subscription(0));
        for _ in 0..2 {
            assert_eq!(handler.said().await, initial);
        }
        drop(subscriber);
        assert_eq!(ended(&handler.said().await), Some(id.as_str()));
    }
}

#[tokio::test]
async fn a_subscription_query_is_brought_to_its_handler_again_after_the_call_between_the_nodes_broke() {
    let Some((_fixture, channels, relay)) = node_behind_a_relay("broken").await else {
        return;
    };
    let name = "queries.broken";
    let mut handler = Handler::of(&channels[1], "handler-1", "app", name).await;
    introduce(&channels[0], name, &mut [&mut handler]).await;
    let mut subscriber = Subscriber::subscribed(&channels[0], "s-1", name, 10).await;
    assert_eq!(begun(&handler.said().await), Some("s-1"));

    relay.disable();
    // Its node takes the end of the call for the end of the subscription.
    assert_eq!(ended(&handler.said().await), Some("s-1"));
    relay.enable();
    assert_eq!(begun(&handler.said().await), Some("s-1"));
    takes_part(&handler, &mut subscriber, 1).await;
    subscriber.updates.assert_quiet().await;
}

/// The subscriber's node finds the connection silent after 10 seconds, and the handler's
/// after 15. In between the handler is brought a subscription that it still holds.
#[tokio::test]
async fn a_subscription_query_that_is_brought_again_early_is_neither_told_twice_nor_ended() {
    let Some((_fixture, channels, relay)) = node_behind_a_relay("early").await else {
        return;
    };
    let name = "queries.early";
    let mut handler = Handler::of(&channels[1], "handler-1", "app", name).await;
    introduce(&channels[0], name, &mut [&mut handler]).await;
    let mut subscriber = Subscriber::subscribed(&channels[0], "s-1", name, 100).await;
    assert_eq!(begun(&handler.said().await), Some("s-1"));

    relay.strand();
    // Handlers come and go, so the subscriber's node looks for the ones it goes on without. An
    // update that gets through says that it brought the subscription again.
    let brought = async {
        let mut sent = 0;
        let mut update = loop {
            sent += 1;
            let other = format!("queries.other-{sent}");
            let _passing = Handler::of(&channels[1], "handler-2", "app", &other).await;
            handler.publish(handler.update("s-1", sent)).await;
            if let Some(update) = subscriber.updates.next_within(MOMENT).await {
                break update;
            }
        };
        // On a slow machine more than one is under way by then.
        while update != handler.update("s-1", sent) {
            update = subscriber.updates.next().await;
        }
    };
    tokio::time::timeout(DEATH_NOTICED, brought)
        .await
        .expect("the subscription is brought again");

    let until = tokio::time::Instant::now() + Duration::from_secs(8);
    while tokio::time::Instant::now() < until {
        assert_eq!(handler.said_soon().await, None, "it holds the subscription all along");
    }
    takes_part(&handler, &mut subscriber, 1_000).await;
    subscriber.updates.assert_quiet().await;
}

/// A subscriber presents its token once, when it begins, and each node that is brought its
/// subscription checks it then.
#[tokio::test]
async fn a_subscription_query_older_than_its_token_goes_on_without_the_handlers_that_join_other_nodes() {
    if common::embedded() {
        return;
    }
    let log = Log::collect();
    let issuer = Issuer::new();
    let mut fixture = Fixture::start_as("outlived", issuer.access().await).await;
    let second = fixture.add_server().await;
    let token = issuer.token("orders-service", &["orders:write"]);
    let here = fixture.channel_presenting(0, "orders", &token).await;
    let there = fixture.channel_presenting(second, "orders", &token).await;
    let name = "queries.outlived";
    let mut before = Handler::of(&there, "handler-1", "app", name).await;
    introduce(&here, name, &mut [&mut before]).await;

    let lifetime = 6;
    let brief = issuer.sign(&serde_json::json!({
        "sub": "orders-service", "exp": common::identity::now() + lifetime, "permissions": ["orders:write"],
    }));
    let subscribing = fixture.channel_presenting(0, "orders", &brief).await;
    let mut subscriber = Subscriber::subscribed(&subscribing, "s-1", name, 10).await;
    assert_eq!(begun(&before.said().await), Some("s-1"));
    tokio::time::sleep(Duration::from_secs(lifetime + 1)).await;

    let mut elsewhere = Handler::of(&there, "handler-2", "app", name).await;
    let mut own = Handler::of(&here, "handler-3", "app", name).await;
    assert_eq!(begun(&own.said().await), Some("s-1"));
    assert_eq!(elsewhere.said_soon().await, None);
    takes_part(&before, &mut subscriber, 1).await;
    takes_part(&own, &mut subscriber, 2).await;
    subscriber.updates.assert_quiet().await;

    // The other node refused it once, and is not asked again with each look at its handlers.
    let _last = Handler::of(&there, "handler-4", "app", name).await;
    assert_eq!(elsewhere.said_soon().await, None);
    assert_eq!(log.named("queries.node.unanswered").len(), 1);
}

// ---- The time limit of a query ------------------------------------------------------------
//
// Axon Server ends a query after five minutes, unless its sender takes streamed responses. Lamport
// ends one of those too while it has no response. These tests use nodes of their own with a short
// limit.

/// The limit of the servers that [`limited`] starts.
const LIMIT: Duration = Duration::from_secs(2);

/// Starts nodes that give a query [`LIMIT`]: one to send queries to, and the one the handlers are
/// connected to, which is the same if `servers` is 1. Returns a channel to each. There is
/// nothing to start on an engine that serves fewer nodes.
async fn limited(prefix: &str, servers: usize) -> Option<(Fixture, [ContextChannel; 2])> {
    if servers > 1 && common::embedded() {
        return None;
    }
    let mut fixture = Fixture::without_servers(prefix, Access::open()).await;
    fixture.answer_queries_within(LIMIT);
    for _ in 0..servers {
        fixture.add_server().await;
    }
    let sending = fixture.context("default").await;
    let handling = fixture.channel_to(servers - 1, "default").await;
    Some((fixture, [sending, handling]))
}

/// The query `id` as a sender asks it that takes its responses one by one.
fn streamed(id: &str, name: &str) -> QueryRequest {
    QueryRequest {
        processing_instructions: vec![instruction(
            ProcessingKey::ClientSupportsStreaming,
            Data::BooleanValue(true),
        )],
        ..query(id, name)
    }
}

/// Reads the end of the query `id` that was not answered in time: an error that says so, and
/// nothing after it.
async fn assert_timed_out(responses: &mut Subscription<QueryResponse>, id: &str) {
    let last = responses.next().await;
    assert_eq!(last.error_code, TIMED_OUT, "{last:?}");
    assert_eq!(last.request_identifier, id);
    assert!(last.payload.is_none(), "{last:?}");
    let after = responses.drain().await;
    assert!(after.is_empty(), "{after:?}");
}

#[tokio::test]
async fn a_query_without_a_response_ends_at_the_limit_whether_or_not_its_sender_takes_streams() {
    for servers in [1, 2] {
        let Some((_fixture, [sending, handling])) = limited(&format!("silent-{servers}"), servers).await else {
            return;
        };
        let name = "queries.silent";
        let mut handler = Handler::of(&handling, "handler-1", "app", name).await;
        introduce(&sending, name, &mut [&mut handler]).await;

        for request in [query("q-1", name), streamed("q-2", name)] {
            let id = request.message_identifier.clone();
            let began = Instant::now();
            let mut responses = ask(&sending, request);
            assert_eq!(handler.query().await.message_identifier, id);
            assert_timed_out(&mut responses, &id).await;
            assert!(began.elapsed() >= LIMIT, "{:?}", began.elapsed());
            handler.cancelled(&id).await;
        }

        // The handler goes on with other queries.
        let mut next = ask(&sending, query("q-3", name));
        let received = handler.query().await;
        handler.answer(&received).await;
        assert_eq!(responses_of(&mut next).await, ["handler-1 (1)"]);
    }
}

#[tokio::test]
async fn a_query_without_a_permit_at_the_limit_never_reaches_its_handler() {
    for servers in [1, 2] {
        let Some((_fixture, [sending, handling])) = limited(&format!("unsent-{servers}"), servers).await else {
            return;
        };
        let name = "queries.unsent";
        let mut idle = Handler::connect(handling, "handler-1", "app");
        idle.subscribe(name).await;
        idle.permit(1).await;
        introduce(&sending, name, &mut [&mut idle]).await;

        assert_timed_out(&mut ask(&sending, query("q-1", name)), "q-1").await;
        // The node of the handler hears of it.
        tokio::time::sleep(SETTLE).await;
        let _next = ask(&sending, query("q-2", name));
        idle.permit(1).await;
        assert_eq!(idle.query().await.message_identifier, "q-2");
    }
}

#[tokio::test]
async fn a_query_that_has_a_response_ends_at_the_limit_unless_its_sender_takes_streams() {
    for servers in [1, 2] {
        let Some((_fixture, [sending, handling])) = limited(&format!("begun-{servers}"), servers).await else {
            return;
        };
        let name = "queries.begun";
        let mut handler = Handler::of(&handling, "handler-1", "app", name).await;
        introduce(&sending, name, &mut [&mut handler]).await;

        let mut whole = ask(&sending, query("q-whole", name));
        let received = handler.query().await;
        handler.respond(&received, 1).await;
        let mut stream = ask(&sending, streamed("q-stream", name));
        let streaming = handler.query().await;
        handler.respond(&streaming, 1).await;
        assert_eq!(text_of(&whole.next().await), "handler-1 (1)");
        assert_eq!(text_of(&stream.next().await), "handler-1 (1)");

        assert_timed_out(&mut whole, "q-whole").await;
        tokio::time::sleep(SETTLE).await;
        stream.assert_quiet().await;
        handler.respond(&streaming, 2).await;
        handler.complete(&streaming).await;
        assert_eq!(responses_of(&mut stream).await, ["handler-1 (2)"]);
    }
}

#[tokio::test]
async fn a_failure_kept_back_gives_way_to_the_limit() {
    let Some((_fixture, [channel, _])) = limited("refused", 1).await else {
        return;
    };
    let mut refusing = Handler::of(&channel, "handler-a1", "app-a", "queries.refused").await;
    let mut silent = Handler::of(&channel, "handler-b1", "app-b", "queries.refused").await;

    let mut responses = ask(&channel, asking_for("q-1", "queries.refused", -1));
    let received = refusing.query().await;
    refusing.refuse(&received).await;
    refusing.complete(&received).await;
    silent.query().await;
    assert_timed_out(&mut responses, "q-1").await;
}

#[tokio::test]
async fn a_subscription_query_goes_on_past_the_limit_of_queries() {
    let Some((_fixture, [channel, _])) = limited("followed", 1).await else {
        return;
    };
    let mut handler = Handler::of(&channel, "handler-1", "app", "queries.followed").await;
    let mut subscriber = Subscriber::subscribed(&channel, "s-1", "queries.followed", 10).await;
    assert_eq!(begun(&handler.said().await), Some("s-1"));
    subscriber.ask_initial_result().await;

    tokio::time::sleep(LIMIT + SETTLE).await;
    takes_part(&handler, &mut subscriber, 1).await;
}

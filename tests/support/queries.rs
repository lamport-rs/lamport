//! What the tests of queries share: a query handler and a sender as a test drives them.

use lamport_frontend::proto::grpc::meta_data_value::Data;
use lamport_frontend::proto::grpc::query::query_provider_inbound::Request as Inbound;
use lamport_frontend::proto::grpc::query::query_provider_outbound::Request as Outbound;
use lamport_frontend::proto::grpc::query::query_service_client::QueryServiceClient;
use lamport_frontend::proto::grpc::query::subscription_query_request::Request as Said;
use lamport_frontend::proto::grpc::query::subscription_query_response::Response as Sent;
use lamport_frontend::proto::grpc::query::{
    QueryComplete, QueryProviderInbound, QueryProviderOutbound, QueryRequest, QueryResponse, QuerySubscription,
    QueryUpdate, SubscriptionQueryResponse,
};
use lamport_frontend::proto::grpc::{
    ErrorMessage, FlowControl, InstructionAck, MetaDataValue, ProcessingInstruction, ProcessingKey, SerializedObject,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use crate::{ContextChannel, QUIET, Subscription, subscribe};

/// Error code a handler reports for a query it could not execute.
pub const EXECUTION_ERROR: &str = "AXONIQ-5001";

/// A query handler's stream as a test drives it.
pub struct Handler {
    /// How the handler names itself.
    pub client: String,
    component: String,
    /// What the server sends the handler.
    pub inbound: Subscription<QueryProviderInbound>,
    requests: Option<mpsc::Sender<QueryProviderOutbound>>,
    instructions: u32,
}

impl Handler {
    /// Opens the query stream of the instance `client` of the application `component`.
    pub fn connect(channel: ContextChannel, client: &str, component: &str) -> Self {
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
    pub async fn of(channel: &ContextChannel, client: &str, component: &str, query: &str) -> Self {
        let mut handler = Self::connect(channel.clone(), client, component);
        handler.permit(100).await;
        handler.subscribe(query).await;
        handler
    }

    pub async fn send(&self, request: Option<Outbound>, instruction_id: &str) {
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

    pub fn subscription(&self, query: &str) -> QuerySubscription {
        QuerySubscription {
            message_id: format!("subscription-{}-{query}", self.client),
            query: query.to_owned(),
            result_name: "string".to_owned(),
            component_name: self.component.clone(),
            client_id: self.client.clone(),
        }
    }

    /// Sends `request` under a new instruction identifier and returns its acknowledgement.
    pub async fn acknowledged(&mut self, request: Option<Outbound>) -> InstructionAck {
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
    pub async fn subscribe(&mut self, query: &str) {
        let subscription = self.subscription(query);
        let ack = self.acknowledged(Some(Outbound::Subscribe(subscription))).await;
        assert!(ack.success, "{ack:?}");
    }

    /// Unsubscribes from `query` and waits for the acknowledgement.
    pub async fn unsubscribe(&mut self, query: &str) {
        let subscription = self.subscription(query);
        let ack = self.acknowledged(Some(Outbound::Unsubscribe(subscription))).await;
        assert!(ack.success, "{ack:?}");
    }

    /// Lets the server send `permits` more queries.
    pub async fn permit(&self, permits: i64) {
        let permits = FlowControl {
            client_id: self.client.clone(),
            permits,
        };
        self.send(Some(Outbound::FlowControl(permits)), "").await;
    }

    /// Returns the next query the server sends.
    pub async fn query(&mut self) -> QueryRequest {
        loop {
            if let Some(Inbound::Query(query)) = self.inbound.next().await.request {
                return query;
            }
        }
    }

    /// Returns the query the server sends within the quiet period, if it sends one.
    pub async fn query_soon(&mut self) -> Option<QueryRequest> {
        loop {
            if let Some(Inbound::Query(query)) = self.inbound.next_within(QUIET).await?.request {
                return Some(query);
            }
        }
    }

    /// Returns the next thing the server sends that is no acknowledgement.
    pub async fn told(&mut self) -> Inbound {
        loop {
            match self.inbound.next().await.request {
                Some(Inbound::Ack(_)) | None => {}
                Some(told) => return told,
            }
        }
    }

    /// Waits until the server allows more responses to the query `id`, and returns how many.
    pub async fn allowed(&mut self, id: &str) -> i64 {
        loop {
            if let Inbound::QueryFlowControl(allowed) = self.told().await {
                assert_eq!(allowed.query_reference.expect("a query").request_id, id);
                return allowed.permits;
            }
        }
    }

    /// Waits until the server says that the sender of the query `id` no longer waits.
    pub async fn cancelled(&mut self, id: &str) {
        loop {
            if let Inbound::QueryCancel(cancelled) = self.told().await {
                assert_eq!(cancelled.request_id, id);
                return;
            }
        }
    }

    /// Sends the response number `number` to `query`, with a text that names this handler.
    pub async fn respond(&self, query: &QueryRequest, number: u32) {
        let response = self.response(query, number);
        self.send(Some(Outbound::QueryResponse(response)), "").await;
    }

    pub fn response(&self, query: &QueryRequest, number: u32) -> QueryResponse {
        QueryResponse {
            message_identifier: format!("answer-{number}-of-{}-to-{}", self.client, query.message_identifier),
            payload: Some(payload(&format!("{} ({number})", self.client))),
            request_identifier: query.message_identifier.clone(),
            ..QueryResponse::default()
        }
    }

    /// Answers `query` with an error.
    pub async fn refuse(&self, query: &QueryRequest) {
        let response = self.refusal(query);
        self.send(Some(Outbound::QueryResponse(response)), "").await;
    }

    pub fn refusal(&self, query: &QueryRequest) -> QueryResponse {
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
    pub async fn complete(&self, query: &QueryRequest) {
        let completion = QueryComplete {
            message_id: format!("completion-of-{}", query.message_identifier),
            request_id: query.message_identifier.clone(),
        };
        self.send(Some(Outbound::QueryComplete(completion)), "").await;
    }

    /// Answers `query` once and completes it.
    pub async fn answer(&self, query: &QueryRequest) {
        self.respond(query, 1).await;
        self.complete(query).await;
    }

    /// Returns what a subscriber says next about a subscription query.
    pub async fn said(&mut self) -> Said {
        loop {
            if let Inbound::SubscriptionQueryRequest(request) = self.told().await {
                return request.request.expect("something said");
            }
        }
    }

    /// Returns what a subscriber says within the quiet period, if anything.
    pub async fn said_soon(&mut self) -> Option<Said> {
        loop {
            if let Some(Inbound::SubscriptionQueryRequest(request)) = self.inbound.next_within(QUIET).await?.request {
                return request.request;
            }
        }
    }

    /// The update number `number` of this handler to the subscription query `id`.
    pub fn update(&self, id: &str, number: u32) -> SubscriptionQueryResponse {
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
    pub async fn publish(&self, message: SubscriptionQueryResponse) {
        self.send(Some(Outbound::SubscriptionQueryResponse(message)), "").await;
    }

    /// Closes the stream from the handler's side.
    pub fn hang_up(&mut self) {
        self.requests = None;
    }
}

pub fn payload(text: &str) -> SerializedObject {
    SerializedObject {
        r#type: "string".to_owned(),
        revision: String::new(),
        data: text.as_bytes().to_vec(),
    }
}

pub fn text_of(response: &QueryResponse) -> String {
    String::from_utf8(response.payload.as_ref().expect("a payload").data.clone()).expect("text")
}

pub fn query(id: &str, name: &str) -> QueryRequest {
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

pub fn instruction(key: ProcessingKey, data: Data) -> ProcessingInstruction {
    ProcessingInstruction {
        key: key.into(),
        value: Some(MetaDataValue { data: Some(data) }),
    }
}

/// A query that asks for `results` results: one, or all there are with `-1`.
pub fn asking_for(id: &str, name: &str, results: i64) -> QueryRequest {
    QueryRequest {
        processing_instructions: vec![instruction(ProcessingKey::NrOfResults, Data::NumberValue(results))],
        ..query(id, name)
    }
}

/// What `query` carries under `key`.
pub fn carried(query: &QueryRequest, key: ProcessingKey) -> Option<Data> {
    query
        .processing_instructions
        .iter()
        .find(|instruction| instruction.key == i32::from(key))
        .and_then(|instruction| instruction.value.clone()?.data)
}

/// Sends `query` and returns the stream of its responses.
pub fn ask(channel: &ContextChannel, query: QueryRequest) -> Subscription<QueryResponse> {
    let channel = channel.clone();
    subscribe(async move { QueryServiceClient::new(channel).query(query).await })
}

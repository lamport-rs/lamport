//! The query service: handlers subscribe on a stream, a query reaches one handler of each
//! application that handles it through this node's query bus, and a subscription query
//! reaches every handler and is passed what they send for it.
//!
//! The bus decides who handles a query, when it is sent, and what its sender is passed.
//! This module translates: a handler's instructions into calls on the bus, what the bus
//! sends a handler into the instructions Axon Server's clients know, and what the bus made
//! of a query into the responses they know. A query that could not be handled is answered,
//! with an error code, and never refused: senders tell the two apart. Nothing is stored.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use lamport_gateway::{Asked, Deliveries, Delivery, Query, QueryHandler, Reply, Told};
use tokio::sync::mpsc;
use tokio_stream::{Stream, StreamExt as _};
use tonic::{Request, Response, Status, Streaming};
use tracing::Instrument as _;
use uuid::Uuid;

use crate::proto::compat::{
    CLIENT_ID_METADATA_KEY, DEFAULT_QUERY_TIMEOUT_MS, NO_HANDLER_FOR_QUERY_CODE, OTHER_ERROR_CODE,
    QUERY_DISPATCH_ERROR_CODE, QUERY_HANDLER_LOST_CODE, UNSUPPORTED_INSTRUCTION_CODE,
};
use crate::proto::grpc::meta_data_value::Data;
use crate::proto::grpc::query::query_provider_inbound::Request as ToHandler;
use crate::proto::grpc::query::query_provider_outbound::Request as FromHandler;
use crate::proto::grpc::query::query_service_server::QueryService;
use crate::proto::grpc::query::subscription_query_request::Request as FromSubscriber;
use crate::proto::grpc::query::{
    QueryFlowControl, QueryProviderInbound, QueryProviderOutbound, QueryReference, QueryRequest, QueryResponse,
    SubscriptionQuery, SubscriptionQueryRequest, SubscriptionQueryResponse,
};
use crate::proto::grpc::{ErrorMessage, InstructionAck, MetaDataValue, ProcessingInstruction, ProcessingKey};
use crate::{ReplyStream, coded, context_of, reply_all, reply_channel};

/// This node's query bus, for the queries, responses, and subscription messages of Axon
/// Server's protocol.
type Bus = lamport_gateway::Queries<QueryRequest, QueryResponse, SubscriptionQueryRequest, SubscriptionQueryResponse>;

/// A subscription query's side of the bus.
type Watch = lamport_gateway::Watch<QueryRequest, QueryResponse, SubscriptionQueryRequest, SubscriptionQueryResponse>;

/// The query service of a node.
#[derive(Debug)]
pub(crate) struct Queries {
    bus: Arc<Bus>,
    node: Arc<str>,
}

impl Queries {
    /// Creates the query service of the node named `node`, with nobody connected.
    pub(crate) fn new(node: &str) -> Self {
        Self {
            bus: Arc::new(Bus::new()),
            node: Arc::from(node),
        }
    }
}

fn instruction(query: &QueryRequest, key: ProcessingKey) -> Option<&Data> {
    query
        .processing_instructions
        .iter()
        .find(|instruction| instruction.key == i32::from(key))
        .and_then(|instruction| instruction.value.as_ref()?.data.as_ref())
}

fn number(query: &QueryRequest, key: ProcessingKey) -> Option<i64> {
    match instruction(query, key) {
        Some(Data::NumberValue(number)) => Some(*number),
        _ => None,
    }
}

/// Returns whether one handler answers `query`, not one of each application: its sender
/// asked for one result.
fn single(query: &QueryRequest) -> bool {
    number(query, ProcessingKey::NrOfResults) == Some(1)
}

/// Returns `query` as a handler receives it after it waited `waited` for the handler.
///
/// It says how much is left of the time its sender gave it, or of the usual time, and
/// whether its responses reach the sender one by one, which they do when the sender takes
/// them that way. Clients read both.
fn as_handled(mut query: QueryRequest, waited: Duration) -> QueryRequest {
    let given = number(&query, ProcessingKey::Timeout).unwrap_or(DEFAULT_QUERY_TIMEOUT_MS);
    let waited = i64::try_from(waited.as_millis()).unwrap_or(i64::MAX);
    let streams = matches!(
        instruction(&query, ProcessingKey::ClientSupportsStreaming),
        Some(Data::BooleanValue(true))
    );
    query.processing_instructions.retain(|instruction| {
        instruction.key != i32::from(ProcessingKey::Timeout)
            && instruction.key != i32::from(ProcessingKey::ServerSupportsStreaming)
    });
    let added = [
        (
            ProcessingKey::Timeout,
            Data::NumberValue(given.saturating_sub(waited).max(0)),
        ),
        (ProcessingKey::ServerSupportsStreaming, Data::BooleanValue(streams)),
    ];
    query
        .processing_instructions
        .extend(added.into_iter().map(|(key, data)| ProcessingInstruction {
            key: key.into(),
            value: Some(MetaDataValue { data: Some(data) }),
        }));
    query
}

fn failed(id: &str, code: &str, message: String, location: &str) -> QueryResponse {
    QueryResponse {
        message_identifier: Uuid::new_v4().to_string(),
        error_code: code.to_owned(),
        error_message: Some(ErrorMessage {
            message,
            location: location.to_owned(),
            details: Vec::new(),
            error_code: String::new(),
        }),
        request_identifier: id.to_owned(),
        ..QueryResponse::default()
    }
}

fn named(client: &str) -> &str {
    if client.is_empty() {
        "a handler that gave no name"
    } else {
        client
    }
}

/// Returns what the sender of the query `id` named `name` is sent for `reply`.
fn response(reply: Reply<QueryResponse>, id: &str, name: &str, node: &str) -> QueryResponse {
    match reply {
        Reply::Response(response) => response,
        Reply::HandlerLost { client } => failed(
            id,
            QUERY_HANDLER_LOST_CODE,
            format!("{} disconnected before it completed the query {name}", named(&client)),
            node,
        ),
        Reply::Overloaded { client } => failed(
            id,
            QUERY_DISPATCH_ERROR_CODE,
            format!("too many queries wait for {}", named(&client)),
            node,
        ),
    }
}

/// Returns the instruction that carries `delivery` to a handler.
fn instructed(delivery: Delivery<QueryRequest, SubscriptionQueryRequest>) -> QueryProviderInbound {
    let request = match delivery {
        Delivery::Query { body, waited } => ToHandler::Query(as_handled(body, waited)),
        Delivery::Responses { query, permits } => ToHandler::QueryFlowControl(QueryFlowControl {
            query_reference: Some(QueryReference { request_id: query }),
            permits: i64::try_from(permits).unwrap_or(i64::MAX),
        }),
        Delivery::Cancel { query } => ToHandler::QueryCancel(QueryReference { request_id: query }),
        Delivery::Subscription(said) => ToHandler::SubscriptionQueryRequest(said),
    };
    QueryProviderInbound {
        request: Some(request),
        instruction_id: String::new(),
    }
}

#[tonic::async_trait]
impl QueryService for Queries {
    type OpenStreamStream = ReplyStream<QueryProviderInbound>;
    type QueryStream = ReplyStream<QueryResponse>;
    type SubscriptionStream = ReplyStream<SubscriptionQueryResponse>;

    async fn open_stream(
        &self,
        request: Request<Streaming<QueryProviderOutbound>>,
    ) -> Result<Response<Self::OpenStreamStream>, Status> {
        let context = context_of(&request);
        let (handler, deliveries) = self.bus.connect(&context);
        if let Some(client) = request
            .metadata()
            .get(CLIENT_ID_METADATA_KEY)
            .and_then(|value| value.to_str().ok())
        {
            handler.name(client, "");
        }
        let (replies, stream) = reply_channel();
        let connection = Connection {
            handler,
            node: Arc::clone(&self.node),
            replies,
        };
        // The task ends with the handler's stream, which a node that stops closes.
        tokio::spawn(connection.serve(request.into_inner(), deliveries));
        Ok(Response::new(stream))
    }

    async fn query(&self, request: Request<QueryRequest>) -> Result<Response<Self::QueryStream>, Status> {
        let context = context_of(&request);
        let mut query = request.into_inner();
        if query.message_identifier.is_empty() {
            // Handlers name the query they answer by its identifier.
            query.message_identifier = Uuid::new_v4().to_string();
        }
        let (id, name) = (query.message_identifier.clone(), query.query.clone());
        let asked = self.bus.ask(
            &context,
            &Query {
                id: id.clone(),
                name: name.clone(),
                priority: number(&query, ProcessingKey::Priority).unwrap_or(0),
                single: single(&query),
                body: query,
            },
        );
        let Some(asked) = asked else {
            let nobody = failed(
                &id,
                NO_HANDLER_FOR_QUERY_CODE,
                format!("no handler is subscribed to the query {name}"),
                &self.node,
            );
            return Ok(Response::new(reply_all(vec![nobody])));
        };
        let mut responses = Responses {
            asked,
            id,
            name,
            node: Arc::clone(&self.node),
        };
        // As clients see it: nothing, not even response headers, before the first response.
        // A sender that gives up before then drops this call, and the query with it.
        let Some(first) = responses.next().await else {
            return Ok(Response::new(reply_all(Vec::new())));
        };
        Ok(Response::new(Box::pin(tokio_stream::once(first).chain(responses))))
    }

    async fn subscription(
        &self,
        request: Request<Streaming<SubscriptionQueryRequest>>,
    ) -> Result<Response<Self::SubscriptionStream>, Status> {
        let context = context_of(&request);
        let (replies, stream) = reply_channel();
        let subscriber = Subscriber {
            bus: Arc::clone(&self.bus),
            context,
            replies,
            watch: None,
            permits: 0,
        };
        // The task ends with the subscriber's stream, which a node that stops closes.
        tokio::spawn(subscriber.serve(request.into_inner()).in_current_span());
        Ok(Response::new(stream))
    }
}

/// The responses to a query as its sender reads them.
///
/// It ends when the handlers of the query are done with it. Dropped earlier, by a sender
/// that no longer reads, it ends the query at the bus.
struct Responses {
    asked: Asked<QueryRequest, QueryResponse, SubscriptionQueryRequest, SubscriptionQueryResponse>,
    id: String,
    name: String,
    node: Arc<str>,
}

impl Stream for Responses {
    type Item = Result<QueryResponse, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        this.asked
            .poll_next(cx)
            .map(|reply| reply.map(|reply| Ok(response(reply, &this.id, &this.name, &this.node))))
    }
}

/// A handler's stream.
struct Connection {
    handler: QueryHandler<QueryRequest, QueryResponse, SubscriptionQueryRequest, SubscriptionQueryResponse>,
    node: Arc<str>,
    replies: mpsc::Sender<Result<QueryProviderInbound, Status>>,
}

impl Connection {
    async fn serve(
        self,
        mut instructions: Streaming<QueryProviderOutbound>,
        mut deliveries: Deliveries<QueryRequest, SubscriptionQueryRequest>,
    ) {
        loop {
            let replies = tokio::select! {
                instruction = instructions.message() => match instruction {
                    Ok(Some(instruction)) => self.take(instruction),
                    Ok(None) | Err(_) => return,
                },
                Some(delivery) = deliveries.recv() => [Some(instructed(delivery)), None],
            };
            for reply in replies.into_iter().flatten() {
                if self.replies.send(Ok(reply)).await.is_err() {
                    return;
                }
            }
        }
    }

    /// Takes an instruction of the handler, and returns what the handler is told in reply:
    /// an acknowledgement if it asked for one, and that a subscription query it sent
    /// something for is none it holds.
    fn take(&self, instruction: QueryProviderOutbound) -> [Option<QueryProviderInbound>; 2] {
        let mut ended = None;
        let known = match instruction.request {
            Some(FromHandler::Subscribe(subscription)) => {
                self.handler.name(&subscription.client_id, &subscription.component_name);
                self.handler.subscribe(&subscription.query);
                true
            }
            Some(FromHandler::Unsubscribe(subscription)) => {
                self.handler.unsubscribe(&subscription.query);
                true
            }
            Some(FromHandler::FlowControl(permits)) => {
                self.handler.name(&permits.client_id, "");
                self.handler.permit(u64::try_from(permits.permits).unwrap_or(0));
                true
            }
            Some(FromHandler::QueryResponse(response)) => {
                let id = response.request_identifier.clone();
                let failed = !response.error_code.is_empty();
                self.handler.respond(&id, response, failed);
                true
            }
            Some(FromHandler::QueryComplete(completion)) => {
                self.handler.complete(&completion.request_id);
                true
            }
            Some(FromHandler::SubscriptionQueryResponse(update)) => {
                let id = update.subscription_identifier.clone();
                if !self.handler.update(&id, update) {
                    ended = Some(instructed(Delivery::Subscription(SubscriptionQueryRequest {
                        request: Some(FromSubscriber::Unsubscribe(SubscriptionQuery {
                            subscription_identifier: id,
                            ..SubscriptionQuery::default()
                        })),
                    })));
                }
                true
            }
            Some(FromHandler::Ack(_)) => true,
            None => false,
        };
        if instruction.instruction_id.is_empty() {
            return [None, ended];
        }
        let error = (!known).then(|| ErrorMessage {
            message: "the instruction is none this server knows".to_owned(),
            location: self.node.to_string(),
            details: Vec::new(),
            error_code: UNSUPPORTED_INSTRUCTION_CODE.to_owned(),
        });
        let acknowledgement = QueryProviderInbound {
            request: Some(ToHandler::Ack(InstructionAck {
                instruction_id: instruction.instruction_id,
                success: known,
                error,
            })),
            instruction_id: String::new(),
        };
        [Some(acknowledgement), ended]
    }
}

/// A subscriber's stream: one subscription query.
struct Subscriber {
    bus: Arc<Bus>,
    context: String,
    replies: mpsc::Sender<Result<SubscriptionQueryResponse, Status>>,
    /// The subscription, once the subscriber has begun it.
    watch: Option<Watch>,
    /// The permits the subscriber gave before it began the subscription.
    permits: u64,
}

impl Subscriber {
    async fn serve(mut self, mut requests: Streaming<SubscriptionQueryRequest>) {
        loop {
            let told = tokio::select! {
                request = requests.message() => match request {
                    Ok(Some(request)) => match self.take(request) {
                        Ok(()) => continue,
                        Err(refused) => Err(refused),
                    },
                    Ok(None) | Err(_) => return,
                },
                Some(told) = next(&mut self.watch) => match told {
                    Told::Update(update) => Ok(update),
                    Told::OutOfPermits => Err(coded(
                        Status::cancelled("the subscriber has no permit left for what its handlers send"),
                        OTHER_ERROR_CODE,
                    )),
                },
            };
            let ended = told.is_err();
            if self.replies.send(told).await.is_err() || ended {
                return;
            }
        }
    }

    /// Takes what the subscriber says. A failure ends its stream.
    #[expect(
        deprecated,
        reason = "clients still ask for an initial result this way, deprecated as it is"
    )]
    fn take(&mut self, request: SubscriptionQueryRequest) -> Result<(), Status> {
        match request.request {
            Some(FromSubscriber::Subscribe(subscription)) => self.subscribe(&subscription),
            Some(FromSubscriber::Unsubscribe(_)) => {
                if let Some(watch) = &self.watch {
                    watch.unsubscribe();
                }
                Ok(())
            }
            Some(FromSubscriber::GetInitialResult(subscription)) => {
                if let Some(watch) = &self.watch {
                    watch.initial(&SubscriptionQueryRequest {
                        request: Some(FromSubscriber::GetInitialResult(subscription)),
                    });
                }
                Ok(())
            }
            // These permits name no subscription: they are the stream's.
            Some(FromSubscriber::FlowControl(permits)) => {
                let permits = u64::try_from(permits.number_of_permits).unwrap_or(0);
                match &self.watch {
                    Some(watch) => watch.permit(permits),
                    None => self.permits = self.permits.saturating_add(permits),
                }
                Ok(())
            }
            None => Ok(()),
        }
    }

    fn subscribe(&mut self, subscription: &SubscriptionQuery) -> Result<(), Status> {
        if self.watch.is_some() {
            // One subscription a stream, as clients open them.
            return Ok(());
        }
        let name = subscription
            .query_request
            .as_ref()
            .map_or("", |query| query.query.as_str());
        let subscribe = SubscriptionQueryRequest {
            request: Some(FromSubscriber::Subscribe(subscription.clone())),
        };
        let unsubscribe = SubscriptionQueryRequest {
            request: Some(FromSubscriber::Unsubscribe(subscription.clone())),
        };
        let Some(watch) = self.bus.watch(
            &self.context,
            name,
            &subscription.subscription_identifier,
            &subscribe,
            unsubscribe,
        ) else {
            // The status and the message are what clients take for "nobody handles it".
            return Err(coded(Status::cancelled(NO_HANDLER_FOR_QUERY_CODE), OTHER_ERROR_CODE));
        };
        // The permits a subscription names grant nothing, as clients know it.
        watch.permit(std::mem::take(&mut self.permits));
        self.watch = Some(watch);
        Ok(())
    }
}

/// Waits for what the handlers of `watch` send next, forever while there is no subscription.
async fn next(watch: &mut Option<Watch>) -> Option<Told<SubscriptionQueryResponse>> {
    match watch {
        Some(watch) => watch.next().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{as_handled, single};
    use crate::proto::grpc::meta_data_value::Data;
    use crate::proto::grpc::query::QueryRequest;
    use crate::proto::grpc::{MetaDataValue, ProcessingInstruction, ProcessingKey};

    fn with(instructions: Vec<(ProcessingKey, Data)>) -> QueryRequest {
        QueryRequest {
            processing_instructions: instructions
                .into_iter()
                .map(|(key, data)| ProcessingInstruction {
                    key: key.into(),
                    value: Some(MetaDataValue { data: Some(data) }),
                })
                .collect(),
            ..QueryRequest::default()
        }
    }

    #[test]
    fn a_query_is_for_one_handler_when_it_asks_for_one_result() {
        assert!(single(&with(vec![(ProcessingKey::NrOfResults, Data::NumberValue(1))])));
        assert!(!single(&with(vec![(
            ProcessingKey::NrOfResults,
            Data::NumberValue(-1)
        )])));
        assert!(!single(&with(vec![(ProcessingKey::NrOfResults, Data::NumberValue(2))])));
        assert!(!single(&QueryRequest::default()));
    }

    #[test]
    fn a_handler_is_told_the_time_a_query_has_left_and_whether_its_responses_stream() {
        let plain = as_handled(QueryRequest::default(), Duration::from_millis(40));
        let hurried = as_handled(
            with(vec![
                (ProcessingKey::Timeout, Data::NumberValue(1_000)),
                (ProcessingKey::ClientSupportsStreaming, Data::BooleanValue(true)),
                // What a sender says of the server is not for it to say.
                (ProcessingKey::ServerSupportsStreaming, Data::BooleanValue(false)),
            ]),
            Duration::from_millis(1_500),
        );

        assert_eq!(
            plain,
            with(vec![
                (ProcessingKey::Timeout, Data::NumberValue(4_960)),
                (ProcessingKey::ServerSupportsStreaming, Data::BooleanValue(false)),
            ])
        );
        assert_eq!(
            hurried,
            with(vec![
                (ProcessingKey::ClientSupportsStreaming, Data::BooleanValue(true)),
                (ProcessingKey::Timeout, Data::NumberValue(0)),
                (ProcessingKey::ServerSupportsStreaming, Data::BooleanValue(true)),
            ])
        );
    }
}

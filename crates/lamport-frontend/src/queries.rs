//! The query service: handlers subscribe on a stream, a query reaches one handler of each
//! application that handles it through this node's query bus, and a subscription query
//! reaches every handler and is passed what they send for it.
//!
//! The bus decides who handles a query, when it is sent, and what its sender is passed.
//! This module translates: a handler's instructions into calls on the bus, what the bus
//! sends a handler into the instructions Axon Server's clients know, and what the bus made
//! of a query into the responses they know. A query that could not be handled is answered,
//! with an error code, and never refused: senders tell the two apart. Nothing is stored.
//!
//! For a handler connected to another node the bus gives this module a relay, and a task
//! here carries what passes between the relay and the handler, in Lamport's own protocol
//! (`lamport_gateway::proto`), which the handler's node serves here as well.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use lamport_eventstore::Leaders;
use lamport_gateway::proto::query_handlers_client::QueryHandlersClient;
use lamport_gateway::proto::query_handlers_server::QueryHandlers;
use lamport_gateway::proto::{
    self as between, QueryCall, QueryReply, SubscriptionCall, SubscriptionReply, query_call, query_reply,
    subscription_call,
};
use lamport_gateway::{Deliveries, Delivery, Elsewhere, Query, Reply, Told, Unread};
use prost::Message as _;
use tokio::sync::mpsc;
use tokio::time::Sleep;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_stream::{Stream, StreamExt as _};
use tonic::metadata::MetadataMap;
use tonic::transport::{Channel, ClientTlsConfig};
use tonic::{Code, Extensions, Request, Response, Status, Streaming};
use tracing::Instrument as _;
use uuid::Uuid;

use crate::gateway::{MAX_BETWEEN_NODES, acknowledgement, unknown_instruction};
use crate::limits::{Limits, Names};
use crate::metrics::{Open, Operation, QUERY};
use crate::proto::compat::{
    DEFAULT_QUERY_TIMEOUT_MS, NO_HANDLER_FOR_QUERY_CODE, OTHER_ERROR_CODE, QUERY_DISPATCH_ERROR_CODE,
    QUERY_HANDLER_LOST_CODE, QUERY_TIMED_OUT_CODE,
};
use crate::proto::grpc::meta_data_value::Data;
use crate::proto::grpc::query::query_provider_inbound::Request as ToHandler;
use crate::proto::grpc::query::query_provider_outbound::Request as FromHandler;
use crate::proto::grpc::query::query_service_server::QueryService;
use crate::proto::grpc::query::subscription_query_request::Request as FromSubscriber;
use crate::proto::grpc::query::subscription_query_response::Response as Sent;
use crate::proto::grpc::query::{
    QueryFlowControl, QueryProviderInbound, QueryProviderOutbound, QueryReference, QueryRequest, QueryResponse,
    QuerySubscription, SubscriptionQuery, SubscriptionQueryRequest, SubscriptionQueryResponse,
};
use crate::proto::grpc::{ErrorMessage, InstructionAck, MetaDataValue, ProcessingInstruction, ProcessingKey};
use crate::route::{self, Nodes, passed_on};
use crate::{ReplyStream, coded, context_of, reply_all, reply_channel, reply_channel_of};

/// This node's query bus, for the queries, responses, and subscription messages of Axon
/// Server's protocol.
pub(crate) type Bus =
    lamport_gateway::Queries<QueryRequest, QueryResponse, SubscriptionQueryRequest, SubscriptionQueryResponse>;

/// A subscription query's side of the bus.
type Watch = lamport_gateway::Watch<QueryRequest, QueryResponse, SubscriptionQueryRequest, SubscriptionQueryResponse>;

/// The sender's side of a query at the bus.
type Asked = lamport_gateway::Asked<QueryRequest, QueryResponse, SubscriptionQueryRequest, SubscriptionQueryResponse>;

/// A handler's side of the bus.
type QueryHandler =
    lamport_gateway::QueryHandler<QueryRequest, QueryResponse, SubscriptionQueryRequest, SubscriptionQueryResponse>;

/// A handler on another node, as it takes part in one query or subscription query.
type Relay = lamport_gateway::Relay<QueryRequest, QueryResponse, SubscriptionQueryRequest, SubscriptionQueryResponse>;

/// How long queries may take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuerySettings {
    /// How long a query may take from when a node receives it. One without a response by then
    /// ends. So does one that has responses and is not completed, unless its sender takes them
    /// as a stream. Subscription queries have no limit.
    pub timeout: Duration,
}

impl Default for QuerySettings {
    fn default() -> Self {
        Self {
            timeout: Duration::from_mins(5),
        }
    }
}

/// The query service of a node.
#[derive(Debug)]
pub(crate) struct Queries {
    bus: Arc<Bus>,
    node: Arc<str>,
    /// Which contexts there are, for the metrics.
    leaders: Arc<Leaders>,
    /// Connections to the other nodes. Calls on them are not limited: a query that ends here
    /// ends its calls, and so does a connection that broke.
    nodes: Arc<Nodes>,
    settings: QuerySettings,
    limits: Limits,
}

impl Queries {
    /// Creates the query service of the node of `leaders`, with nobody connected. It speaks
    /// TLS to the other nodes with `internode`, if given.
    pub(crate) fn new(
        leaders: Arc<Leaders>,
        internode: Option<ClientTlsConfig>,
        settings: QuerySettings,
        limits: Limits,
    ) -> Self {
        Self {
            bus: Arc::new(Bus::bounded(Unread {
                bytes: limits.unread_bytes,
                response: held_response,
                update: held_update,
            })),
            node: Arc::from(leaders.node()),
            leaders,
            nodes: Arc::new(Nodes::new(internode, None)),
            settings,
            limits,
        }
    }

    pub(crate) fn bus(&self) -> &Arc<Bus> {
        &self.bus
    }

    /// Returns what connects this node to the others for the client that made the call with
    /// `metadata`.
    fn line(&self, metadata: &MetadataMap) -> Line {
        Line {
            nodes: Arc::clone(&self.nodes),
            node: Arc::clone(&self.node),
            metadata: passed_on(metadata),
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

/// Returns whether the sender of `query` takes its responses one by one, as a stream.
fn streams(query: &QueryRequest) -> bool {
    matches!(
        instruction(query, ProcessingKey::ClientSupportsStreaming),
        Some(Data::BooleanValue(true))
    )
}

/// Returns `query` as the bus passes it to its handlers.
fn routed(query: QueryRequest) -> Query<QueryRequest> {
    Query {
        id: query.message_identifier.clone(),
        name: query.query.clone(),
        priority: number(&query, ProcessingKey::Priority).unwrap_or(0),
        single: single(&query),
        body: query,
    }
}

/// Returns `query` as a handler receives it after it waited `waited` for the handler.
///
/// It says how much is left of the time its sender gave it, or of the usual time, and
/// whether its responses reach the sender one by one, which they do when the sender takes
/// them that way. Clients read both.
fn as_handled(mut query: QueryRequest, waited: Duration) -> QueryRequest {
    let given = number(&query, ProcessingKey::Timeout).unwrap_or(DEFAULT_QUERY_TIMEOUT_MS);
    let waited = i64::try_from(waited.as_millis()).unwrap_or(i64::MAX);
    let streams = streams(&query);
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
        Reply::Unread { client } => failed(
            id,
            QUERY_DISPATCH_ERROR_CODE,
            format!(
                "too much of what {} sent for the query {name} was not read",
                named(&client)
            ),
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
        let names = Names::new(self.limits);
        let client = names.of_client(request.metadata())?;
        let (handler, deliveries) = self.bus.connect(&context);
        if let Some(client) = client {
            handler.name(&client, "");
        }
        let (replies, stream) = reply_channel();
        let connection = Connection {
            handler,
            names,
            node: Arc::clone(&self.node),
            replies,
        };
        // The task ends with the handler's stream, which a node that stops closes.
        tokio::spawn(connection.serve(request.into_inner(), deliveries));
        Ok(Response::new(stream))
    }

    async fn query(&self, request: Request<QueryRequest>) -> Result<Response<Self::QueryStream>, Status> {
        let limit = Limit::of(self.settings.timeout);
        let context = context_of(&request);
        let line = self.line(request.metadata());
        let mut query = request.into_inner();
        if query.message_identifier.is_empty() {
            // Handlers name the query they answer by its identifier.
            query.message_identifier = Uuid::new_v4().to_string();
        }
        let streams = streams(&query);
        let query = routed(query);
        let (id, name) = (query.id.clone(), query.name.clone());
        let measured = Operation::start(&QUERY, Arc::<Leaders>::clone(&self.leaders), &context);
        let asked = self.bus.ask(&context, &query, |relay| {
            // The task ends with the query: when its handler is done, or its sender gone.
            tokio::spawn(line.clone().query(relay).in_current_span());
        });
        let Some(asked) = asked else {
            measured.unhandled(NO_HANDLER_FOR_QUERY_CODE);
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
            limit: Some(limit),
            streams,
            timed_out: None,
            id,
            name,
            node: Arc::clone(&self.node),
            measured: Some(measured),
            code: None,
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
        let line = self.line(request.metadata());
        // What waits here counts as read, so it is as little as can be.
        let (replies, stream) = reply_channel_of(1);
        let subscriber = Subscriber {
            line,
            bus: Arc::clone(&self.bus),
            _open: Open::subscription_query(&self.node, &context),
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

/// The time a query may take.
struct Limit {
    timeout: Duration,
    over: Pin<Box<Sleep>>,
}

impl Limit {
    /// Returns a limit of `timeout` from now on.
    fn of(timeout: Duration) -> Self {
        Self {
            timeout,
            over: Box::pin(tokio::time::sleep(timeout)),
        }
    }
}

/// The responses to a query as its sender reads them.
///
/// It ends when the handlers of the query are done with it, or at its limit. Dropped earlier, by
/// a sender that no longer reads, it ends the query at the bus.
struct Responses {
    asked: Asked,
    /// When the query ends though a handler is not done with it. `None` once it was reached, and
    /// once a sender that takes a stream has a response.
    limit: Option<Limit>,
    /// Whether the sender takes the responses as a stream.
    streams: bool,
    /// The limit that ended the query, until its sender is told.
    timed_out: Option<Duration>,
    id: String,
    name: String,
    node: Arc<str>,
    /// The query as metrics measure it, until it ended.
    measured: Option<Operation>,
    /// The error code of the response passed on last, empty if it has none, once there is one.
    code: Option<String>,
}

impl Responses {
    /// Polls for what the bus has for the sender next, and ends the query if its limit is over.
    /// What handlers sent before that comes first.
    fn poll_reply(&mut self, cx: &mut Context<'_>) -> Poll<Option<Reply<QueryResponse>>> {
        let reply = self.asked.poll_next(cx);
        if self.streams && matches!(reply, Poll::Ready(Some(_))) {
            self.limit = None;
        }
        let Some(limit) = &mut self.limit else {
            return reply;
        };
        if limit.over.as_mut().poll(cx).is_pending() {
            return reply;
        }
        let timeout = limit.timeout;
        self.limit = None;
        self.timed_out = self.asked.end().then_some(timeout);
        if reply.is_ready() {
            return reply;
        }
        self.asked.poll_next(cx)
    }

    /// Measures the query as ended by what was passed on last.
    fn ended(&mut self) {
        if let Some(measured) = self.measured.take() {
            measured.answered(&self.name, self.code.as_deref().unwrap_or_default());
        }
    }
}

impl Drop for Responses {
    /// A sender may leave once it has the response it asked for, without reading on to the
    /// end. One that leaves before the first response gave the query up.
    fn drop(&mut self) {
        if self.code.is_some() {
            self.ended();
        }
    }
}

impl Stream for Responses {
    type Item = Result<QueryResponse, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        this.poll_reply(cx).map(|reply| {
            let response = if let Some(reply) = reply {
                response(reply, &this.id, &this.name, &this.node)
            } else if let Some(timeout) = this.timed_out.take() {
                failed(
                    &this.id,
                    QUERY_TIMED_OUT_CODE,
                    format!(
                        "the query {} was not answered within {} ms",
                        this.name,
                        timeout.as_millis()
                    ),
                    &this.node,
                )
            } else {
                this.ended();
                return None;
            };
            this.code = Some(response.error_code.clone());
            Some(Ok(response))
        })
    }
}

/// What connects this node to the others, for one client.
#[derive(Clone)]
struct Line {
    nodes: Arc<Nodes>,
    node: Arc<str>,
    /// What goes with the calls made for the client: its context, and who it is.
    metadata: MetadataMap,
}

/// What a node refuses a subscription query with that is for a handler that has left it.
const HANDLER_HAS_LEFT: Code = Code::NotFound;

/// Why a call to another node brought no replies.
enum Unanswered {
    /// There was no connection to the node, so nothing of the call was sent.
    Unreached,
    /// The node refused the call, or the call broke.
    Failed(Status),
}

/// Who was to have one query and was never given it.
#[derive(Default)]
struct Missed {
    /// The endpoints of the nodes there was no way to. A node is tried once for a query, however
    /// many handlers it has: one whose host is gone costs some seconds each time.
    nodes: Vec<String>,
    /// The connections of the handlers that had left their node.
    handlers: Vec<String>,
}

impl Missed {
    fn has(&self, handler: &Elsewhere<lamport_gateway::QuerySubscription>) -> bool {
        self.nodes.contains(&handler.endpoint) || self.handlers.contains(&handler.subscription.connection)
    }
}

impl Line {
    /// Makes a call on a connection to the node at `endpoint`, and returns the replies with
    /// the connection they come on.
    ///
    /// # Errors
    ///
    /// Returns an error if the node cannot be reached, does not answer, or refuses the call.
    /// That it cannot be reached is logged where the connections are made.
    async fn replies<T>(
        &self,
        endpoint: &str,
        make: impl AsyncFnOnce(QueryHandlersClient<Channel>) -> Result<Response<Streaming<T>>, Status>,
    ) -> Result<(Streaming<T>, route::Connection), Unanswered> {
        let Ok(connection) = self.nodes.connection(endpoint).await else {
            return Err(Unanswered::Unreached);
        };
        let call = |channel| make(QueryHandlersClient::new(channel).max_decoding_message_size(MAX_BETWEEN_NODES));
        match connection.call(call).await {
            Ok(replies) => Ok((replies.into_inner(), connection)),
            Err(error) => {
                self.nodes.disconnect(&connection, &error);
                Err(if route::never_sent(&error) {
                    Unanswered::Unreached
                } else {
                    Unanswered::Failed(error)
                })
            }
        }
    }

    fn call<T>(&self, calls: mpsc::UnboundedReceiver<T>) -> Request<UnboundedReceiverStream<T>> {
        Request::from_parts(
            self.metadata.clone(),
            Extensions::default(),
            UnboundedReceiverStream::new(calls),
        )
    }

    /// Notes that a call to the node at `endpoint` failed.
    fn unanswered(endpoint: &str, error: &Status) {
        tracing::warn!(
            name: "queries.node.unanswered",
            endpoint,
            error = error as &(dyn std::error::Error + 'static),
            "the node at {{endpoint}} did not answer for its handler",
        );
    }

    /// Carries a query between `relay` and the handler it stands for, until the handler is
    /// done with it or its sender is gone.
    ///
    /// If the handler was never given the query, it goes to another one that its sender may as
    /// well be answered by, and is carried there if that is on another node too.
    async fn query(self, relay: Relay) {
        let mut missed = Missed::default();
        let mut next = Some(relay);
        while let Some(relay) = next {
            next = self.carried(relay, &mut missed).await;
        }
    }

    /// Carries a query between `relay` and the handler it stands for, and returns the relay it
    /// goes on with if the handler was never given it, which `missed` keeps.
    ///
    /// When the call to the handler's node fails under way, the relay goes, which is a handler
    /// that left. Nobody else is given the query, because the handler may have answered it.
    async fn carried(&self, relay: Relay, missed: &mut Missed) -> Option<Relay> {
        let Relay {
            elsewhere: Elsewhere { endpoint, subscription },
            handler,
            mut deliveries,
        } = relay;
        // The relay has a permit, so the query is there.
        let Some(Delivery::Query { body, waited }) = deliveries.recv().await else {
            return None;
        };
        // It says how much time is left from here on, to whoever is given it in the end.
        let (query, since) = (routed(as_handled(body, waited)), Instant::now());
        let (calls, outbound) = mpsc::unbounded_channel();
        let call = |call| {
            // A call that is over takes nothing more.
            let _over = calls.send(QueryCall { call: Some(call) });
        };
        call(query_call::Call::Query(between::Query {
            connection: subscription.connection.clone(),
            id: query.id.clone(),
            priority: query.priority,
            body: query.body.encode_to_vec(),
        }));
        // Whether the handler was given the query, as far as this node can tell.
        let answered = async {
            let replies = self
                .replies(&endpoint, async |mut handlers| {
                    handlers.handle_query(self.call(outbound)).await
                })
                .await;
            let (mut replies, connection) = match replies {
                Ok(replies) => replies,
                Err(Unanswered::Unreached) => {
                    missed.nodes.push(endpoint.clone());
                    return false;
                }
                Err(Unanswered::Failed(error)) => {
                    Self::unanswered(&endpoint, &error);
                    return true;
                }
            };
            loop {
                let reply = match replies.message().await {
                    Ok(Some(QueryReply { reply: Some(reply) })) => reply,
                    Ok(Some(QueryReply { reply: None })) => return true,
                    Ok(None) => break,
                    Err(error) => {
                        self.nodes.disconnect(&connection, &error);
                        Self::unanswered(&endpoint, &error);
                        return true;
                    }
                };
                match reply {
                    query_reply::Reply::Response(response) => {
                        let Ok(response) = QueryResponse::decode(response.as_slice()) else {
                            return true;
                        };
                        let failed = !response.error_code.is_empty();
                        handler.respond(&query.id, response, failed);
                    }
                    query_reply::Reply::Overloaded(between::Handler { client }) => {
                        let refused = response(Reply::Overloaded { client }, &query.id, &query.name, &self.node);
                        handler.respond(&query.id, refused, true);
                    }
                    query_reply::Reply::Unread(between::Handler { client }) => handler.cut_off(&query.id, client),
                    query_reply::Reply::Lost(_) => return true,
                    query_reply::Reply::Returned(between::Returned {}) => {
                        missed.handlers.push(subscription.connection.clone());
                        return false;
                    }
                }
            }
            handler.complete(&query.id);
            true
        };
        let sent = async {
            while let Some(delivery) = deliveries.recv().await {
                match delivery {
                    Delivery::Responses { permits, .. } => call(query_call::Call::Responses(permits)),
                    Delivery::Cancel { .. } => return,
                    Delivery::Query { .. } | Delivery::Subscription(_) => {}
                }
            }
        };
        // Whichever ends first ends the call, and with it the query at the handler's node.
        let given = tokio::select! {
            given = answered => given,
            () = sent => true,
        };
        if given {
            return None;
        }
        handler.hand_on(&query, since, |other| missed.has(other))
    }

    /// Carries a subscription query between `relay` and the handler it stands for, until
    /// the subscription ends or the handler leaves. The nodes call it `named`.
    ///
    /// When the call to the handler's node breaks, the relay goes, and the bus has another
    /// carried here once it is told of the handler again. So a node that cannot be reached is
    /// only logged where the connections are made, not for each of its subscriptions each time.
    ///
    /// What the subscriber asks of the handler before its node took the call is asked of another
    /// instance if it takes none: updates come from any, an initial result from the one asked.
    async fn subscription(self, relay: Relay, named: Arc<str>) {
        let Relay {
            elsewhere: Elsewhere { endpoint, subscription },
            handler,
            mut deliveries,
        } = relay;
        let Some(Delivery::Subscription(SubscriptionQueryRequest {
            request: Some(FromSubscriber::Subscribe(subscribed)),
        })) = deliveries.recv().await
        else {
            return;
        };
        let id = &subscribed.subscription_identifier;
        let (calls, outbound) = mpsc::unbounded_channel();
        let call = |call| {
            // A call that is over takes nothing more.
            let _over = calls.send(SubscriptionCall { call: Some(call) });
        };
        call(subscription_call::Call::Subscription(between::Subscription {
            connection: subscription.connection,
            body: subscribed.encode_to_vec(),
            subscription: named.to_string(),
        }));
        let mut asked = Vec::new();
        let taken = tokio::select! {
            taken = self.replies(&endpoint, async |mut handlers| {
                handlers.handle_subscription(self.call(outbound)).await
            }) => taken,
            () = async {
                while let Some(said) = said_next(&mut deliveries).await {
                    asked.push(said);
                }
            } => return,
        };
        let (mut replies, connection) = match taken {
            Ok(taken) => taken,
            Err(untaken) => {
                if let Unanswered::Failed(error) = untaken
                    && error.code() != HANDLER_HAS_LEFT
                    && !route::broke(&error)
                    && handler.refused(id, &endpoint)
                {
                    Self::unanswered(&endpoint, &error);
                }
                handler.hand_on_initial(id, asked, &mut deliveries);
                return;
            }
        };
        let answered = async {
            loop {
                match replies.message().await {
                    Ok(Some(SubscriptionReply { unread: true, .. })) => handler.overrun(id),
                    Ok(Some(SubscriptionReply { update, .. })) => {
                        let Ok(update) = SubscriptionQueryResponse::decode(update.as_slice()) else {
                            return;
                        };
                        handler.update(id, update);
                    }
                    Ok(None) => return,
                    Err(error) => {
                        self.nodes.disconnect(&connection, &error);
                        return;
                    }
                }
            }
        };
        let sent = async {
            let initial = |said: SubscriptionQueryRequest| call(subscription_call::Call::Initial(said.encode_to_vec()));
            asked.into_iter().for_each(initial);
            while let Some(said) = said_next(&mut deliveries).await {
                initial(said);
            }
        };
        tokio::select! {
            () = answered => {}
            () = sent => {}
        }
    }
}

/// Waits for what a relay is to bring its handler of the subscription query it told it of, and
/// returns `None` once that has ended.
async fn said_next(
    deliveries: &mut Deliveries<QueryRequest, SubscriptionQueryRequest>,
) -> Option<SubscriptionQueryRequest> {
    loop {
        match deliveries.recv().await? {
            Delivery::Subscription(SubscriptionQueryRequest {
                request: Some(FromSubscriber::Unsubscribe(_)),
            }) => return None,
            Delivery::Subscription(said) => return Some(said),
            Delivery::Query { .. } | Delivery::Responses { .. } | Delivery::Cancel { .. } => {}
        }
    }
}

/// The calls of another node, read for as long as what they are about goes on.
struct Calls<T> {
    calls: Streaming<T>,
    over: bool,
}

impl<T> Calls<T> {
    /// Passes the calls that have come to `take`, and returns whether there may be more.
    /// Once there are none, the other node has ended what they were about.
    fn take(&mut self, cx: &mut Context<'_>, mut take: impl FnMut(T)) -> bool {
        while !self.over {
            match Pin::new(&mut self.calls).poll_next(cx) {
                Poll::Ready(Some(Ok(call))) => take(call),
                Poll::Ready(Some(Err(_)) | None) => self.over = true,
                Poll::Pending => return true,
            }
        }
        false
    }
}

/// The replies to a query of another node, as that node reads them.
struct Delivered {
    asked: Asked,
    calls: Calls<QueryCall>,
}

impl Stream for Delivered {
    type Item = Result<QueryReply, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Self { asked, calls } = &mut *self;
        let goes_on = calls.take(cx, |call| {
            if let Some(query_call::Call::Responses(permits)) = call.call {
                asked.allow(permits);
            }
        });
        if !goes_on {
            return Poll::Ready(None);
        }
        asked.poll_next(cx).map(|reply| reply.map(|reply| Ok(replied(reply))))
    }
}

fn replied(reply: Reply<QueryResponse>) -> QueryReply {
    let handler = |client| between::Handler { client };
    QueryReply {
        reply: Some(match reply {
            Reply::Response(response) => query_reply::Reply::Response(response.encode_to_vec()),
            Reply::HandlerLost { client } => query_reply::Reply::Lost(handler(client)),
            Reply::Overloaded { client } => query_reply::Reply::Overloaded(handler(client)),
            Reply::Unread { client } => query_reply::Reply::Unread(handler(client)),
        }),
    }
}

/// What a handler sends for a subscription query of another node, as that node reads it.
struct Watched {
    watch: Watch,
    calls: Calls<SubscriptionCall>,
}

impl Stream for Watched {
    type Item = Result<SubscriptionReply, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Self { watch, calls } = &mut *self;
        let goes_on = calls.take(cx, |call| {
            if let Some(subscription_call::Call::Initial(request)) = call.call
                && let Ok(request) = SubscriptionQueryRequest::decode(request.as_slice())
            {
                watch.initial(&request);
            }
        });
        if !goes_on {
            return Poll::Ready(None);
        }
        watch.poll_next(cx).map(|told| match told {
            Some(Told::Update(update)) => Some(Ok(SubscriptionReply {
                update: update.encode_to_vec(),
                unread: false,
            })),
            Some(Told::Unread) => Some(Ok(SubscriptionReply {
                update: Vec::new(),
                unread: true,
            })),
            Some(Told::OutOfPermits) | None => None,
        })
    }
}

fn unreadable(what: &str, error: &prost::DecodeError) -> Status {
    Status::invalid_argument(format!("the {what} cannot be read: {error}"))
}

#[tonic::async_trait]
impl QueryHandlers for Queries {
    type HandleQueryStream = ReplyStream<QueryReply>;
    type HandleSubscriptionStream = ReplyStream<SubscriptionReply>;

    /// Gives a query that another node was sent to the handler that node chose for it.
    async fn handle_query(
        &self,
        request: Request<Streaming<QueryCall>>,
    ) -> Result<Response<Self::HandleQueryStream>, Status> {
        let context = context_of(&request);
        let mut calls = request.into_inner();
        let Some(QueryCall {
            call: Some(query_call::Call::Query(query)),
        }) = calls.message().await?
        else {
            return Err(Status::invalid_argument("the first message is the query"));
        };
        let body = QueryRequest::decode(query.body.as_slice()).map_err(|error| unreadable("query", &error))?;
        let asked = self.bus.deliver(
            &context,
            &query.connection,
            &Query {
                id: query.id,
                name: body.query.clone(),
                priority: query.priority,
                single: true,
                body,
            },
        );
        let Some(asked) = asked else {
            let returned = QueryReply {
                reply: Some(query_reply::Reply::Returned(between::Returned {})),
            };
            return Ok(Response::new(reply_all(vec![returned])));
        };
        let calls = Calls { calls, over: false };
        Ok(Response::new(Box::pin(Delivered { asked, calls })))
    }

    /// Tells the handler that another node chose of a subscription query that node was sent.
    async fn handle_subscription(
        &self,
        request: Request<Streaming<SubscriptionCall>>,
    ) -> Result<Response<Self::HandleSubscriptionStream>, Status> {
        let context = context_of(&request);
        let mut calls = request.into_inner();
        let Some(SubscriptionCall {
            call: Some(subscription_call::Call::Subscription(subscription)),
        }) = calls.message().await?
        else {
            return Err(Status::invalid_argument("the first message is the subscription query"));
        };
        let query = SubscriptionQuery::decode(subscription.body.as_slice())
            .map_err(|error| unreadable("subscription query", &error))?;
        let (subscribe, unsubscribe) = told(&query);
        let watch = self.bus.deliver_subscription(
            &context,
            &subscription.connection,
            &subscription.subscription,
            &query.subscription_identifier,
            (&subscribe, unsubscribe),
        );
        let watch = watch.ok_or_else(|| Status::new(HANDLER_HAS_LEFT, "the handler has left this node"))?;
        let calls = Calls { calls, over: false };
        Ok(Response::new(Box::pin(Watched { watch, calls })))
    }
}

/// Returns what the handlers of `subscription` are told when it begins, and when it ends.
fn told(subscription: &SubscriptionQuery) -> (SubscriptionQueryRequest, SubscriptionQueryRequest) {
    let said = |said| SubscriptionQueryRequest { request: Some(said) };
    (
        said(FromSubscriber::Subscribe(subscription.clone())),
        said(FromSubscriber::Unsubscribe(subscription.clone())),
    )
}

fn acknowledged(acknowledgement: InstructionAck) -> QueryProviderInbound {
    QueryProviderInbound {
        request: Some(ToHandler::Ack(acknowledgement)),
        instruction_id: String::new(),
    }
}

/// A handler's stream.
struct Connection {
    handler: QueryHandler,
    names: Names,
    node: Arc<str>,
    replies: mpsc::Sender<Result<QueryProviderInbound, Status>>,
}

impl Connection {
    async fn serve(
        mut self,
        mut instructions: Streaming<QueryProviderOutbound>,
        mut deliveries: Deliveries<QueryRequest, SubscriptionQueryRequest>,
    ) {
        loop {
            let replies = tokio::select! {
                instruction = instructions.message() => match instruction {
                    Ok(Some(instruction)) => match self.take(instruction) {
                        Ok(replies) => replies,
                        Err(refusal) => {
                            let _gone = self.replies.send(Err(refusal)).await;
                            return;
                        }
                    },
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
    ///
    /// # Errors
    ///
    /// Returns the refusal of an instruction that asked for no acknowledgement, which ends the
    /// handler's stream: it would not hear otherwise that it gets no queries.
    fn take(&mut self, instruction: QueryProviderOutbound) -> Result<[Option<QueryProviderInbound>; 2], Status> {
        let mut ended = None;
        let done = match instruction.request {
            Some(FromHandler::Subscribe(subscription)) => self.subscribe(&subscription),
            Some(FromHandler::Unsubscribe(subscription)) => {
                self.names.unsubscribe(&subscription.query);
                self.handler.unsubscribe(&subscription.query);
                Ok(())
            }
            Some(FromHandler::FlowControl(permits)) => self.names.check(&permits.client_id).map(|()| {
                self.handler.name(&permits.client_id, "");
                self.handler.permit(u64::try_from(permits.permits).unwrap_or(0));
            }),
            Some(FromHandler::QueryResponse(response)) => {
                let id = response.request_identifier.clone();
                let failed = !response.error_code.is_empty();
                self.handler.respond(&id, response, failed);
                Ok(())
            }
            Some(FromHandler::QueryComplete(completion)) => {
                self.handler.complete(&completion.request_id);
                Ok(())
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
                Ok(())
            }
            Some(FromHandler::Ack(_)) => Ok(()),
            None => {
                let unknown = unknown_instruction(instruction.instruction_id, &self.node);
                return Ok([unknown.map(acknowledged), None]);
            }
        };
        let acknowledgement = acknowledgement(instruction.instruction_id, done, &self.node)?;
        Ok([acknowledgement.map(acknowledged), ended])
    }

    fn subscribe(&mut self, subscription: &QuerySubscription) -> Result<(), Status> {
        self.names.check(&subscription.client_id)?;
        self.names.check(&subscription.component_name)?;
        self.names.subscribe(&subscription.query)?;
        self.handler.name(&subscription.client_id, &subscription.component_name);
        self.handler.subscribe(&subscription.query);
        Ok(())
    }
}

/// Returns about how many bytes a node needs to hold `response` until it is read: what it is on
/// the wire, and what each of its parts takes in memory however little it says.
fn held_response(response: &QueryResponse) -> usize {
    size_of::<QueryResponse>() + response.encoded_len() + parts_of_response(response)
}

/// Returns the same for what a handler sends for a subscription query.
fn held_update(update: &SubscriptionQueryResponse) -> usize {
    let parts = match &update.response {
        Some(Sent::InitialResult(response)) => parts_of_response(response),
        Some(Sent::Update(update)) => entries(&update.meta_data) + details(update.error_message.as_ref()),
        Some(Sent::CompleteExceptionally(failure)) => details(failure.error_message.as_ref()),
        Some(Sent::Complete(_)) | None => 0,
    };
    size_of::<SubscriptionQueryResponse>() + update.encoded_len() + parts
}

fn parts_of_response(response: &QueryResponse) -> usize {
    entries(&response.meta_data)
        + details(response.error_message.as_ref())
        + response.processing_instructions.len() * size_of::<ProcessingInstruction>()
}

fn entries(meta_data: &HashMap<String, MetaDataValue>) -> usize {
    meta_data.len() * size_of::<(String, MetaDataValue)>()
}

fn details(error: Option<&ErrorMessage>) -> usize {
    error.map_or(0, |error| error.details.len() * size_of::<String>())
}

/// A subscriber's stream: one subscription query.
struct Subscriber {
    bus: Arc<Bus>,
    line: Line,
    context: String,
    replies: mpsc::Sender<Result<SubscriptionQueryResponse, Status>>,
    /// The subscription, once the subscriber has begun it.
    watch: Option<Watch>,
    /// The permits the subscriber gave before it began the subscription.
    permits: u64,
    /// Counts the subscription query as open for as long as its stream is.
    _open: Open,
}

impl Subscriber {
    async fn serve(mut self, mut requests: Streaming<SubscriptionQueryRequest>) {
        loop {
            // What handlers send stays with the bus, where it counts, until there is room for
            // it. The subscriber is heard meanwhile: it may give permits, or leave.
            let sent = async {
                let _room = self.replies.reserve().await.ok()?;
                next(&mut self.watch).await
            };
            let told = tokio::select! {
                request = requests.message() => match request {
                    Ok(Some(request)) => match self.take(request) {
                        Ok(()) => continue,
                        Err(refused) => Err(refused),
                    },
                    Ok(None) | Err(_) => return,
                },
                Some(told) = sent => match told {
                    Told::Update(update) => Ok(update),
                    Told::Unread => Err(coded(
                        Status::cancelled("the subscriber left too much of what its handlers send unread"),
                        OTHER_ERROR_CODE,
                    )),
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
        let (subscribe, unsubscribe) = told(subscription);
        // Handlers are told of it for as long as it goes on, long after this call.
        let (line, span) = (self.line.clone(), tracing::Span::current());
        let named: Arc<str> = Arc::from(Uuid::new_v4().to_string());
        let Some(watch) = self.bus.watch(
            &self.context,
            name,
            &subscription.subscription_identifier,
            (&subscribe, unsubscribe),
            move |relay| {
                // The task ends with the subscription, or with its handler.
                let carried = line.clone().subscription(relay, Arc::clone(&named));
                tokio::spawn(carried.instrument(span.clone()));
            },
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
    use std::sync::Arc;
    use std::time::Duration;

    use lamport_gateway::{Delivery, Elsewhere, Query, QuerySubscription, Reply};
    use tonic::metadata::MetadataMap;

    use tokio_stream::StreamExt as _;

    use super::{
        Asked, Bus, FromSubscriber, Limit, Line, Responses, as_handled, held_response, held_update, routed, single,
        told,
    };
    use crate::proto::compat::QUERY_TIMED_OUT_CODE;
    use crate::proto::grpc::meta_data_value::Data;
    use crate::proto::grpc::query::{
        QueryRequest, QueryResponse, SubscriptionQuery, SubscriptionQueryRequest, SubscriptionQueryResponse,
    };
    use crate::proto::grpc::{ErrorMessage, MetaDataValue, ProcessingInstruction, ProcessingKey};
    use crate::route::Nodes;

    /// Asks the query `q-1` of a handler that sends one response, and completes it if `done`.
    /// Returns what its sender reads when its limit is over before it reads anything.
    async fn read_past_the_limit(streams: bool, done: bool) -> Vec<QueryResponse> {
        let bus = Arc::new(Bus::new());
        let (handler, _deliveries) = bus.connect("context");
        handler.subscribe("name");
        handler.permit(1);
        let asked = bus.ask("context", &routed(named("q-1")), |_| {}).expect("a handler");
        handler.respond("q-1", QueryResponse::default(), false);
        if done {
            handler.complete("q-1");
        }
        // A sleep is never over at its first look, however short it is.
        let mut limit = Limit::of(Duration::ZERO);
        limit.over.as_mut().await;
        let responses = Responses {
            asked,
            limit: Some(limit),
            streams,
            timed_out: None,
            id: "q-1".to_owned(),
            name: "name".to_owned(),
            node: "node".into(),
            measured: None,
            code: None,
        };
        // A stream that goes on says nothing more, and is not read to its end.
        let read = responses.timeout(Duration::from_millis(100));
        read.map_while(Result::ok)
            .map(|read| read.expect("a response"))
            .collect()
            .await
    }

    fn named(id: &str) -> QueryRequest {
        QueryRequest {
            message_identifier: id.to_owned(),
            query: "name".to_owned(),
            ..QueryRequest::default()
        }
    }

    #[tokio::test]
    async fn what_was_sent_before_the_limit_is_read_after_it() {
        let codes = |read: Vec<QueryResponse>| -> Vec<String> {
            read.into_iter().map(|response| response.error_code).collect()
        };
        for streams in [false, true] {
            assert_eq!(codes(read_past_the_limit(streams, true).await), [""], "{streams}");
        }
        assert_eq!(
            codes(read_past_the_limit(false, false).await),
            ["", QUERY_TIMED_OUT_CODE]
        );
        assert_eq!(codes(read_past_the_limit(true, false).await), [""]);
    }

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

    fn line() -> Line {
        Line {
            nodes: Arc::new(Nodes::new(None, None)),
            node: "node".into(),
            metadata: MetadataMap::new(),
        }
    }

    /// Asks the query `id` of `bus`, whose handlers on other nodes are at nodes that are gone.
    fn ask(bus: &Arc<Bus>, id: &str) -> Asked {
        let line = line();
        let query = Query {
            id: id.to_owned(),
            name: "find".to_owned(),
            priority: 0,
            single: false,
            body: QueryRequest {
                message_identifier: id.to_owned(),
                query: "find".to_owned(),
                ..QueryRequest::default()
            },
        };
        let asked = bus.ask("orders", &query, |relay| {
            tokio::spawn(line.clone().query(relay));
        });
        asked.expect("there are handlers")
    }

    /// A bus that knows two handlers on one node that is gone and one on another, all of them
    /// instances of the application `app`.
    fn beside_nodes_that_are_gone() -> Arc<Bus> {
        let bus = Arc::new(Bus::new());
        let gone = |client: &str, port: u16| Elsewhere {
            // Nobody listens there, and the system says so at once.
            endpoint: format!("http://127.0.0.1:{port}"),
            subscription: QuerySubscription {
                connection: format!("gone-{client}"),
                context: "orders".to_owned(),
                name: "find".to_owned(),
                client: client.to_owned(),
                component: "app".to_owned(),
            },
        };
        bus.know(vec![gone("handler-1", 1), gone("handler-2", 1), gone("handler-3", 2)]);
        bus
    }

    #[tokio::test]
    async fn a_query_goes_to_another_instance_when_the_node_of_its_own_cannot_be_reached() {
        let bus = beside_nodes_that_are_gone();
        let (handler, mut deliveries) = bus.connect("orders");
        handler.name("handler-4", "app");
        handler.subscribe("find");
        handler.permit(10);

        for id in ["q-1", "q-2", "q-3", "q-4"] {
            let mut asked = ask(&bus, id);
            let given = tokio::time::timeout(Duration::from_secs(5), deliveries.recv()).await;
            let Ok(Some(Delivery::Query { body, .. })) = given else {
                panic!("the query {id} is given to the handler that is there: {given:?}");
            };
            assert_eq!(body.message_identifier, id);
            handler.complete(id);
            assert_eq!(asked.next().await, None);
            drop(asked);
            // How many responses it may send, and that the query is over.
            while deliveries.try_recv().is_ok() {}
        }
    }

    #[tokio::test]
    async fn a_query_no_other_instance_can_take_is_answered_as_lost() {
        let bus = beside_nodes_that_are_gone();
        let mut asked = ask(&bus, "q-1");
        let reply = asked.next().await;
        assert!(matches!(reply, Some(Reply::HandlerLost { .. })), "{reply:?}");
        assert_eq!(asked.next().await, None);
    }

    #[tokio::test]
    async fn an_initial_result_is_asked_of_another_instance_when_the_node_of_its_own_cannot_be_reached() {
        let bus = beside_nodes_that_are_gone();
        let (handler, mut deliveries) = bus.connect("orders");
        handler.name("handler-4", "app");
        handler.subscribe("find");
        let subscription = SubscriptionQuery {
            subscription_identifier: "s-1".to_owned(),
            ..SubscriptionQuery::default()
        };
        let (subscribe, unsubscribe) = told(&subscription);
        let (carried, relays) = std::sync::mpsc::channel();
        let carry = move |relay| carried.send(relay).expect("the test takes the relays");
        let watch = bus
            .watch("orders", "find", "s-1", (&subscribe, unsubscribe), carry)
            .expect("there are handlers");
        assert!(matches!(deliveries.try_recv(), Ok(Delivery::Subscription(said)) if said == subscribe));

        // Each of the four instances has its turn.
        #[expect(deprecated, reason = "clients still ask for an initial result this way")]
        let initial = SubscriptionQueryRequest {
            request: Some(FromSubscriber::GetInitialResult(subscription)),
        };
        for _ in 0..4 {
            watch.initial(&initial);
        }
        for relay in relays.try_iter() {
            line().subscription(relay, "named".into()).await;
        }

        let mut asked = 0;
        while let Ok(Delivery::Subscription(said)) = deliveries.try_recv() {
            assert_eq!(said, initial);
            asked += 1;
        }
        assert_eq!(asked, 4);
    }

    #[test]
    fn a_message_without_content_counts_as_the_memory_it_takes() {
        assert!(held_response(&QueryResponse::default()) >= size_of::<QueryResponse>());
        assert!(held_update(&SubscriptionQueryResponse::default()) >= size_of::<SubscriptionQueryResponse>());
        let named = QueryResponse {
            message_identifier: "x".repeat(1_000),
            ..QueryResponse::default()
        };
        assert!(held_response(&named) >= size_of::<QueryResponse>() + 1_000);
        // Entries that are empty on the wire are not in memory.
        let detailed = QueryResponse {
            error_message: Some(ErrorMessage {
                details: vec![String::new(); 1_000],
                ..ErrorMessage::default()
            }),
            ..QueryResponse::default()
        };
        assert!(held_response(&detailed) >= 1_000 * size_of::<String>());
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

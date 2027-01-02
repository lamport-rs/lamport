//! The gRPC protocol of Lamport: its types, and the services behind it.

pub mod proto;

mod access;
mod append;
mod calls;
mod codec;
mod commands;
mod consume;
mod contexts;
mod event;
mod events;
mod expiry;
mod failure;
mod follow;
mod handle;
mod queries;
mod read;
mod receive;
mod request;
mod selection;
mod send;
mod sent;
mod snapshots;
mod subscriptions;

use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use axum::body::Body;
use axum::extract::Request;
use axum::http::header::ORIGIN;
use axum::response::{IntoResponse as _, Response};
use lamport_eventstore::EventStore;
use lamport_gateway::{Limits, QueryLimits};
use lamport_security::Authentication;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tonic::service::Routes;
use tonic::{Code, Status};

pub use crate::append::EventLimits;
use crate::proto::admin::contexts_service_server::ContextsServiceServer;
use crate::proto::commands::commands_service_server::CommandsServiceServer;
use crate::proto::events::events_service_server::EventsServiceServer;
use crate::proto::queries::queries_service_server::QueriesServiceServer;
use crate::proto::snapshots::snapshots_service_server::SnapshotsServiceServer;
use crate::proto::subscriptions::subscriptions_service_server::SubscriptionsServiceServer;
pub use crate::receive::ReceiveLimits;
use crate::receive::Receiving;
pub use crate::request::MAX_MESSAGE_BYTES;
use crate::send::Sending;

/// The services of a node for its clients.
pub struct Frontend {
    authentication: Arc<Authentication>,
    events: Arc<EventStore>,
    commands: Arc<commands::Bus>,
    queries: Arc<queries::Bus>,
    limits: Limits,
    query_limits: QueryLimits,
    event_limits: EventLimits,
    receiving: Arc<Receiving>,
    sending: Arc<Sending>,
    stopping: watch::Sender<Option<Instant>>,
    running: TaskTracker,
    /// Cancelled once a stop has waited for the running calls.
    ended: CancellationToken,
}

impl fmt::Debug for Frontend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Frontend")
            .field("commands", &self.commands)
            .field("queries", &self.queries)
            .field("running", &self.running.len())
            .finish_non_exhaustive()
    }
}

impl Frontend {
    /// Creates the services for the callers that `authentication` identifies, with a command bus that has `limits` and
    /// a query bus that has `query_limits`. The contexts with everything they store are in `events`, and
    /// `event_limits` apply to appends, reads and subscriptions.
    ///
    /// What is queued on both counts towards [`Limits::queued_bytes`].
    ///
    /// Large messages that clients don't read have at most `sending_bytes` in sum.
    #[must_use]
    pub fn new(
        authentication: Arc<Authentication>,
        events: Arc<EventStore>,
        limits: Limits,
        query_limits: QueryLimits,
        event_limits: EventLimits,
        receive: ReceiveLimits,
        sending_bytes: usize,
    ) -> Self {
        let commands = commands::Bus::new(limits);
        let queries = queries::Bus::new(query_limits, commands.queued_bytes());
        Self {
            authentication,
            events,
            commands: Arc::new(commands),
            queries: Arc::new(queries),
            limits,
            query_limits,
            event_limits,
            receiving: Arc::new(Receiving::new(receive)),
            sending: Arc::new(Sending::new(sending_bytes)),
            stopping: watch::Sender::new(None),
            running: TaskTracker::new(),
            ended: CancellationToken::new(),
        }
    }

    /// Returns the services, for a gRPC server.
    pub fn routes(&self) -> Routes {
        let commands = commands::Service {
            bus: Arc::clone(&self.commands),
            events: Arc::clone(&self.events),
            sending: Arc::clone(&self.sending),
            timeout: self.limits.timeout,
            stopping: self.stopping.subscribe(),
            running: self.running.clone(),
        };
        let commands = CommandsServiceServer::new(commands).max_decoding_message_size(request::MAX_MESSAGE_BYTES);
        let queries = queries::Service {
            bus: Arc::clone(&self.queries),
            events: Arc::clone(&self.events),
            sending: Arc::clone(&self.sending),
            timeout: self.query_limits.timeout,
            stopping: self.stopping.subscribe(),
            running: self.running.clone(),
        };
        let queries = QueriesServiceServer::new(queries).max_decoding_message_size(request::MAX_MESSAGE_BYTES);
        let contexts = contexts::Service {
            events: Arc::clone(&self.events),
            sending: Arc::clone(&self.sending),
        };
        let contexts = ContextsServiceServer::new(contexts).max_decoding_message_size(request::MAX_MESSAGE_BYTES);
        let events = events::Service {
            events: Arc::clone(&self.events),
            sending: Arc::clone(&self.sending),
            limits: self.event_limits,
            running: self.running.clone(),
            ended: self.ended.clone(),
        };
        let events = EventsServiceServer::new(events).max_decoding_message_size(request::MAX_MESSAGE_BYTES);
        let snapshots = snapshots::Service {
            events: Arc::clone(&self.events),
            sending: Arc::clone(&self.sending),
            running: self.running.clone(),
        };
        let snapshots = SnapshotsServiceServer::new(snapshots).max_decoding_message_size(request::MAX_MESSAGE_BYTES);
        let subscriptions = subscriptions::Service {
            events: Arc::clone(&self.events),
            sending: Arc::clone(&self.sending),
            limits: self.event_limits,
            stopping: self.stopping.subscribe(),
            running: self.running.clone(),
        };
        let subscriptions =
            SubscriptionsServiceServer::new(subscriptions).max_decoding_message_size(request::MAX_MESSAGE_BYTES);
        let receiving = Arc::clone(&self.receiving);
        let largest_append = self.event_limits.largest_append();
        Routes::new(commands)
            .add_service(queries)
            .add_service(contexts)
            .add_service(events)
            .add_service(snapshots)
            .add_service(subscriptions)
            .prepare()
            .into_axum_router()
            .layer(axum::middleware::map_response(finish))
            .layer(axum::middleware::map_request(move |request| {
                std::future::ready(receive::limit(request, Arc::clone(&receiving), largest_append))
            }))
            // Before a message is read, so that an unknown caller uses no memory for it.
            .layer(axum::middleware::from_fn_with_state(
                Arc::clone(&self.authentication),
                access::check,
            ))
            .layer(axum::middleware::map_request(refuse_websites))
            // Around the others, so that it sees the response as the client does.
            .layer(axum::middleware::from_fn_with_state(
                Arc::<calls::Found>::default(),
                calls::measure,
            ))
            .into()
    }

    /// Stops the delivery of commands and queries, and returns once no call is running, or at `until`.
    ///
    /// Handlers and consumers can finish what they received until then, and senders can read it. A consumer ends with
    /// `NODE_STOPPING` once it has confirmed everything. Live queries after `Current` and followers of events end with
    /// it once the other calls are over. Calls about contexts don't extend the wait. The services still answer new
    /// calls: a command or a query that is not delivered fails with `NODE_STOPPING`.
    pub async fn stop(&self, until: Instant) {
        // The buses first, so that no delivery follows `Closing`.
        self.commands.stop();
        self.queries.stop();
        self.stopping.send_replace(Some(until));
        self.running.close();
        // What is left after that time ends with the connections.
        let _in_time = tokio::time::timeout_at(until, self.running.wait()).await;
        // Last, because live queries receive updates for as long as their handlers are connected.
        self.queries.close();
        self.ended.cancel();
    }
}

/// A value that passes the gRPC library in the extensions of a request or a response.
struct Passed<T>(Arc<Mutex<Option<T>>>);

impl<T> Clone for Passed<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> Passed<T> {
    fn new(value: T) -> Self {
        Self(Arc::new(Mutex::new(Some(value))))
    }

    /// Returns the value to the first caller.
    fn take(&self) -> Option<T> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).take()
    }
}

/// Refuses a call that a browser makes for a website. With TLS, browsers can reach the server, and send along a client
/// certificate that their user has.
async fn refuse_websites(request: Request) -> Result<Request, Response> {
    // Only browsers send it, with every request that can have a message.
    if request.headers().contains_key(ORIGIN) {
        let refused = failure::invalid("calls from websites are not supported");
        return Err(refused.into_http::<Body>().into_response());
    }
    Ok(request)
}

/// Gives a failure of the gRPC library a reason, and a response the body that passed the library.
async fn finish(mut response: Response) -> Response {
    let body = response.extensions_mut().remove::<Passed<Body>>();
    if let Some(body) = body.and_then(|body| body.take()) {
        return response.map(|_placeholder| body);
    }
    match Status::from_header_map(response.headers()) {
        Some(status) if status.code() != Code::Ok => failure::with_reason(status).into_http::<Body>(),
        _ => response,
    }
    .into_response()
}

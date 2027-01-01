//! The gRPC protocol of Lamport: its types, and the services behind it.

pub mod proto;

mod codec;
mod commands;
mod failure;
mod handle;
mod queries;
mod receive;
mod request;
mod send;

use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use axum::body::Body;
use axum::response::{IntoResponse as _, Response};
use lamport_gateway::{Limits, QueryLimits};
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::task::TaskTracker;
use tonic::service::Routes;
use tonic::{Code, Status};

use crate::proto::commands::commands_service_server::CommandsServiceServer;
use crate::proto::queries::queries_service_server::QueriesServiceServer;
pub use crate::receive::ReceiveLimits;
use crate::receive::Receiving;
pub use crate::request::MAX_MESSAGE_BYTES;
use crate::send::Sending;

/// The services of a node for its clients.
pub struct Frontend {
    commands: Arc<commands::Bus>,
    queries: Arc<queries::Bus>,
    limits: Limits,
    query_limits: QueryLimits,
    receiving: Arc<Receiving>,
    sending: Arc<Sending>,
    stopping: watch::Sender<Option<Instant>>,
    running: TaskTracker,
    watching: TaskTracker,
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
    /// Creates the services with a command bus that has `limits` and a query bus that has `query_limits`.
    ///
    /// What is queued on both counts towards [`Limits::queued_bytes`].
    ///
    /// Large messages that clients don't read have at most `sending_bytes` in sum.
    #[must_use]
    pub fn new(limits: Limits, query_limits: QueryLimits, receive: ReceiveLimits, sending_bytes: usize) -> Self {
        let commands = commands::Bus::new(limits);
        let queries = queries::Bus::new(query_limits, commands.queued_bytes());
        Self {
            commands: Arc::new(commands),
            queries: Arc::new(queries),
            limits,
            query_limits,
            receiving: Arc::new(Receiving::new(receive)),
            sending: Arc::new(Sending::new(sending_bytes)),
            stopping: watch::Sender::new(None),
            running: TaskTracker::new(),
            watching: TaskTracker::new(),
        }
    }

    /// Returns the services, for a gRPC server.
    pub fn routes(&self) -> Routes {
        let commands = commands::Service {
            bus: Arc::clone(&self.commands),
            sending: Arc::clone(&self.sending),
            timeout: self.limits.timeout,
            stopping: self.stopping.subscribe(),
            running: self.running.clone(),
        };
        let commands = CommandsServiceServer::new(commands).max_decoding_message_size(request::MAX_MESSAGE_BYTES);
        let queries = queries::Service {
            bus: Arc::clone(&self.queries),
            sending: Arc::clone(&self.sending),
            timeout: self.query_limits.timeout,
            stopping: self.stopping.subscribe(),
            running: self.running.clone(),
            watching: self.watching.clone(),
        };
        let queries = QueriesServiceServer::new(queries).max_decoding_message_size(request::MAX_MESSAGE_BYTES);
        let receiving = Arc::clone(&self.receiving);
        Routes::new(commands)
            .add_service(queries)
            .prepare()
            .into_axum_router()
            .layer(axum::middleware::map_response(finish))
            .layer(axum::middleware::map_request(move |request| {
                std::future::ready(receive::limit(request, Arc::clone(&receiving)))
            }))
            .into()
    }

    /// Stops the delivery of commands and queries, and returns once no call is running, or at `until`.
    ///
    /// Handlers can finish what they received until then, and senders can read it. The services still answer new calls: a command
    /// or a query that is not delivered fails with `NODE_STOPPING`.
    pub async fn stop(&self, until: Instant) {
        // The buses first, so that no delivery follows `Closing`.
        self.commands.stop();
        self.queries.stop();
        self.stopping.send_replace(Some(until));
        self.running.close();
        self.watching.close();
        // What is left after that time ends with the connections.
        let _in_time = tokio::time::timeout_at(until, self.running.wait()).await;
        // Last, because live queries have no end of their own, and receive updates while handlers are connected.
        self.queries.close();
        let _in_time = tokio::time::timeout_at(until, self.watching.wait()).await;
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

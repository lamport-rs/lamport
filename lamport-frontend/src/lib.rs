//! The gRPC protocol of Lamport: its types, and the services behind it.

pub mod proto;

mod codec;
mod commands;
mod failure;
mod handle;
mod receive;
mod request;
mod send;

use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use axum::body::Body;
use axum::response::{IntoResponse as _, Response};
use lamport_gateway::Limits;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::task::TaskTracker;
use tonic::service::Routes;
use tonic::{Code, Status};

use crate::handle::Bus;
use crate::proto::commands::commands_service_server::CommandsServiceServer;
pub use crate::receive::ReceiveLimits;
use crate::receive::Receiving;
pub use crate::request::MAX_MESSAGE_BYTES;
use crate::send::Sending;

/// The services of a node for its clients.
pub struct Frontend {
    bus: Arc<Bus>,
    limits: Limits,
    receiving: Arc<Receiving>,
    sending: Arc<Sending>,
    stopping: watch::Sender<Option<Instant>>,
    streams: TaskTracker,
}

impl fmt::Debug for Frontend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Frontend")
            .field("bus", &self.bus)
            .field("streams", &self.streams.len())
            .finish_non_exhaustive()
    }
}

impl Frontend {
    /// Creates the services with a command bus that has `limits`.
    ///
    /// Large messages that clients don't read have at most `sending_bytes` in sum.
    #[must_use]
    pub fn new(limits: Limits, receive: ReceiveLimits, sending_bytes: usize) -> Self {
        Self {
            bus: Arc::new(Bus::new(limits)),
            limits,
            receiving: Arc::new(Receiving::new(receive)),
            sending: Arc::new(Sending::new(sending_bytes)),
            stopping: watch::Sender::new(None),
            streams: TaskTracker::new(),
        }
    }

    /// Returns the services, for a gRPC server.
    pub fn routes(&self) -> Routes {
        let commands = commands::Service {
            bus: Arc::clone(&self.bus),
            sending: Arc::clone(&self.sending),
            timeout: self.limits.timeout,
            stopping: self.stopping.subscribe(),
            streams: self.streams.clone(),
        };
        let commands = CommandsServiceServer::new(commands).max_decoding_message_size(request::MAX_MESSAGE_BYTES);
        let receiving = Arc::clone(&self.receiving);
        Routes::new(commands)
            .prepare()
            .into_axum_router()
            .layer(axum::middleware::map_response(finish))
            .layer(axum::middleware::map_request(move |request| {
                std::future::ready(receive::limit(request, Arc::clone(&receiving)))
            }))
            .into()
    }

    /// Stops the delivery of commands, and returns once every handler stream has ended.
    ///
    /// Handlers can answer the commands that they received until `until`. The services still answer new
    /// calls: a command that is not delivered fails with `NODE_STOPPING`.
    pub async fn stop(&self, until: Instant) {
        // The bus first, so that no command follows `Closing`.
        self.bus.stop();
        self.stopping.send_replace(Some(until));
        self.streams.close();
        self.streams.wait().await;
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

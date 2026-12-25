//! The frontend of Lamport for clients of its own protocol, `lamport.v1`.
//!
//! [`router`] builds its gRPC services. They are thin: they translate between the wire types
//! and the event store, which every frontend shares, so a client of this protocol reads what
//! clients of the others stored. The contract is `proto/events.proto`, its types are in
//! [`proto`], and no other crate spells them.
//!
//! The contract is not stable yet.

pub mod proto;

mod access;
mod append;
mod event;
mod read;

use std::sync::Arc;

use lamport_eventstore::EventStore;
use lamport_persistence::Error;
use lamport_security::authentication::Authentication;
use tonic::service::Routes;
use tonic::{Code, Request, Response, Status};

use crate::proto::events_server::{Events, EventsServer};
use crate::proto::{AppendReply, AppendRequest, FindReply, FindRequest, Handled, IsHandledReply, ReadRequest};

pub use crate::access::serves;
pub use crate::append::{Append, ToLeader};

/// How the path of every call of this protocol begins, whatever its service.
pub const PATHS: &str = "/lamport.v1.";

/// The metadata that names the context of a call, or [`DEFAULT_CONTEXT`] without it.
pub const CONTEXT_METADATA_KEY: &str = "lamport-context";

/// The context of a call that names none.
pub const DEFAULT_CONTEXT: &str = "default";

/// The most a client may ask for in one call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Tags and event names in the criteria of a read, or of all conditions of an append.
    pub criteria_terms: usize,
    /// Events in one append.
    pub append_events: usize,
    /// Bytes in the events of one append.
    pub append_bytes: usize,
}

/// The most bytes in a request beside the events of an append: what gRPC allows a message
/// unless told otherwise.
const REQUEST_BYTES: usize = 4 * 1024 * 1024;

/// Bytes a request may have beside those that are counted: the name of an append, and what
/// tells the fields of the request apart.
const UNCOUNTED_BYTES: usize = 1024 * 1024;

/// Builds the services of this protocol over `events`.
///
/// Appends are made by the leader of their context, which `leader` gets them to.
///
/// Every call needs what `access` asks of it, one to a method or a service there is none of
/// included: that one is `UNIMPLEMENTED` to every caller that is known.
pub fn router(
    events: &Arc<EventStore>,
    leader: Arc<dyn ToLeader>,
    access: Authentication,
    limits: Limits,
) -> axum::Router {
    let largest = limits.append_bytes.saturating_add(REQUEST_BYTES + UNCOUNTED_BYTES);
    let service = EventsServer::new(Service {
        store: Arc::clone(events),
        leader,
        limits,
    })
    .max_decoding_message_size(largest);
    Routes::new(service)
        .prepare()
        .into_axum_router()
        .layer(axum::middleware::from_fn(too_large))
        .layer(axum::middleware::from_fn_with_state(access, access::check))
}

/// Answers an append that was refused before it was received whole, for its size, with the
/// status of every other refusal of that kind. The transport says that something is out of
/// range, which no answer to an append says otherwise.
async fn too_large(request: axum::extract::Request, next: axum::middleware::Next) -> axum::response::Response {
    let append = request.uri().path().ends_with("/Append");
    let response = next.run(request).await;
    match Status::from_header_map(response.headers()) {
        Some(refusal) if append && refusal.code() == Code::OutOfRange => {
            Status::resource_exhausted(refusal.message()).into_http()
        }
        _ => response,
    }
}

/// The service for events.
struct Service {
    store: Arc<EventStore>,
    leader: Arc<dyn ToLeader>,
    limits: Limits,
}

#[tonic::async_trait]
impl Events for Service {
    type ReadStream = read::Replies;

    async fn append(&self, request: Request<AppendRequest>) -> Result<Response<AppendReply>, Status> {
        let context = access::context_of(&request)?;
        let append = Append::new(&self.store, context, request, self.limits)?;
        self.leader.append(&append).await.map(Response::new)
    }

    async fn read(&self, request: Request<ReadRequest>) -> Result<Response<Self::ReadStream>, Status> {
        let context = access::context_of(&request)?;
        read::read(&self.store, context, request.into_inner(), self.limits)
            .await
            .map(Response::new)
    }

    async fn find(&self, _request: Request<FindRequest>) -> Result<Response<FindReply>, Status> {
        Err(unbuilt("Find"))
    }

    async fn is_handled(&self, _request: Request<Handled>) -> Result<Response<IsHandledReply>, Status> {
        Err(unbuilt("IsHandled"))
    }
}

/// The refusal of what the contract has and this server does not yet.
fn unbuilt(what: &str) -> Status {
    Status::unimplemented(format!("this server does not serve {what} yet"))
}

/// Maps a storage error to the status of a call.
#[allow(clippy::needless_pass_by_value, reason = "used as a map_err adapter")]
fn status(error: Error) -> Status {
    if let Error::UnknownContext(_) = error {
        return Status::not_found(error.to_string());
    }
    tracing::error!(name: "native.storage.failed", error = %error, "storage operation failed");
    Status::internal("storage operation failed")
}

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
mod event;
mod read;

use std::sync::Arc;

use lamport_eventstore::EventStore;
use lamport_persistence::Error;
use lamport_security::authentication::Authentication;
use tonic::service::Routes;
use tonic::{Request, Response, Status};

use crate::proto::events_server::{Events, EventsServer};
use crate::proto::{AppendReply, AppendRequest, FindReply, FindRequest, Handled, IsHandledReply, ReadRequest};

pub use crate::access::serves;

/// How the path of every call of this protocol begins, whatever its service.
pub const PATHS: &str = "/lamport.v1.";

/// The metadata that names the context of a call, or [`DEFAULT_CONTEXT`] without it.
pub const CONTEXT_METADATA_KEY: &str = "lamport-context";

/// The context of a call that names none.
pub const DEFAULT_CONTEXT: &str = "default";

/// The most a client may ask for in one call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Tags and event names in the criteria of a read.
    pub criteria_terms: usize,
}

/// Builds the services of this protocol over `events`.
///
/// Every call needs what `access` asks of it, one to a method or a service there is none of
/// included: that one is `UNIMPLEMENTED` to every caller that is known.
pub fn router(events: &Arc<EventStore>, access: Authentication, limits: Limits) -> axum::Router {
    let service = EventsServer::new(Service {
        store: Arc::clone(events),
        limits,
    });
    Routes::new(service)
        .prepare()
        .into_axum_router()
        .layer(axum::middleware::from_fn_with_state(access, access::check))
}

/// The service for events.
struct Service {
    store: Arc<EventStore>,
    limits: Limits,
}

#[tonic::async_trait]
impl Events for Service {
    type ReadStream = read::Replies;

    async fn append(&self, _request: Request<AppendRequest>) -> Result<Response<AppendReply>, Status> {
        Err(unbuilt("Append"))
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

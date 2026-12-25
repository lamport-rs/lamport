//! The frontend of Lamport for clients of its own protocol, `lamport.v1`.
//!
//! [`router`] builds its gRPC services. They are thin: they translate between the wire types
//! and the event store, which every frontend shares, so a client of this protocol reads what
//! clients of the others stored. The contracts are in `proto/`, their types in
//! [`proto`], and no other crate spells them.
//!
//! The contract is not stable yet.

pub mod proto;

mod access;
mod append;
mod backward;
mod event;
mod find;
mod follow;
mod read;
mod request;
mod subscriptions;

use std::sync::Arc;

use lamport_eventstore::EventStore;
use lamport_persistence::Error;
use lamport_security::authentication::Authentication;
use tonic::service::Routes;
use tonic::{Request, Response, Status};

use crate::proto::events_server::{Events, EventsServer};
use crate::proto::subscriptions_server::SubscriptionsServer;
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
    /// Tags and event names in the criteria of a read or a subscription, or of all conditions of
    /// an append.
    pub criteria_terms: usize,
    /// Events in one append.
    pub append_events: usize,
    /// Bytes in the events of one append. Each of their tags and entries of metadata counts 128
    /// bytes beside its own, for what it takes in memory.
    pub append_bytes: usize,
    /// Segments of one subscription.
    pub segments: usize,
}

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
    let subscriptions = SubscriptionsServer::new(subscriptions::Service {
        store: Arc::clone(events),
        limits,
    })
    .max_decoding_message_size(request::REQUEST_BYTES);
    // What a request may have depends on its method, and is decided before it gets here.
    let events = EventsServer::new(Service {
        store: Arc::clone(events),
        leader,
    })
    .max_decoding_message_size(usize::MAX);
    Routes::new(events)
        .add_service(subscriptions)
        .prepare()
        .into_axum_router()
        .layer(axum::middleware::from_fn_with_state(limits, request::check))
        .layer(axum::middleware::from_fn_with_state(access, access::check))
}

/// The service for events.
struct Service {
    store: Arc<EventStore>,
    leader: Arc<dyn ToLeader>,
}

#[tonic::async_trait]
impl Events for Service {
    type ReadStream = read::Replies;

    async fn append(&self, request: Request<AppendRequest>) -> Result<Response<AppendReply>, Status> {
        request::decoded(&request);
        let context = access::context_of(&request)?;
        let append = Append::new(&self.store, context, request)?;
        self.leader.append(&append).await.map(Response::new)
    }

    async fn read(&self, request: Request<ReadRequest>) -> Result<Response<Self::ReadStream>, Status> {
        request::decoded(&request);
        let context = access::context_of(&request)?;
        read::read(&self.store, context, request.into_inner())
            .await
            .map(Response::new)
    }

    async fn find(&self, request: Request<FindRequest>) -> Result<Response<FindReply>, Status> {
        request::decoded(&request);
        let context = access::context_of(&request)?;
        find::find(self.store.store(), &context, request.get_ref())
            .await
            .map(Response::new)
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
    if let Error::StartAhead { .. } = error {
        return Status::out_of_range(error.to_string());
    }
    tracing::error!(name: "native.storage.failed", error = %error, "storage operation failed");
    Status::internal("storage operation failed")
}

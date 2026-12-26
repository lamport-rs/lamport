//! The frontend of Lamport for clients of Axon Server.
//!
//! [`grpc_routes`] builds the gRPC services clients use for events, commands, and queries, and [`http_router`]
//! builds the HTTP endpoints used to manage contexts and check health. Both are thin: they
//! translate between the wire types and the event store, and map its errors to statuses.
//! The wire contracts themselves are in [`proto`].
//!
//! This is the only crate of the application that spells the literals of Axon Server's
//! protocol; the core below it never sees a wire type.

pub mod proto;

mod access;
mod admin;
mod aggregate;
mod api;
mod appends;
mod cancel;
mod clients;
mod commands;
mod control;
mod dcb;
mod events;
mod expression;
mod gateway;
mod http;
mod limits;
pub mod metrics;
mod observe;
mod platform;
mod processor_api;
mod processor_paths;
mod processors;
mod queries;
mod reach;
mod record;
mod route;
mod streams;
mod time;
mod transformation;

use std::pin::Pin;
use std::sync::Arc;

use crate::gateway::MAX_BETWEEN_NODES;
use crate::proto::compat::{
    CONSISTENCY_CONDITION_NOT_MET, CONTEXT_METADATA_KEY, ERROR_CODE_METADATA_KEY, MARKER_AHEAD_END,
    MARKER_AHEAD_MIDDLE, MARKER_AHEAD_START, NO_LEADER_CODE, NO_LEADER_START, OTHER_ERROR_CODE,
};
use crate::proto::grpc::admin::event_processor_admin_service_server::EventProcessorAdminServiceServer;
use crate::proto::grpc::command::command_service_server::CommandServiceServer;
use crate::proto::grpc::control::platform_service_server::PlatformServiceServer;
use crate::proto::grpc::event::dcb::dcb_event_store_server::DcbEventStoreServer;
use crate::proto::grpc::event::dcb::dcb_snapshot_store_server::DcbSnapshotStoreServer;
use crate::proto::grpc::event::dcb::snapshotted_dcb_event_store_server::SnapshottedDcbEventStoreServer;
use crate::proto::grpc::event::event_store_server::EventStoreServer;
use crate::proto::grpc::event::event_transformation_service_server::EventTransformationServiceServer;
use crate::proto::grpc::query::query_service_server::QueryServiceServer;
use crate::proto::grpc::streams::persistent_stream_service_server::PersistentStreamServiceServer;
use lamport_eventstore::{EventStore, Leaders};
use lamport_gateway::proto::command_handlers_server::CommandHandlersServer;
use lamport_gateway::proto::query_handlers_server::QueryHandlersServer;
use lamport_persistence::Error;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt as _};
use tonic::metadata::MetadataValue;
use tonic::service::Routes;
use tonic::transport::ClientTlsConfig;
use tonic::{Request, Status};

pub use crate::appends::{AppendCall, Appends};
pub use crate::clients::{ClientSettings, Clients};
pub use crate::commands::CommandSettings;
pub use crate::control::{Control, ProcessorSettings};
pub use crate::gateway::Gateway;
pub use crate::http::{http_router, metrics_router};
pub use crate::limits::Limits;
pub use crate::observe::observed;
pub use crate::queries::QuerySettings;
pub use lamport_eventstore::{LeaderSettings, Node};

/// Context used by calls that do not name one.
const DEFAULT_CONTEXT: &str = "default";

/// Number of stored items a stream reads from the database at a time.
///
/// Large enough to keep catch-up reads cheap, small enough to bound memory per stream.
const READ_BATCH: i64 = 256;

/// Snapshots read from the database at a time: fewer, as a snapshot holds a whole state.
const SNAPSHOT_BATCH: i64 = 16;

/// Number of replies buffered per stream before the producer waits for the client.
const REPLY_BUFFER: usize = 64;

/// Builds the gRPC services for the platform channel, every event-side service, event
/// processor administration, commands, and queries.
///
/// Commands and queries go through `gateway`, the buses this node keeps in memory, which
/// know the handlers of every node: what is for a handler on another node is sent on to
/// that node.
///
/// The event scheduler services are not among them: Lamport does not schedule events, and
/// a call to one is answered as unimplemented. So is a call to any other administration
/// service.
///
/// Appends are written by the leader of their context, which `leaders` knows: a call that
/// reaches another node is sent on to it. A client that asks which node to use is answered
/// by `clients`.
///
/// Every call is traced and measured, and is subject to `access`. Calls sent on to the
/// leader speak TLS with `internode`, if given, which they must where the other nodes'
/// gRPC services do. A client that sends more than `limits` allow is refused.
#[must_use]
#[expect(
    clippy::too_many_arguments,
    reason = "one argument for each part of the node the services are built over"
)]
pub fn grpc_routes(
    events: &Arc<EventStore>,
    control: &Arc<Control>,
    leaders: &Arc<Leaders>,
    clients: &Arc<Clients>,
    gateway: &Gateway,
    node: Node,
    access: lamport_security::authentication::Authentication,
    internode: Option<ClientTlsConfig>,
    limits: Limits,
) -> Routes {
    let name = node.name.clone();
    let store = || Arc::clone(events);
    let routing = Arc::new(route::Routing::new(Arc::clone(leaders), internode));
    let dcb = || {
        dcb::Dcb::new(
            store(),
            Arc::clone(&routing),
            Arc::clone(&gateway.commands),
            name.clone(),
            limits,
        )
    };
    let routes = Routes::new(PlatformServiceServer::new(platform::Platform::new(
        node,
        store(),
        control.settings(),
        Arc::clone(clients),
        Arc::clone(leaders),
        limits,
    )))
    .add_service(EventProcessorAdminServiceServer::new(admin::Admin::new(Arc::clone(
        control,
    ))))
    .add_service(EventStoreServer::new(events::Events::new(
        store(),
        Arc::clone(&routing),
        name.clone(),
        limits,
    )))
    .add_service(EventTransformationServiceServer::new(transformation::Transformations))
    .add_service(PersistentStreamServiceServer::new(streams::Streams::new(
        store(),
        name.clone(),
        limits,
    )))
    .add_service(DcbEventStoreServer::new(dcb()))
    .add_service(DcbSnapshotStoreServer::new(dcb()))
    .add_service(SnapshottedDcbEventStoreServer::new(dcb()))
    .add_service(CommandServiceServer::from_arc(Arc::clone(&gateway.commands)))
    .add_service(
        CommandHandlersServer::from_arc(Arc::clone(&gateway.commands)).max_decoding_message_size(MAX_BETWEEN_NODES),
    )
    .add_service(QueryServiceServer::from_arc(Arc::clone(&gateway.queries)))
    .add_service(
        QueryHandlersServer::from_arc(Arc::clone(&gateway.queries)).max_decoding_message_size(MAX_BETWEEN_NODES),
    );
    // Layers run outermost last: a call is observed first, so that a call access control
    // turns away is still traced and counted. Innermost, how the call's body ends is noted,
    // so that an append the client cancelled is not written.
    let checked = routes
        .prepare()
        .into_axum_router()
        .layer(tower::util::MapRequestLayer::new(cancel::watch))
        .layer(axum::middleware::from_fn_with_state(access, access::check_grpc));
    Routes::from(observed(checked, &name, CONTEXT_METADATA_KEY, access::serves))
}

/// A stream of replies sent to a client.
type ReplyStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// Creates the sending half and the client-facing half of a reply stream.
fn reply_channel<T: Send + 'static>() -> (mpsc::Sender<Result<T, Status>>, ReplyStream<T>) {
    reply_channel_of(REPLY_BUFFER)
}

/// The same, with room for `replies` replies the client has not taken.
fn reply_channel_of<T: Send + 'static>(replies: usize) -> (mpsc::Sender<Result<T, Status>>, ReplyStream<T>) {
    let (sender, receiver) = mpsc::channel(replies);
    (sender, Box::pin(ReceiverStream::new(receiver)))
}

/// Adds the permits a client gives to the ones it has left. Permits below zero take none away,
/// and more than can be counted are as many as can be.
fn add_permits(left: &mut i64, given: i64) {
    *left = left.saturating_add(given.max(0));
}

/// Returns the client-facing half of a reply stream once it has a first reply, or has ended.
///
/// Until this returns, the call has sent the client nothing, not even response headers; a
/// stream that waits for its first event stays that way. A failure before the first reply
/// is the failure of the call.
async fn after_first_reply<T: Send + 'static>(
    mut receiver: mpsc::Receiver<Result<T, Status>>,
) -> Result<ReplyStream<T>, Status> {
    let Some(first) = receiver.recv().await else {
        return Ok(Box::pin(tokio_stream::empty()));
    };
    let first = first?;
    Ok(Box::pin(
        tokio_stream::once(Ok(first)).chain(ReceiverStream::new(receiver)),
    ))
}

/// Returns a reply stream that yields `items` and then ends.
fn reply_all<T: Send + 'static>(items: Vec<T>) -> ReplyStream<T> {
    Box::pin(tokio_stream::iter(items.into_iter().map(Ok)))
}

/// A part of a reply that is read a page at a time, and where the next page starts, if there is
/// more.
type Page<T, C> = (Vec<T>, Option<C>);

/// Returns a reply stream of the pages that `read` returns, from the one at `start` on.
///
/// The first page is read before the call is answered, so a failure to read it is the failure
/// of the call; often it is all there is. Each further page is read once the one before it has
/// been taken off this node's hands, so a long reply is never held whole. The whole is
/// measured as `operation`.
async fn reply_pages<T, C, F>(
    operation: Option<metrics::Operation>,
    start: C,
    mut read: impl FnMut(C) -> F + Send + 'static,
) -> Result<ReplyStream<T>, Status>
where
    T: Send + 'static,
    C: Send + 'static,
    F: Future<Output = Result<Page<T, C>, Status>> + Send,
{
    let finish = |outcome: &Result<(), Status>| {
        if let Some(operation) = operation {
            operation.finish(outcome, 1);
        }
    };
    let (mut replies, mut next) = match read(start).await {
        Ok(first) => first,
        Err(failure) => {
            let failed = Err(failure);
            finish(&failed);
            return failed.map(|()| reply_all(Vec::new()));
        }
    };
    if next.is_none() {
        finish(&Ok(()));
        return Ok(reply_all(replies));
    }
    let (sender, stream) = reply_channel();
    let rest = async move {
        let outcome = loop {
            for reply in replies {
                if sender.send(Ok(reply)).await.is_err() {
                    // The client left: neither a success nor a failure.
                    return;
                }
            }
            let Some(cursor) = next.take() else { break Ok(()) };
            match read(cursor).await {
                Ok(page) => (replies, next) = page,
                Err(failure) => break Err(failure),
            }
        };
        finish(&outcome);
        if let Err(failure) = outcome {
            let _ignored = sender.send(Err(failure)).await;
        }
    };
    tokio::spawn(tracing::Instrument::in_current_span(rest));
    Ok(stream)
}

/// Returns the context a request applies to.
///
/// A name that is not text never gets here: access control refuses the call.
fn context_of<T>(request: &Request<T>) -> String {
    request
        .metadata()
        .get(CONTEXT_METADATA_KEY)
        .and_then(|value| value.to_str().ok())
        .unwrap_or(DEFAULT_CONTEXT)
        .to_owned()
}

/// Attaches a machine-readable error code to a status.
fn coded(mut status: Status, code: &'static str) -> Status {
    status
        .metadata_mut()
        .insert(ERROR_CODE_METADATA_KEY, MetadataValue::from_static(code));
    status
}

/// The status of a call to a context that has no leader to take it.
fn no_leader(context: &str) -> Status {
    coded(Status::not_found(format!("{NO_LEADER_START}{context}")), NO_LEADER_CODE)
}

/// Maps a storage error to the status clients expect for it.
#[allow(clippy::needless_pass_by_value, reason = "used as a map_err adapter")]
fn status(error: Error) -> Status {
    match &error {
        Error::MarkerAhead { marker, head } => coded(
            Status::cancelled(format!(
                "{MARKER_AHEAD_START}{marker}{MARKER_AHEAD_MIDDLE}{head}{MARKER_AHEAD_END}"
            )),
            OTHER_ERROR_CODE,
        ),
        Error::ConditionNotMet => coded(Status::cancelled(CONSISTENCY_CONDITION_NOT_MET), OTHER_ERROR_CODE),
        Error::UnknownContext(_) => coded(Status::not_found(error.to_string()), OTHER_ERROR_CODE),
        Error::NotLeader { context, .. } => no_leader(context),
        Error::CommandRecorded { .. } => coded(Status::already_exists(error.to_string()), OTHER_ERROR_CODE),
        Error::UnknownStream(_) | Error::StreamConflict { .. } | Error::StartAhead { .. } => {
            coded(Status::cancelled(error.to_string()), OTHER_ERROR_CODE)
        }
        // Not as the other limits, which are about one client: this is the node's, and what
        // counts failed appends takes `CANCELLED` for a condition that did not hold.
        Error::TooManyAppends => coded(Status::resource_exhausted(error.to_string()), OTHER_ERROR_CODE),
        // No call opens a store or a leader session, which is what the last three are about.
        Error::Database(_)
        | Error::SharedTransaction(_)
        | Error::Migration(_)
        | Error::Replica(_)
        | Error::NameTaken(_)
        | Error::EarlierSession => {
            tracing::error!(name: "frontend.storage.failed", error = %error, "storage operation failed");
            coded(Status::internal("storage operation failed"), OTHER_ERROR_CODE)
        }
    }
}

/// Decodes a stored body, reporting corruption as an internal error.
fn decode<M: prost::Message + Default>(body: &[u8]) -> Result<M, Status> {
    M::decode(body).map_err(|error| {
        tracing::error!(name: "frontend.body.undecodable", error = %error, "stored body cannot be decoded");
        Status::internal("stored body cannot be decoded")
    })
}

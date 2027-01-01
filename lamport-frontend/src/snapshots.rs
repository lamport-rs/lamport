//! The service for snapshots, and the one that a read starts from.

use std::sync::Arc;

use futures_util::stream::iter;
use lamport_eventstore::{EventStore, record};
use lamport_persistence as persistence;
use prost::Message;
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TaskTrackerToken;
use tonic::{Request, Response, Status};

use crate::event::{MAX_KEY_BYTES, kept_metadata, shown_metadata, undecodable};
use crate::failure::{invalid, storage};
use crate::proto::common::ErrorReason;
use crate::proto::events::SnapshotFilter;
use crate::proto::snapshots::snapshots_service_server::SnapshotsService;
use crate::proto::snapshots::{DeleteRequest, DeleteResponse, Snapshot, StoreRequest, StoreResponse};
use crate::request;
use crate::send::{Sending, respond};

/// The service `lamport.snapshots.v1.SnapshotsService`.
pub(crate) struct Service {
    pub(crate) events: Arc<EventStore>,
    pub(crate) sending: Arc<Sending>,
    /// The calls that a stop waits for.
    pub(crate) running: TaskTracker,
}

impl Service {
    /// Returns the only response of a call, which is running until the client has read it.
    fn respond<T: Message + Default + 'static>(&self, response: T, running: TaskTrackerToken) -> Response<T> {
        let responses = iter([Ok(response)].into_iter().inspect(move |_response| _ = &running));
        respond(&self.sending, ErrorReason::Internal, T::default(), responses)
    }
}

#[tonic::async_trait]
impl SnapshotsService for Service {
    async fn store(&self, request: Request<StoreRequest>) -> Result<Response<StoreResponse>, Status> {
        let context = request::context(request.metadata())?;
        let running = self.running.token();
        let StoreRequest { key, snapshot } = request.into_inner();
        check_key(&key)?;
        let snapshot = new(snapshot.ok_or_else(|| invalid("`snapshot` is missing"))?)?;
        let stored = self.events.store().store_snapshot(&context, &key, snapshot).await;
        let stored = stored.map_err(storage)?;
        Ok(self.respond(StoreResponse { stored }, running))
    }

    async fn delete(&self, request: Request<DeleteRequest>) -> Result<Response<DeleteResponse>, Status> {
        let context = request::context(request.metadata())?;
        let running = self.running.token();
        let DeleteRequest { key } = request.into_inner();
        check_key(&key)?;
        let deleted = self.events.store().delete_snapshot(&context, &key).await;
        deleted.map_err(storage)?;
        Ok(self.respond(DeleteResponse {}, running))
    }
}

fn check_key(key: &[u8]) -> Result<(), Status> {
    if !(1..=MAX_KEY_BYTES).contains(&key.len()) {
        return Err(invalid(format!("the key of a snapshot has 1 to {MAX_KEY_BYTES} bytes")));
    }
    Ok(())
}

fn check_version(version: &str) -> Result<(), Status> {
    if version.is_empty() || version.contains('\0') {
        return Err(invalid("a snapshot needs a version without a null character"));
    }
    Ok(())
}

/// Checks what a read asks for.
pub(crate) fn check_filter(filter: &SnapshotFilter) -> Result<(), Status> {
    check_key(&filter.key)?;
    check_version(&filter.version)
}

/// Returns the snapshot as the store takes it.
fn new(snapshot: Snapshot) -> Result<persistence::Snapshot, Status> {
    if snapshot.next < 1 {
        return Err(invalid("`next` of a snapshot must be at least 1"));
    }
    check_version(&snapshot.version)?;
    let body = record::Snapshot {
        name: snapshot.name,
        payload: snapshot.payload,
        time_ms: snapshot.time_ms,
        metadata: kept_metadata(snapshot.metadata)?,
    };
    Ok(persistence::Snapshot {
        position: snapshot.next,
        version: snapshot.version,
        body: body.encode_to_vec(),
    })
}

/// Returns a stored snapshot as a client receives it.
pub(crate) fn shown(stored: persistence::Snapshot) -> Result<Snapshot, Status> {
    let body = record::Snapshot::decode(stored.body.as_slice())
        .map_err(|error| undecodable("snapshot", stored.position, &error))?;
    Ok(Snapshot {
        next: stored.position,
        name: body.name,
        version: stored.version,
        payload: body.payload,
        time_ms: body.time_ms,
        metadata: shown_metadata(body.metadata),
    })
}

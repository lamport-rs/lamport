//! The service for snapshots, and the one that a read starts from.

use std::sync::Arc;

use lamport_eventstore::{EventStore, record};
use lamport_persistence as persistence;
use prost::Message as _;
use tokio_util::task::TaskTracker;
use tonic::{Request, Response, Status};

use crate::event::{MAX_KEY_BYTES, kept_metadata, shown_metadata, undecodable};
use crate::failure::{invalid, storage};
use crate::proto::events::SnapshotFilter;
use crate::proto::snapshots::snapshots_service_server::SnapshotsService;
use crate::proto::snapshots::{
    DeleteRequest, DeleteResponse, GetRequest, GetResponse, Snapshot, StoreRequest, StoreResponse,
};
use crate::request;
use crate::send::{Sending, respond_once};

/// The service `lamport.snapshots.v1.SnapshotsService`.
pub(crate) struct Service {
    pub(crate) events: Arc<EventStore>,
    pub(crate) sending: Arc<Sending>,
    /// The calls that a stop waits for.
    pub(crate) running: TaskTracker,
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
        Ok(respond_once(&self.sending, StoreResponse { stored }, running))
    }

    async fn get(&self, request: Request<GetRequest>) -> Result<Response<GetResponse>, Status> {
        let context = request::context(request.metadata())?;
        let running = self.running.token();
        let GetRequest { key, version } = request.into_inner();
        check_key(&key)?;
        check_version(&version)?;
        let store = self.events.store();
        let found = store.snapshot(&context, &key, &version, i64::MAX).await;
        let mut snapshot = found.map_err(storage)?.snapshot;
        // Reading the head first could hide a snapshot that is stored in between.
        if let Some(persistence::Snapshot { position, .. }) = snapshot
            && position > store.head(&context).await.map_err(storage)?
        {
            snapshot = None;
        }
        let snapshot = snapshot.map(shown).transpose()?;
        Ok(respond_once(&self.sending, GetResponse { snapshot }, running))
    }

    async fn delete(&self, request: Request<DeleteRequest>) -> Result<Response<DeleteResponse>, Status> {
        let context = request::context(request.metadata())?;
        let running = self.running.token();
        let DeleteRequest { key } = request.into_inner();
        check_key(&key)?;
        let deleted = self.events.store().delete_snapshot(&context, &key).await;
        deleted.map_err(storage)?;
        Ok(respond_once(&self.sending, DeleteResponse {}, running))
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

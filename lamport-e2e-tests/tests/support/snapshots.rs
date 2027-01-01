//! The client that stores, gets and deletes snapshots.

use lamport_frontend::proto::snapshots::snapshots_service_client::SnapshotsServiceClient;
use lamport_frontend::proto::snapshots::{DeleteRequest, GetRequest, Snapshot, StoreRequest};
use tonic::Status;

use super::{InDefault, Node, channel, in_default};

pub type Snapshots = SnapshotsServiceClient<InDefault>;

pub const KEY: &[u8] = b"order-1";

pub async fn snapshots(node: &Node) -> Snapshots {
    Snapshots::new(in_default(channel(node.address).await))
}

/// A snapshot in the version `1`.
pub fn state(next: i64, payload: &str) -> Snapshot {
    Snapshot {
        next,
        name: "Order".to_owned(),
        version: "1".to_owned(),
        payload: payload.into(),
        ..Snapshot::default()
    }
}

/// Stores the snapshot of [`KEY`].
pub async fn keep(client: &mut Snapshots, snapshot: Snapshot) -> Result<bool, Status> {
    let request = StoreRequest {
        key: KEY.to_vec(),
        snapshot: Some(snapshot),
    };
    Ok(client.store(request).await?.into_inner().stored)
}

/// Gets the snapshot of `key` in `version`.
pub async fn get(client: &mut Snapshots, key: &[u8], version: &str) -> Result<Option<Snapshot>, Status> {
    let request = GetRequest {
        key: key.to_vec(),
        version: version.to_owned(),
    };
    Ok(client.get(request).await?.into_inner().snapshot)
}

pub async fn delete(client: &mut Snapshots, key: &[u8]) -> Result<(), Status> {
    client.delete(DeleteRequest { key: key.to_vec() }).await?;
    Ok(())
}

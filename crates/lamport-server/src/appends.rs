//! Gets the appends of Lamport's own protocol to the leader of their context.
//!
//! The way there is that of the other frontend ([`lamport_frontend::Appends`]), and neither
//! frontend knows the other: they meet here.

use std::sync::Arc;

use lamport_eventstore::Leaders;
use lamport_frontend::{AppendCall, Appends};
use lamport_frontend_native::proto::AppendReply;
use lamport_frontend_native::{Append, ToLeader};
use tonic::Status;
use tonic::transport::ClientTlsConfig;

/// Makes appends where the leader of their context is.
#[derive(Debug)]
pub(crate) struct ThroughLeader(Appends);

impl ThroughLeader {
    /// Returns what gets appends where `leaders` says, over TLS with `internode` if given.
    pub(crate) fn new(leaders: &Arc<Leaders>, internode: Option<ClientTlsConfig>) -> Self {
        Self(Appends::new(leaders, internode))
    }
}

#[tonic::async_trait]
impl ToLeader for ThroughLeader {
    async fn append(&self, append: &Append) -> Result<AppendReply, Status> {
        let call = AppendCall {
            context: append.context(),
            metadata: append.metadata(),
            write_id: append.write_id(),
        };
        let here = |epoch, write_id: Option<String>| async move { append.here(epoch, write_id.as_deref()).await };
        let there = |leader, metadata, write_id| append.there(leader, metadata, write_id);
        self.0.make(call, here, there, |reply| append.stored(reply)).await
    }
}

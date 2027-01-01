//! The client that manages contexts.

use lamport_frontend::proto::admin::contexts_service_client::ContextsServiceClient;
use lamport_frontend::proto::admin::create_context_response::Outcome;
use lamport_frontend::proto::admin::{CreateContextRequest, DeleteContextRequest, ListContextsRequest};
use tonic::Status;
use tonic::transport::Channel;

use super::{Node, channel};

/// A client of `ContextsService`.
#[derive(Clone)]
pub struct Contexts(pub ContextsServiceClient<Channel>);

impl Contexts {
    pub fn on(channel: Channel) -> Self {
        Self(ContextsServiceClient::new(channel))
    }

    pub async fn of(node: &Node) -> Self {
        Self::on(channel(node.address).await)
    }

    pub async fn create(&mut self, name: &str) -> Result<Outcome, Status> {
        let request = CreateContextRequest { name: name.to_owned() };
        Ok(self.0.create_context(request).await?.into_inner().outcome())
    }

    pub async fn list(&mut self) -> Result<Vec<String>, Status> {
        let listed = self.0.list_contexts(ListContextsRequest {}).await?.into_inner();
        Ok(listed.contexts.into_iter().map(|context| context.name).collect())
    }

    pub async fn delete(&mut self, name: &str) -> Result<bool, Status> {
        let request = DeleteContextRequest { name: name.to_owned() };
        Ok(self.0.delete_context(request).await?.into_inner().deleted)
    }
}

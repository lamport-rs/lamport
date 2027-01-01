//! The service for contexts.
//!
//! A stop of the node doesn't wait for these calls, because one that needs the unreachable database can take 30
//! seconds to fail. So they take no token of the running calls.

use std::sync::Arc;

use futures_util::stream::iter;
use lamport_persistence::{Error, Store};
use prost::Message;
use tonic::{Request, Response, Status};

use crate::failure::failed;
use crate::proto::admin::contexts_service_server::ContextsService;
use crate::proto::admin::create_context_response::Outcome;
use crate::proto::admin::{
    Context, CreateContextRequest, CreateContextResponse, DeleteContextRequest, DeleteContextResponse,
    ListContextsRequest, ListContextsResponse,
};
use crate::proto::common::ErrorReason;
use crate::request;
use crate::send::{Sending, respond};

/// The service `lamport.admin.v1.ContextsService`.
pub(crate) struct Service {
    pub(crate) store: Store,
    pub(crate) sending: Arc<Sending>,
}

impl Service {
    fn respond<T: Message + Default + 'static>(&self, response: T) -> Response<T> {
        let responses = iter([Ok(response)]);
        respond(&self.sending, ErrorReason::Internal, T::default(), responses)
    }
}

#[tonic::async_trait]
impl ContextsService for Service {
    async fn create_context(
        &self,
        request: Request<CreateContextRequest>,
    ) -> Result<Response<CreateContextResponse>, Status> {
        let CreateContextRequest { name } = request.into_inner();
        request::context_name(&name)?;
        let created = self.store.create_context(&name).await.map_err(status)?;
        let outcome = if created { Outcome::Created } else { Outcome::Exists };
        Ok(self.respond(CreateContextResponse {
            outcome: outcome.into(),
        }))
    }

    async fn list_contexts(
        &self,
        _request: Request<ListContextsRequest>,
    ) -> Result<Response<ListContextsResponse>, Status> {
        let names = self.store.contexts().await.map_err(status)?;
        let contexts = names.into_iter().map(|name| Context { name }).collect();
        Ok(self.respond(ListContextsResponse { contexts }))
    }

    async fn delete_context(
        &self,
        request: Request<DeleteContextRequest>,
    ) -> Result<Response<DeleteContextResponse>, Status> {
        let DeleteContextRequest { name } = request.into_inner();
        request::context_name(&name)?;
        let deleted = self.store.delete_context(&name).await.map_err(status)?;
        Ok(self.respond(DeleteContextResponse { deleted }))
    }
}

/// Returns the status of a call whose storage operation failed.
#[expect(clippy::needless_pass_by_value, reason = "used with map_err")]
fn status(error: Error) -> Status {
    tracing::error!(name: "storage.failed", error = %error, "a storage operation failed");
    if error.is_database_away() {
        return failed(ErrorReason::DatabaseAway, "the node can't reach its database");
    }
    failed(ErrorReason::Internal, "a storage operation failed")
}

#[cfg(test)]
mod tests {
    use lamport_persistence::{Database, Store};
    use tonic::Code;

    use super::status;

    #[tokio::test]
    async fn a_database_that_fails_is_not_reported_as_away() {
        let path = Some("/missing/lamport.db".into());
        let error = Store::open(&Database::Embedded { path }).await.unwrap_err();
        assert_eq!(status(error).code(), Code::Internal);
    }
}

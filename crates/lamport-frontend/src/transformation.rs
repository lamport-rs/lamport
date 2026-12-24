//! The event transformation service, which a tagged store does not offer.
//!
//! Every context is a DCB context, and events in one cannot be transformed. The service is
//! still registered so that clients get the refusal existing clients know, call by call:
//! listing transformations finds none, cancelling one that cannot exist has nothing to do,
//! and everything that would start or change a transformation is turned away.

use crate::proto::compat::{OTHER_ERROR_CODE, TRANSFORMATION_NOT_SUPPORTED};
use crate::proto::grpc::event::event_transformation_service_server::EventTransformationService;
use crate::proto::grpc::event::{
    ApplyTransformationRequest, CompactionRequest, StartTransformationRequest, TransformRequest, TransformRequestAck,
    Transformation, TransformationId,
};
use tonic::{Request, Response, Status, Streaming};

use crate::{ReplyStream, coded, reply_all};

/// Serves the event transformation service.
#[derive(Debug, Default)]
pub(crate) struct Transformations;

fn not_supported() -> Status {
    coded(Status::cancelled(TRANSFORMATION_NOT_SUPPORTED), OTHER_ERROR_CODE)
}

#[tonic::async_trait]
impl EventTransformationService for Transformations {
    type TransformationsStream = ReplyStream<Transformation>;
    type TransformEventsStream = ReplyStream<TransformRequestAck>;
    type CancelTransformationStream = ReplyStream<()>;
    type ApplyTransformationStream = ReplyStream<()>;
    type CompactStream = ReplyStream<()>;

    async fn transformations(&self, _request: Request<()>) -> Result<Response<Self::TransformationsStream>, Status> {
        Ok(Response::new(reply_all(Vec::new())))
    }

    async fn start_transformation(
        &self,
        _request: Request<StartTransformationRequest>,
    ) -> Result<Response<TransformationId>, Status> {
        Err(not_supported())
    }

    async fn transform_events(
        &self,
        _request: Request<Streaming<TransformRequest>>,
    ) -> Result<Response<Self::TransformEventsStream>, Status> {
        Err(not_supported())
    }

    async fn cancel_transformation(
        &self,
        _request: Request<TransformationId>,
    ) -> Result<Response<Self::CancelTransformationStream>, Status> {
        Ok(Response::new(reply_all(Vec::new())))
    }

    async fn apply_transformation(
        &self,
        _request: Request<ApplyTransformationRequest>,
    ) -> Result<Response<Self::ApplyTransformationStream>, Status> {
        Err(not_supported())
    }

    async fn compact(&self, _request: Request<CompactionRequest>) -> Result<Response<Self::CompactStream>, Status> {
        Err(not_supported())
    }
}

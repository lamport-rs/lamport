//! Event processor administration: the service operators' tooling and applications call to
//! see the event processors of the connected clients and to steer them.

use std::sync::Arc;

use crate::proto::compat::processor::{STRATEGY_DISABLED, STRATEGY_THREAD_NUMBER};
use crate::proto::grpc::Component;
use crate::proto::grpc::admin::event_processor_admin_service_server::EventProcessorAdminService;
use crate::proto::grpc::admin::{
    AdminActionResult, EventProcessor, EventProcessorIdentifier, LoadBalanceRequest, LoadBalancingStrategy, MoveSegment,
};
use tonic::{Request, Response, Status};

use crate::access::{Caller, STEER};
use crate::control::Control;
use crate::control::Operation;
use crate::processors::{Processor, ProcessorId};
use crate::{ReplyStream, context_of, reply_all};

/// Serves event processor administration for a single node.
#[derive(Debug)]
pub(crate) struct Admin {
    control: Arc<Control>,
}

impl Admin {
    pub(crate) fn new(control: Arc<Control>) -> Self {
        Self { control }
    }

    /// Carries out an operation on the processor a request names.
    async fn operate(
        &self,
        request: Request<EventProcessorIdentifier>,
        operation: Operation,
    ) -> Result<Response<AdminActionResult>, Status> {
        let caller = Caller::of(&request)?;
        let channel_context = context_of(&request);
        let id = processor_id(request.into_inner(), channel_context);
        caller.authorize(&id.context, STEER)?;
        let result = self.control.operate(&id, &operation).await?;
        Ok(Response::new(AdminActionResult { result: result.into() }))
    }
}

/// Returns the processor a request names. One that names no context means the context of
/// the call.
fn processor_id(identifier: EventProcessorIdentifier, channel_context: String) -> ProcessorId {
    ProcessorId {
        context: if identifier.context_name.is_empty() {
            channel_context
        } else {
            identifier.context_name
        },
        name: identifier.processor_name,
        token_store: identifier.token_store_identifier,
    }
}

/// Returns the processor and the strategy a load balancing request names. The processor is
/// one of the context of the call.
fn balancing_request(request: Request<LoadBalanceRequest>) -> (ProcessorId, String) {
    let channel_context = context_of(&request);
    let request = request.into_inner();
    let named = EventProcessorIdentifier {
        context_name: String::new(),
        ..request.processor.unwrap_or_default()
    };
    (processor_id(named, channel_context), request.strategy)
}

#[tonic::async_trait]
impl EventProcessorAdminService for Admin {
    type GetAllEventProcessorsStream = ReplyStream<EventProcessor>;
    type GetEventProcessorsByComponentStream = ReplyStream<EventProcessor>;
    type LoadBalanceProcessorStream = ReplyStream<()>;
    type SetAutoLoadBalanceStrategyStream = ReplyStream<()>;
    type GetBalancingStrategiesStream = ReplyStream<LoadBalancingStrategy>;

    /// Pauses a processor on every client that runs it.
    async fn pause_event_processor(
        &self,
        request: Request<EventProcessorIdentifier>,
    ) -> Result<Response<AdminActionResult>, Status> {
        self.operate(request, Operation::Pause).await
    }

    /// Starts a processor on every client that runs it.
    async fn start_event_processor(
        &self,
        request: Request<EventProcessorIdentifier>,
    ) -> Result<Response<AdminActionResult>, Status> {
        self.operate(request, Operation::Start).await
    }

    /// Splits the largest segment of a processor in two.
    async fn split_event_processor(
        &self,
        request: Request<EventProcessorIdentifier>,
    ) -> Result<Response<AdminActionResult>, Status> {
        self.operate(request, Operation::Split).await
    }

    /// Merges the smallest segment of a processor with its counterpart.
    async fn merge_event_processor(
        &self,
        request: Request<EventProcessorIdentifier>,
    ) -> Result<Response<AdminActionResult>, Status> {
        self.operate(request, Operation::Merge).await
    }

    /// Moves a segment of a processor to the client that is to process it.
    async fn move_event_processor_segment(
        &self,
        request: Request<MoveSegment>,
    ) -> Result<Response<AdminActionResult>, Status> {
        let caller = Caller::of(&request)?;
        let channel_context = context_of(&request);
        let request = request.into_inner();
        let id = processor_id(request.event_processor.unwrap_or_default(), channel_context);
        caller.authorize(&id.context, STEER)?;
        let operation = Operation::Move {
            segment: request.segment,
            target: request.target_client_id,
        };
        let result = self.control.operate(&id, &operation).await?;
        Ok(Response::new(AdminActionResult { result: result.into() }))
    }

    /// Lists the event processors of every context the caller may read.
    async fn get_all_event_processors(
        &self,
        request: Request<()>,
    ) -> Result<Response<Self::GetAllEventProcessorsStream>, Status> {
        let caller = Caller::of(&request)?;
        let mut processors = self.control.processors(None).await?;
        processors.retain(|processor| caller.may_read(&processor.id.context));
        let strategies = self.control.strategies(None).await?;
        let strategy_of = |processor: &Processor| {
            strategies
                .iter()
                .find(|(id, _)| *id == processor.id)
                .map(|(_, strategy)| strategy.as_str())
        };
        Ok(Response::new(reply_all(
            processors
                .iter()
                .map(|processor| processor.to_admin(strategy_of(processor)))
                .collect(),
        )))
    }

    /// Lists the event processors of one application, as far as its instances run them, in
    /// the contexts the caller may read.
    ///
    /// This listing leaves out the load balancing strategies.
    async fn get_event_processors_by_component(
        &self,
        request: Request<Component>,
    ) -> Result<Response<Self::GetEventProcessorsByComponentStream>, Status> {
        let caller = Caller::of(&request)?;
        let component = request.into_inner().component;
        let mut instances = self.control.instances(None).await?;
        instances.retain(|instance| instance.component == component && caller.may_read(&instance.context));
        Ok(Response::new(reply_all(
            crate::processors::group(instances)
                .iter()
                .map(|processor| processor.to_admin(None))
                .collect(),
        )))
    }

    /// Evens out, once, which instance holds which segment of a processor.
    ///
    /// The processor is one of the context of the call, whatever context the request names.
    async fn load_balance_processor(
        &self,
        request: Request<LoadBalanceRequest>,
    ) -> Result<Response<Self::LoadBalanceProcessorStream>, Status> {
        let (id, strategy) = balancing_request(request);
        self.control.balance(&id, &strategy).await?;
        Ok(Response::new(reply_all(Vec::new())))
    }

    /// Gives a processor the load balancing strategy it is rebalanced with whenever its
    /// instances change. Setting it moves nothing by itself.
    ///
    /// The processor is one of the context of the call, whatever context the request names.
    async fn set_auto_load_balance_strategy(
        &self,
        request: Request<LoadBalanceRequest>,
    ) -> Result<Response<Self::SetAutoLoadBalanceStrategyStream>, Status> {
        let (id, strategy) = balancing_request(request);
        self.control.set_strategy(&id, &strategy).await?;
        Ok(Response::new(reply_all(Vec::new())))
    }

    /// Lists the load balancing strategies a processor can be given.
    async fn get_balancing_strategies(
        &self,
        _request: Request<()>,
    ) -> Result<Response<Self::GetBalancingStrategiesStream>, Status> {
        let strategies = [STRATEGY_DISABLED, STRATEGY_THREAD_NUMBER].map(|(strategy, label)| LoadBalancingStrategy {
            strategy: strategy.to_owned(),
            label: label.to_owned(),
        });
        Ok(Response::new(reply_all(strategies.into())))
    }
}

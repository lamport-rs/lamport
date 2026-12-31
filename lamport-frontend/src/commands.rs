//! The service for commands.

use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{Empty, empty, iter};
use lamport_gateway::{NotRun, Outcome, Unknown};
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::task::TaskTracker;
use tonic::{Request, Response, Status, Streaming};

use crate::Passed;
use crate::failure::{failed, node_stopping};
use crate::handle::{Bus, handle};
use crate::proto::commands::commands_service_server::CommandsService;
use crate::proto::commands::{
    self, HandleRequest, HandleResponse, InvokeRequest, InvokeResponse, answer, invoke_response, not_run, unknown,
};
use crate::proto::common::ErrorReason;
use crate::receive::Inbound;
use crate::request;
use crate::send::{Sending, respond};

/// The service `lamport.commands.v1.CommandsService`.
pub(crate) struct Service {
    pub(crate) bus: Arc<Bus>,
    pub(crate) sending: Arc<Sending>,
    /// The longest timeout of a command.
    pub(crate) timeout: Duration,
    /// Until when handlers can answer, once the node stops.
    pub(crate) stopping: watch::Receiver<Option<Instant>>,
    /// The streams of the handlers.
    pub(crate) streams: TaskTracker,
}

#[tonic::async_trait]
impl CommandsService for Service {
    type HandleStream = Empty<Result<HandleResponse, Status>>;

    async fn invoke(&self, request: Request<InvokeRequest>) -> Result<Response<InvokeResponse>, Status> {
        let context = request::context(request.metadata())?;
        let InvokeRequest { command, timeout_ms } = request.into_inner();
        let timeout = request::timeout(timeout_ms, self.timeout)?;
        let command = request::command(command)?;
        let label = format!("command {} ({})", command.id, command.name);
        let dispatched = self.bus.dispatch(&context, command, timeout).await;
        let outcome = outcome(&label, dispatched.map_err(request::rejected)?)?;
        let response = InvokeResponse { outcome: Some(outcome) };
        // A sender takes every other reason as proof that the command was not delivered.
        let dropped = ErrorReason::Internal;
        let placeholder = InvokeResponse::default();
        Ok(respond(&self.sending, dropped, placeholder, iter([Ok(response)])))
    }

    async fn handle(&self, request: Request<Streaming<HandleRequest>>) -> Result<Response<Self::HandleStream>, Status> {
        let context = request::context(request.metadata())?;
        if self.stopping.borrow().is_some() {
            return Err(node_stopping());
        }
        let inbound = request.extensions().get::<Passed<Inbound>>().and_then(Passed::take);
        let Some(inbound) = inbound else {
            return Err(failed(ErrorReason::Internal, "the server failed"));
        };
        let responses = handle(
            Arc::clone(&self.bus),
            context,
            inbound,
            self.stopping.clone(),
            &self.streams,
        );
        Ok(respond(&self.sending, ErrorReason::LeftUnread, empty(), responses))
    }
}

/// Returns `outcome` as the sender of the command receives it. `command` names the command for people.
fn outcome(command: &str, outcome: Outcome<answer::Outcome>) -> Result<invoke_response::Outcome, Status> {
    use invoke_response::Outcome as Sent;

    let not_run = |reason: not_run::Reason, message| {
        Sent::NotRun(commands::NotRun {
            reason: reason.into(),
            message,
        })
    };
    let unknown = |reason: unknown::Reason, message| {
        Sent::Unknown(commands::Unknown {
            reason: reason.into(),
            message,
        })
    };
    Ok(match outcome {
        Outcome::Answered(answer::Outcome::Done(done)) => Sent::Done(done),
        Outcome::Answered(answer::Outcome::Refused(refused)) => Sent::Refused(refused),
        Outcome::Answered(answer::Outcome::Failed(failed)) => Sent::Failed(failed),
        Outcome::NotRun(NotRun::Stopping) => return Err(node_stopping()),
        Outcome::NotRun(NotRun::NoHandler) => not_run(
            not_run::Reason::NoHandler,
            format!("no handler is available for the {command}"),
        ),
        Outcome::NotRun(NotRun::TooManyWaiting { handler }) => not_run(
            not_run::Reason::TooManyWaiting,
            format!("too many commands wait for the handler {handler}, so it did not receive the {command}"),
        ),
        Outcome::NotRun(NotRun::NoPermitInTime { handler }) => not_run(
            not_run::Reason::NoPermitInTime,
            format!("the handler {handler} could not receive the {command} before the timeout"),
        ),
        Outcome::Unknown(Unknown::HandlerLost { handler }) => unknown(
            unknown::Reason::HandlerLost,
            format!("the handler {handler} disconnected before it answered the {command}"),
        ),
        Outcome::Unknown(Unknown::TimeUp { handler }) => unknown(
            unknown::Reason::TimeUp,
            format!("the handler {handler} did not answer the {command} before the timeout"),
        ),
    })
}

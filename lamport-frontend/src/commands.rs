//! The service for commands.

use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{Empty, iter};
use lamport_eventstore::EventStore;
use lamport_gateway::{Commands, Handler, NotRun, Outcome, Unknown};
use lamport_telemetry::trace;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::task::TaskTracker;
use tonic::{Request, Response, Status, Streaming};

use crate::failure::{invalid, node_stopping};
use crate::handle::{Connected, Say, Session, handle, left_ms};
use crate::proto::commands::commands_service_server::CommandsService;
use crate::proto::commands::handle_request::Kind as Said;
use crate::proto::commands::handle_response::Kind;
use crate::proto::commands::{
    self, Closing, Command, Delivery, HandleRequest, HandleResponse, InvokeRequest, InvokeResponse, Opened, Permits,
    Subscribe, Subscribed, Unsubscribe, Unsubscribed, answer, invoke_response, not_run, unknown,
};
use crate::proto::common::ErrorReason;
use crate::request;
use crate::send::{Sending, respond};
use crate::sent::Sent;

/// The bus with the types of the protocol.
pub(crate) type Bus = Commands<Command, answer::Outcome>;

/// The service `lamport.commands.v1.CommandsService`.
pub(crate) struct Service {
    pub(crate) bus: Arc<Bus>,
    pub(crate) events: Arc<EventStore>,
    pub(crate) sending: Arc<Sending>,
    /// The longest timeout of a command.
    pub(crate) timeout: Duration,
    /// Until when handlers can answer, once the node stops.
    pub(crate) stopping: watch::Receiver<Option<Instant>>,
    /// The calls that a stop waits for.
    pub(crate) running: TaskTracker,
}

#[tonic::async_trait]
impl CommandsService for Service {
    type HandleStream = Empty<Result<HandleResponse, Status>>;

    async fn invoke(&self, request: Request<InvokeRequest>) -> Result<Response<InvokeResponse>, Status> {
        let context = request::context(request.metadata())?;
        let InvokeRequest { command, timeout_ms } = request.into_inner();
        let running = self.running.token();
        let timeout = request::timeout(timeout_ms, self.timeout)?;
        let command = request::command(command)?;
        trace::note("lamport.command", &command.name);
        let named = format!("command {} ({})", command.id, command.name);
        let mut sent = Sent::command(&context, &command.name);
        let dispatched = self.bus.dispatch(&context, command, timeout).await;
        sent.end(dispatched.as_ref().map_or("id_taken", label));
        let outcome = outcome(&named, dispatched.map_err(request::rejected)?)?;
        let response = InvokeResponse { outcome: Some(outcome) };
        // A sender takes every other reason as proof that the command was not delivered.
        let dropped = ErrorReason::Internal;
        let placeholder = InvokeResponse::default();
        // The call is running until the client has read the response.
        let responses = iter([Ok(response)].into_iter().inspect(move |_response| _ = &running));
        Ok(respond(&self.sending, dropped, placeholder, responses))
    }

    async fn handle(&self, request: Request<Streaming<HandleRequest>>) -> Result<Response<Self::HandleStream>, Status> {
        let Self {
            bus,
            events,
            sending,
            stopping,
            running,
            ..
        } = self;
        handle::<Handler<_, _>>(bus, events, request, sending, stopping, running).await
    }
}

impl Connected for Handler<Command, answer::Outcome> {
    type Bus = Bus;
    type Request = HandleRequest;
    type Said = Said;
    type Response = HandleResponse;

    fn connect(bus: &Arc<Bus>, context: &str, name: &str) -> Self {
        bus.connect(context, name)
    }

    fn said(request: HandleRequest) -> Option<Said> {
        request.kind
    }

    fn opens(said: &Said) -> Option<&str> {
        match said {
            Said::Open(open) => Some(&open.handler),
            _ => None,
        }
    }

    fn apply(&self, session: &Session<Self>, said: Said) -> Result<(), Status> {
        match said {
            Said::Open(_) => Err(invalid("a stream is opened once")),
            Said::Subscribe(Subscribe { subscriptions }) => {
                let names = request::subscriptions(subscriptions)?;
                session.confirm(Say::Subscribed, || self.subscribe(names).map_err(request::rejected))
            }
            Said::Unsubscribe(Unsubscribe { names }) => {
                request::unsubscribed(&names)?;
                session.confirm(Say::Unsubscribed, || {
                    self.unsubscribe(names);
                    Ok(())
                })
            }
            Said::Permits(Permits { commands: 0 }) => Err(invalid("`permits` must be at least 1")),
            Said::Permits(Permits { commands }) => self.permit(commands).map_err(request::rejected),
            Said::Answer(answer) => {
                let (delivery, outcome) = request::answer(answer)?;
                self.answer(delivery, outcome).map_err(request::rejected)
            }
        }
    }

    fn try_next(&self) -> Option<HandleResponse> {
        let delivery = self.try_next()?;
        let kind = Some(Kind::Delivery(Delivery {
            id: delivery.number,
            command: Some(delivery.body),
        }));
        Some(HandleResponse { kind })
    }

    fn ready(&self) -> impl Future<Output = ()> + Send {
        self.ready()
    }

    fn settled(&self) -> impl Future<Output = ()> + Send {
        self.settled()
    }

    fn disconnect(&self) {
        self.disconnect();
    }

    fn response(say: Say) -> HandleResponse {
        let kind = Some(match say {
            Say::Opened => Kind::Opened(Opened {}),
            Say::Subscribed => Kind::Subscribed(Subscribed {}),
            Say::Unsubscribed => Kind::Unsubscribed(Unsubscribed {}),
            Say::Closing(until) => Kind::Closing(Closing {
                left_ms: left_ms(until),
            }),
        });
        HandleResponse { kind }
    }
}

/// Returns the name of `outcome` in the metrics.
fn label(outcome: &Outcome<answer::Outcome>) -> &'static str {
    match outcome {
        Outcome::Answered(answer::Outcome::Done(_)) => "done",
        Outcome::Answered(answer::Outcome::Refused(_)) => "refused",
        Outcome::Answered(answer::Outcome::Failed(_)) => "failed",
        Outcome::NotRun(NotRun::Stopping) => "stopping",
        Outcome::NotRun(NotRun::NoHandler) => "no_handler",
        Outcome::NotRun(NotRun::TooManyWaiting { .. }) => "too_many_waiting",
        Outcome::NotRun(NotRun::NoPermitInTime { .. }) => "no_permit_in_time",
        Outcome::Unknown(Unknown::HandlerLost { .. }) => "handler_lost",
        Outcome::Unknown(Unknown::TimeUp { .. }) => "time_up",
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

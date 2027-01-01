//! The service for queries.

use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{Empty, empty, unfold};
use lamport_gateway::{Error, Queries, QueryDelivery, QueryHandler, Reply};
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::task::TaskTracker;
use tonic::{Request, Response, Status, Streaming};

use crate::Passed;
use crate::failure::{failed, invalid, node_stopping};
use crate::handle::{Connected, Say, Session, handle, left_ms};
use crate::proto::common::ErrorReason;
use crate::proto::queries::completed::Outcome as Completion;
use crate::proto::queries::ended::Outcome;
use crate::proto::queries::handle_request::Kind as Said;
use crate::proto::queries::handle_response::Kind;
use crate::proto::queries::queries_service_server::QueriesService;
use crate::proto::queries::{
    self, AskRequest, AskResponse, Cancelled, Closing, Delivery, Ended, HandleRequest, HandleResponse, Opened, Permits,
    Query, QueryResult, Results, Room, Subscribe, Subscribed, Unsubscribe, Unsubscribed, ask_response, not_run,
    unanswered,
};
use crate::receive::Inbound;
use crate::request;
use crate::send::{Sending, respond};

/// The bus with the types of the protocol.
pub(crate) type Bus = Queries<Query, QueryResult, Completion>;

/// The service `lamport.queries.v1.QueriesService`.
pub(crate) struct Service {
    pub(crate) bus: Arc<Bus>,
    pub(crate) sending: Arc<Sending>,
    /// The longest timeout of a query.
    pub(crate) timeout: Duration,
    /// Until when handlers can complete their deliveries, once the node stops.
    pub(crate) stopping: watch::Receiver<Option<Instant>>,
    /// The streams of the handlers.
    pub(crate) streams: TaskTracker,
}

#[tonic::async_trait]
impl QueriesService for Service {
    type AskStream = Empty<Result<AskResponse, Status>>;
    type HandleStream = Empty<Result<HandleResponse, Status>>;

    async fn ask(&self, request: Request<AskRequest>) -> Result<Response<Self::AskStream>, Status> {
        let context = request::context(request.metadata())?;
        let AskRequest { query, timeout_ms } = request.into_inner();
        let timeout = request::timeout(timeout_ms, self.timeout)?;
        let query = request::query(query)?;
        let label = format!("query {} ({})", query.id, query.name);
        let asked = self.bus.ask(&context, query, timeout).map_err(rejected)?;
        // A reply is taken only when HTTP asks for the next bytes, which gives the handler room for another.
        let replies = unfold((asked, label), async |(mut asked, label)| {
            let reply = asked.next().await?;
            Some((response(&label, reply), (asked, label)))
        });
        Ok(respond(
            &self.sending,
            ErrorReason::LeftUnread,
            empty(),
            Box::pin(replies),
        ))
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
        let responses = handle::<QueryHandler<_, _, _>>(
            Arc::clone(&self.bus),
            context,
            inbound,
            self.stopping.clone(),
            &self.streams,
        );
        Ok(respond(&self.sending, ErrorReason::LeftUnread, empty(), responses))
    }
}

impl Connected for QueryHandler<Query, QueryResult, Completion> {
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
            Said::Subscribe(Subscribe { names }) => {
                request::query_names("subscribe", &names)?;
                session.confirm(Say::Subscribed, || self.subscribe(names).map_err(rejected))
            }
            Said::Unsubscribe(Unsubscribe { names }) => {
                request::query_names("unsubscribe", &names)?;
                session.confirm(Say::Unsubscribed, || {
                    self.unsubscribe(names);
                    Ok(())
                })
            }
            Said::Permits(Permits { queries: 0 }) => Err(invalid("`permits` must be at least 1")),
            Said::Permits(Permits { queries }) => self.permit(queries).map_err(rejected),
            Said::Results(results) => {
                let (delivery, results) = request::results(results)?;
                self.respond(delivery, results).map_err(rejected)
            }
            Said::Completed(completed) => {
                let (delivery, size, outcome) = request::completed(completed)?;
                self.complete(delivery, size, outcome).map_err(rejected)
            }
        }
    }

    fn try_next(&self) -> Option<HandleResponse> {
        let kind = Some(match self.try_next()? {
            QueryDelivery::Query { number, room, body } => Kind::Delivery(Delivery {
                id: number,
                query: Some(body),
                room,
            }),
            QueryDelivery::Room { number, results } => Kind::Room(Room {
                delivery_id: number,
                results,
            }),
            QueryDelivery::Cancelled { number } => Kind::Cancelled(Cancelled { delivery_id: number }),
        });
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

/// Returns the status of a request that the bus rejects.
fn rejected(error: Error) -> Status {
    match error {
        Error::IdTaken => failed(ErrorReason::QueryIdTaken, "a query with this identifier is still open"),
        other => request::rejected(other),
    }
}

/// Returns `reply` as the sender of the query receives it. `query` names the query for people.
fn response(query: &str, reply: Reply<QueryResult, Completion>) -> Result<AskResponse, Status> {
    let not_run = |reason: not_run::Reason, message| {
        Outcome::NotRun(queries::NotRun {
            reason: reason.into(),
            message,
        })
    };
    let unanswered = |reason: unanswered::Reason, message| {
        Outcome::Unanswered(queries::Unanswered {
            reason: reason.into(),
            message,
        })
    };
    let outcome = match reply {
        Reply::Result(result) => {
            let results = vec![result];
            let kind = Some(ask_response::Kind::Results(Results { results }));
            return Ok(AskResponse { kind });
        }
        Reply::Completed(Completion::Done(done)) => Outcome::Done(done),
        Reply::Completed(Completion::Refused(refused)) => Outcome::Refused(refused),
        Reply::Completed(Completion::Failed(failed)) => Outcome::Failed(failed),
        Reply::NoHandler => not_run(
            not_run::Reason::NoHandler,
            format!("no handler is available for the {query}"),
        ),
        Reply::TooManyWaiting { handler } => not_run(
            not_run::Reason::TooManyWaiting,
            format!("too many queries wait for the handler {handler}, so it did not receive the {query}"),
        ),
        Reply::NoPermitInTime { handler } => not_run(
            not_run::Reason::NoPermitInTime,
            format!("the handler {handler} could not receive the {query} before the timeout"),
        ),
        Reply::HandlerLost {
            handler,
            delivered: false,
        } => not_run(
            not_run::Reason::HandlerLost,
            format!("the handler {handler} disconnected before it received the {query}"),
        ),
        Reply::HandlerLost {
            handler,
            delivered: true,
        } => unanswered(
            unanswered::Reason::HandlerLost,
            format!("the handler {handler} disconnected before it completed the {query}"),
        ),
        Reply::TimeUp { handler } => unanswered(
            unanswered::Reason::TimeUp,
            format!("the handler {handler} sent nothing more for the {query} before the timeout"),
        ),
        Reply::LeftUnread => {
            return Err(failed(
                ErrorReason::LeftUnread,
                "the client left too many results of the query unread",
            ));
        }
        Reply::Stopping => return Err(node_stopping()),
    };
    let kind = Some(ask_response::Kind::Ended(Ended { outcome: Some(outcome) }));
    Ok(AskResponse { kind })
}

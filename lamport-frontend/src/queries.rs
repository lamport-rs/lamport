//! The service for queries.

use std::sync::Arc;
use std::time::Duration;

use futures_util::stream::{Empty, empty, unfold};
use futures_util::{Stream, StreamExt as _};
use lamport_eventstore::EventStore;
use lamport_gateway::{Asked, Error, Queries, QueryDelivery, QueryHandler, Reply};
use lamport_telemetry::trace;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::task::TaskTracker;
use tonic::{Request, Response, Status, Streaming};

use crate::expiry::Expiry;
use crate::failure::{failed, invalid, node_stopping};
use crate::handle::{Connected, Say, Session, handle, left_ms};
use crate::proto::common::ErrorReason;
use crate::proto::queries::completed::Outcome as Completion;
use crate::proto::queries::ended::Outcome;
use crate::proto::queries::handle_request::Kind as Said;
use crate::proto::queries::handle_response::Kind;
use crate::proto::queries::queries_service_server::QueriesService;
use crate::proto::queries::{
    self, AskRequest, AskResponse, Cancelled, Closing, Current, Delivery, Ended, HandleRequest, HandleResponse,
    LiveQueryEnded, LiveQueryStarted, Opened, Permits, Query, QueryResult, Results, Room, Subscribe, Subscribed,
    Unsubscribe, Unsubscribed, WatchRequest, WatchResponse, ask_response, not_run, unanswered, watch_response,
};
use crate::request;
use crate::send::{Sending, respond};
use crate::sent::Sent;

/// The bus with the types of the protocol.
pub(crate) type Bus = Queries<Query, QueryResult, Completion>;

type Replied = Reply<QueryResult, Completion>;

/// The service `lamport.queries.v1.QueriesService`.
pub(crate) struct Service {
    pub(crate) bus: Arc<Bus>,
    pub(crate) events: Arc<EventStore>,
    pub(crate) sending: Arc<Sending>,
    /// The longest timeout of a query.
    pub(crate) timeout: Duration,
    /// Until when handlers can complete their deliveries, once the node stops.
    pub(crate) stopping: watch::Receiver<Option<Instant>>,
    /// The calls that a stop waits for.
    pub(crate) running: TaskTracker,
}

#[tonic::async_trait]
impl QueriesService for Service {
    type AskStream = Empty<Result<AskResponse, Status>>;
    type WatchStream = Empty<Result<WatchResponse, Status>>;
    type HandleStream = Empty<Result<HandleResponse, Status>>;

    async fn ask(&self, request: Request<AskRequest>) -> Result<Response<Self::AskStream>, Status> {
        let context = request::context(request.metadata())?;
        let expiry = Expiry::of(&request);
        let AskRequest { query, timeout_ms } = request.into_inner();
        let timeout = request::timeout(timeout_ms, self.timeout)?;
        let query = request::query(query)?;
        trace::note("lamport.query", &query.name);
        let label = format!("query {} ({})", query.id, query.name);
        let running = self.running.token();
        let mut sent = Sent::query(&context, &query.name);
        let asked = self.bus.ask(&context, query, timeout);
        let asked = asked.inspect_err(|_| sent.end("id_taken")).map_err(rejected)?;
        // The call is running until the client has read the outcome, which is after the last reply is taken.
        let replies = responses(asked, sent, label, ask_response).inspect(move |_reply| _ = &running);
        let replies = expiry.end(replies);
        Ok(respond(&self.sending, ErrorReason::LeftUnread, empty(), replies))
    }

    async fn watch(&self, request: Request<WatchRequest>) -> Result<Response<Self::WatchStream>, Status> {
        let context = request::context(request.metadata())?;
        let expiry = Expiry::of(&request);
        let WatchRequest { query, timeout_ms } = request.into_inner();
        let timeout = request::timeout(timeout_ms, self.timeout)?;
        let query = request::query(query)?;
        trace::note("lamport.query", &query.name);
        let label = format!("live query {} ({})", query.id, query.name);
        // Not `running`, because a live query has no end that a stop could wait for.
        let mut sent = Sent::query(&context, &query.name);
        let asked = self.bus.watch(&context, query, timeout);
        let asked = asked.inspect_err(|_| sent.end("id_taken")).map_err(rejected)?;
        let replies = expiry.end(responses(asked, sent, label, watch_response));
        Ok(respond(&self.sending, ErrorReason::LeftUnread, empty(), replies))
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
        handle::<QueryHandler<_, _, _>>(bus, events, request, sending, stopping, running).await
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
                let end = match outcome {
                    Completion::Done(_) => Ok(outcome),
                    Completion::Refused(_) | Completion::Failed(_) => Err(outcome),
                };
                self.complete(delivery, size, end).map_err(rejected)
            }
            Said::Update(update) => {
                let (live_query, size, update) = request::update(update)?;
                self.update(live_query, size, update).map_err(rejected)
            }
            Said::UpdatesCompleted(completed) => {
                let (live_query, size, outcome) = request::updates_completed(completed)?;
                self.complete_updates(live_query, size, outcome).map_err(rejected)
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
            QueryDelivery::LiveQueryStarted { number, body } => Kind::LiveQueryStarted(LiveQueryStarted {
                id: number,
                query: Some(body),
            }),
            QueryDelivery::LiveQueryEnded { number } => Kind::LiveQueryEnded(LiveQueryEnded { live_query_id: number }),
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

/// Returns the replies to `asked`, which `sent` measures, each made with `response`. `query` names the query for
/// people.
///
/// A reply is taken only when HTTP asks for the next bytes, which gives the handler room for another result.
fn responses<T: Send + 'static>(
    asked: Asked<Query, QueryResult, Completion>,
    mut sent: Sent,
    query: String,
    response: fn(&str, Replied) -> Result<T, Status>,
) -> impl Stream<Item = Result<T, Status>> + Send + Unpin + 'static {
    sent.has_handler = asked.was_queued();
    Box::pin(unfold(
        (asked, sent, query, response),
        async |(mut asked, mut sent, query, response)| {
            let reply = asked.next().await?;
            measure(&mut sent, &reply);
            Some((response(&query, reply), (asked, sent, query, response)))
        },
    ))
}

/// Records what `reply` says about a query.
fn measure(sent: &mut Sent, reply: &Replied) {
    let outcome = match reply {
        Reply::Result(_) => return,
        Reply::Update(_) => return sent.update(),
        Reply::Current => return sent.is_current(),
        Reply::Completed(Completion::Done(_)) => "done",
        Reply::Completed(Completion::Refused(_)) => "refused",
        Reply::Completed(Completion::Failed(_)) => "failed",
        Reply::NoHandler => "no_handler",
        Reply::TooManyWaiting { .. } => "too_many_waiting",
        Reply::NoPermitInTime { .. } => "no_permit_in_time",
        Reply::HandlerLost { .. } => "handler_lost",
        Reply::TimeUp { .. } => "time_up",
        Reply::LeftUnread => "left_unread",
        Reply::Stopping => "stopping",
    };
    sent.end(outcome);
}

fn ask_response(query: &str, reply: Replied) -> Result<AskResponse, Status> {
    let kind = Some(match reply {
        Reply::Result(result) => ask_response::Kind::Results(Results { results: vec![result] }),
        end => ask_response::Kind::Ended(ended(query, end)?),
    });
    Ok(AskResponse { kind })
}

fn watch_response(query: &str, reply: Replied) -> Result<WatchResponse, Status> {
    let kind = Some(match reply {
        Reply::Result(result) => watch_response::Kind::Results(Results { results: vec![result] }),
        Reply::Current => watch_response::Kind::Current(Current {}),
        Reply::Update(update) => watch_response::Kind::Update(update),
        end => watch_response::Kind::Ended(ended(query, end)?),
    });
    Ok(WatchResponse { kind })
}

/// Returns the end of a query as its sender receives it.
fn ended(query: &str, end: Replied) -> Result<Ended, Status> {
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
    let outcome = match end {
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
        Reply::Result(_) | Reply::Current | Reply::Update(_) => {
            return Err(failed(ErrorReason::Internal, "the query has no end"));
        }
        Reply::LeftUnread => {
            return Err(failed(
                ErrorReason::LeftUnread,
                "the client left too many results or updates unread",
            ));
        }
        Reply::Stopping => return Err(node_stopping()),
    };
    Ok(Ended { outcome: Some(outcome) })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use lamport_gateway::{Commands, Limits, QueryLimits};

    use super::{Bus, Query, Sent, ask_response, responses};

    /// A client can leave before the answer that there is no handler, and use another name each time.
    #[tokio::test]
    async fn a_cancelled_query_shows_its_name_only_if_it_has_a_handler() {
        let metrics = lamport_telemetry::prometheus();
        let commands = Commands::<(), ()>::new(Limits::default());
        let bus = Arc::new(Bus::new(QueryLimits::default(), commands.queued_bytes()));
        let handler = bus.connect("c", "one");
        handler.subscribe(["Known".to_owned()]).unwrap();
        for name in ["Known", "Invented"] {
            let query = lamport_gateway::Query {
                id: name.to_owned(),
                name: name.to_owned(),
                priority: 0,
                size: 0,
                body: Query::default(),
            };
            let sent = Sent::query("c", name);
            let asked = bus.ask("c", query, Duration::from_secs(1)).unwrap();
            drop(responses(asked, sent, String::new(), ask_response));
        }
        let metrics = lamport_telemetry::render(&metrics);
        for (context, name) in [("c", "Known"), ("unknown", "unknown")] {
            let series =
                format!("lamport_queries_total{{context=\"{context}\",name=\"{name}\",outcome=\"cancelled\"}} 1");
            assert!(metrics.contains(&series), "{series}: {metrics}");
        }
        assert!(!metrics.contains("Invented"), "{metrics}");
    }
}

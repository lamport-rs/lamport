//! The service for events.

use std::sync::Arc;

use futures_util::stream::{Empty, StreamExt as _, empty, iter, try_unfold};
use lamport_eventstore::EventStore;
use prost::Message;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TaskTrackerToken;
use tonic::{Request, Response, Status};

use crate::append::{self, EventLimits};
use crate::failure::{failed, invalid, node_stopping, storage};
use crate::follow::Follow;
use crate::proto::common::ErrorReason;
use crate::proto::events::events_service_server::EventsService;
use crate::proto::events::find_request::Of;
use crate::proto::events::{
    AppendRequest, AppendResponse, FindRequest, FindResponse, FollowRequest, FollowResponse, ReadRequest, ReadResponse,
};
use crate::read::Read;
use crate::receive::Inbound;
use crate::request;
use crate::send::{Sending, respond, respond_in_batches};

/// The service `lamport.events.v1.EventsService`.
pub(crate) struct Service {
    pub(crate) events: Arc<EventStore>,
    pub(crate) sending: Arc<Sending>,
    pub(crate) limits: EventLimits,
    /// The calls that a stop waits for.
    pub(crate) running: TaskTracker,
    /// Cancelled when a stop has waited for them, which ends the followers.
    pub(crate) ended: CancellationToken,
}

impl Service {
    /// Returns the only response of a call, which is running until the client has read it.
    fn respond<T: Message + Default + 'static>(&self, response: T, running: TaskTrackerToken) -> Response<T> {
        let responses = iter([Ok(response)].into_iter().inspect(move |_response| _ = &running));
        respond(&self.sending, ErrorReason::Internal, T::default(), responses)
    }
}

#[tonic::async_trait]
impl EventsService for Service {
    type ReadStream = Empty<Result<ReadResponse, Status>>;
    type FollowStream = Empty<Result<FollowResponse, Status>>;

    /// The message of `request` is a placeholder. The append is passed on beside it, see [`crate::receive`].
    async fn append(&self, request: Request<AppendRequest>) -> Result<Response<AppendResponse>, Status> {
        let context = request::context(request.metadata())?;
        let encoded = Inbound::of(&request)?.first().await?;
        let running = self.running.token();
        let append = append::decode(&encoded, &self.limits)?;
        // The append can wait for the database, and has a copy of everything.
        drop(encoded);
        let outcome = append::append(&self.events, &context, append).await?;
        Ok(self.respond(AppendResponse { outcome: Some(outcome) }, running))
    }

    async fn read(&self, request: Request<ReadRequest>) -> Result<Response<Self::ReadStream>, Status> {
        let context = request::context(request.metadata())?;
        let running = self.running.token();
        let mut read = Read::new(context, request.into_inner(), &self.limits)?;
        let page = read.page(self.events.store()).await.map_err(storage)?;
        let first = read.responses(page)?;
        let events = Arc::clone(&self.events);
        let rest = try_unfold(read, move |read| next_page(Arc::clone(&events), read));
        // The call is running until the client has read the last response.
        let pages = iter([Ok(first)]).chain(rest).inspect(move |_page| _ = &running);
        let pages = Box::pin(pages);
        Ok(respond_in_batches(
            &self.sending,
            ErrorReason::LeftUnread,
            empty(),
            pages,
        ))
    }

    /// A stop of the node doesn't wait for this call, which never ends by itself. So it takes no token of the running
    /// calls.
    async fn follow(&self, request: Request<FollowRequest>) -> Result<Response<Self::FollowStream>, Status> {
        let context = request::context(request.metadata())?;
        let mut follow = Follow::new(context, request.into_inner(), &self.limits, &self.events)?;
        let page = follow.page(&self.events).await.map_err(storage)?;
        let first = follow.responses(page)?;
        let (events, ended) = (Arc::clone(&self.events), self.ended.clone());
        let rest = try_unfold(follow, move |follow| {
            let (events, ended) = (Arc::clone(&events), ended.clone());
            async move {
                tokio::select! {
                    biased;
                    () = ended.cancelled() => Err(node_stopping()),
                    next = next_events(events, follow) => next.map(Some),
                }
            }
        });
        let pages = Box::pin(iter([Ok(first)]).chain(rest));
        Ok(respond_in_batches(
            &self.sending,
            ErrorReason::LeftUnread,
            empty(),
            pages,
        ))
    }

    async fn find(&self, request: Request<FindRequest>) -> Result<Response<FindResponse>, Status> {
        let context = request::context(request.metadata())?;
        let running = self.running.token();
        let store = self.events.store();
        let position = match request.into_inner().of {
            Some(Of::Head(_)) => store.head(&context).await,
            Some(Of::TimeMs(time)) => store.position_at(&context, time).await,
            None => return Err(invalid("`of` is missing")),
        };
        let position = position.map_err(storage)?;
        Ok(self.respond(FindResponse { position }, running))
    }
}

/// Returns the responses with the next page of `read`, unless it has ended.
async fn next_page(events: Arc<EventStore>, read: Read) -> Result<Option<(Vec<ReadResponse>, Read)>, Status> {
    if read.ended {
        return Ok(None);
    }
    // The first poll only ends the piece that is being sent. The next one follows once the client has received it.
    tokio::task::yield_now().await;
    let (page, mut read) = apart(async move { (read.page(events.store()).await, read) }).await?;
    let responses = read.responses(page.map_err(storage)?)?;
    Ok(Some((responses, read)))
}

/// Waits for the next page of `follow`, and returns the responses with it.
async fn next_events(events: Arc<EventStore>, mut follow: Follow) -> Result<(Vec<FollowResponse>, Follow), Status> {
    // As for a read.
    tokio::task::yield_now().await;
    follow.ready().await;
    let (page, mut follow) = apart(async move { (follow.page(&events).await, follow) }).await?;
    let responses = follow.responses(page.map_err(storage)?)?;
    Ok((responses, follow))
}

/// Reads a page in a task of its own. The stream of a response is polled only while the client has room, and would keep a
/// connection to the database otherwise.
async fn apart<T: Send + 'static>(page: impl Future<Output = T> + Send + 'static) -> Result<T, Status> {
    let read = tokio::spawn(page).await;
    read.map_err(|_panicked| failed(ErrorReason::Internal, "the server failed"))
}

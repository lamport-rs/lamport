//! The service for events.

use std::sync::Arc;

use futures_util::stream::{Empty, StreamExt as _, empty, iter, try_unfold};
use lamport_eventstore::EventStore;
use prost::Message;
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TaskTrackerToken;
use tonic::{Request, Response, Status};

use crate::append::{self, EventLimits};
use crate::failure::{failed, invalid, storage};
use crate::proto::common::ErrorReason;
use crate::proto::events::events_service_server::EventsService;
use crate::proto::events::find_request::Of;
use crate::proto::events::{AppendRequest, AppendResponse, FindRequest, FindResponse, ReadRequest, ReadResponse};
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
    // In a task of its own. This future is polled only while the client has room, and would keep a connection to the
    // database otherwise.
    let task = tokio::spawn(async move {
        let page = read.page(events.store()).await;
        (page, read)
    });
    let (page, mut read) = task
        .await
        .map_err(|_panicked| failed(ErrorReason::Internal, "the server failed"))?;
    let responses = read.responses(page.map_err(storage)?)?;
    Ok(Some((responses, read)))
}

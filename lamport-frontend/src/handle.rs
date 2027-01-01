//! The stream of a handler, of commands or of queries.
//!
//! One task reads what the client sends. What the server sends is made only when HTTP asks for the next
//! bytes, so a call stays in its queue until the stream has room. The two share a [`Session`].

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use futures_util::Stream;
use futures_util::stream::{Empty, empty, unfold};
use lamport_eventstore::{EventStore, Watch};
use prost::{Message, Name};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;
use tokio_util::task::{AbortOnDropHandle, TaskTracker};
use tonic::{Request, Response, Status, Streaming};

use crate::Passed;
use crate::failure::{failed, invalid, node_stopping, storage, with_reason};
use crate::proto::common::ErrorReason;
use crate::receive::Inbound;
use crate::request;
use crate::send::{Sending, respond};

/// A handler that is connected to a bus, and how its messages are written in the protocol.
pub(crate) trait Connected: Sized + Send + Sync + 'static {
    type Bus: Send + Sync + 'static;
    type Request: Message + Name + Default + 'static;
    /// What a request says.
    type Said: Send;
    type Response: Message + 'static;

    fn connect(bus: &Arc<Self::Bus>, context: &str, name: &str) -> Self;

    fn said(request: Self::Request) -> Option<Self::Said>;

    /// Returns the name of the handler if this opens the stream.
    fn opens(said: &Self::Said) -> Option<&str>;

    /// Does what a message after the first one asks for.
    fn apply(&self, session: &Session<Self>, said: Self::Said) -> Result<(), Status>;

    /// Returns what the bus has for the handler, if there is anything.
    fn try_next(&self) -> Option<Self::Response>;

    /// Waits until it is worth another try.
    fn ready(&self) -> impl Future<Output = ()> + Send;

    /// Waits until the handler has finished what it received.
    fn settled(&self) -> impl Future<Output = ()> + Send;

    fn disconnect(&self);

    fn response(say: Say) -> Self::Response;
}

/// The response to a stream that is opened. Its messages pass the gRPC library, as [`respond`] does it.
type Accepted<H> = Response<Empty<Result<<H as Connected>::Response, Status>>>;

/// The messages of the server.
type Responses<H> = Pin<Box<dyn Stream<Item = Result<<H as Connected>::Response, Status>> + Send>>;

/// Number of confirmations that can wait for a client to read them.
const MAX_UNREAD: usize = 100;

/// Serves the handler that sends `request`, until the context is deleted at the latest. `running` has one task for
/// each stream until it ends.
///
/// # Errors
///
/// Returns the status of a stream that isn't opened.
pub(crate) async fn handle<H: Connected>(
    bus: &Arc<H::Bus>,
    events: &EventStore,
    request: Request<Streaming<H::Request>>,
    sending: &Arc<Sending>,
    stopping: &watch::Receiver<Option<Instant>>,
    running: &TaskTracker,
) -> Result<Accepted<H>, Status> {
    let context = request::context(request.metadata())?;
    let mut stopping = stopping.clone();
    let watched = tokio::select! {
        biased;
        // Without a sender the server is gone, which is a stop as well. A stop doesn't wait for the database.
        _ = stopping.wait_for(Option::is_some) => return Err(node_stopping()),
        watched = events.watch(&context) => watched.map_err(storage)?,
    };
    let Some(watched) = watched else {
        return Err(failed(ErrorReason::ContextMissing, "the context doesn't exist"));
    };
    let inbound = request.extensions().get::<Passed<Inbound>>().and_then(Passed::take);
    let Some(inbound) = inbound else {
        return Err(failed(ErrorReason::Internal, "the server failed"));
    };
    let bus = Arc::clone(bus);
    let session = Arc::new(Session::<H>::default());
    let ending = Ending(Arc::clone(&session));
    // If the client is gone, gRPC drops the responses, which stops the task.
    let task = AbortOnDropHandle::new(running.spawn(async move {
        let end = receive(&ending.0, &bus, &context, watched, inbound, stopping).await;
        ending.0.end(end.err());
    }));
    let responses: Responses<H> = Box::pin(unfold((session, task), async |(session, task)| {
        let response = session.next().await?;
        Some((response, (session, task)))
    }));
    Ok(respond(sending, ErrorReason::LeftUnread, empty(), responses))
}

/// Ends the session if its task ends without doing so, as after a panic.
struct Ending<H: Connected>(Arc<Session<H>>);

impl<H: Connected> Drop for Ending<H> {
    fn drop(&mut self) {
        self.0.end(Some(failed(ErrorReason::Internal, "the server failed")));
    }
}

/// Reads the messages of a handler until its stream ends.
///
/// # Errors
///
/// Returns the status that the stream ends with, if not `OK`.
async fn receive<H: Connected>(
    session: &Session<H>,
    bus: &Arc<H::Bus>,
    context: &str,
    mut watched: Watch,
    mut inbound: Inbound,
    mut stopping: watch::Receiver<Option<Instant>>,
) -> Result<(), Status> {
    let mut handler: Option<Arc<H>> = None;
    let mut stopped = false;
    // Kept across messages, because each new wait looks at every delivery without an answer.
    let mut finished: Pin<Box<dyn Future<Output = ()> + Send>> = Box::pin(std::future::pending());
    loop {
        tokio::select! {
            message = inbound.next() => {
                let Some(request) = message.map_err(with_reason)? else {
                    return Ok(());
                };
                let said = H::said(request).ok_or_else(|| invalid("the `kind` of a message is missing"))?;
                match (&handler, H::opens(&said)) {
                    (Some(handler), _) => handler.apply(session, said)?,
                    (None, Some(name)) => {
                        request::handler_name(name)?;
                        handler = Some(session.open(H::connect(bus, context, name)));
                    }
                    (None, None) => return Err(invalid("the first message must be `open`")),
                }
            }
            stop = stopping.wait_for(Option::is_some), if !stopped => {
                // Without a sender the server is gone, which is a stop as well.
                let until = stop.ok().and_then(|stop| *stop).unwrap_or_else(Instant::now);
                stopped = true;
                let Some(handler) = handler.clone() else {
                    return Err(node_stopping());
                };
                session.say(Say::Closing(until));
                finished = Box::pin(async move {
                    // The stream ends in both cases.
                    let _in_time = tokio::time::timeout_at(until, handler.settled()).await;
                });
            }
            () = watched.deleted() => {
                return Err(failed(ErrorReason::ContextMissing, "the context was deleted"));
            }
            () = &mut finished => return Err(node_stopping()),
        }
    }
}

/// What the two directions of a stream share.
pub(crate) struct Session<H> {
    state: Mutex<State<H>>,
    /// Wakes the responses after a change of the state.
    changed: Notify,
}

struct State<H> {
    /// Absent before `Open` and after the end.
    handler: Option<Arc<H>>,
    /// What the client is told before what the bus has for it.
    unsaid: VecDeque<Say>,
    end: Option<End>,
}

/// The end of a stream. The status is taken when it is sent, and absent for `OK`.
struct End(Option<Status>);

/// A message that is about the stream itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Say {
    Opened,
    Subscribed,
    Unsubscribed,
    /// With the time at which the node stops waiting. How long that is depends on when this is sent.
    Closing(Instant),
}

impl Say {
    fn is_confirmation(self) -> bool {
        matches!(self, Self::Subscribed | Self::Unsubscribed)
    }
}

/// Returns the time until `until`, in milliseconds.
pub(crate) fn left_ms(until: Instant) -> u64 {
    let left = until.saturating_duration_since(Instant::now());
    u64::try_from(left.as_millis()).unwrap_or(u64::MAX)
}

impl<H> Default for Session<H> {
    fn default() -> Self {
        let state = State {
            handler: None,
            unsaid: VecDeque::new(),
            end: None,
        };
        Self {
            state: Mutex::new(state),
            changed: Notify::new(),
        }
    }
}

impl<H: Connected> Session<H> {
    fn state(&self) -> MutexGuard<'_, State<H>> {
        // No code under the lock panics halfway through a change.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn open(&self, handler: H) -> Arc<H> {
        let handler = Arc::new(handler);
        self.state().handler = Some(Arc::clone(&handler));
        self.say(Say::Opened);
        handler
    }

    fn say(&self, say: Say) {
        self.state().unsaid.push_back(say);
        self.changed.notify_one();
    }

    /// Makes `change` and confirms it with `say`.
    ///
    /// Nothing is taken from the bus in between, so the confirmation comes before the first call of a new
    /// subscription, and after what was delivered before the change.
    pub(crate) fn confirm(&self, say: Say, change: impl FnOnce() -> Result<(), Status>) -> Result<(), Status> {
        let mut state = self.state();
        let unread = state.unsaid.iter().filter(|say| say.is_confirmation()).count();
        if unread >= MAX_UNREAD {
            return Err(failed(
                ErrorReason::LeftUnread,
                format!("the client left {MAX_UNREAD} confirmations unread"),
            ));
        }
        change()?;
        state.unsaid.push_back(say);
        drop(state);
        self.changed.notify_one();
        Ok(())
    }

    /// Ends the stream with `status`, or with `OK` without one. The first end counts.
    fn end(&self, status: Option<Status>) {
        let mut state = self.state();
        if state.end.is_some() {
            return;
        }
        state.end = Some(End(status));
        let handler = state.handler.take();
        drop(state);
        if let Some(handler) = handler {
            handler.disconnect();
        }
        self.changed.notify_one();
    }

    /// Returns the next message of the server, or none after the last one.
    async fn next(&self) -> Option<Result<H::Response, Status>> {
        let mut looked = false;
        loop {
            let handler = {
                let mut state = self.state();
                if let Some(say) = state.unsaid.pop_front() {
                    return Some(Ok(H::response(say)));
                }
                if let Some(End(status)) = &mut state.end {
                    return status.take().map(Err);
                }
                if let Some(response) = state.handler.as_ref().and_then(|handler| handler.try_next()) {
                    return Some(Ok(response));
                }
                state.handler.clone()
            };
            // The body looks for another message to send together with the last one. That isn't a wait, so the
            // first look ends here. The body polls again only once everything has left for the client.
            if !looked {
                looked = true;
                tokio::task::yield_now().await;
                continue;
            }
            match handler {
                None => self.changed.notified().await,
                Some(handler) => tokio::select! {
                    () = self.changed.notified() => {}
                    () = handler.ready() => {}
                },
            }
        }
    }
}

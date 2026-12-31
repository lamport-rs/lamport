//! The stream of a handler.
//!
//! One task reads what the client sends. What the server sends is made only when gRPC asks for the next
//! message, so a command stays in its queue until the stream has room. The two share a [`Session`].

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use futures_util::Stream;
use futures_util::stream::unfold;
use lamport_gateway::{Commands, Handler};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;
use tokio_util::task::{AbortOnDropHandle, TaskTracker};
use tonic::{Status, Streaming};

use crate::failure::{failed, invalid, node_stopping, with_reason};
use crate::proto::commands::handle_request::Kind as Received;
use crate::proto::commands::handle_response::Kind;
use crate::proto::commands::{
    Closing, Command, Delivery, HandleRequest, HandleResponse, Open, Opened, Permits, Subscribe, Subscribed,
    Unsubscribe, Unsubscribed, answer,
};
use crate::proto::common::ErrorReason;
use crate::request;

/// The bus with the types of the protocol.
pub(crate) type Bus = Commands<Command, answer::Outcome>;

type Connected = Handler<Command, answer::Outcome>;

/// The messages of the server.
pub(crate) type Responses = Pin<Box<dyn Stream<Item = Result<HandleResponse, Status>> + Send>>;

/// Number of confirmations that can wait for a client to read them.
const MAX_UNREAD: usize = 100;

/// Serves the handler that sends `inbound`. `tasks` has one task for each stream until it ends.
pub(crate) fn handle(
    bus: Arc<Bus>,
    context: String,
    inbound: Streaming<HandleRequest>,
    stopping: watch::Receiver<Option<Instant>>,
    tasks: &TaskTracker,
) -> Responses {
    let session = Arc::new(Session::default());
    let ending = Ending(Arc::clone(&session));
    // If the client is gone, gRPC drops the responses, which stops the task.
    let task = AbortOnDropHandle::new(tasks.spawn(async move {
        let end = receive(&ending.0, &bus, &context, inbound, stopping).await;
        ending.0.end(end.err());
    }));
    Box::pin(unfold((session, task), async |(session, task)| {
        let response = session.next().await?;
        Some((response, (session, task)))
    }))
}

/// Ends the session if its task ends without doing so, as after a panic.
struct Ending(Arc<Session>);

impl Drop for Ending {
    fn drop(&mut self) {
        self.0.end(Some(failed(ErrorReason::Internal, "the server failed")));
    }
}

/// Reads the messages of a handler until its stream ends.
///
/// # Errors
///
/// Returns the status that the stream ends with, if not `OK`.
async fn receive(
    session: &Session,
    bus: &Arc<Bus>,
    context: &str,
    mut inbound: Streaming<HandleRequest>,
    mut stopping: watch::Receiver<Option<Instant>>,
) -> Result<(), Status> {
    let mut handler: Option<Arc<Connected>> = None;
    let mut until: Option<Instant> = None;
    loop {
        tokio::select! {
            message = inbound.message() => match message.map_err(with_reason)? {
                None => return Ok(()),
                Some(HandleRequest { kind: None }) => return Err(invalid("the `kind` of a message is missing")),
                Some(HandleRequest { kind: Some(kind) }) => match (&handler, kind) {
                    (Some(handler), kind) => session.apply(handler, kind)?,
                    (None, Received::Open(Open { handler: name })) => {
                        request::handler_name(&name)?;
                        handler = Some(session.open(bus.connect(context, &name)));
                    }
                    (None, _) => return Err(invalid("the first message must be `open`")),
                },
            },
            stop = stopping.wait_for(Option::is_some), if until.is_none() => {
                // Without a sender the server is gone, which is a stop as well.
                let stop = stop.ok().and_then(|stop| *stop).unwrap_or_else(Instant::now);
                until = Some(stop);
                if handler.is_none() {
                    return Err(node_stopping());
                }
                session.say(Say::Closing(stop));
            }
            () = settled(handler.as_deref()), if until.is_some() => return Err(node_stopping()),
            () = passed(until) => return Err(node_stopping()),
        }
    }
}

async fn settled(handler: Option<&Connected>) {
    if let Some(handler) = handler {
        handler.settled().await;
    }
}

/// Waits until `until`, or forever without a time.
async fn passed(until: Option<Instant>) {
    match until {
        Some(until) => tokio::time::sleep_until(until).await,
        None => std::future::pending().await,
    }
}

/// What the two directions of a stream share.
#[derive(Default)]
struct Session {
    state: Mutex<State>,
    /// Wakes the responses after a change of the state.
    changed: Notify,
}

#[derive(Default)]
struct State {
    /// Absent before `Open` and after the end.
    handler: Option<Arc<Connected>>,
    /// What the client is told before the next command.
    unsaid: VecDeque<Say>,
    end: Option<End>,
}

/// The end of a stream. The status is taken when it is sent, and absent for `OK`.
struct End(Option<Status>);

/// A message without a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Say {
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

    fn kind(self) -> Kind {
        match self {
            Self::Opened => Kind::Opened(Opened {}),
            Self::Subscribed => Kind::Subscribed(Subscribed {}),
            Self::Unsubscribed => Kind::Unsubscribed(Unsubscribed {}),
            Self::Closing(until) => {
                let left = until.saturating_duration_since(Instant::now());
                Kind::Closing(Closing { left_ms: millis(left) })
            }
        }
    }
}

fn millis(time: Duration) -> u64 {
    u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
}

impl Session {
    fn state(&self) -> MutexGuard<'_, State> {
        // No code under the lock panics halfway through a change.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn open(&self, handler: Connected) -> Arc<Connected> {
        let handler = Arc::new(handler);
        self.state().handler = Some(Arc::clone(&handler));
        self.say(Say::Opened);
        handler
    }

    fn say(&self, say: Say) {
        self.state().unsaid.push_back(say);
        self.changed.notify_one();
    }

    /// Does what the message `kind` asks for.
    fn apply(&self, handler: &Connected, kind: Received) -> Result<(), Status> {
        match kind {
            Received::Open(_) => Err(invalid("a stream is opened once")),
            Received::Subscribe(Subscribe { subscriptions }) => {
                let names = request::subscriptions(subscriptions)?;
                self.confirm(Say::Subscribed, || handler.subscribe(names).map_err(request::rejected))
            }
            Received::Unsubscribe(Unsubscribe { names }) => {
                request::unsubscribed(&names)?;
                self.confirm(Say::Unsubscribed, || {
                    handler.unsubscribe(names);
                    Ok(())
                })
            }
            Received::Permits(Permits { commands: 0 }) => Err(invalid("`permits` must be at least 1")),
            Received::Permits(Permits { commands }) => handler.permit(commands).map_err(request::rejected),
            Received::Answer(answer) => {
                let (delivery, outcome) = request::answer(answer)?;
                handler.answer(delivery, outcome).map_err(request::rejected)
            }
        }
    }

    /// Makes `change` and confirms it with `say`.
    ///
    /// No command is taken from the bus in between, so the confirmation comes before the first command of
    /// a new subscription, and after the last one of an old subscription.
    fn confirm(&self, say: Say, change: impl FnOnce() -> Result<(), Status>) -> Result<(), Status> {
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
    async fn next(&self) -> Option<Result<HandleResponse, Status>> {
        let response = |kind| HandleResponse { kind: Some(kind) };
        loop {
            let handler = {
                let mut state = self.state();
                if let Some(say) = state.unsaid.pop_front() {
                    return Some(Ok(response(say.kind())));
                }
                if let Some(End(status)) = &mut state.end {
                    return status.take().map(Err);
                }
                if let Some(delivery) = state.handler.as_ref().and_then(|handler| handler.try_next()) {
                    return Some(Ok(response(Kind::Delivery(Delivery {
                        id: delivery.number,
                        command: Some(delivery.body),
                    }))));
                }
                state.handler.clone()
            };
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

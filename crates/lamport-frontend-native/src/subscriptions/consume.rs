//! Consuming a subscription: what a consumer sends and is sent, between the wire and
//! [`lamport_eventstore::delivery`], which decides everything about it.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use lamport_eventstore::EventStore;
use lamport_eventstore::delivery::{self, Asked, Consumer, End, Reason, Said, Source};
use lamport_persistence::CLOSE_TIMEOUT;
use prost::Message as _;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;
use tokio_stream::Stream;
use tonic::{Code, Status, Streaming};
use tracing::Instrument as _;

use super::settings::{Settings, version};
use super::{check_name, stored};
use crate::event::shown_event;
use crate::proto::consumer_message::Kind as Sent;
use crate::proto::subscription_message::Kind;
use crate::proto::{
    Closed, Confirm, Confirmed, ConsumerMessage, Delivery, Ended, Failed, Granted, Open, Opened, Release, Revoking,
    SubscriptionMessage, closed, ended,
};
use crate::read::replies;
use crate::status;

/// What is kept for a consumer that has not taken it: a page of events at the most, beside the
/// one that is being sent.
const BUFFER: usize = 1;

/// The least a client takes of what is under way to it, in bytes a millisecond: 1 Mbit/s. One
/// that is this slow is not taken for one that takes nothing.
const SLOWEST: usize = 128;

/// The most bytes of a failure that are kept.
const LONGEST_FAILURE: usize = 8 * 1024;

/// How the stream of a consumer ends, if not simply by ending.
type Last = Option<Result<closed::Reason, Status>>;

/// Serves the consumer that sends `inbound`, whose first message says what it opens.
///
/// The client hears that the call was accepted at once, whenever it sends that message.
pub(crate) fn consume(store: Arc<EventStore>, context: String, inbound: Streaming<ConsumerMessage>) -> Messages {
    let (sender, said) = mpsc::channel(BUFFER);
    let (ended, last) = oneshot::channel();
    let (taking, taken) = watch::channel(None);
    let served = async move {
        // Nobody is there to hear it if the client left.
        let _ignored = ended.send(serve(store, context, Requests(inbound), sender, taken).await);
    };
    tokio::spawn(served.in_current_span());
    Messages {
        said,
        ready: VecDeque::new(),
        last: Some(last),
        taking,
        given: 0,
        asked: true,
    }
}

/// Serves a consumer from its first message on, and returns how its stream is to end.
async fn serve(
    store: Arc<EventStore>,
    context: String,
    mut inbound: Requests,
    said: mpsc::Sender<Said>,
    taking: watch::Receiver<Option<Instant>>,
) -> Last {
    let open = match inbound.0.message().await {
        Ok(Some(ConsumerMessage {
            kind: Some(Sent::Open(open)),
        })) => open,
        Ok(Some(_)) => return Some(Err(Status::invalid_argument("the first message has to be `open`"))),
        Ok(None) => return None,
        Err(failure) => return Some(Err(fault_of_client(failure))),
    };
    let consumer = match opened(&store, context, open).await {
        Ok(Ok(consumer)) => consumer,
        Ok(Err(reason)) => return Some(Ok(reason)),
        Err(refusal) => return Some(Err(refusal)),
    };
    match delivery::consume(store, consumer, inbound, said, taking).await {
        End::Left => None,
        End::Changed => Some(Ok(closed::Reason::Changed)),
        End::Deleted => Some(Ok(closed::Reason::Deleted)),
        End::Stuck => Some(Err(Status::resource_exhausted(
            "the consumer took nothing for too long, so its segments went to others",
        ))),
        End::Lost => Some(Err(Status::unavailable(
            "the server did not reach its database for a while; open the subscription again",
        ))),
        End::Stopping => Some(Err(Status::unavailable(
            "the server stops; open the subscription again, on any node",
        ))),
        End::Misuse(misuse) => Some(Err(Status::invalid_argument(misuse.to_string()))),
        End::Broken(refusal) => Some(Err(refusal)),
        End::Failed(error) => Some(Err(status(error))),
    }
}

/// Returns the consumer that `open` describes, or why there is nothing for it.
///
/// # Errors
///
/// Returns the refusal of a message that makes no sense, and the failure to look.
async fn opened(store: &EventStore, context: String, open: Open) -> Result<Result<Consumer, closed::Reason>, Status> {
    let Open {
        name,
        version: opened,
        consumer,
        window,
        tags,
    } = open;
    check_name(&name)?;
    check_name(&consumer)?;
    if opened.is_empty() {
        return Err(Status::invalid_argument(
            "a consumer has to say which `version` it opens",
        ));
    }
    let window = usize::try_from(window).unwrap_or(0);
    if window == 0 {
        return Err(Status::invalid_argument("a consumer needs a `window` of 1 or more"));
    }
    let Some(stored) = stored(store.store(), &context, &name).await? else {
        return Ok(Err(closed::Reason::Missing));
    };
    if version(&stored.selection) != opened {
        return Ok(Err(closed::Reason::Changed));
    }
    let (criteria, order) = Settings::stored(&stored.selection)?.into_parts();
    Ok(Ok(Consumer {
        context,
        subscription: name,
        name: consumer,
        selection: stored.selection,
        criteria,
        order,
        window,
        tags,
    }))
}

/// What a consumer sends after its first message.
struct Requests(Streaming<ConsumerMessage>);

impl Stream for Requests {
    type Item = Result<Asked, Status>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.0)
            .poll_next(cx)
            .map(|message| message.map(|message| message.map_err(fault_of_client).and_then(asked)))
    }
}

/// Returns what a message asks for.
fn asked(message: ConsumerMessage) -> Result<Asked, Status> {
    match message.kind {
        Some(Sent::Confirm(Confirm { grant, next })) => next
            .map(|next| Asked::Confirm { grant, next })
            .ok_or_else(|| Status::invalid_argument("a confirmation needs a `next`")),
        Some(Sent::Failed(Failed { grant, failure })) => Ok(Asked::Failed {
            grant,
            failure: kept(&failure),
        }),
        Some(Sent::Release(Release { grant })) => Ok(Asked::Release { grant }),
        Some(Sent::Open(_)) => Err(Status::invalid_argument("a stream opens one subscription, once")),
        None => Err(Status::invalid_argument("a message is of no kind this server knows")),
    }
}

/// Returns as much of a failure as is kept. The database takes no null character in a text.
fn kept(failure: &str) -> String {
    let end = failure.floor_char_boundary(LONGEST_FAILURE);
    failure[..end].replace('\0', " ")
}

/// Returns the refusal of a message that could not be received. The transport calls one that it
/// cannot decode a fault of the server, and one that is too large beyond the range.
fn fault_of_client(failure: Status) -> Status {
    match failure.code() {
        Code::Internal => Status::invalid_argument(failure.message()),
        Code::OutOfRange => Status::resource_exhausted(failure.message()),
        _ => failure,
    }
}

/// What a consumer is sent.
pub(crate) struct Messages {
    said: mpsc::Receiver<Said>,
    /// What was said and is not sent yet: a page of events may take several messages.
    ready: VecDeque<Result<SubscriptionMessage, Status>>,
    /// How the stream ends, once nothing more is said.
    last: Option<oneshot::Receiver<Last>>,
    /// By when the client is to have taken what the transport was given. Nothing if it waits.
    ///
    /// The transport takes a message whole once there is room for its first byte, so this tells
    /// of a client only when a second one waits. Until then nothing more is there for it, and a
    /// consumer may keep what it has for as long as it likes.
    taking: watch::Sender<Option<Instant>>,
    /// Bytes of the last message, and whether the transport asked for another since. It has not
    /// sent the last one yet when it first does: it collects small ones, and asks until there is
    /// none. It asks again only once there is room for more on the way to the client.
    given: usize,
    asked: bool,
}

impl Stream for Messages {
    type Item = Result<SubscriptionMessage, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let next = this.next(cx);
        match &next {
            Poll::Ready(Some(message)) => {
                let bytes = message.as_ref().map_or(0, SubscriptionMessage::encoded_len);
                // The one before may still be under way as well.
                let sending = u64::try_from((this.given + bytes) / SLOWEST).unwrap_or(u64::MAX);
                let until = Instant::now() + CLOSE_TIMEOUT + Duration::from_millis(sending);
                this.taking.send_replace(Some(until));
                this.given = bytes;
                this.asked = false;
            }
            Poll::Pending if !this.asked => {
                this.asked = true;
                cx.waker().wake_by_ref();
            }
            Poll::Pending | Poll::Ready(None) => {
                this.taking.send_replace(None);
            }
        }
        next
    }
}

impl Messages {
    fn next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<SubscriptionMessage, Status>>> {
        loop {
            if let Some(message) = self.ready.pop_front() {
                return Poll::Ready(Some(message));
            }
            let Some(last) = &mut self.last else {
                return Poll::Ready(None);
            };
            // It is there only after everything that was said, whose channel is closed by then.
            let said = match std::task::ready!(self.said.poll_recv(cx)) {
                Some(said) => shown(said),
                None => match std::task::ready!(Pin::new(last).poll(cx)) {
                    Ok(last) => {
                        self.last = None;
                        let closed = |reason: closed::Reason| {
                            let reason = reason.into();
                            message(Kind::Closed(Closed { reason }))
                        };
                        last.map(|last| last.map(closed)).into_iter().collect()
                    }
                    Err(_stopped) => {
                        self.last = None;
                        VecDeque::from([Err(Status::unavailable("the server stopped to serve the consumer"))])
                    }
                },
            };
            self.ready = said;
        }
    }
}

fn message(kind: Kind) -> SubscriptionMessage {
    SubscriptionMessage { kind: Some(kind) }
}

/// Returns what was said to a consumer as it is sent.
fn shown(said: Said) -> VecDeque<Result<SubscriptionMessage, Status>> {
    let kind = match said {
        Said::Opened => Kind::Opened(Opened {}),
        Said::Granted {
            grant,
            segment,
            next,
            source: Source { incarnation, resets },
        } => Kind::Granted(Granted {
            grant,
            segment,
            next,
            source: format!("{incarnation:016x}-{resets}"),
        }),
        Said::Events { grant, events } => {
            let events: Result<Vec<_>, _> = events.into_iter().map(shown_event).collect();
            return match events {
                Ok(events) => {
                    let deliveries = replies(events, None).into_iter().map(|reply| Delivery {
                        grant,
                        events: reply.events,
                    });
                    deliveries
                        .map(|delivery| Ok(message(Kind::Delivery(delivery))))
                        .collect()
                }
                Err(failure) => VecDeque::from([Err(failure)]),
            };
        }
        Said::Confirmed { grant, next } => Kind::Confirmed(Confirmed { grant, next }),
        Said::Revoking { grant, reason, until } => {
            // It may have waited behind events.
            let left = until.saturating_duration_since(Instant::now());
            Kind::Revoking(Revoking {
                grant,
                reason: shown_reason(reason).into(),
                milliseconds_left: i64::try_from(left.as_millis()).unwrap_or(i64::MAX),
            })
        }
        Said::Ended { grant, reason } => Kind::Ended(Ended {
            grant,
            reason: shown_reason(reason).into(),
        }),
    };
    VecDeque::from([Ok(message(kind))])
}

fn shown_reason(reason: Reason) -> ended::Reason {
    match reason {
        Reason::Moved => ended::Reason::Moved,
        Reason::Restarted => ended::Reason::Restarted,
        Reason::Changed => ended::Reason::Changed,
    }
}

#[cfg(test)]
mod tests {
    use std::task::Waker;

    use super::*;

    /// Returns what a client is sent, whose stream has nothing more to say for now than `ready`.
    fn messages(ready: Vec<SubscriptionMessage>) -> (Messages, mpsc::Sender<Said>, watch::Receiver<Option<Instant>>) {
        let (sender, said) = mpsc::channel(BUFFER);
        let (taking, taken) = watch::channel(None);
        let messages = Messages {
            said,
            ready: ready.into_iter().map(Ok).collect(),
            last: Some(oneshot::channel().1),
            taking,
            given: 0,
            asked: true,
        };
        (messages, sender, taken)
    }

    fn poll(messages: &mut Messages) -> bool {
        let mut cx = Context::from_waker(Waker::noop());
        Pin::new(messages).poll_next(&mut cx).is_ready()
    }

    #[test]
    fn a_message_counts_as_taken_once_the_transport_asks_twice_in_vain() {
        let (mut messages, _sender, taken) = messages(vec![message(Kind::Opened(Opened {}))]);
        assert!(poll(&mut messages));
        assert!(taken.borrow().is_some());
        assert!(!poll(&mut messages), "it collects what it sends together");
        assert!(taken.borrow().is_some(), "it has not sent it yet");
        assert!(!poll(&mut messages));
        assert_eq!(*taken.borrow(), None, "it has room for more");
    }

    #[test]
    fn a_client_has_the_time_that_what_is_under_way_takes_on_a_slow_link() {
        let large = |bytes| {
            message(Kind::Granted(Granted {
                source: "x".repeat(bytes),
                ..Granted::default()
            }))
        };
        let (mut messages, _sender, taken) = messages(vec![large(1_280_000), large(1_280_000), large(1)]);
        for seconds in [10, 20, 10] {
            let before = Instant::now();
            assert!(poll(&mut messages));
            let given = taken.borrow().unwrap() - before;
            let expected = CLOSE_TIMEOUT + Duration::from_secs(seconds);
            assert!(
                given >= expected && given < expected + Duration::from_secs(5),
                "{given:?}"
            );
        }
    }
}

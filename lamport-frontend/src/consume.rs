//! Consuming a subscription: what a consumer sends and receives, between the protocol and
//! [`lamport_eventstore::delivery`], which decides everything about it.

use std::sync::Arc;

use futures_util::stream::{Empty, empty, try_unfold, unfold};
use lamport_eventstore::delivery::{self, Asked, Consumer, End, Outbox, Reason, Said, Source};
use lamport_eventstore::{EventStore, Watch};
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::task::TaskTracker;
use tonic::{Request, Response, Status, Streaming};

use crate::failure::{failed, invalid, node_stopping, storage, with_reason};
use crate::handle::left_ms;
use crate::proto::common::ErrorReason;
use crate::proto::subscriptions::consume_request::Kind as Sent;
use crate::proto::subscriptions::consume_response::Kind;
use crate::proto::subscriptions::{
    Closed, Confirm, Confirmed, ConsumeRequest, ConsumeResponse, Delivery, Ended, Failed, Granted, Open, Opened,
    Release, Revoking, closed, ended,
};
use crate::read::parts;
use crate::receive::Inbound;
use crate::request;
use crate::selection::{self as stored, version};
use crate::send::{Sending, respond_in_batches};
use crate::subscriptions::check_name;

/// Number of events of a segment that a consumer can have without confirming them.
const MAX_WINDOW: i32 = 10_000;

/// Size of a failure that is stored.
const MAX_FAILURE_BYTES: usize = 1024;

/// How the stream of a consumer ends: with `OK`, or with [`Closed`] before it.
type Last = Option<closed::Reason>;

/// Serves the consumer that sends `request`. `running` has one task for each until it ends.
///
/// # Errors
///
/// Returns the status of a stream that isn't opened.
pub(crate) async fn consume(
    events: &Arc<EventStore>,
    request: Request<Streaming<ConsumeRequest>>,
    sending: &Arc<Sending>,
    stopping: &watch::Receiver<Option<Instant>>,
    running: &TaskTracker,
) -> Result<Response<Empty<Result<ConsumeResponse, Status>>>, Status> {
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
    let inbound = Inbound::of(&request)?;
    let (outbox, replies) = delivery::outbox();
    // Not stopped with the responses. Otherwise a confirmation could still be under way to the database when the next
    // consumer gets the segment.
    let served = context.clone();
    let task = running.spawn(serve(Arc::clone(events), served, watched, inbound, outbox, stopping));
    let responses = unfold(
        (replies, Some(task), context),
        async |(mut replies, mut task, context)| {
            if let Some(said) = replies.next().await {
                let messages: Result<Vec<_>, _> = said.into_iter().map(|said| shown(&context, said)).collect();
                let messages = messages.map(|messages| messages.into_iter().flatten().collect());
                return Some((messages, (replies, task, context)));
            }
            let response = match task.take()?.await {
                Ok(Ok(None)) => return None,
                Ok(Ok(Some(reason))) => Ok(vec![closed(reason)]),
                Ok(Err(status)) => Err(status),
                Err(_panicked) => Err(failed(ErrorReason::Internal, "the server failed")),
            };
            Some((response, (replies, task, context)))
        },
    );
    let (dropped, responses) = (ErrorReason::LeftUnread, Box::pin(responses));
    Ok(respond_in_batches(sending, dropped, empty(), responses))
}

/// Serves a consumer from its first message on, and returns how its stream ends.
async fn serve(
    events: Arc<EventStore>,
    context: String,
    mut watched: Watch,
    mut inbound: Inbound,
    outbox: Outbox,
    mut stopping: watch::Receiver<Option<Instant>>,
) -> Result<Last, Status> {
    let opened = tokio::select! {
        biased;
        _ = stopping.wait_for(Option::is_some) => return Err(node_stopping()),
        () = watched.deleted() => return Err(context_deleted()),
        opened = open(&events, context, &mut inbound) => opened?,
    };
    let consumer = match opened {
        Opening::Consumer(consumer) => consumer,
        Opening::Closed(reason) => return Ok(Some(reason)),
        Opening::Left => return Ok(None),
    };
    let requests = try_unfold(inbound, async |mut inbound| {
        let request = inbound.next().await.map_err(with_reason)?;
        let asked = request.map(asked).transpose()?;
        Ok(asked.map(|asked| (asked, inbound)))
    });
    match delivery::consume(&events, consumer, watched, Box::pin(requests), outbox, stopping).await {
        End::Left => Ok(None),
        End::Changed => Ok(Some(closed::Reason::Changed)),
        End::Deleted => Ok(Some(closed::Reason::Deleted)),
        End::ContextMissing => Err(context_deleted()),
        End::Stuck => Err(failed(
            ErrorReason::LeftUnread,
            "the consumer left messages unread for too long",
        )),
        End::Stopping => Err(node_stopping()),
        End::Undivided => Err(failed(ErrorReason::Internal, "the server failed")),
        End::Misuse(misuse) => Err(invalid(misuse.to_string())),
        End::Broken(status) => Err(status),
        End::Failed(error) => Err(storage(error)),
    }
}

/// What the first message of a stream leads to.
enum Opening {
    Consumer(Consumer),
    Closed(closed::Reason),
    /// The client ended its side instead.
    Left,
}

/// Reads the first message, and looks up what it opens.
async fn open(events: &EventStore, context: String, inbound: &mut Inbound) -> Result<Opening, Status> {
    let Some(first) = inbound.next::<ConsumeRequest>().await.map_err(with_reason)? else {
        return Ok(Opening::Left);
    };
    let Some(Sent::Open(open)) = first.kind else {
        return Err(invalid("the first message must be `open`"));
    };
    let Open {
        name,
        version: supported,
        consumer,
        window,
        tags,
    } = open;
    check_name(&name)?;
    check_name(&consumer)?;
    if supported.is_empty() {
        return Err(invalid("`version` is missing"));
    }
    let window = usize::try_from(window)
        .ok()
        .filter(|_| (1..=MAX_WINDOW).contains(&window));
    let Some(window) = window else {
        return Err(invalid(format!("`window` must be 1 to {MAX_WINDOW}")));
    };
    let subscription = events.store().subscription(&context, &name).await.map_err(storage)?;
    let Some(subscription) = subscription else {
        return Ok(Opening::Closed(closed::Reason::Missing));
    };
    if version(&subscription.selection) != supported {
        return Ok(Opening::Closed(closed::Reason::Changed));
    }
    let selection = stored::decode(&subscription.selection)?;
    let Some(order) = selection.order else {
        return Err(failed(ErrorReason::Internal, "a stored subscription has no order"));
    };
    Ok(Opening::Consumer(Consumer {
        context,
        subscription: name,
        name: consumer,
        selection: subscription.selection,
        criteria: stored::selected(selection.criteria),
        order,
        window,
        tags,
    }))
}

fn context_deleted() -> Status {
    failed(ErrorReason::ContextMissing, "the context was deleted")
}

/// Returns what a message after the first one asks for.
fn asked(message: ConsumeRequest) -> Result<Asked, Status> {
    match message.kind {
        Some(Sent::Confirm(Confirm { grant, next })) => next
            .map(|next| Asked::Confirm { grant, next })
            .ok_or_else(|| invalid("`next` of a confirmation is missing")),
        Some(Sent::Failed(Failed { grant, failure })) => Ok(Asked::Failed {
            grant,
            failure: kept(&failure),
        }),
        Some(Sent::Release(Release { grant })) => Ok(Asked::Release { grant }),
        Some(Sent::Open(_)) => Err(invalid("only the first message can be `open`")),
        None => Err(invalid("the `kind` of a message is missing")),
    }
}

/// Returns the part of a failure that is stored. PostgreSQL has no null character in a text.
fn kept(failure: &str) -> String {
    failure[..failure.floor_char_boundary(MAX_FAILURE_BYTES)].replace('\0', " ")
}

/// Returns what a consumer is told at once, as it is sent.
fn shown(context: &str, said: Said) -> Result<Vec<ConsumeResponse>, Status> {
    let kind = match said {
        Said::Opened => Kind::Opened(Opened {}),
        Said::Granted {
            grant,
            segment,
            next,
            source: Source { subscription, resets },
        } => Kind::Granted(Granted {
            grant,
            segment,
            next,
            source: format!("{subscription:016x}-{resets}"),
        }),
        Said::Events { grant, events } => {
            let deliveries = parts("Consume", context, events, true)?.into_iter();
            return Ok(deliveries
                .map(|events| message(Kind::Delivery(Delivery { grant, events })))
                .collect());
        }
        Said::Confirmed { grant, next } => Kind::Confirmed(Confirmed { grant, next }),
        Said::Revoking { grant, reason, until } => Kind::Revoking(Revoking {
            grant,
            reason: shown_reason(reason).into(),
            left_ms: i64::try_from(left_ms(until)).unwrap_or(i64::MAX),
        }),
        Said::Ended { grant, reason } => Kind::Ended(Ended {
            grant,
            reason: shown_reason(reason).into(),
        }),
    };
    Ok(vec![message(kind)])
}

fn closed(reason: closed::Reason) -> ConsumeResponse {
    message(Kind::Closed(Closed { reason: reason.into() }))
}

fn message(kind: Kind) -> ConsumeResponse {
    ConsumeResponse { kind: Some(kind) }
}

fn shown_reason(reason: Reason) -> ended::Reason {
    match reason {
        Reason::Moved => ended::Reason::Moved,
        Reason::Restarted => ended::Reason::Restarted,
        Reason::Changed => ended::Reason::Changed,
        Reason::Paused => ended::Reason::Paused,
    }
}

#[cfg(test)]
mod tests {
    use super::{MAX_FAILURE_BYTES, kept};

    #[test]
    fn a_failure_is_cut_between_characters_and_has_no_null() {
        assert_eq!(kept("no such\0customer"), "no such customer");
        let long = format!("a{}", "ä".repeat(MAX_FAILURE_BYTES));
        assert_eq!(kept(&long), format!("a{}", "ä".repeat(511)));
    }
}

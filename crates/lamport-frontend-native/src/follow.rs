//! Following events: a read that does not end at the head, and goes on with events as they
//! are stored.
//!
//! A follower looks from where it is to the head, tells its client how far that is, and looks
//! again once it hears that something was stored. It reads from the replica, if there is one,
//! and hears of an event once the replica shows it.

use std::sync::Arc;

use lamport_eventstore::{EventStore, Watch};
use lamport_persistence::{Error, Following};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;
use tracing::Instrument as _;

use crate::proto::ReadReply;
use crate::read::{PAGE, REPLY_BUFFER, Replies, Selection, count, replies};
use crate::status;

/// Answers a read that follows `selection` from the position `from` on.
///
/// The first look is taken before the call is answered, and always has a reply, so the client
/// hears at once that it follows and from where.
///
/// # Errors
///
/// Returns [`tonic::Code::OutOfRange`] if `from` is beyond the head, and the failure of the
/// first look.
pub(crate) async fn follow(store: &Arc<EventStore>, selection: Selection, from: i64) -> Result<Replies, Status> {
    // Heard before the first look, or what is stored in between would go unnoticed.
    let changes = store.watch_reads(&selection.context, false);
    let following = store.reads(false).following(&selection.context);
    let first = look(store, &following, &selection, from).await?;
    let (sender, receiver) = mpsc::channel(REPLY_BUFFER);
    let store = Arc::clone(store);
    let rest = async move {
        if let Err(failure) = go_on(&store, &following, &selection, first, changes, &sender).await {
            // The client may have left, which is no failure.
            let _ignored = sender.send(Err(failure)).await;
        }
    };
    tokio::spawn(rest.in_current_span());
    Ok(Box::pin(ReceiverStream::new(receiver)))
}

/// What a follower found from where it was.
struct Look {
    /// The events it found, and how far it is with them.
    replies: Vec<ReadReply>,
    /// Where it looks next.
    position: i64,
    /// Whether there may be more events already.
    more: bool,
}

/// Looks for a page of events from the position `from` on.
async fn look(store: &EventStore, following: &Following, selection: &Selection, from: i64) -> Result<Look, Status> {
    let found = following
        .read_dcb_head_and_events(from, &selection.criteria, PAGE, selection.tags)
        .await;
    let (head, events) = match found {
        Ok((head, events)) if head >= from => (head, events),
        // A replica may be behind what the client knows, and not show the context at all. The
        // database is not, unless its context is another one than the client read.
        Ok(_) | Err(Error::UnknownContext(_)) => {
            let head = store.store().next_position(&selection.context).await.map_err(status)?;
            if head < from {
                return Err(Status::out_of_range(format!(
                    "the position {from} is beyond the head {head} of the context"
                )));
            }
            // It hears once the replica shows more.
            (from, Vec::new())
        }
        Err(failure) => return Err(status(failure)),
    };
    let more = count(&events) >= PAGE;
    let position = match events.last() {
        Some(last) if more => last.position + 1,
        _ => head,
    };
    let events = selection.shown(store.reads(false), events).await?;
    let mut replies = replies(events, Some(position));
    for reply in &mut replies {
        // Every reply says where to go on from, as any may be the last before a break.
        if reply.next.is_none() {
            reply.next = reply.events.last().map(|last| last.position + 1);
        }
    }
    Ok(Look {
        replies,
        position,
        more,
    })
}

/// Sends what `first` found, and what every later look finds, until the client leaves.
///
/// # Errors
///
/// Returns the failure of a look, and the end of the context.
async fn go_on(
    store: &EventStore,
    following: &Following,
    selection: &Selection,
    first: Look,
    mut changes: Watch,
    sender: &mpsc::Sender<Result<ReadReply, Status>>,
) -> Result<(), Status> {
    let gone = || status(Error::UnknownContext(selection.context.clone()));
    let mut found = first;
    loop {
        for reply in found.replies {
            if sender.send(Ok(reply)).await.is_err() {
                return Ok(());
            }
        }
        if !found.more {
            tokio::select! {
                woken = changes.changed() => if woken.is_err() {
                    return Err(gone());
                },
                () = sender.closed() => return Ok(()),
            }
        }
        let from = found.position;
        found = look(store, following, selection, from).await?;
        // What was found may be of a context made anew under the name.
        if changes.has_changed().is_err() {
            return Err(gone());
        }
        if found.position == from {
            // Woken for nothing, and the client knows how far it is.
            found.replies.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio_stream::StreamExt as _;

    use super::*;

    #[tokio::test]
    async fn a_follower_ends_once_its_client_left() {
        let store = Arc::new(EventStore::new(
            lamport_persistence::Store::embedded(None).await.unwrap(),
        ));
        store.store().create_context("orders").await.unwrap();
        let selection = Selection {
            context: "orders".to_owned(),
            criteria: Vec::new(),
            tags: false,
        };
        let changes = store.watch_reads("orders", false);
        let following = store.reads(false).following("orders");
        let (sender, receiver) = mpsc::channel(REPLY_BUFFER);
        let first = look(&store, &following, &selection, 0).await.unwrap();
        assert_eq!((first.replies.len(), first.position), (1, 0));
        let going_on = go_on(&store, &following, &selection, first, changes, &sender);
        let client = async {
            let mut replies = ReceiverStream::new(receiver);
            assert_eq!(replies.next().await.unwrap().unwrap().next, Some(0));
            // It waits for an event now, and none is stored.
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let both = async { tokio::join!(going_on, client).0 };
        let ended = tokio::time::timeout(Duration::from_secs(5), both).await;
        ended.expect("it does not wait for another event").unwrap();
    }

    #[tokio::test]
    async fn a_follower_that_is_woken_for_nothing_says_nothing() {
        let store = Arc::new(EventStore::new(
            lamport_persistence::Store::embedded(None).await.unwrap(),
        ));
        store.store().create_context("orders").await.unwrap();
        let selection = Selection {
            context: "orders".to_owned(),
            criteria: Vec::new(),
            tags: false,
        };
        let (wake, changes) = tokio::sync::watch::channel(0);
        let following = store.reads(false).following("orders");
        let (sender, mut receiver) = mpsc::channel(REPLY_BUFFER);
        let first = look(&store, &following, &selection, 0).await.unwrap();
        let going_on = go_on(&store, &following, &selection, first, changes.into(), &sender);
        let client = async {
            assert_eq!(receiver.recv().await.unwrap().unwrap().next, Some(0));
            wake.send_modify(|count| *count += 1);
            let reply = tokio::time::timeout(Duration::from_millis(200), receiver.recv()).await;
            assert!(reply.is_err(), "nothing was stored: {reply:?}");
            // The context is gone.
            drop(wake);
        };
        let ended = tokio::join!(going_on, client).0;
        assert_eq!(ended.unwrap_err().code(), tonic::Code::NotFound);
    }
}

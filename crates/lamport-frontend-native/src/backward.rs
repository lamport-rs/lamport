//! Reading events backward: the newest first, from the head as it is when the read begins.
//!
//! What a client looks for is often among the newest events, and it leaves once it has it. So
//! the first reply says how far the client has seen, and the pages after it are read as the
//! client takes them. What a page means for the read is decided without I/O ([`Descent`]).

use std::sync::Arc;

use lamport_eventstore::EventStore;
use lamport_persistence::{EventPage, Store, Stored};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;
use tracing::Instrument as _;

use crate::proto::ReadReply;
use crate::read::{PAGE, REPLY_BUFFER, Replies, Selection, count, replies};
use crate::status;

/// Answers a read of `selection` that goes down to the position `from`, from below `before` or
/// else from the head, and returns at most `limit` events, or any number if it is 0.
///
/// # Errors
///
/// Returns the failure to read the first page.
pub(crate) async fn read_backward(
    store: &Arc<EventStore>,
    selection: Selection,
    from: i64,
    before: Option<i64>,
    limit: i64,
) -> Result<Replies, Status> {
    // Every event below the head is there to be read, so the head is asked for first.
    let head = store.store().next_position(&selection.context).await.map_err(status)?;
    let next = before.map_or(head, |before| before.min(head));
    let mut descent = Descent::new(from, next, limit);
    let mut first = descend(store.store(), &selection, &mut descent, head).await?;
    if first.is_empty() {
        first.push(ReadReply::default());
    }
    first[0].next = Some(next);
    if descent.ended {
        return Ok(Box::pin(tokio_stream::iter(first.into_iter().map(Ok))));
    }
    let (sender, receiver) = mpsc::channel(REPLY_BUFFER);
    let store = Arc::clone(store);
    let rest = async move {
        if let Err(failure) = send_rest(store.store(), &selection, descent, head, first, &sender).await {
            // The client may have left, which is no failure.
            let _ignored = sender.send(Err(failure)).await;
        }
    };
    tokio::spawn(rest.in_current_span());
    Ok(Box::pin(ReceiverStream::new(receiver)))
}

/// Sends the replies of the first page, and reads and sends every page after it.
///
/// Ends early if the client leaves.
async fn send_rest(
    store: &Store,
    selection: &Selection,
    mut descent: Descent,
    head: i64,
    first: Vec<ReadReply>,
    sender: &mpsc::Sender<Result<ReadReply, Status>>,
) -> Result<(), Status> {
    let mut ready = first;
    loop {
        for reply in ready {
            if sender.send(Ok(reply)).await.is_err() {
                return Ok(());
            }
        }
        if descent.ended {
            return Ok(());
        }
        ready = descend(store, selection, &mut descent, head).await?;
    }
}

/// Reads the page `descent` is at, and returns the replies with its events.
async fn descend(
    store: &Store,
    selection: &Selection,
    descent: &mut Descent,
    head: i64,
) -> Result<Vec<ReadReply>, Status> {
    let limit = descent.limit();
    let page = if limit > 0 {
        store
            .read_dcb_events_backward(
                &selection.context,
                descent.end,
                &selection.criteria,
                limit,
                selection.tags,
            )
            .await
            .map_err(status)?
    } else {
        EventPage::default()
    };
    let events = selection.shown(store, descent.take(page)).await?;
    if descent.ended {
        // A context that was deleted meanwhile has no events, which looks like the last page.
        selection.still_there(store, head).await?;
    }
    Ok(replies(events, None))
}

/// How far a read has come down.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Descent {
    /// The lowest position to return.
    from: i64,
    /// Every event that matches from here on has been returned.
    end: i64,
    /// How many events may still be returned.
    left: i64,
    /// Whether there is nothing more to return.
    ended: bool,
}

impl Descent {
    /// A read from below `end` down to `from` of at most `limit` events, or of any number if it
    /// is 0.
    fn new(from: i64, end: i64, limit: i64) -> Self {
        Self {
            from,
            end,
            left: if limit == 0 { i64::MAX } else { limit },
            ended: false,
        }
    }

    /// How many events to read next at the most, which are none if there is no position to look
    /// at.
    fn limit(&self) -> i64 {
        PAGE.min(self.left).min((self.end - self.from).max(0))
    }

    /// Takes the next page, and returns the events of it that belong to the read.
    fn take(&mut self, page: EventPage) -> Vec<Stored> {
        let EventPage { mut events, more } = page;
        let found = events.len();
        // The store is told no lowest position, so it may find events below it.
        events.retain(|event| event.position >= self.from);
        let taken = count(&events);
        self.left -= taken;
        if let Some(last) = events.last() {
            self.end = last.position;
        }
        self.ended = !more || events.len() < found || self.left == 0 || self.end <= self.from;
        events
    }
}

#[cfg(test)]
mod tests {
    use lamport_persistence::{EventPage, Store, Stored};
    use tokio::sync::mpsc;
    use tonic::Code;

    use super::{Descent, PAGE, descend, send_rest};
    use crate::proto::ReadReply;
    use crate::read::Selection;

    /// A selection in a context that is not there, as if it was deleted since its head was read.
    fn gone() -> Selection {
        Selection {
            context: "nowhere".to_owned(),
            criteria: Vec::new(),
            tags: false,
        }
    }

    /// Takes what a search of `matches`, highest first, finds, and returns the positions taken.
    fn step(descent: &mut Descent, matches: &[i64]) -> Vec<i64> {
        let limit = usize::try_from(descent.limit()).unwrap();
        let events: Vec<_> = matches
            .iter()
            .copied()
            .filter(|position| *position < descent.end)
            .take(limit)
            .map(|position| Stored {
                position,
                body: Vec::new(),
                tags: None,
            })
            .collect();
        let more = events.len() == limit;
        let taken = descent.take(EventPage { events, more });
        taken.iter().map(|event| event.position).collect()
    }

    #[test]
    fn a_full_page_is_followed_by_the_one_below_it() {
        let matches: Vec<i64> = (0..PAGE + 3).rev().collect();
        let mut descent = Descent::new(0, 1_000, 0);
        assert_eq!(step(&mut descent, &matches).last(), Some(&3));
        assert!(!descent.ended);
        assert_eq!(step(&mut descent, &matches), [2, 1, 0]);
        assert!(descent.ended);
    }

    #[test]
    fn a_read_ends_with_a_full_page_that_reaches_its_lowest_position() {
        let matches: Vec<i64> = (0..2 * PAGE).rev().collect();
        let mut descent = Descent::new(PAGE, 2 * PAGE, 0);
        assert_eq!(step(&mut descent, &matches), matches[..256]);
        assert!(descent.ended);
    }

    #[test]
    fn a_limit_ends_a_read_over_pages_too() {
        let matches: Vec<i64> = (0..1_000).rev().map(|index| index * 2).collect();
        let mut descent = Descent::new(0, 5_000, PAGE + 1);
        step(&mut descent, &matches);
        assert!(!descent.ended);
        assert_eq!(step(&mut descent, &matches), [1_998 - 2 * PAGE]);
        assert!(descent.ended);
    }

    #[test]
    fn events_below_the_lowest_position_are_left_out_and_end_the_read() {
        let mut descent = Descent::new(5, 100, 0);
        assert_eq!(step(&mut descent, &[50, 5, 4, 3]), [50, 5]);
        assert!(descent.ended);
    }

    #[test]
    fn no_read_asks_for_more_than_it_returns() {
        assert_eq!(Descent::new(0, i64::MAX, 0).limit(), PAGE);
        assert_eq!(Descent::new(0, 1_000, 3).limit(), 3);
        assert_eq!(Descent::new(4, 6, 0).limit(), 2);
        assert_eq!(Descent::new(i64::MAX, 6, 0).limit(), 0);
        let mut nothing = Descent::new(6, 6, 0);
        assert_eq!(step(&mut nothing, &[5, 4]), [0; 0]);
        assert!(nothing.ended);
    }

    #[tokio::test]
    async fn a_read_of_one_page_fails_if_its_context_was_deleted_under_it() {
        let store = Store::embedded(None).await.unwrap();
        let mut descent = Descent::new(0, 100, 1);
        let failure = descend(&store, &gone(), &mut descent, 100).await.unwrap_err();
        assert_eq!(failure.code(), Code::NotFound);
    }

    #[tokio::test]
    async fn a_read_ends_once_its_client_left() {
        let store = Store::embedded(None).await.unwrap();
        let descent = Descent::new(0, 100, 0);
        let first = || vec![ReadReply::default()];

        // Reading on fails, as there is no such context.
        let (sender, mut receiver) = mpsc::channel(2);
        let read = send_rest(&store, &gone(), descent.clone(), 100, first(), &sender).await;
        assert_eq!(read.unwrap_err().code(), Code::NotFound);
        assert!(receiver.recv().await.is_some());

        drop(receiver);
        let read = send_rest(&store, &gone(), descent, 100, first(), &sender).await;
        assert!(read.is_ok(), "nothing is read for a client that left: {read:?}");
    }
}

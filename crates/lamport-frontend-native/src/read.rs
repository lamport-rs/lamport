//! Reading events: forward, from a position to the head as it is when the read begins.
//! Reading backward is in [`crate::backward`], and following in [`crate::follow`].
//!
//! A read goes a page at a time, and the next page is read once the client has taken most of
//! the one before, so what a node holds for a read does not grow with what the read returns.
//! What a page means for the read is decided without I/O ([`Progress`]).

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;

use lamport_eventstore::EventStore;
use lamport_persistence::{Criterion, Error, EventPage, Store, Stored, Tag};
use prost::Message as _;
use tokio::sync::mpsc;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Status;
use tracing::Instrument as _;

use crate::backward::read_backward;
use crate::event::{check_names, criteria, shown_event};
use crate::follow::follow;
use crate::proto::{ReadReply, ReadRequest, StoredEvent};
use crate::{status, unbuilt};

/// Events read from the database at a time.
pub(crate) const PAGE: i64 = 256;

/// The most bytes of events in one reply, unless a single event is larger. Well below the
/// 4 MiB that clients of gRPC take in one message unless told otherwise.
const REPLY_BYTES: usize = 1024 * 1024;

/// The bytes a field of a message takes beside what it holds, at the most: its number and its
/// length.
const FIELD_BYTES: usize = 6;

/// Replies kept for a client that has not taken them.
pub(crate) const REPLY_BUFFER: usize = 2;

/// The replies to one read.
pub(crate) type Replies = Pin<Box<dyn Stream<Item = Result<ReadReply, Status>> + Send>>;

/// Answers one read of `context`.
///
/// The first page is read before the call is answered, so what is wrong with the read is the
/// failure of the call. Most reads end with it.
///
/// # Errors
///
/// Returns the refusal of a request that makes no sense or asks for what is not built, and the
/// failure to read the first page.
pub(crate) async fn read(store: &Arc<EventStore>, context: String, request: ReadRequest) -> Result<Replies, Status> {
    check(&request)?;
    let selection = Selection {
        context,
        criteria: criteria(request.criteria),
        tags: request.tags,
    };
    if request.follow {
        return follow(store, selection, request.from).await;
    }
    if request.backward {
        return read_backward(store, selection, request.from, request.before, request.limit).await;
    }
    let bound = request.before.unwrap_or(i64::MAX);
    let mut progress = Progress::new(request.from, bound, request.limit);
    let (head, page) = store
        .store()
        .read_dcb_head_and_events(
            &selection.context,
            progress.position,
            &selection.criteria,
            progress.limit(),
            selection.tags,
        )
        .await
        .map_err(status)?;
    progress.end = bound.min(head);
    let (events, next) = progress.take(page);
    let first = replies(selection.shown(store.store(), events).await?, next);
    if next.is_some() {
        return Ok(Box::pin(tokio_stream::iter(first.into_iter().map(Ok))));
    }
    let (sender, receiver) = mpsc::channel(REPLY_BUFFER);
    let store = Arc::clone(store);
    let rest = async move {
        if let Err(failure) = selection.send_rest(store.store(), progress, first, &sender).await {
            // The client may have left, which is no failure.
            let _ignored = sender.send(Err(failure)).await;
        }
    };
    tokio::spawn(rest.in_current_span());
    Ok(Box::pin(ReceiverStream::new(receiver)))
}

/// Refuses a request that makes no sense, or asks for what is not built.
fn check(request: &ReadRequest) -> Result<(), Status> {
    let not_negative = [
        ("from", request.from),
        ("before", request.before.unwrap_or(0)),
        ("limit", request.limit),
    ];
    if let Some((field, _)) = not_negative.iter().find(|(_, value)| *value < 0) {
        return Err(Status::invalid_argument(format!("`{field}` is below 0")));
    }
    check_names(&request.criteria)?;
    if request.follow && (request.before.is_some() || request.limit != 0) {
        return Err(Status::invalid_argument(
            "a read that follows has no end, so neither `before` nor `limit`",
        ));
    }
    if request.backward && (request.follow || request.snapshot.is_some()) {
        return Err(Status::invalid_argument(
            "a read goes backward, or on from a snapshot or past the head, not both",
        ));
    }
    if request.snapshot.is_some() {
        return Err(unbuilt("`snapshot`"));
    }
    Ok(())
}

/// What a read returns, and from where.
pub(crate) struct Selection {
    pub(crate) context: String,
    pub(crate) criteria: Vec<Criterion>,
    pub(crate) tags: bool,
}

impl Selection {
    /// Sends the replies of the first page, and reads and sends every page after it.
    ///
    /// Ends early if the client leaves.
    async fn send_rest(
        &self,
        store: &Store,
        mut progress: Progress,
        first: Vec<ReadReply>,
        sender: &mpsc::Sender<Result<ReadReply, Status>>,
    ) -> Result<(), Status> {
        let mut ready = first;
        loop {
            for reply in ready {
                let last = reply.next.is_some();
                if sender.send(Ok(reply)).await.is_err() || last {
                    return Ok(());
                }
            }
            let page = self.page(store, &progress).await.map_err(status)?;
            let (events, next) = progress.take(page);
            let events = self.shown(store, events).await?;
            if next.is_some() {
                self.still_there(store, progress.end).await?;
            }
            ready = replies(events, next);
        }
    }

    /// Reads the page of events from where `progress` is.
    async fn page(&self, store: &Store, progress: &Progress) -> Result<EventPage, Error> {
        let (from, end, limit) = (progress.position, progress.end, progress.limit());
        if self.tags {
            store
                .read_dcb_events_tagged(&self.context, from, end, &self.criteria, limit)
                .await
        } else {
            store
                .read_dcb_events(&self.context, from, end, &self.criteria, limit)
                .await
        }
    }

    /// Fails if the context is gone, or is another that has not come as far as `end`.
    ///
    /// Pages read after the first find no events in a context that was deleted meanwhile, and
    /// the read would end as if it had seen them all. A context made anew under the name is
    /// told only by its head.
    pub(crate) async fn still_there(&self, store: &Store, end: i64) -> Result<(), Status> {
        let head = store.next_position(&self.context).await.map_err(status)?;
        if head < end {
            return Err(status(Error::UnknownContext(self.context.clone())));
        }
        Ok(())
    }

    /// Returns `events` as they are replied, with their tags if the client asked for them.
    pub(crate) async fn shown(&self, store: &Store, mut events: Vec<Stored>) -> Result<Vec<StoredEvent>, Status> {
        if self.tags {
            let without: Vec<i64> = events
                .iter()
                .filter(|event| event.tags.is_none())
                .map(|event| event.position)
                .collect();
            if !without.is_empty() {
                let mut found: HashMap<i64, Vec<Tag>> = HashMap::new();
                let tags = store.dcb_tags_of(&self.context, &without).await.map_err(status)?;
                for (position, tag) in tags {
                    found.entry(position).or_default().push(tag);
                }
                for event in events.iter_mut().filter(|event| event.tags.is_none()) {
                    event.tags = found.remove(&event.position);
                }
            }
        }
        events.into_iter().map(shown_event).collect()
    }
}

/// How far a read has come.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Progress {
    /// The lowest position not looked at yet.
    position: i64,
    /// Only events below this position are returned.
    end: i64,
    /// How many events may still be returned.
    left: i64,
}

impl Progress {
    /// A read from `from` to `end` of at most `limit` events, or of any number if it is 0.
    fn new(from: i64, end: i64, limit: i64) -> Self {
        Self {
            position: from,
            end,
            left: if limit == 0 { i64::MAX } else { limit },
        }
    }

    /// How many events to read next, at the most.
    fn limit(&self) -> i64 {
        let below_end = self.end.saturating_sub(self.position).max(1);
        PAGE.min(self.left).min(below_end)
    }

    /// Takes the next page, and returns the events of it that belong to the read with the
    /// position it ended at, if it has.
    fn take(&mut self, page: EventPage) -> (Vec<Stored>, Option<i64>) {
        let EventPage { mut events, more } = page;
        let found = count(&events);
        events.retain(|event| event.position < self.end);
        let taken = count(&events);
        self.left -= taken;
        if let Some(last) = events.last() {
            self.position = last.position + 1;
        }
        let next = if self.left == 0 {
            Some(self.position)
        } else if !more || taken < found || self.position >= self.end {
            Some(self.end)
        } else {
            None
        };
        (events, next)
    }
}

pub(crate) fn count(events: &[Stored]) -> i64 {
    i64::try_from(events.len()).unwrap_or(i64::MAX)
}

/// Divides `events` into replies a client takes, the last of them with `next`.
///
/// There is always one if the read ended.
pub(crate) fn replies(events: Vec<StoredEvent>, next: Option<i64>) -> Vec<ReadReply> {
    let mut replies = Vec::new();
    let mut reply = ReadReply::default();
    // What `next` takes.
    let mut bytes = 2 * FIELD_BYTES;
    for event in events {
        let size = event.encoded_len() + FIELD_BYTES;
        if !reply.events.is_empty() && bytes + size > REPLY_BYTES {
            replies.push(std::mem::take(&mut reply));
            bytes = 2 * FIELD_BYTES;
        }
        bytes += size;
        reply.events.push(event);
    }
    reply.next = next;
    if next.is_some() || !reply.events.is_empty() {
        replies.push(reply);
    }
    replies
}

#[cfg(test)]
mod tests {
    use lamport_persistence::{EventPage, Store, Stored};
    use tokio::sync::mpsc;
    use tonic::Code;

    use super::{PAGE, Progress, Selection, replies};

    fn events(positions: impl IntoIterator<Item = i64>) -> Vec<Stored> {
        let stored = |position| Stored {
            position,
            body: Vec::new(),
            tags: None,
        };
        positions.into_iter().map(stored).collect()
    }

    /// Takes what a search of `matches` finds, and returns the positions taken and the end.
    fn step(progress: &mut Progress, matches: &[i64]) -> (Vec<i64>, Option<i64>) {
        let limit = usize::try_from(progress.limit()).unwrap();
        let found: Vec<_> = matches
            .iter()
            .copied()
            .filter(|position| *position >= progress.position)
            .take(limit)
            .collect();
        let more = found.len() == limit;
        let (taken, next) = progress.take(EventPage {
            events: events(found),
            more,
        });
        (taken.iter().map(|event| event.position).collect(), next)
    }

    #[test]
    fn a_full_page_is_followed_by_the_next_and_the_read_ends_at_its_end() {
        let matches: Vec<i64> = (0..PAGE + 3).collect();
        let mut progress = Progress::new(0, 1_000, 0);
        assert_eq!(step(&mut progress, &matches).1, None);
        assert_eq!(
            step(&mut progress, &matches),
            (vec![PAGE, PAGE + 1, PAGE + 2], Some(1_000))
        );
    }

    #[test]
    fn a_read_ends_with_a_full_page_that_reaches_its_end() {
        let matches: Vec<i64> = (0..PAGE).collect();
        let mut progress = Progress::new(0, PAGE, 0);
        assert_eq!(step(&mut progress, &matches), (matches, Some(PAGE)));
    }

    #[test]
    fn a_limit_ends_a_read_behind_its_last_event_over_pages_too() {
        let matches: Vec<i64> = (0..1_000).map(|index| index * 2).collect();
        let mut progress = Progress::new(0, 5_000, PAGE + 1);
        assert_eq!(step(&mut progress, &matches).1, None);
        assert_eq!(step(&mut progress, &matches), (vec![PAGE * 2], Some(PAGE * 2 + 1)));
    }

    #[test]
    fn events_stored_since_the_head_was_read_or_beyond_the_bound_are_left_out() {
        let page = |positions: &[i64]| EventPage {
            events: events(positions.iter().copied()),
            more: true,
        };
        let mut progress = Progress::new(0, 5, 0);
        assert_eq!(progress.take(page(&[4, 5])).1, Some(5));
        let mut progress = Progress::new(7, 5, 0);
        assert_eq!(progress.limit(), 1);
        let (taken, next) = progress.take(page(&[7]));
        assert_eq!((taken.len(), next), (0, Some(5)));
    }

    #[test]
    fn no_read_asks_for_more_than_it_returns() {
        assert_eq!(Progress::new(0, i64::MAX, 0).limit(), PAGE);
        assert_eq!(Progress::new(0, i64::MAX, 3).limit(), 3);
        assert_eq!(Progress::new(4, 6, 0).limit(), 2);
        assert_eq!(Progress::new(i64::MAX, i64::MAX, 0).limit(), 1);
    }

    #[tokio::test]
    async fn a_read_ends_once_its_client_left() {
        let store = Store::embedded(None).await.unwrap();
        // Reading on fails, as there is no such context.
        let selection = Selection {
            context: "nowhere".to_owned(),
            criteria: Vec::new(),
            tags: false,
        };
        let first = || replies(vec![crate::proto::StoredEvent::default()], None);
        let progress = Progress::new(0, 1_000, 0);

        let (sender, mut receiver) = mpsc::channel(2);
        let read = selection.send_rest(&store, progress.clone(), first(), &sender).await;
        assert_eq!(read.unwrap_err().code(), Code::NotFound);
        assert!(receiver.recv().await.is_some());

        drop(receiver);
        let read = selection.send_rest(&store, progress, first(), &sender).await;
        assert!(read.is_ok(), "nothing is read for a client that left: {read:?}");
    }
}

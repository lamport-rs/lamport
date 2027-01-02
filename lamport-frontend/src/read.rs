//! Reading events, in both directions, up to the head at the start of the read.
//!
//! A read takes a page at a time, and the next page only when the client has received the one before. So what a node
//! holds for a read doesn't grow with the number of events.
//!
//! A read can start from a snapshot, which comes with the first page.

use lamport_persistence::{self as persistence, Criterion, EventPage, PageQuery, Store, StoredEvent as Stored};
use lamport_telemetry::names;
use prost::Message as _;
use tonic::Status;

use crate::append::EventLimits;
use crate::event;
use crate::failure::{invalid, storage};
use crate::proto::events::{ReadRequest, ReadResponse, SnapshotFilter, StoredEvent};
use crate::snapshots;

/// Number of events in a page at most.
pub(crate) const PAGE_EVENTS: i64 = 256;

/// Size of a response, unless it has a single event. Client libraries accept 4 MiB by default.
const RESPONSE_BYTES: usize = 1024 * 1024;

/// Bytes that a field of a message takes beside its content at most: its number, and its length or value.
const FIELD_BYTES: usize = 11;

/// A read, and how far it has come.
#[derive(Debug)]
pub(crate) struct Read {
    context: String,
    criteria: Vec<Criterion>,
    backward: bool,
    /// Whether the client asked for the tags.
    tags: bool,
    /// The snapshot that the read starts from, if there is one.
    snapshot: Option<SnapshotFilter>,
    /// Identifier of the context, once the snapshot or the first page was read.
    context_id: Option<i64>,
    /// The lowest position that is left.
    from: i64,
    /// The position below which events are left. Absent at first if the client set none.
    before: Option<i64>,
    /// Number of events that are left at most.
    left: i64,
    /// Whether nothing is left.
    pub(crate) ended: bool,
}

impl Read {
    /// Checks `request`, for a read in `context`.
    pub(crate) fn new(context: String, request: ReadRequest, limits: &EventLimits) -> Result<Self, Status> {
        for (field, value) in [
            ("from", request.from),
            ("before", request.before.unwrap_or(0)),
            ("limit", request.limit),
        ] {
            if value < 0 {
                return Err(invalid(format!("`{field}` must be at least 0")));
            }
        }
        if let Some(filter) = &request.snapshot {
            snapshots::check_filter(filter)?;
            if request.from != 0 || request.backward {
                return Err(invalid("`snapshot` can't be used together with `from` or `backward`"));
            }
        }
        limits.check_criteria(&request.criteria)?;
        Ok(Self {
            context,
            criteria: event::criteria(request.criteria)?,
            backward: request.backward,
            tags: request.tags,
            snapshot: request.snapshot,
            context_id: None,
            from: request.from,
            before: request.before,
            left: if request.limit == 0 { i64::MAX } else { request.limit },
            ended: false,
        })
    }

    /// Reads the first page and the snapshot before it, and returns the responses with them.
    pub(crate) async fn start(&mut self, store: &Store) -> Result<Vec<ReadResponse>, Status> {
        let mut snapshot = None;
        if let Some(SnapshotFilter { key, version }) = self.snapshot.take() {
            let last = self.before.unwrap_or(i64::MAX);
            let found = store.snapshot(&self.context, &key, &version, last).await;
            let found = found.map_err(storage)?;
            self.context_id = Some(found.context_id);
            snapshot = found.snapshot;
        }
        self.from = snapshot.as_ref().map_or(self.from, |snapshot| snapshot.position);
        let mut page = self.page(store).await.map_err(storage)?;
        if snapshot.as_ref().is_some_and(|snapshot| snapshot.position > page.head) {
            (snapshot, self.from) = (None, 0);
            page = self.page(store).await.map_err(storage)?;
        }
        let events = self.responses(page)?;
        let snapshot = snapshot.map(snapshots::shown).transpose()?;
        let snapshot = snapshot.map(|snapshot| ReadResponse {
            snapshot: Some(snapshot),
            ..ReadResponse::default()
        });
        Ok(snapshot.into_iter().chain(events).collect())
    }

    /// Reads the next page.
    pub(crate) async fn page(&self, store: &Store) -> persistence::Result<EventPage> {
        store.read_cached(&self.context, self.query()).await
    }

    fn query(&self) -> PageQuery<'_> {
        PageQuery {
            context_id: self.context_id,
            criteria: &self.criteria,
            from: self.from,
            before: self.before,
            limit: self.left.min(PAGE_EVENTS),
            newest_first: self.backward,
        }
    }

    /// Takes the next page, and returns the responses with its events.
    pub(crate) fn responses(&mut self, page: EventPage) -> Result<Vec<ReadResponse>, Status> {
        let next = self.advance(&page);
        let parts = parts("Read", &self.context, page.events, self.tags)?.into_iter();
        let mut responses: Vec<_> = parts
            .map(|events| ReadResponse {
                events,
                ..ReadResponse::default()
            })
            .collect();
        let with_next = if self.backward {
            responses.first_mut()
        } else {
            responses.last_mut()
        };
        if let Some(response) = with_next {
            response.next = next;
        }
        Ok(responses)
    }

    /// Takes note of `page`. Returns the next position for the client if it belongs to this page: the last one of a
    /// forward read, and the first one of a backward read.
    fn advance(&mut self, page: &EventPage) -> Option<i64> {
        let first = self.context_id.replace(page.context_id).is_none();
        // Later pages don't go beyond the head of the first one.
        let end = self.before.map_or(page.head, |before| before.min(page.head));
        let last = page.events.last().map(|event| event.position);
        self.left -= i64::try_from(page.events.len()).unwrap_or(i64::MAX);
        let (from, before) = match last {
            None => (self.from, end),
            Some(last) if self.backward => (self.from, last),
            Some(last) => (last + 1, end),
        };
        (self.from, self.before) = (from, Some(before));
        self.ended = !page.more || self.left == 0 || from >= before;
        if self.backward {
            first.then_some(end)
        } else if self.left == 0 {
            Some(from)
        } else {
            self.ended.then_some(end)
        }
    }
}

/// Returns the events of a page for the client, divided into responses, and counts them as delivered by `method`.
/// `tags` is whether the client asked for them.
pub(crate) fn parts(
    method: &'static str,
    context: &str,
    page: Vec<Stored>,
    tags: bool,
) -> Result<Vec<Vec<StoredEvent>>, Status> {
    if !page.is_empty() {
        let labels = [("context", context.to_owned()), ("method", method.to_owned())];
        metrics::counter!(names::EVENTS_DELIVERED, &labels).increment(page.len() as u64);
    }
    let events = page.into_iter().map(|mut event| {
        if !tags {
            event.tags = Vec::new();
        }
        event::shown(event)
    });
    Ok(divide(events.collect::<Result<_, _>>()?))
}

/// Divides `events` into responses. There is always one.
fn divide(events: Vec<StoredEvent>) -> Vec<Vec<StoredEvent>> {
    let mut parts = Vec::new();
    let mut part = Vec::new();
    // For `next`.
    let mut bytes = FIELD_BYTES;
    for event in events {
        let size = event.encoded_len() + FIELD_BYTES;
        if bytes + size > RESPONSE_BYTES && !part.is_empty() {
            parts.push(std::mem::take(&mut part));
            bytes = FIELD_BYTES;
        }
        bytes += size;
        part.push(event);
    }
    parts.push(part);
    parts
}

#[cfg(test)]
mod tests {
    use lamport_persistence::{EventPage, StoredEvent};
    use prost::Message as _;

    use super::{PAGE_EVENTS, RESPONSE_BYTES, Read, divide};
    use crate::append::EventLimits;
    use crate::proto::events::{self, ReadRequest, ReadResponse};

    fn read(request: ReadRequest) -> Read {
        Read::new("orders".to_owned(), request, &EventLimits::default()).unwrap()
    }

    /// Reads the next page of a context with the head `head`, in which the events at `matches` match. Returns the
    /// positions in the page, and the next position for the client.
    fn step(read: &mut Read, matches: &[i64], head: i64) -> (Vec<i64>, Option<i64>) {
        let query = read.query();
        let limit = usize::try_from(query.limit).unwrap();
        let within =
            |position: &&i64| **position >= query.from && query.before.is_none_or(|before| **position < before);
        let mut found: Vec<i64> = matches.iter().filter(within).copied().collect();
        if query.newest_first {
            found.reverse();
        }
        found.truncate(limit);
        let event = |position: &i64| StoredEvent {
            position: *position,
            body: Vec::new(),
            tags: Vec::new(),
        };
        let page = EventPage {
            context_id: 5,
            head,
            events: found.iter().map(event).collect(),
            more: found.len() == limit,
        };
        let next = read.advance(&page);
        assert_eq!(read.query().context_id, Some(5));
        (found, next)
    }

    #[test]
    fn a_forward_read_ends_at_the_head_of_its_first_page() {
        let matches: Vec<i64> = (0..1_000).collect();
        let mut read = read(ReadRequest::default());
        assert_eq!(step(&mut read, &matches[..259], 259).1, None);
        assert!(!read.ended);
        // More events were stored in the meantime.
        assert_eq!(step(&mut read, &matches, 1_000), (vec![256, 257, 258], Some(259)));
        assert!(read.ended);
    }

    #[test]
    fn a_backward_read_says_first_where_it_started() {
        let matches: Vec<i64> = (0..PAGE_EVENTS + 3).collect();
        let request = ReadRequest {
            backward: true,
            ..ReadRequest::default()
        };
        let mut read = read(request);
        let (found, next) = step(&mut read, &matches, 1_000);
        assert_eq!((found.last(), next), (Some(&3), Some(1_000)));
        assert!(!read.ended);
        assert_eq!(step(&mut read, &matches, 2_000), (vec![2, 1, 0], None));
        assert!(read.ended);
    }

    #[test]
    fn a_read_ends_with_a_full_page_that_reaches_the_end_of_its_range() {
        let matches: Vec<i64> = (0..1_000).collect();
        for backward in [false, true] {
            let mut read = read(ReadRequest {
                backward,
                from: 100,
                before: Some(100 + PAGE_EVENTS),
                ..ReadRequest::default()
            });
            assert_eq!(step(&mut read, &matches, 1_000).1, Some(100 + PAGE_EVENTS));
            assert!(read.ended, "backward: {backward}");
        }
    }

    #[test]
    fn a_limit_ends_a_read_over_several_pages() {
        let matches: Vec<i64> = (0..1_000).map(|index| index * 2).collect();
        for (backward, last, next) in [
            (false, 2 * PAGE_EVENTS, Some(2 * PAGE_EVENTS + 1)),
            (true, 1_998 - 2 * PAGE_EVENTS, None),
        ] {
            let mut read = read(ReadRequest {
                backward,
                limit: PAGE_EVENTS + 1,
                ..ReadRequest::default()
            });
            step(&mut read, &matches, 5_000);
            assert!(!read.ended);
            assert_eq!(step(&mut read, &matches, 5_000), (vec![last], next));
            assert!(read.ended);
        }
    }

    #[test]
    fn a_response_has_one_mebibyte_or_one_larger_event() {
        let event = |bytes| events::StoredEvent {
            position: i64::MAX,
            event: Some(events::Event {
                payload: vec![7; bytes],
                ..events::Event::default()
            }),
        };
        let (half, larger) = (RESPONSE_BYTES / 2 - 40, RESPONSE_BYTES * 2);
        for (sizes, expected) in [
            (&[][..], &[0][..]),
            (&[half, half], &[2]),
            (&[half, half, half], &[2, 1]),
            (&[half, half + 60], &[1, 1]),
            (&[larger], &[1]),
            (&[1, larger, 1], &[1, 1, 1]),
        ] {
            let parts = divide(sizes.iter().copied().map(event).collect());
            let counts: Vec<_> = parts.iter().map(Vec::len).collect();
            assert_eq!(counts, expected, "{sizes:?}");
            for events in parts {
                let response = ReadResponse {
                    events,
                    next: Some(i64::MAX),
                    snapshot: None,
                };
                assert!(response.encoded_len() <= RESPONSE_BYTES || response.events.len() == 1);
            }
        }
    }
}

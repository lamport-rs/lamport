//! Where a page of events ends: with as many events as were asked for, or before the one that
//! would make it larger than [`PAGE_BYTES`].
//!
//! An event may have tens of megabytes, and a page is held for as long as its reader takes. So
//! an engine does not fetch the bodies of a page before it knows how large they are. Its first
//! statement brings the bodies of up to [`SENT_ALONG`] bytes, and only the size of a larger one.
//! What came of it is a [`Draft`], which is [cut](Draft::cut) to size, and then a second
//! statement reads the bodies that are left out of it by their positions. Most pages have none.
//! Tags all come with the first statement. They count when the page is cut, not before.
//!
//! Nothing here does I/O. The engines run the statements.

use std::collections::HashMap;
use std::sync::Arc;

use crate::{EventPage, Stored, Tag};

/// The most bytes of bodies and tags in one page, unless a single event is larger.
///
/// Not less than the memory of a context's last events holds
/// ([`ring::MAX_BYTES`](crate::ring::MAX_BYTES)), so that a page from there ends where the
/// database's does.
pub(crate) const PAGE_BYTES: usize = 4 << 20;

/// The largest body that comes with the statement that finds its event. The usual page of 256
/// events has no more than [`PAGE_BYTES`] of them.
pub(crate) const SENT_ALONG: usize = 16 << 10;

const _: () = assert!(
    PAGE_BYTES >= crate::ring::MAX_BYTES,
    "memory would return pages the database cuts"
);
const _: () = assert!(
    256 * SENT_ALONG <= PAGE_BYTES,
    "a first statement brings more bodies than a page has"
);

/// The body of an event that a read found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Body {
    /// As the database sent it.
    Read(Vec<u8>),
    /// As the node has it in memory.
    Held(Arc<[u8]>),
    /// Left out by the database, for having this many bytes.
    LeftOut(usize),
    /// Neither read nor known to be there.
    Missing,
}

impl Body {
    /// The body as a statement returned it: itself, or else its size, or else neither.
    pub(crate) fn sent(body: Option<Vec<u8>>, size: Option<i64>) -> Self {
        match (body, size) {
            (Some(body), _) => Self::Read(body),
            (None, Some(size)) => Self::LeftOut(usize::try_from(size).unwrap_or(0)),
            (None, None) => Self::Missing,
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Read(body) => body.len(),
            Self::Held(body) => body.len(),
            Self::LeftOut(size) => *size,
            Self::Missing => 0,
        }
    }
}

/// An event that a read found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Found {
    pub(crate) position: i64,
    pub(crate) body: Body,
    /// The tags of the event, if they were asked for.
    pub(crate) tags: Option<Vec<Tag>>,
}

/// A page before all of its bodies are read.
#[derive(Debug)]
pub(crate) struct Draft {
    /// The events, in the order they are read in.
    pub(crate) found: Vec<Found>,
    more: bool,
}

impl Draft {
    /// The events a read of up to `limit` found.
    pub(crate) fn of(found: Vec<Found>, limit: i64) -> Self {
        let more = i64::try_from(found.len()).unwrap_or(i64::MAX) >= limit;
        Self { found, more }
    }

    /// The positions of the events without a body whose size is not known either.
    pub(crate) fn missing(&self) -> Vec<i64> {
        self.positions(|body| matches!(body, Body::Missing))
    }

    /// The positions of the events whose bodies were left out for their size.
    pub(crate) fn left_out(&self) -> Vec<i64> {
        self.positions(|body| matches!(body, Body::LeftOut(_)))
    }

    fn positions(&self, wanted: impl Fn(&Body) -> bool) -> Vec<i64> {
        let found = self.found.iter().filter(|event| wanted(&event.body));
        found.map(|event| event.position).collect()
    }

    /// Ends the page before the event that would make it larger than [`PAGE_BYTES`]. The first
    /// event stays, however large it is.
    pub(crate) fn cut(&mut self) {
        let mut bytes = 0_usize;
        let fitting = self.found.iter().take_while(|event| {
            let tags = event.tags.iter().flatten();
            let tags: usize = tags.map(|tag| tag.key.len() + tag.value.len()).sum();
            bytes = bytes.saturating_add(event.body.len()).saturating_add(tags);
            bytes <= PAGE_BYTES
        });
        let fitting = fitting.count().max(1);
        if fitting < self.found.len() {
            self.found.truncate(fitting);
            self.more = true;
        }
    }

    /// Gives the events the bodies that were read for them by position.
    pub(crate) fn fill(&mut self, bodies: impl IntoIterator<Item = (i64, Body)>) {
        let mut bodies: HashMap<i64, Body> = bodies.into_iter().collect();
        for event in &mut self.found {
            if let Some(body) = bodies.remove(&event.position) {
                event.body = body;
            }
        }
    }

    /// The page, or `None` if a body is not there.
    pub(crate) fn page(self) -> Option<EventPage> {
        let stored = |event: Found| {
            let body = match event.body {
                Body::Read(body) => body,
                Body::Held(body) => body.to_vec(),
                Body::LeftOut(_) | Body::Missing => return None,
            };
            Some(Stored {
                position: event.position,
                body,
                tags: event.tags,
            })
        };
        Some(EventPage {
            events: self.found.into_iter().map(stored).collect::<Option<_>>()?,
            more: self.more,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{Body, Draft, Found, PAGE_BYTES};
    use crate::Tag;

    fn found(position: i64, body: Body) -> Found {
        Found {
            position,
            body,
            tags: None,
        }
    }

    /// A draft of events from position 0 on with bodies of `sizes`, cut.
    fn cut(sizes: &[usize], limit: i64) -> Draft {
        let events = (0..)
            .zip(sizes)
            .map(|(position, size)| found(position, Body::LeftOut(*size)));
        let mut draft = Draft::of(events.collect(), limit);
        draft.cut();
        draft
    }

    #[test]
    fn a_page_ends_before_the_event_that_is_too_much() {
        let half = PAGE_BYTES / 2;
        for (sizes, kept, more) in [
            (&[half, half][..], 2, false),
            (&[half, half, 0], 3, false),
            (&[half, half, 1], 2, true),
            (&[1, half, half, 1], 2, true),
            (&[PAGE_BYTES + 1], 1, false),
            (&[PAGE_BYTES + 1, 1], 1, true),
            (&[1, PAGE_BYTES * 9, 1], 1, true),
            (&[usize::MAX, usize::MAX], 1, true),
            (&[], 0, false),
        ] {
            let draft = cut(sizes, 100);
            assert_eq!((draft.found.len(), draft.more), (kept, more), "{sizes:?}");
        }
    }

    #[test]
    fn a_page_with_as_many_events_as_were_asked_for_may_have_more_behind_it() {
        assert!(cut(&[1, 1], 2).more);
        assert!(!cut(&[1, 1], 3).more);
    }

    #[test]
    fn tags_count_where_they_are_returned() {
        let tags = vec![Tag {
            key: vec![0; PAGE_BYTES / 2],
            value: vec![0; PAGE_BYTES / 2],
        }];
        let mut events = vec![found(0, Body::Read(vec![0])), found(1, Body::Read(Vec::new()))];
        events[1].tags = Some(tags);
        let mut draft = Draft::of(events, 100);
        draft.cut();
        assert_eq!((draft.found.len(), draft.more), (1, true));
    }

    #[test]
    fn bodies_are_filled_in_by_position_in_whatever_order_the_page_is() {
        let events = vec![
            found(9, Body::LeftOut(4)),
            found(7, Body::Read(b"seven".to_vec())),
            found(5, Body::Held(b"five"[..].into())),
            found(3, Body::Missing),
        ];
        let mut draft = Draft::of(events, 100);
        assert_eq!((draft.left_out(), draft.missing()), (vec![9], vec![3]));
        draft.fill([
            (3, Body::sent(Some(b"three".to_vec()), Some(5))),
            (9, Body::sent(Some(b"nine".to_vec()), Some(4))),
        ]);
        let page = draft.page().unwrap();
        let read: Vec<_> = page
            .events
            .iter()
            .map(|event| (event.position, event.body.as_slice()))
            .collect();
        assert_eq!(read, [(9, &b"nine"[..]), (7, b"seven"), (5, b"five"), (3, b"three")]);
    }

    #[test]
    fn there_is_no_page_without_one_of_its_bodies() {
        for body in [Body::Missing, Body::sent(None, Some(20_000))] {
            let mut draft = Draft::of(vec![found(0, body)], 100);
            draft.fill([]);
            assert_eq!(draft.page(), None);
        }
    }
}

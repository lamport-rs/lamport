//! Where a page of events ends: at the requested number of events, or before the one that would make it larger than
//! [`PAGE_BYTES`].
//!
//! An event can have tens of megabytes, and a page stays in memory until its reader has taken it. So an engine reads
//! no body before it knows the size. Its first statement returns bodies of up to [`SENT_ALONG`] bytes, and only the
//! size of a larger one. The result is a [`Draft`], which is [cut](Draft::cut) to size. A second statement reads the
//! large bodies that are left in it. Most pages have none.

use std::collections::HashMap;

use crate::{StoredEvent, Tag};

/// Number of bytes of bodies and tags in a page at most, unless it has a single event.
pub(crate) const PAGE_BYTES: usize = 4 << 20;

/// Size of the largest body that the statement that finds its event returns.
pub(crate) const SENT_ALONG: usize = 16 << 10;

const _: () = assert!(
    256 * SENT_ALONG <= PAGE_BYTES,
    "the first statement for a usual page returns more bodies than the page has"
);

/// The body of an event that a statement found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Body {
    Read(Vec<u8>),
    /// Left out because of its size, which is this number of bytes.
    LeftOut(usize),
}

impl Body {
    /// The body as a statement returned it: itself, or otherwise only its `size`.
    pub(crate) fn sent(body: Option<Vec<u8>>, size: i64) -> Self {
        body.map_or_else(|| Self::LeftOut(usize::try_from(size).unwrap_or(0)), Self::Read)
    }

    fn len(&self) -> usize {
        match self {
            Self::Read(body) => body.len(),
            Self::LeftOut(size) => *size,
        }
    }
}

/// An event that a statement found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Found {
    pub(crate) position: i64,
    pub(crate) body: Body,
    pub(crate) tags: Vec<Tag>,
}

impl Found {
    /// Number of bytes that count towards the size of the page.
    fn size(&self) -> usize {
        let tags: usize = self.tags.iter().map(Tag::size).sum();
        self.body.len().saturating_add(tags)
    }
}

/// A page before all of its bodies are read.
#[derive(Debug)]
pub(crate) struct Draft {
    /// The events, in the order of the page.
    found: Vec<Found>,
    /// Whether more events can follow.
    pub(crate) more: bool,
}

impl Draft {
    /// The events that a read of up to `limit` events found, cut to the size of a page.
    pub(crate) fn of(found: Vec<Found>, limit: i64) -> Self {
        let more = i64::try_from(found.len()).unwrap_or(i64::MAX) >= limit;
        let mut draft = Self { found, more };
        draft.cut();
        draft
    }

    /// Ends the page before the event that would make it larger than [`PAGE_BYTES`]. The first event stays, whatever
    /// its size.
    fn cut(&mut self) {
        let mut bytes = 0_usize;
        let fitting = self.found.iter().take_while(|event| {
            bytes = bytes.saturating_add(event.size());
            bytes <= PAGE_BYTES
        });
        let fitting = fitting.count().max(1);
        if fitting < self.found.len() {
            self.found.truncate(fitting);
            self.more = true;
        }
    }

    /// The positions of the events whose bodies were left out.
    pub(crate) fn left_out(&self) -> Vec<i64> {
        let left_out = self.found.iter().filter(|event| matches!(event.body, Body::LeftOut(_)));
        left_out.map(|event| event.position).collect()
    }

    /// The events of the page, with the `bodies` that were left out, by position. `None` if one of them is missing.
    pub(crate) fn with_bodies(self, bodies: impl IntoIterator<Item = (i64, Vec<u8>)>) -> Option<Vec<StoredEvent>> {
        let mut bodies: HashMap<i64, Vec<u8>> = bodies.into_iter().collect();
        let stored = |event: Found| {
            Some(StoredEvent {
                position: event.position,
                body: match event.body {
                    Body::Read(body) => body,
                    Body::LeftOut(_) => bodies.remove(&event.position)?,
                },
                tags: event.tags,
            })
        };
        self.found.into_iter().map(stored).collect()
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
            tags: Vec::new(),
        }
    }

    /// A draft of events from position 0 on with bodies of `sizes`.
    fn draft(sizes: &[usize], limit: i64) -> Draft {
        let events = (0..)
            .zip(sizes)
            .map(|(position, size)| found(position, Body::LeftOut(*size)));
        Draft::of(events.collect(), limit)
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
            let draft = draft(sizes, 100);
            assert_eq!((draft.found.len(), draft.more), (kept, more), "{sizes:?}");
        }
    }

    #[test]
    fn a_page_with_the_requested_number_of_events_can_be_followed_by_more() {
        assert!(draft(&[1, 1], 2).more);
        assert!(!draft(&[1, 1], 3).more);
    }

    #[test]
    fn tags_count_towards_the_size_of_a_page() {
        let tags = vec![Tag {
            key: vec![0; PAGE_BYTES / 2],
            value: vec![0; PAGE_BYTES / 2],
        }];
        let mut events = vec![found(0, Body::Read(vec![0])), found(1, Body::Read(Vec::new()))];
        events[1].tags = tags;
        let draft = Draft::of(events, 100);
        assert_eq!((draft.found.len(), draft.more), (1, true));
    }

    #[test]
    fn bodies_are_filled_in_by_position() {
        let events = vec![
            found(9, Body::LeftOut(4)),
            found(7, Body::Read(b"seven".to_vec())),
            found(3, Body::LeftOut(5)),
        ];
        let draft = Draft::of(events, 100);
        assert_eq!(draft.left_out(), [9, 3]);
        let bodies = [(3, b"three".to_vec()), (9, b"nine".to_vec())];
        let page = draft.with_bodies(bodies).unwrap();
        let read: Vec<_> = page
            .iter()
            .map(|event| (event.position, event.body.as_slice()))
            .collect();
        assert_eq!(read, [(9, &b"nine"[..]), (7, b"seven"), (3, b"three")]);
    }

    #[test]
    fn a_page_without_one_of_its_bodies_is_none() {
        assert_eq!(draft(&[20_000], 100).with_bodies([]), None);
    }
}

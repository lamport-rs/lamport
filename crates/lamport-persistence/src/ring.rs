//! The events of a context from some position on, one after another, kept in memory.
//!
//! What the node appended last ([`Tail`](crate::tail::Tail)) and what it read of other nodes'
//! appends ([`Shared`](crate::shared::Shared)) are both held so. A ring knows the events it
//! holds and nothing of what lies beyond them: whether its end is the head of the context is
//! for its owner to say.

use std::collections::VecDeque;
use std::sync::Arc;

use crate::dcb::{Criterion, NewDcbEvent, Tag, selects_everything};
use crate::{EventPage, Stored};

/// Most events the ring of one context holds; past it, the oldest are forgotten. A stream
/// that follows the head reads what the last transaction or two appended, which is rarely
/// more than a few hundred events; this leaves room for streams that lag a little.
pub(crate) const MAX_EVENTS: usize = 4096;

/// Most bytes the ring of one context holds, counting each event's body, name, and tags
/// with what holding them costs besides; past it, the oldest events are forgotten. An event
/// larger than this on its own leaves the ring empty, still at its end.
pub(crate) const MAX_BYTES: usize = 4 << 20;

/// What it costs to hold an event besides the bytes of its fields.
const EVENT_OVERHEAD: usize = std::mem::size_of::<NewDcbEvent>() + 2 * std::mem::size_of::<usize>();

/// What holding `event` costs.
pub(crate) fn cost(event: &NewDcbEvent) -> usize {
    let tags: usize = event
        .tags
        .iter()
        .map(|tag| tag.key.len() + tag.value.len() + std::mem::size_of::<Tag>())
        .sum();
    EVENT_OVERHEAD + event.body.len() + event.name.len() + tags
}

/// Converts a count of events to a distance between positions.
fn position(count: usize) -> i64 {
    i64::try_from(count).unwrap_or(i64::MAX)
}

/// The events of one context from `start` on, one after another.
#[derive(Debug)]
pub(crate) struct Ring {
    /// Position of the first event held.
    start: i64,
    events: VecDeque<Arc<NewDcbEvent>>,
    /// What the events cost, as [`MAX_BYTES`] counts it.
    bytes: usize,
}

/// Events of a ring that matched, with their positions.
#[derive(Debug)]
pub(crate) struct Matches {
    events: Vec<(i64, Arc<NewDcbEvent>)>,
    /// Whether the read's limit ended the search, so that there may be more.
    pub(crate) full: bool,
}

impl Matches {
    /// The page the database would return, with the tags of its events if `tags` is set.
    pub(crate) fn page(self, tags: bool) -> EventPage {
        let events = self
            .events
            .into_iter()
            .map(|(position, event)| Stored {
                position,
                body: event.body.clone(),
                tags: tags.then(|| event.tags.clone()),
            })
            .collect();
        EventPage {
            events,
            more: self.full,
        }
    }
}

impl Ring {
    /// A ring without events, which goes on from `start`.
    pub(crate) fn at(start: i64) -> Self {
        Self {
            start,
            events: VecDeque::new(),
            bytes: 0,
        }
    }

    /// The position of the first event held.
    pub(crate) fn start(&self) -> i64 {
        self.start
    }

    /// The position after the last event held.
    pub(crate) fn end(&self) -> i64 {
        self.start + position(self.events.len())
    }

    /// The event at `position`, which must lie in `start..end`.
    pub(crate) fn get(&self, position: i64) -> &Arc<NewDcbEvent> {
        &self.events[usize::try_from(position - self.start).unwrap_or(usize::MAX)]
    }

    /// Adds `event` at the end, and forgets the oldest past what a ring may hold.
    pub(crate) fn push(&mut self, mut event: NewDcbEvent) {
        // A tag given twice is held once, where it was first given, as the database holds it.
        let mut index = 1;
        while index < event.tags.len() {
            if event.tags[..index].contains(&event.tags[index]) {
                event.tags.remove(index);
            } else {
                index += 1;
            }
        }
        self.bytes += cost(&event);
        self.events.push_back(Arc::new(event));
        while self.events.len() > MAX_EVENTS || self.bytes > MAX_BYTES {
            self.pop();
        }
    }

    /// Forgets the event at `position` and every event before it, so that what is held stays
    /// one after another. A position past the end forgets nothing.
    pub(crate) fn forget_through(&mut self, position: i64) {
        if position < self.end() {
            while self.start <= position {
                self.pop();
            }
        }
    }

    fn pop(&mut self) {
        if let Some(event) = self.events.pop_front() {
            self.bytes -= cost(&event);
            self.start += 1;
        }
    }

    /// The events in `from..before`, below the end, that match `criteria`, up to `limit` of
    /// them; `None` for a limit the database treats otherwise. The ring must hold `from`, or
    /// end there.
    pub(crate) fn matching(&self, from: i64, before: i64, criteria: &[Criterion], limit: i64) -> Option<Matches> {
        let limit = usize::try_from(limit).ok().filter(|limit| *limit > 0)?;
        Some(self.select(from..before.min(self.end()), criteria, limit))
    }

    /// As [`Ring::matching`], from the event before `before` back to the first one held.
    pub(crate) fn matching_backward(&self, before: i64, criteria: &[Criterion], limit: i64) -> Option<Matches> {
        let limit = usize::try_from(limit).ok().filter(|limit| *limit > 0)?;
        Some(self.select((self.start..before.min(self.end())).rev(), criteria, limit))
    }

    fn select(&self, positions: impl Iterator<Item = i64>, criteria: &[Criterion], limit: usize) -> Matches {
        let everything = selects_everything(criteria);
        let mut events = Vec::new();
        for position in positions {
            let event = self.get(position);
            if everything || criteria.iter().any(|criterion| criterion.matches(event)) {
                events.push((position, Arc::clone(event)));
                if events.len() == limit {
                    return Matches { events, full: true };
                }
            }
        }
        Matches { events, full: false }
    }
}

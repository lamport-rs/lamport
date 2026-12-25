//! How much a client may send before it is refused.
//!
//! What a client sends costs the node memory and the database time, for every client of the
//! node. Each limit is far above what an application needs, and can be set where one needs more.

use tonic::Status;

use crate::coded;
use crate::expression::MAX_FILTER_DEPTH;
use crate::proto::compat::APPEND_TOO_LARGE_CODE;

/// The most a client may send of what the node keeps in memory or has the database do at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Segments of a persistent stream, when it is created or changed.
    pub stream_segments: usize,
    /// Bytes in the text of a filter or an ad-hoc query.
    pub filter_bytes: usize,
    /// Parentheses and `not`s inside each other in a filter, at most
    /// [`Limits::HIGHEST_FILTER_DEPTH`].
    pub filter_depth: usize,
    /// Conditions in a filter. Each value in the list of an `in` counts as one.
    pub filter_terms: usize,
    /// Events in one append.
    pub append_events: usize,
    /// Bytes of the events in one append, as the client sends them.
    pub append_bytes: usize,
}

impl Limits {
    /// Highest [`Limits::filter_depth`]: each level is a call within a call when an event is
    /// compared with the filter, and the stack has to hold them all.
    pub const HIGHEST_FILTER_DEPTH: usize = MAX_FILTER_DEPTH;
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            stream_segments: 1_024,
            filter_bytes: 16 * 1_024,
            filter_depth: 64,
            filter_terms: 1_024,
            append_events: 10_000,
            append_bytes: 64 * 1_024 * 1_024,
        }
    }
}

/// What an append holds so far, counted as it is received, so that one that is too large is
/// refused before the node keeps all of it.
#[derive(Debug)]
pub(crate) struct AppendSize {
    limits: Limits,
    events: usize,
    bytes: usize,
}

impl AppendSize {
    pub(crate) fn new(limits: Limits) -> Self {
        Self {
            limits,
            events: 0,
            bytes: 0,
        }
    }

    /// Counts a message of `bytes` bytes with `events` events.
    ///
    /// # Errors
    ///
    /// Returns the refusal of the append if it is larger than the limits with that message.
    pub(crate) fn add(&mut self, events: usize, bytes: usize) -> Result<(), Status> {
        self.events = self.events.saturating_add(events);
        self.bytes = self.bytes.saturating_add(bytes);
        let Limits {
            append_events,
            append_bytes,
            ..
        } = self.limits;
        let message = if self.events > append_events {
            format!("an append holds at most {append_events} events")
        } else if self.bytes > append_bytes {
            format!("an append holds at most {append_bytes} bytes")
        } else {
            return Ok(());
        };
        Err(coded(Status::cancelled(message), APPEND_TOO_LARGE_CODE))
    }
}

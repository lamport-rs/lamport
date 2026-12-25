//! How much a client may send before it is refused.
//!
//! What a client sends costs the node memory and the database time, for every client of the
//! node. Each limit is far above what an application needs, and can be set where one needs more.

use crate::expression::MAX_FILTER_DEPTH;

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
        }
    }
}

//! The stored events that stay in memory: the new ones of each context in [`Tail`], and those that reads returned in
//! [`Histories`].
//!
//! Stored events never change, but they can go: with their context, or with the latest commits of the database. The
//! subscription to changes tells of both, so nothing is kept without one.

use std::sync::Arc;

use lamport_telemetry::{names, whole};

use crate::StoreSettings;
use crate::histories::Histories;
use crate::tail::Tail;

/// Records as a metric whether a read found events in `cache`.
pub(crate) fn looked_up(cache: &'static str, found: bool) {
    let result = if found { "hit" } else { "miss" };
    metrics::counter!(names::CACHE_READS, "cache" => cache, "result" => result).increment(1);
}

/// Whether events can be kept, as part of what keeps them.
#[derive(Debug, Default)]
pub(crate) struct Gate {
    /// Number of open subscriptions to changes.
    listening: usize,
    /// How often the events of a context or of all were dropped.
    emptied: u64,
}

/// The moment before a statement, if its events can be kept.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Began(Option<u64>);

impl Gate {
    /// Notes that a statement begins.
    pub(crate) fn begin(&self) -> Began {
        Began((self.listening > 0).then_some(self.emptied))
    }

    /// Whether the events of a statement that began at `began` can be kept: nothing was dropped since then.
    pub(crate) fn allows(&self, began: Began) -> bool {
        began.0 == Some(self.emptied)
    }

    /// Notes that events were dropped. Those of a statement under way can't be kept either.
    pub(crate) fn emptied(&mut self) {
        self.emptied += 1;
    }

    /// Notes that a subscription to changes was opened. What happened before it is unknown.
    pub(crate) fn open(&mut self) {
        self.listening += 1;
        self.emptied();
    }

    /// Notes that a subscription to changes ended.
    pub(crate) fn close(&mut self) {
        self.listening -= 1;
        self.emptied();
    }
}

/// The stored events in memory; see the module.
#[derive(Debug)]
pub(crate) struct Memory {
    pub(crate) tail: Tail,
    pub(crate) histories: Histories,
}

impl Memory {
    /// Keeps nothing yet, and later up to the limits of `settings`.
    pub(crate) fn new(settings: StoreSettings) -> Self {
        Self {
            tail: Tail::new(settings.new_events_cache_bytes),
            histories: Histories::new(settings.read_cache_bytes),
        }
    }

    /// Drops the events of `context`, which was deleted or has lost some.
    pub(crate) fn forget(&self, context: &str) {
        self.tail.forget(context);
        self.histories.forget(context);
    }

    /// Records as metrics how many bytes of events are here.
    pub(crate) fn report(&self) {
        for (cache, bytes) in [("new_events", self.tail.bytes()), ("reads", self.histories.bytes())] {
            metrics::gauge!(names::CACHE_BYTES, "cache" => cache).set(whole(bytes as u64));
        }
    }

    /// Notes that a subscription to changes was opened.
    pub(crate) fn listen(self: &Arc<Self>) -> Listening {
        self.tail.open();
        self.histories.open();
        Listening(Arc::clone(self))
    }
}

/// An open subscription to changes. Dropping it empties the memory.
#[derive(Debug)]
pub(crate) struct Listening(Arc<Memory>);

impl Listening {
    /// Drops the events of a deleted context.
    pub(crate) fn deleted(&self, context: &str) {
        self.0.forget(context);
    }
}

impl Drop for Listening {
    fn drop(&mut self) {
        self.0.tail.close();
        self.0.histories.close();
    }
}

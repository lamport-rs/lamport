//! The memory of what is queued on a node.

use std::sync::atomic::{AtomicUsize, Ordering};

/// Counts the bytes of the commands and queries that are queued on a node, and of open live queries, up to a limit.
///
/// The buses of a node share it, so each can use what the other one leaves.
#[derive(Debug)]
pub struct QueuedBytes {
    limit: usize,
    // The number guards no other memory, so its order with other changes doesn't matter.
    used: AtomicUsize,
}

impl QueuedBytes {
    pub(crate) const fn new(limit: usize) -> Self {
        Self {
            limit,
            used: AtomicUsize::new(0),
        }
    }

    /// Adds `size` and returns whether it fits. It always fits if it is `delivered` at once.
    pub(crate) fn add(&self, size: usize, delivered: bool) -> bool {
        let limit = if delivered { usize::MAX } else { self.limit };
        let add = |used: usize| Some(used.saturating_add(size)).filter(|used| *used <= limit);
        self.used.try_update(Ordering::Relaxed, Ordering::Relaxed, add).is_ok()
    }

    /// Removes `size`, which was added before.
    pub(crate) fn remove(&self, size: usize) {
        self.used.fetch_sub(size, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }
}

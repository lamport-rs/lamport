//! Reclaiming deleted contexts: removing what they stored, a batch at a time.
//!
//! This follows how Temporal deletes a namespace. Deleting a context is a short transaction
//! that frees its name and makes it unreachable; what it stored (events, tags, snapshots) is
//! removed afterwards by every node in the background, in transactions of a bounded number
//! of rows with a pause between them, so that no transaction runs as long as the context is
//! large, the write-ahead log and a replica take the removal at a pace, and vacuum keeps up.
//!
//! Nothing has to be remembered of a reclaim under way: what is left of a deleted context is
//! its progress. A node that stops in the middle leaves the rest to whichever node looks
//! next, and nodes that look at the same time work on different contexts.

use std::time::Duration;

use lamport_persistence::{Reclaimed, Store};
use tokio::sync::Notify;

/// How deleted contexts are reclaimed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReclaimSettings {
    /// Most rows removed in one transaction.
    pub batch_rows: i64,
    /// Pause after each transaction, which sets the pace of a reclaim.
    pub pause: Duration,
    /// How often a node looks for deleted contexts while there are none, besides when it
    /// hears that one was deleted.
    pub interval: Duration,
}

impl Default for ReclaimSettings {
    fn default() -> Self {
        Self {
            batch_rows: 5_000,
            pause: Duration::from_millis(20),
            interval: Duration::from_secs(10),
        }
    }
}

/// How long a node waits after a failure to reclaim before it tries again.
const AFTER_FAILURE: Duration = Duration::from_secs(5);

/// Reclaims deleted contexts until `stop` completes: whenever `deleted` says one was
/// deleted, and every interval.
pub(crate) async fn run(store: &Store, settings: ReclaimSettings, deleted: &Notify, stop: impl Future<Output = ()>) {
    tokio::pin!(stop);
    loop {
        let rest = loop {
            match store.reclaim(settings.batch_rows).await {
                Ok(Reclaimed::Rows(_)) => {}
                Ok(Reclaimed::Context) => {
                    tracing::info!(name: "eventstore.reclaim.done", "a deleted context is reclaimed");
                }
                Ok(Reclaimed::Nothing) => break settings.interval,
                Err(error) => {
                    tracing::warn!(name: "eventstore.reclaim.failed", error = %error, "cannot reclaim a deleted context");
                    break AFTER_FAILURE;
                }
            }
            tokio::select! {
                () = &mut stop => return,
                () = tokio::time::sleep(settings.pause) => {}
            }
        };
        tokio::select! {
            () = &mut stop => return,
            () = tokio::time::sleep(rest) => {}
            () = deleted.notified() => {}
        }
    }
}

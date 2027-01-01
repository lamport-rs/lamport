//! The removal of what nobody can read anymore: the rows of deleted contexts, and old append receipts.
//!
//! The deletion of a context only frees its name. What it stored is removed afterwards, in transactions with a limited
//! number of rows and a pause in between, so that no transaction takes longer the larger the context is, and the
//! replicas and the vacuum of the database keep up.
//!
//! The rows that are left are the progress of a removal. If a node stops, another one continues, and nodes that remove
//! at the same time work on different contexts.

use std::time::Duration;

use lamport_persistence::{Reclaimed, Store};
use tokio::sync::Notify;
use tokio::time::{MissedTickBehavior, interval, sleep};

/// Number of rows that one transaction removes at most.
const BATCH_ROWS: i64 = 5000;

/// The pause after each transaction.
const PAUSE: Duration = Duration::from_millis(20);

/// How often a node looks for deleted contexts, besides after a deletion of its own. It finds the rows that other nodes
/// left when they stopped.
const INTERVAL: Duration = Duration::from_secs(10);

/// How long a node waits after a failure.
const AFTER_FAILURE: Duration = Duration::from_secs(5);

/// How long an append can be repeated under its write identifier.
const RECEIPT_AGE: Duration = Duration::from_mins(10);

/// How often a node removes old receipts.
const RECEIPT_INTERVAL: Duration = Duration::from_mins(1);

/// Removes what deleted contexts stored: when `deleted` is notified, and at intervals. Never returns.
pub(crate) async fn reclaim(store: &Store, deleted: &Notify) {
    loop {
        let rest = match store.reclaim(BATCH_ROWS).await {
            Ok(Reclaimed::Rows(_)) => PAUSE,
            Ok(Reclaimed::Context) => {
                tracing::info!(name: "eventstore.reclaim.done", "removed everything that a deleted context stored");
                PAUSE
            }
            Ok(Reclaimed::Nothing) => {
                tokio::select! {
                    () = sleep(INTERVAL) => {}
                    () = deleted.notified() => {}
                }
                continue;
            }
            Err(error) => {
                tracing::warn!(
                    name: "eventstore.reclaim.failed",
                    error = %error,
                    "cannot remove what a deleted context stored",
                );
                AFTER_FAILURE
            }
        };
        sleep(rest).await;
    }
}

/// Removes append receipts that are older than [`RECEIPT_AGE`], at intervals. Never returns.
pub(crate) async fn remove_receipts(store: &Store) {
    let mut ticks = interval(RECEIPT_INTERVAL);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        if let Err(error) = store.remove_receipts(RECEIPT_AGE).await {
            tracing::warn!(name: "eventstore.receipts.failed", error = %error, "cannot remove old append receipts");
        }
    }
}

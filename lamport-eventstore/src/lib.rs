//! The event store of a node: the storage, and the watches on its contexts.
//!
//! The stream of a handler belongs to a context, and has to end when any node deletes that context. So each node
//! follows the changes in the database ([`EventStore::follow`]), and ends the [`Watch`]es on a deleted context.
//! Meanwhile, it removes what deleted contexts stored, and old append receipts.

pub mod record;

mod cleanup;
mod watches;

use std::time::Duration;

use lamport_persistence::{Change, Result, Store};
use tokio::sync::{Notify, watch};
use tokio::time::MissedTickBehavior;

use crate::watches::Watches;

/// How long passes at least between two attempts to subscribe to changes, or to look for deleted contexts.
const RETRY: Duration = Duration::from_secs(1);

/// The storage of a node, and who waits for changes in it.
#[derive(Debug)]
pub struct EventStore {
    store: Store,
    watches: Watches,
    /// Notified when the node is subscribed to changes again, and can have missed some.
    subscribed: Notify,
    /// Notified when a context was deleted, and what it stored can be removed.
    deleted: Notify,
}

/// A watch on a context that existed when the watch began.
#[derive(Debug)]
pub struct Watch(watch::Receiver<()>);

impl Watch {
    /// Waits until the context is deleted, by this node or another one.
    pub async fn deleted(&mut self) {
        while self.0.changed().await.is_ok() {}
    }
}

impl EventStore {
    /// Creates the event store on `store`. Deletions by other nodes are noticed while [`Self::follow`] runs.
    #[must_use]
    pub fn new(store: Store) -> Self {
        Self {
            store,
            watches: Watches::default(),
            subscribed: Notify::new(),
            deleted: Notify::new(),
        }
    }

    /// The storage. To delete a context, use [`Self::delete_context`].
    #[must_use]
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Watches `context`. Returns `None` if it doesn't exist.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn watch(&self, context: &str) -> Result<Option<Watch>> {
        // Before the look, or a context that is deleted in between would seem to be there.
        let watch = Watch(self.watches.subscribe(context));
        Ok(self.store.has_context(context).await?.then_some(watch))
    }

    /// Deletes a context, and ends the watches on it. Returns `false` if it did not exist.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn delete_context(&self, name: &str) -> Result<bool> {
        let deleted = self.store.delete_context(name).await?;
        self.watches.remove(name);
        self.deleted.notify_one();
        Ok(deleted)
    }

    /// Ends the watches on contexts that other nodes delete, and removes what deleted contexts stored and old append
    /// receipts. Never returns.
    ///
    /// One transaction removes at most `batch_rows` rows of a deleted context. Run it once per store.
    pub async fn follow(&self, batch_rows: i64) {
        tokio::join!(
            self.listen(),
            self.end_deleted(),
            cleanup::reclaim(&self.store, &self.deleted, batch_rows),
            cleanup::remove_receipts(&self.store),
        );
    }

    /// Subscribes to changes, again whenever the subscription is lost, and ends the watches on deleted contexts.
    async fn listen(&self) {
        let mut attempts = tokio::time::interval(RETRY);
        attempts.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            attempts.tick().await;
            let mut changes = match self.store.changes().await {
                Ok(changes) => changes,
                Err(error) => {
                    tracing::warn!(name: "eventstore.subscribe.failed", error = %error, "cannot subscribe to changes");
                    continue;
                }
            };
            self.subscribed.notify_one();
            while let Change::Deleted(context) = changes.next().await {
                self.watches.remove(&context);
            }
            tracing::warn!(
                name: "eventstore.subscription.interrupted",
                "lost the subscription to changes, subscribing again",
            );
        }
    }

    /// Ends the watches on contexts that were deleted while this node had no subscription, each time that there is one
    /// again.
    async fn end_deleted(&self) {
        loop {
            self.subscribed.notified().await;
            let watched = self.watches.names();
            if watched.is_empty() {
                continue;
            }
            match self.store.contexts().await {
                Ok(contexts) => {
                    for name in watched.iter().filter(|name| !contexts.contains(name)) {
                        self.watches.remove(name);
                    }
                }
                Err(error) => {
                    tracing::warn!(name: "eventstore.deleted.failed", error = %error, "cannot look for deleted contexts");
                    tokio::time::sleep(RETRY).await;
                    self.subscribed.notify_one();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use lamport_persistence::{AppendSettings, Database, Store};
    use tokio::time::timeout;

    use super::{EventStore, Watch};

    const SOON: Duration = Duration::from_secs(5);

    /// An event store with the contexts `orders` and `invoices`.
    async fn with_contexts() -> EventStore {
        let store = Store::open(&Database::Embedded { path: None }, AppendSettings::default())
            .await
            .unwrap();
        for name in ["orders", "invoices"] {
            store.create_context(name).await.unwrap();
        }
        EventStore::new(store)
    }

    async fn watch(events: &EventStore, context: &str) -> Watch {
        events.watch(context).await.unwrap().expect("the context exists")
    }

    async fn is_open(watch: &mut Watch) -> bool {
        timeout(Duration::from_millis(50), watch.deleted()).await.is_err()
    }

    #[tokio::test]
    async fn a_context_that_does_not_exist_is_not_watched() {
        let events = with_contexts().await;
        assert!(events.watch("payments").await.unwrap().is_none());
        events.store().create_context("payments").await.unwrap();
        watch(&events, "payments").await;
    }

    #[tokio::test]
    async fn a_deletion_ends_the_watches_on_its_context() {
        let events = with_contexts().await;
        let (mut first, mut second) = (watch(&events, "orders").await, watch(&events, "orders").await);
        let mut other = watch(&events, "invoices").await;
        assert!(is_open(&mut first).await);

        assert!(events.delete_context("orders").await.unwrap());
        for watch in [&mut first, &mut second] {
            timeout(SOON, watch.deleted()).await.unwrap();
        }
        assert!(is_open(&mut other).await);
        assert!(events.watch("orders").await.unwrap().is_none());

        // A new context with the same name.
        events.store().create_context("orders").await.unwrap();
        assert!(is_open(&mut watch(&events, "orders").await).await);
    }

    /// Without [`EventStore::delete_context`], the deletion is the one of another node.
    #[tokio::test]
    async fn a_deletion_by_another_node_ends_the_watches_also_if_it_was_missed() {
        let events = with_contexts().await;
        let [mut orders, mut invoices] = [watch(&events, "orders").await, watch(&events, "invoices").await];
        events.store().delete_context("orders").await.unwrap();
        assert!(is_open(&mut orders).await, "nobody follows the changes yet");

        let followed = async {
            timeout(SOON, orders.deleted()).await.unwrap();
            assert!(is_open(&mut invoices).await);
            events.store().delete_context("invoices").await.unwrap();
            timeout(SOON, invoices.deleted()).await.unwrap();
        };
        tokio::select! {
            () = events.follow(5000) => panic!("it never returns"),
            () = followed => {}
        }
    }
}

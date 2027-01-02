//! The event store of a node: the storage, and the watches on its contexts.
//!
//! The stream of a handler belongs to a context, and has to end when any node deletes that context. So each node
//! follows the changes in the database ([`EventStore::follow`]), and ends the [`Watch`]es on a deleted context.
//! Meanwhile, it removes what deleted contexts stored, and old append receipts.
//!
//! A follower of a context waits for an [`AppendWatch`], and then reads what is new. A node notifies the followers of
//! the appends that it stores itself, because only one server uses a database.
//!
//! The module [`delivery`] divides the events of a subscription between its consumers.

pub mod delivery;
pub mod record;

mod cleanup;
mod watches;

use std::sync::Arc;
use std::time::Duration;

use lamport_persistence::{Change, Result, Store, Subscription, SubscriptionChange};
use lamport_telemetry::names;
use tokio::sync::{Notify, watch};
use tokio::time::MissedTickBehavior;

use crate::delivery::Groups;
use crate::watches::Watches;

/// How long passes at least between two attempts to subscribe to changes, to look for deleted contexts, or to divide
/// the segments of a subscription.
const RETRY: Duration = Duration::from_secs(1);

/// The storage of a node, and who waits for changes in it.
#[derive(Debug)]
pub struct EventStore {
    store: Store,
    /// Who waits for the deletion of a context.
    watches: Watches,
    /// Who waits for appends to a context.
    followers: Arc<Watches>,
    /// Who consumes the subscriptions.
    groups: Arc<Groups>,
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

/// A watch on the appends to a context.
#[derive(Debug)]
pub struct AppendWatch(watch::Receiver<()>);

impl AppendWatch {
    /// Waits until the context can have changed since this was last called, or since the watch began: by an append, or
    /// by its deletion.
    pub async fn changed(&mut self) {
        if self.0.changed().await.is_err() {
            // The sender stays for as long as the event store, and nothing changes after that.
            std::future::pending::<()>().await;
        }
    }
}

impl EventStore {
    /// Creates the event store on `store`. Deletions by other nodes are noticed while [`Self::follow`] runs.
    #[must_use]
    pub fn new(store: Store) -> Self {
        let followers = Arc::new(Watches::default());
        store.listen(Arc::<Watches>::clone(&followers));
        Self {
            store,
            watches: Watches::default(),
            followers,
            groups: Arc::default(),
            subscribed: Notify::new(),
            deleted: Notify::new(),
        }
    }

    /// The storage. To delete a context, or to change a subscription, use the methods of this type.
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

    /// Watches the appends to `context`, whether it exists or not. Begin before the first read, so that no append is
    /// missed in between.
    #[must_use]
    pub fn watch_appends(&self, context: &str) -> AppendWatch {
        AppendWatch(self.followers.subscribe(context))
    }

    /// Deletes a context, and ends the watches on it. Returns `false` if it did not exist.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn delete_context(&self, name: &str) -> Result<bool> {
        let deleted = self.store.delete_context(name).await?;
        self.end(name);
        self.deleted.notify_one();
        Ok(deleted)
    }

    /// Changes a subscription as [`Store::change_subscription`] does. Its consumers follow the change, also if this is
    /// dropped halfway.
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist or the database fails.
    pub async fn change_subscription(
        &self,
        context: &str,
        name: &str,
        change: SubscriptionChange<'_>,
    ) -> Result<Option<(bool, Subscription)>> {
        let _look = self.groups.look_after(context, name);
        self.store.change_subscription(context, name, change).await
    }

    /// Resets a subscription as [`Store::reset_subscription`] does. Its consumers follow, as for
    /// [`Self::change_subscription`].
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist, the position is beyond its head, or the database fails.
    pub async fn reset_subscription(&self, context: &str, name: &str, position: i64) -> Result<bool> {
        let _look = self.groups.look_after(context, name);
        self.store.reset_subscription(context, name, position).await
    }

    /// Pauses or resumes a subscription as [`Store::pause_subscription`] does. Its consumers follow, as for
    /// [`Self::change_subscription`].
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist or the database fails.
    pub async fn pause_subscription(&self, context: &str, name: &str, paused: bool) -> Result<bool> {
        let _look = self.groups.look_after(context, name);
        self.store.pause_subscription(context, name, paused).await
    }

    /// Deletes a subscription as [`Store::delete_subscription`] does. Its consumers follow, as for
    /// [`Self::change_subscription`].
    ///
    /// # Errors
    ///
    /// Returns an error if the context doesn't exist or the database fails.
    pub async fn delete_subscription(&self, context: &str, name: &str) -> Result<bool> {
        let _look = self.groups.look_after(context, name);
        self.store.delete_subscription(context, name).await
    }

    /// Returns the name of the consumer of each segment that has one, in a subscription with `segments`.
    #[must_use]
    pub fn holders(&self, context: &str, name: &str, segments: i32) -> Vec<(i32, String)> {
        self.groups.holders(context, name, segments)
    }

    /// Ends the watches on a deleted context. Its followers find out with their next read, whose context is gone.
    fn end(&self, name: &str) {
        self.watches.remove(name);
        self.followers.changed(name);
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
        let reachable = metrics::gauge!(names::DATABASE_REACHABLE);
        let mut attempts = tokio::time::interval(RETRY);
        attempts.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            attempts.tick().await;
            let mut changes = match self.store.changes().await {
                Ok(changes) => changes,
                Err(error) => {
                    reachable.set(0);
                    tracing::warn!(name: "eventstore.subscribe.failed", error = %error, "cannot subscribe to changes");
                    continue;
                }
            };
            reachable.set(1);
            self.subscribed.notify_one();
            // The database was away, and can have lost commits, or stored appends after their followers had looked.
            self.followers.all_changed();
            self.groups.look_at_all();
            while let Change::Deleted(context) = changes.next().await {
                self.end(&context);
            }
            reachable.set(0);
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

    use lamport_persistence::{Append, Database, NewEvent, Password, PostgresServer, Schema, Store, StoreSettings};
    use lamport_testing::{PASSWORD, Postgres, Relay};
    use tokio::time::timeout;

    use super::{AppendWatch, EventStore, Watch};

    const SOON: Duration = Duration::from_secs(5);

    /// An event store with the contexts `orders` and `invoices`.
    async fn with_contexts() -> EventStore {
        let store = Store::open(&Database::Embedded { path: None }, StoreSettings::default())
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

    async fn append(events: &EventStore, context: &str) {
        let event = NewEvent {
            timestamp: 0,
            name: "Placed".to_owned(),
            tags: Vec::new(),
            body: Vec::new(),
        };
        let append = Append {
            events: vec![event],
            ..Append::default()
        };
        events.store().append(context, append).await.unwrap();
    }

    async fn is_quiet(watch: &mut AppendWatch) -> bool {
        timeout(Duration::from_millis(50), watch.changed()).await.is_err()
    }

    #[tokio::test]
    async fn an_append_and_a_deletion_wake_the_followers_of_their_context() {
        let events = with_contexts().await;
        let (mut orders, mut invoices) = (events.watch_appends("orders"), events.watch_appends("invoices"));
        append(&events, "orders").await;
        append(&events, "orders").await;
        timeout(SOON, orders.changed()).await.unwrap();
        assert!(is_quiet(&mut orders).await, "once is enough for both");
        events.delete_context("orders").await.unwrap();
        timeout(SOON, orders.changed()).await.unwrap();
        assert!(is_quiet(&mut invoices).await);

        // A new context with the same name.
        events.store().create_context("orders").await.unwrap();
        append(&events, "orders").await;
        timeout(SOON, orders.changed()).await.unwrap();
    }

    #[tokio::test]
    async fn postgres_followers_look_again_after_the_database_was_away() {
        let postgres = Postgres::start().await;
        let mut relay = Relay::start(postgres.port()).await;
        let server = PostgresServer {
            host: "127.0.0.1".to_owned(),
            port: relay.port(),
            password: Password::Fixed(PASSWORD.to_owned()),
            ..PostgresServer::default()
        };
        Schema::update(&server).await.unwrap();
        let database = Database::Postgres(server);
        let store = Store::open(&database, StoreSettings::default()).await.unwrap();
        let events = EventStore::new(store);
        let mut orders = events.watch_appends("orders");
        let away = async {
            timeout(SOON, orders.changed()).await.expect("it is subscribed");
            relay.refuse().await;
            relay.close();
            assert!(is_quiet(&mut orders).await);
            relay.admit().await;
            timeout(SOON, orders.changed()).await.expect("it is subscribed again");
        };
        tokio::select! {
            () = events.follow(5000) => panic!("it never returns"),
            () = away => {}
        }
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

//! What a database engine does for the store.
//!
//! [`Store`](crate::Store) holds an [`Engine`] behind a pointer. Each other trait is one concern of the store, in
//! the engine's own SQL. The contract of each operation is documented on the method of the same name of `Store`,
//! and the same tests check it on both engines.

use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::memory::Memory;
use crate::{
    Append, AppendListener, Appended, Behind, Changes, EventPage, FoundSnapshot, Generation, NewSubscription,
    PageQuery, Progress, Reclaimed, Result, Snapshot, Subscription, SubscriptionChange,
};

/// A database engine: every concern of the store.
pub(crate) trait Engine:
    Ownership + Contexts + Events + Snapshots + Subscriptions + Notifications + Debug + Send + Sync + 'static
{
}

impl<T: Ownership + Contexts + Events + Snapshots + Subscriptions + Notifications + Debug + Send + Sync + 'static>
    Engine for T
{
}

/// The one server of the database.
#[async_trait]
pub(crate) trait Ownership {
    async fn replaced(&self);
}

/// The contexts.
#[async_trait]
pub(crate) trait Contexts {
    async fn create_context(&self, name: &str) -> Result<bool>;
    async fn delete_context(&self, name: &str) -> Result<bool>;
    async fn has_context(&self, name: &str) -> Result<bool>;
    async fn contexts(&self) -> Result<Vec<String>>;
    async fn reclaim(&self, rows: i64) -> Result<Reclaimed>;
}

/// The events of the contexts.
#[async_trait]
pub(crate) trait Events {
    fn listen(&self, listener: Arc<dyn AppendListener>);
    fn memory(&self) -> &Arc<Memory>;
    async fn append(&self, context: &str, append: Append) -> Result<Appended>;
    async fn remove_receipts(&self, age: Duration) -> Result<u64>;
    async fn read(&self, context: &str, query: PageQuery<'_>) -> Result<EventPage>;
    async fn read_cached(&self, context: &str, query: PageQuery<'_>) -> Result<EventPage>;
    async fn head(&self, context: &str) -> Result<i64>;
    async fn position_at(&self, context: &str, timestamp: i64) -> Result<i64>;
}

/// The snapshots of the contexts.
#[async_trait]
pub(crate) trait Snapshots {
    async fn store_snapshot(&self, context: &str, key: &[u8], snapshot: Snapshot) -> Result<bool>;
    async fn delete_snapshot(&self, context: &str, key: &[u8]) -> Result<()>;
    async fn snapshot(&self, context: &str, key: &[u8], version: &str, last: i64) -> Result<FoundSnapshot>;
}

/// The subscriptions of the contexts.
#[async_trait]
pub(crate) trait Subscriptions {
    async fn create_subscription(&self, context: &str, new: NewSubscription<'_>) -> Result<(bool, Subscription)>;
    async fn subscriptions(&self, context: &str) -> Result<Vec<String>>;
    async fn subscriptions_behind(&self) -> Result<Vec<Behind>>;
    async fn subscription(&self, context: &str, name: &str) -> Result<Option<Subscription>>;
    async fn change_subscription(
        &self,
        context: &str,
        name: &str,
        change: SubscriptionChange<'_>,
    ) -> Result<Option<(bool, Subscription)>>;
    async fn reset_subscription(&self, context: &str, name: &str, position: i64) -> Result<bool>;
    async fn pause_subscription(&self, context: &str, name: &str, paused: bool) -> Result<bool>;
    async fn delete_subscription(&self, context: &str, name: &str) -> Result<bool>;
    async fn progress(&self, context: &str, name: &str) -> Result<Option<Progress>>;
    async fn confirm(
        &self,
        context: &str,
        name: &str,
        generation: Generation,
        read: i64,
        positions: &[(i32, i64)],
    ) -> Result<bool>;
    async fn report_failure(
        &self,
        context: &str,
        name: &str,
        generation: Generation,
        segment: i32,
        failure: &str,
    ) -> Result<bool>;
}

/// The changes made by any node.
#[async_trait]
pub(crate) trait Notifications {
    async fn changes(&self) -> Result<Changes>;
}

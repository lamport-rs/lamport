//! What a database engine does for the store.
//!
//! [`Store`](crate::Store) holds an [`Engine`] behind a pointer. Each other trait is one concern of the store, in
//! the engine's own SQL. The contract of each operation is documented on the method of the same name of `Store`,
//! and the same tests check it on both engines.

use std::fmt::Debug;

use async_trait::async_trait;

use crate::{Changes, Result};

/// A database engine: every concern of the store.
pub(crate) trait Engine: Contexts + Notifications + Debug + Send + Sync + 'static {}

impl<T: Contexts + Notifications + Debug + Send + Sync + 'static> Engine for T {}

/// The contexts.
#[async_trait]
pub(crate) trait Contexts {
    async fn create_context(&self, name: &str) -> Result<bool>;
    async fn delete_context(&self, name: &str) -> Result<bool>;
    async fn has_context(&self, name: &str) -> Result<bool>;
    async fn contexts(&self) -> Result<Vec<String>>;
}

/// The changes made by any node.
#[async_trait]
pub(crate) trait Notifications {
    async fn changes(&self) -> Result<Changes>;
}

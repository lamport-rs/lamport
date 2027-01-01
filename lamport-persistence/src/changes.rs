//! Notifications of changes, from every node that shares the database.

use async_trait::async_trait;

/// A change made through any connection to the database, possibly by another node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    /// The context with this name was deleted.
    Deleted(String),
    /// The subscription has ended, and changes may have been missed.
    Interrupted,
}

/// Where the changes of an engine come from.
#[async_trait]
pub(crate) trait ChangeFeed: std::fmt::Debug + Send {
    /// Waits for the next change. Not called again after [`Change::Interrupted`].
    async fn next(&mut self) -> Change;
}

/// A subscription to the changes made through any connection to the database.
#[derive(Debug)]
pub struct Changes(Box<dyn ChangeFeed>);

impl Changes {
    pub(crate) fn new(feed: impl ChangeFeed + 'static) -> Self {
        Self(Box::new(feed))
    }

    /// Waits for the next change.
    ///
    /// [`Change::Interrupted`] is the last one. To receive more, open another subscription with
    /// [`Store::changes`](crate::Store::changes), then look for the changes that were missed.
    pub async fn next(&mut self) -> Change {
        self.0.next().await
    }
}

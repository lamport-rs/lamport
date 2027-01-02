//! Notifications of changes, from every node that shares the database.

use async_trait::async_trait;

use crate::memory::Listening;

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
pub struct Changes {
    feed: Box<dyn ChangeFeed>,
    /// As long as this is there, events are kept in memory.
    listening: Option<Listening>,
}

impl Changes {
    pub(crate) fn new(feed: impl ChangeFeed + 'static) -> Self {
        Self {
            feed: Box::new(feed),
            listening: None,
        }
    }

    /// Empties the memory with each change that requires it, before the change is returned.
    pub(crate) fn with(self, listening: Listening) -> Self {
        Self {
            listening: Some(listening),
            ..self
        }
    }

    /// Waits for the next change.
    ///
    /// [`Change::Interrupted`] is the last one. To receive more, open another subscription with
    /// [`Store::changes`](crate::Store::changes), then look for the changes that were missed.
    pub async fn next(&mut self) -> Change {
        let change = self.feed.next().await;
        match (&change, &self.listening) {
            (Change::Deleted(context), Some(listening)) => listening.deleted(context),
            (Change::Interrupted, _) => self.listening = None,
            (Change::Deleted(_), None) => {}
        }
        change
    }
}

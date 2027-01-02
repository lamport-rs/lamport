//! What waits for changes of contexts, by name.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use lamport_persistence::AppendListener;
use tokio::sync::watch;

/// Number of names below which none is looked at to see whether it is still watched.
const FEWEST_SWEPT: usize = 64;

/// One sender per name that something watches.
///
/// A name stays for as long as a receiver of its sender does. Names that nobody watches any more are dropped when
/// their number has doubled since they were last looked at, so names that clients ask for once don't add up, and
/// looking costs little per name.
#[derive(Debug, Default)]
pub(crate) struct Watches(Mutex<Watched>);

#[derive(Debug)]
struct Watched {
    by_name: HashMap<String, watch::Sender<()>>,
    /// Number of names at which those that nobody watches are dropped.
    sweep_at: usize,
}

impl Default for Watched {
    fn default() -> Self {
        Self {
            by_name: HashMap::new(),
            sweep_at: FEWEST_SWEPT,
        }
    }
}

impl Watches {
    /// Returns a receiver that is notified of each change of `name`, and closed when `name` is removed.
    pub(crate) fn subscribe(&self, name: &str) -> watch::Receiver<()> {
        let mut watched = self.watched();
        if let Some(sender) = watched.by_name.get(name) {
            return sender.subscribe();
        }
        if watched.by_name.len() >= watched.sweep_at {
            watched.by_name.retain(|_, sender| sender.receiver_count() > 0);
            watched.sweep_at = FEWEST_SWEPT.max(2 * watched.by_name.len());
        }
        let (sender, receiver) = watch::channel(());
        watched.by_name.insert(name.to_owned(), sender);
        receiver
    }

    /// Notifies the receivers of `name`.
    pub(crate) fn changed(&self, name: &str) {
        if let Some(sender) = self.watched().by_name.get(name) {
            sender.send_replace(());
        }
    }

    /// Whether `name` has a receiver.
    pub(crate) fn is_watched(&self, name: &str) -> bool {
        let watched = self.watched();
        watched
            .by_name
            .get(name)
            .is_some_and(|sender| sender.receiver_count() > 0)
    }

    /// Notifies all receivers.
    pub(crate) fn all_changed(&self) {
        for sender in self.watched().by_name.values() {
            sender.send_replace(());
        }
    }

    /// Closes the receivers of `name`.
    pub(crate) fn remove(&self, name: &str) {
        self.watched().by_name.remove(name);
    }

    /// Returns the names that are watched, and some that were.
    pub(crate) fn names(&self) -> Vec<String> {
        self.watched().by_name.keys().cloned().collect()
    }

    fn watched(&self) -> MutexGuard<'_, Watched> {
        // No code under the lock panics halfway through a change.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl AppendListener for Watches {
    fn appended(&self, context: &str) {
        self.changed(context);
    }

    fn is_followed(&self, context: &str) -> bool {
        self.is_watched(context)
    }
}

#[cfg(test)]
mod tests {
    use super::{FEWEST_SWEPT, Watches};

    #[test]
    fn names_that_nobody_watches_any_more_do_not_add_up() {
        let watches = Watches::default();
        for number in 0..10_000 {
            drop(watches.subscribe(&format!("context-{number}")));
        }
        let kept = watches.names().len();
        assert!(kept <= FEWEST_SWEPT, "{kept} names are kept, and none is watched");
    }

    #[test]
    fn a_name_is_watched_as_long_as_it_has_a_receiver() {
        let watches = Watches::default();
        assert!(!watches.is_watched("name"));
        let receivers = (watches.subscribe("name"), watches.subscribe("name"));
        drop(receivers.0);
        assert!(watches.is_watched("name") && !watches.is_watched("other"));
        drop(receivers.1);
        assert!(!watches.is_watched("name"));
    }

    #[test]
    fn a_watched_name_is_kept_until_it_is_removed() {
        let watches = Watches::default();
        let watched: Vec<_> = (0..200)
            .map(|number| watches.subscribe(&format!("watched-{number}")))
            .collect();
        for number in 0..10_000 {
            drop(watches.subscribe(&format!("context-{number}")));
        }
        let kept = watches.names().len();
        assert!(kept <= 2 * (watched.len() + 1), "{kept} names are kept");
        for (number, receiver) in watched.iter().enumerate() {
            receiver.has_changed().expect("it is watched");
            watches.remove(&format!("watched-{number}"));
            receiver.has_changed().expect_err("it is removed");
        }
    }
}

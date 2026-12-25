//! The change counters that open streams wait on, one per name that is watched.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use tokio::sync::watch;

/// Number of counters below which none is looked at to see whether it is still watched.
const FEWEST_SWEPT: usize = 64;

/// One change counter per name something watches.
///
/// A name stays for as long as a receiver of its counter does. Counters nobody watches any
/// more are dropped when the number of counters has doubled since they were last looked at,
/// so that names clients ask for once do not add up, and looking costs little per name.
#[derive(Debug)]
pub(crate) struct Watches {
    counters: Mutex<Counters>,
}

#[derive(Debug)]
struct Counters {
    by_name: HashMap<String, watch::Sender<u64>>,
    /// Number of counters at which those nobody watches are dropped.
    sweep_at: usize,
}

impl Watches {
    pub(crate) fn new() -> Self {
        Self {
            counters: Mutex::new(Counters {
                by_name: HashMap::new(),
                sweep_at: FEWEST_SWEPT,
            }),
        }
    }

    /// Returns a receiver that changes whenever `name` does, and is closed when `name` is
    /// removed.
    pub(crate) fn subscribe(&self, name: String) -> watch::Receiver<u64> {
        self.subscribe_first(name).0
    }

    /// Does the same, and returns whether there was no counter for `name` before.
    pub(crate) fn subscribe_first(&self, name: String) -> (watch::Receiver<u64>, bool) {
        let mut counters = self.counters();
        if let Some(counter) = counters.by_name.get(&name) {
            return (counter.subscribe(), false);
        }
        if counters.by_name.len() >= counters.sweep_at {
            counters.by_name.retain(|_, counter| counter.receiver_count() > 0);
            counters.sweep_at = FEWEST_SWEPT.max(2 * counters.by_name.len());
        }
        let (counter, receiver) = watch::channel(0);
        counters.by_name.insert(name, counter);
        (receiver, true)
    }

    /// Wakes what watches `name`.
    pub(crate) fn changed(&self, name: &str) {
        if let Some(counter) = self.counters().by_name.get(name) {
            counter.send_modify(|count| *count += 1);
        }
    }

    /// Wakes everything that watches a name.
    pub(crate) fn changed_everywhere(&self) {
        for counter in self.counters().by_name.values() {
            counter.send_modify(|count| *count += 1);
        }
    }

    /// Closes the receivers of `name`.
    pub(crate) fn remove(&self, name: &str) {
        self.counters().by_name.remove(name);
    }

    /// Returns the names there is a counter for.
    pub(crate) fn names(&self) -> Vec<String> {
        self.counters().by_name.keys().cloned().collect()
    }

    fn counters(&self) -> MutexGuard<'_, Counters> {
        self.counters.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_nobody_watches_any_more_do_not_add_up() {
        let watches = Watches::new();
        for number in 0..10_000 {
            drop(watches.subscribe(format!("context-{number}")));
        }
        let kept = watches.names().len();
        assert!(kept <= FEWEST_SWEPT, "{kept} counters are kept, and none is watched");
    }

    #[test]
    fn a_watched_name_is_kept_and_still_wakes_its_receivers() {
        let watches = Watches::new();
        let mut watched: Vec<_> = (0..200)
            .map(|number| watches.subscribe(format!("watched-{number}")))
            .collect();
        for number in 0..10_000 {
            drop(watches.subscribe(format!("context-{number}")));
        }
        for (number, receiver) in watched.iter_mut().enumerate() {
            assert!(!receiver.has_changed().expect("the counter is there"));
            watches.changed(&format!("watched-{number}"));
            assert!(receiver.has_changed().expect("the counter is there"));
        }
        let kept = watches.names().len();
        assert!(kept <= 2 * (watched.len() + 1), "{kept} counters are kept");
    }

    #[test]
    fn removing_a_name_closes_its_receivers() {
        let watches = Watches::new();
        let receiver = watches.subscribe("context".to_owned());
        watches.remove("context");
        receiver.has_changed().unwrap_err();
    }
}

//! Which streams to wake as the replica catches up with the database. Nothing here does I/O.
//!
//! A context goes by its identifier here, not by its name: one that was deleted may have been
//! made anew under its name, with positions that start again, and the replica may still show
//! the one before.

use std::collections::{HashMap, HashSet};

use lamport_persistence::ContextHead;

/// The contexts whose streams wait until the replica shows what the database held of them.
#[derive(Debug, Default)]
pub(crate) struct Awaited {
    /// What the replica must show of each context.
    heads: HashMap<String, ContextHead>,
    /// The contexts appended to again while they were awaited: followed anew afterwards, so
    /// that a context written to without pause still wakes its streams.
    again: HashSet<String>,
}

impl Awaited {
    pub(crate) fn is_empty(&self) -> bool {
        self.heads.is_empty()
    }

    pub(crate) fn names(&self) -> Vec<String> {
        self.heads.keys().cloned().collect()
    }

    /// Takes note of appends to `contexts`. Returns those that are to be awaited from now on,
    /// at the head the database has.
    pub(crate) fn appended(&mut self, contexts: impl IntoIterator<Item = String>) -> Vec<String> {
        let (known, fresh) = contexts
            .into_iter()
            .partition(|context| self.heads.contains_key(context));
        self.again.extend::<Vec<_>>(known);
        fresh
    }

    /// Awaits `heads`.
    pub(crate) fn follow(&mut self, heads: Vec<ContextHead>) {
        self.heads
            .extend(heads.into_iter().map(|head| (head.name.clone(), head)));
    }

    /// Awaits nothing any longer. Returns what was awaited, to be followed anew.
    ///
    /// A database that failed may come back without its last commits, and what was awaited of
    /// it then never comes.
    pub(crate) fn start_over(&mut self) -> Vec<String> {
        self.again.clear();
        self.heads.drain().map(|(context, _)| context).collect()
    }

    /// Awaits `context` no longer.
    pub(crate) fn forget(&mut self, context: &str) {
        self.heads.remove(context);
        self.again.remove(context);
    }

    /// Compares what is awaited with what the replica shows. Returns the contexts whose streams
    /// are to be woken, which are awaited no longer.
    pub(crate) fn shown(&mut self, shown: &[ContextHead]) -> Vec<String> {
        let mut woken = Vec::new();
        for head in shown {
            let Some(awaited) = self.heads.get(&head.name) else {
                continue;
            };
            // One with a higher identifier has taken the place of the one that was awaited, at a
            // position of its own that is to be read. One with a lower is on its way out.
            let replaced = head.id > awaited.id;
            if replaced {
                self.again.insert(head.name.clone());
            }
            if replaced || head.id == awaited.id && head.position >= awaited.position {
                self.heads.remove(&head.name);
                woken.push(head.name.clone());
            }
        }
        woken
    }

    /// Returns which of the contexts in `woken` are to be followed anew.
    pub(crate) fn again(&mut self, woken: &[String]) -> Vec<String> {
        woken
            .iter()
            .filter(|context| self.again.remove(*context))
            .cloned()
            .collect()
    }
}

/// Returns those of `contexts` that `heads` does not have.
pub(crate) fn without(mut contexts: Vec<String>, heads: &[ContextHead]) -> Vec<String> {
    contexts.retain(|context| heads.iter().all(|head| head.name != *context));
    contexts
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOTHING: [&str; 0] = [];

    fn head(id: i64, position: i64) -> ContextHead {
        ContextHead {
            name: "orders".to_owned(),
            id,
            position,
        }
    }

    fn awaiting(head: ContextHead) -> Awaited {
        let mut awaited = Awaited::default();
        assert_eq!(awaited.appended(vec!["orders".to_owned()]), ["orders"]);
        awaited.follow(vec![head]);
        awaited
    }

    #[test]
    fn streams_are_woken_once_the_replica_shows_what_was_appended() {
        let mut awaited = awaiting(head(1, 5));
        assert_eq!(awaited.shown(&[head(1, 4)]), NOTHING);
        assert_eq!(awaited.shown(&[head(1, 5)]), ["orders"]);
        assert!(awaited.is_empty());
        assert_eq!(awaited.again(&["orders".to_owned()]), NOTHING);
    }

    #[test]
    fn a_context_appended_to_meanwhile_is_followed_again() {
        let mut awaited = awaiting(head(1, 5));
        assert_eq!(awaited.appended(vec!["orders".to_owned()]), NOTHING);
        let woken = awaited.shown(&[head(1, 5)]);
        assert_eq!(awaited.again(&woken), ["orders"]);
        assert_eq!(awaited.again(&woken), NOTHING, "once");
    }

    #[test]
    fn what_the_database_lost_is_awaited_no_longer() {
        let mut awaited = awaiting(head(1, 105));
        assert_eq!(awaited.appended(vec!["orders".to_owned()]), NOTHING);
        assert_eq!(awaited.start_over(), ["orders"]);
        assert!(awaited.is_empty());
        assert_eq!(awaited.appended(vec!["orders".to_owned()]), ["orders"]);
        awaited.follow(vec![head(1, 101)]);
        let woken = awaited.shown(&[head(1, 101)]);
        assert_eq!(woken, ["orders"]);
        assert_eq!(awaited.again(&woken), NOTHING, "that was before it started over");
    }

    #[test]
    fn a_context_that_was_there_before_under_the_name_does_not_count() {
        let mut awaited = awaiting(head(2, 1));
        assert_eq!(awaited.shown(&[head(1, 100)]), NOTHING);
        assert_eq!(awaited.shown(&[head(2, 1)]), ["orders"]);
    }

    #[test]
    fn a_context_that_was_made_anew_is_followed_in_place_of_the_one_before() {
        let mut awaited = awaiting(head(1, 100));
        let woken = awaited.shown(&[head(2, 1)]);
        assert_eq!(
            woken,
            ["orders"],
            "its streams do not wait for the position of the old one"
        );
        assert_eq!(awaited.again(&woken), ["orders"]);
    }
}

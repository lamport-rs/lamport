//! What a node says in its log about the other nodes when it cannot reach them.
//!
//! A write asks its leader several times a second while it waits, and there are many writes. So
//! a node is reported when it does not answer, about once a minute for as long as that lasts,
//! and once when it answers again. Writes of either protocol, commands and queries have
//! connections of their own to the other nodes, and each kind reports what it sees.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::error::Error;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

/// How often the same is said at most of a node, while it lasts.
const SAID_EVERY: Duration = Duration::from_secs(60);

/// When something was last said of each node, by endpoint.
type Said = HashMap<String, Instant>;

/// The nodes that do not answer, or whose address leads to another one, as far as the log
/// says so.
#[derive(Debug, Default)]
pub(crate) struct Reach {
    silent: Mutex<Said>,
    astray: Mutex<Said>,
}

impl Reach {
    /// Reports that the node at `endpoint` cannot be reached, or did not answer, with `failure`.
    pub(crate) fn silent(&self, endpoint: &str, failure: &(dyn Error + 'static)) {
        if due(&mut lock(&self.silent), endpoint, Instant::now()) {
            tracing::warn!(
                name: "nodes.silent",
                endpoint,
                cause = causes(failure),
                "the node at {{endpoint}} cannot be reached or does not answer: {{cause}}",
            );
        }
    }

    /// Reports that the node at `endpoint` answers again, if it was reported before.
    pub(crate) fn answered(&self, endpoint: &str) {
        let was_silent = lock(&self.silent).remove(endpoint).is_some();
        if was_silent {
            tracing::info!(name: "nodes.back", endpoint, "the node at {{endpoint}} answers again");
        }
    }

    /// Reports that the node `answered` is what the others reach at `endpoint`, the address
    /// that the node `leader` gave for itself.
    pub(crate) fn astray(&self, endpoint: &str, leader: &str, answered: &str) {
        if due(&mut lock(&self.astray), endpoint, Instant::now()) {
            tracing::warn!(
                name: "nodes.astray",
                endpoint,
                leader,
                answered,
                "{{endpoint}}, the address {{leader}} gives the other nodes, leads to {{answered}}. \
                 Unless that just took its place, set LAMPORT_INTERNAL_HOST_NAME there to a name that leads \
                 the others to it",
            );
        }
    }
}

fn lock(said: &Mutex<Said>) -> MutexGuard<'_, Said> {
    said.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Returns whether to say at `now` what is said of the node at `endpoint`, and notes it if so.
fn due(said: &mut Said, endpoint: &str, now: Instant) -> bool {
    match said.entry(endpoint.to_owned()) {
        Entry::Occupied(last) if now.duration_since(*last.get()) < SAID_EVERY => false,
        entry => {
            entry.insert_entry(now);
            true
        }
    }
}

/// Returns `failure` and everything that caused it: the transport's own errors say only where
/// something failed.
fn causes(failure: &(dyn Error + 'static)) -> String {
    let mut causes = failure.to_string();
    let mut source = failure.source();
    while let Some(cause) = source {
        let text = cause.to_string();
        // Some errors say what their cause says.
        if !causes.ends_with(&text) {
            causes.push_str(": ");
            causes.push_str(&text);
        }
        source = cause.source();
    }
    causes
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::Instant;

    use super::{SAID_EVERY, Said, due};

    #[test]
    fn the_same_is_said_of_a_node_once_a_minute() {
        let mut said = Said::new();
        let first = Instant::now();
        assert!(due(&mut said, "http://node-1", first));
        assert!(!due(&mut said, "http://node-1", first + SAID_EVERY / 2));
        assert!(due(&mut said, "http://node-2", first + SAID_EVERY / 2));

        // Counted from when it was said, not from when it was last not said.
        assert!(due(&mut said, "http://node-1", first + SAID_EVERY));
        assert!(!due(
            &mut said,
            "http://node-1",
            first + SAID_EVERY + Duration::from_secs(1)
        ));
    }
}

//! What a consumer is told and hasn't taken yet.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

use super::Said;

/// How long a client can leave something unread.
const PATIENCE: Duration = Duration::from_secs(30);

/// Bytes per millisecond that the slowest client takes of a page: 1 Mbit/s.
const SLOWEST: usize = 128;

/// Returns the two ends of a queue of what a consumer is told.
#[must_use]
pub fn outbox() -> (Outbox, Replies) {
    let shared = Arc::new(Shared {
        state: Mutex::new(State {
            said: VecDeque::new(),
            patience: Instant::now() + PATIENCE,
            wanted: false,
            closed: false,
            ended: false,
        }),
        added: Notify::new(),
        wanted: Notify::new(),
    });
    (Outbox(Arc::clone(&shared)), Replies(shared))
}

/// The end that the server adds to. The queue ends with it.
#[derive(Debug)]
pub struct Outbox(Arc<Shared>);

/// The end that the client takes from. When it is dropped, the client is gone.
#[derive(Debug)]
pub struct Replies(Arc<Shared>);

#[derive(Debug)]
struct Shared {
    state: Mutex<State>,
    /// Wakes [`Replies`] after an addition or the end.
    added: Notify,
    /// Wakes [`Outbox`] when the client wants more, or is gone.
    wanted: Notify,
}

#[derive(Debug)]
struct State {
    said: VecDeque<Said>,
    /// When the patience with the client ends, unless it has received everything.
    patience: Instant,
    /// Whether the client has received everything, and waits for more.
    wanted: bool,
    closed: bool,
    ended: bool,
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        // No code under the lock panics halfway through a change.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Outbox {
    pub(super) fn say(&self, said: Said) {
        let mut state = self.0.state();
        if std::mem::take(&mut state.wanted) {
            state.patience = Instant::now() + PATIENCE;
        }
        add(&mut state.said, said);
        drop(state);
        self.0.added.notify_one();
    }

    /// Whether the client has received everything, and waits for more.
    pub(super) fn wants_more(&self) -> bool {
        self.0.state().wanted
    }

    pub(super) fn is_closed(&self) -> bool {
        self.0.state().closed
    }

    /// When the client will have left something unread for too long, unless it has received everything.
    pub(super) fn patience(&self) -> Option<Instant> {
        let state = self.0.state();
        (!state.wanted).then_some(state.patience)
    }

    /// Waits until the client wants more since this last returned, or is gone.
    pub(super) async fn wanted(&self) {
        self.0.wanted.notified().await;
    }

    /// Waits until the client is gone.
    pub(super) async fn closed(&self) {
        while !self.is_closed() {
            self.wanted().await;
        }
    }
}

impl Drop for Outbox {
    fn drop(&mut self) {
        self.0.state().ended = true;
        self.0.added.notify_one();
    }
}

impl Replies {
    /// Returns what the consumer is told next: one thing, or the events of several grants from one page. Returns
    /// `None` after the end.
    pub async fn next(&mut self) -> Option<Vec<Said>> {
        let mut looked = false;
        loop {
            {
                let mut state = self.0.state();
                if let Some(said) = state.take() {
                    return Some(said);
                }
                if state.ended {
                    return None;
                }
                state.wanted = looked;
            };
            // The first look only ends the piece that is being sent. The next one follows once the client has
            // received it.
            if !looked {
                looked = true;
                tokio::task::yield_now().await;
                continue;
            }
            self.0.wanted.notify_one();
            self.0.added.notified().await;
        }
    }
}

impl State {
    fn take(&mut self) -> Option<Vec<Said>> {
        let mut taken = vec![self.said.pop_front()?];
        let mut bytes = taken[0].bytes();
        while let (Some(Said::Events { .. }), Some(Said::Events { .. })) = (taken.last(), self.said.front()) {
            let Some(next) = self.said.pop_front() else { break };
            bytes += next.bytes();
            taken.push(next);
        }
        let sending = u64::try_from(bytes / SLOWEST).unwrap_or(u64::MAX);
        self.patience = Instant::now() + Duration::from_millis(sending) + PATIENCE;
        Some(taken)
    }
}

impl Drop for Replies {
    fn drop(&mut self) {
        let mut state = self.0.state();
        state.closed = true;
        state.said.clear();
        drop(state);
        self.0.wanted.notify_one();
    }
}

impl Said {
    fn bytes(&self) -> usize {
        match self {
            Self::Events { events, .. } => events.iter().map(|event| event.body.len()).sum(),
            _ => 0,
        }
    }
}

/// Adds `said` to what a consumer is told.
///
/// The last confirmation of a grant covers those before it. So at most one of each waits, however many a client sends
/// that takes nothing.
fn add(waiting: &mut VecDeque<Said>, said: Said) {
    if let Said::Confirmed { grant, next } = said {
        let before = waiting.iter_mut().find_map(|waiting| match waiting {
            Said::Confirmed { grant: of, next } if *of == grant => Some(next),
            _ => None,
        });
        if let Some(before) = before {
            *before = next.max(*before);
            return;
        }
    }
    waiting.push_back(said);
}

#[cfg(test)]
mod tests {
    use std::pin::pin;
    use std::task::{Context, Waker};
    use std::time::Duration;

    use lamport_persistence::StoredEvent;
    use tokio::time::{Instant, advance};

    use super::{PATIENCE, outbox};
    use crate::delivery::{Reason, Said};

    fn events(grant: i64, positions: &[i64], bytes: usize) -> Said {
        let event = |position: &i64| StoredEvent {
            position: *position,
            body: vec![0; bytes],
            tags: Vec::new(),
        };
        Said::Events {
            grant,
            events: positions.iter().map(event).collect(),
        }
    }

    fn confirmed(grant: i64, next: i64) -> Said {
        Said::Confirmed { grant, next }
    }

    #[tokio::test]
    async fn one_confirmation_of_each_grant_waits_at_most() {
        let (outbox, mut replies) = outbox();
        let ended = Said::Ended {
            grant: 1,
            reason: Reason::Moved,
        };
        for said in [
            confirmed(1, 3),
            confirmed(2, 9),
            confirmed(1, 5),
            ended.clone(),
            confirmed(2, 9),
        ] {
            outbox.say(said);
        }
        drop(outbox);
        for expected in [confirmed(1, 5), confirmed(2, 9), ended] {
            assert_eq!(replies.next().await, Some(vec![expected]));
        }
        assert_eq!(replies.next().await, None);
    }

    #[tokio::test]
    async fn the_events_of_a_page_are_taken_together() {
        let (outbox, mut replies) = outbox();
        let (first, second) = (events(1, &[4], 1), events(2, &[3, 5], 1));
        for said in [confirmed(1, 3), first.clone(), second.clone(), confirmed(2, 1)] {
            outbox.say(said);
        }
        assert_eq!(replies.next().await, Some(vec![confirmed(1, 3)]));
        assert_eq!(replies.next().await, Some(vec![first, second]));
        assert_eq!(replies.next().await, Some(vec![confirmed(2, 1)]));
    }

    #[tokio::test]
    async fn more_is_wanted_once_the_client_has_received_everything() {
        let (outbox, mut replies) = outbox();
        assert!(!outbox.wants_more());
        outbox.say(confirmed(1, 1));
        replies.next().await.unwrap();
        let mut waiting = pin!(replies.next());
        let mut context = Context::from_waker(Waker::noop());
        assert!(waiting.as_mut().poll(&mut context).is_pending());
        assert!(!outbox.wants_more(), "this look only ends the piece that is being sent");
        assert!(waiting.as_mut().poll(&mut context).is_pending());
        assert!(outbox.wants_more());
        outbox.say(confirmed(1, 2));
        assert!(!outbox.wants_more());
        assert_eq!(waiting.await, Some(vec![confirmed(1, 2)]));
    }

    #[tokio::test(start_paused = true)]
    async fn the_patience_ends_with_a_client_that_leaves_something_unread() {
        let (outbox, mut replies) = outbox();
        let start = Instant::now();
        assert_eq!(outbox.patience(), Some(start + PATIENCE));
        outbox.say(events(1, &[1], 1_280_000));
        advance(Duration::from_secs(20)).await;
        outbox.say(confirmed(1, 1));
        assert_eq!(outbox.patience(), Some(start + PATIENCE), "more doesn't extend it");

        // A page of this size takes 10 seconds on a slow connection.
        replies.next().await.unwrap();
        assert_eq!(
            outbox.patience(),
            Some(Instant::now() + Duration::from_secs(10) + PATIENCE)
        );
        replies.next().await.unwrap();
        assert_eq!(outbox.patience(), Some(Instant::now() + PATIENCE), "it can be unread");

        // A client that waits for more has received everything.
        let waiting = tokio::time::timeout(Duration::from_secs(100), replies.next());
        waiting.await.unwrap_err();
        assert_eq!(outbox.patience(), None);
        outbox.say(confirmed(1, 2));
        assert_eq!(outbox.patience(), Some(Instant::now() + PATIENCE));
    }

    #[tokio::test]
    async fn a_client_that_is_gone_is_noticed() {
        let (outbox, replies) = outbox();
        outbox.say(confirmed(1, 1));
        drop(replies);
        outbox.closed().await;
        assert!(outbox.is_closed());
    }
}

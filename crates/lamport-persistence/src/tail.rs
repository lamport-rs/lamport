//! The last events this node committed to each context, kept in memory, so that a stream
//! that follows the head of a context reads what was just appended without asking the
//! database again.
//!
//! The node that leads a context makes every append to it. Once a transaction of appends is
//! committed, its events are added here in position order, after those of the transaction
//! before, so that each context has a ring of the events up to where this node's last append
//! left it: contiguous, from some position on. A read of a range that lies wholly inside the
//! ring is answered from it; any other goes to the database. Nothing here does I/O: the
//! appends report what they committed, and the reads ask.
//!
//! What the ring holds is what the database holds, and nothing that is not there: it is a
//! cache that no other node needs. Its end is the position this node's last append left the
//! context at, which is the head of the context while this node leads it. A read that reaches
//! past the end, as one that follows the head does, takes the end for the head, which holds
//! only as long as no other node appended. Other nodes append in a term of their own, after
//! this node's ended, and each of their appends is announced with the position it left the
//! context at. The change feed tells the tail of every announcement before it wakes anyone
//! ([`Changes::next`](crate::Changes::next)): a term that changed hands, or an interrupted
//! feed, empties every ring, and an append beyond a ring's end stops the ring from answering
//! past its end until this node's own append reaches it, or empties it. So while no change
//! feed is open the tail answers nothing: nothing would tell it of other nodes' appends.
//!
//! A ring is emptied, and started again from the position the next append starts at, when
//! that position is not the ring's end or the append was made in another term. A transaction
//! whose commit failed may or may not have stored its appends, so its ring is emptied too.
//!
//! The tags of a stored event may change after it is appended. Before they do, the ring
//! forgets the event and every event before it, so that no read returns tags the database
//! no longer holds, or never will.
//!
//! What other nodes appended is not here. A node may read it once for all its streams
//! ([`Shared`]), which hears of the changes, and of this node's own appends, through the tail.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::time::Instant;

use crate::append::{Committed, Locked};
use crate::dcb::{Criterion, NewDcbEvent, Tag};
use crate::ring::Ring;
use crate::shared::Shared;
use crate::{Change, EventPage};

/// The events this node appended last to one context.
#[derive(Debug)]
struct Held {
    /// The identifier of the context.
    id: i64,
    /// Epoch of the term the events were appended in.
    epoch: i64,
    /// Which history of the context the events belong to.
    revision: i64,
    ring: Ring,
}

impl Held {
    fn at(head: Locked) -> Self {
        Self {
            id: head.id,
            epoch: head.leader_epoch,
            revision: head.revision,
            ring: Ring::at(head.next_token),
        }
    }
}

/// What the tail knows of one context.
#[derive(Debug)]
struct Context {
    held: Option<Held>,
    /// The highest position an announced append left the context at, as far as the change
    /// feed has told. Past the ring's end, the ring does not answer past its end.
    heard: i64,
    /// Transactions of appends to the context under way on this node.
    writing: usize,
    /// How often the ring was emptied, so that an append committed before cannot fill it.
    emptied: u64,
}

impl Default for Context {
    fn default() -> Self {
        Self {
            held: None,
            heard: i64::MIN,
            writing: 0,
            emptied: 0,
        }
    }
}

impl Context {
    fn empty(&mut self) {
        if self.held.take().is_some() {
            self.emptied += 1;
        }
    }

    fn ring(&self) -> Option<&Ring> {
        self.held.as_ref().map(|held| &held.ring)
    }

    /// The ring, if it may answer a read from `from`: one past its end only if its end is
    /// the head as far as this node has heard.
    fn ring_from(&self, from: i64) -> Option<(&Ring, bool)> {
        let ring = self.ring()?;
        if from < ring.start() || from > ring.end() {
            return None;
        }
        Some((ring, ring.end() >= self.heard))
    }

    /// Adds the events of `committed` to the ring, or starts it again from them.
    fn fill(&mut self, committed: &Committed<'_>) {
        let at = committed.at;
        match &self.held {
            // Another history: the ring's events may not be the ones stored. Asked first, as
            // the position and the term may have gone back too. That an append of the earlier
            // history was only filled late cannot be, since one task at a time writes a context.
            Some(held) if held.revision != at.revision => {
                self.empty();
                self.held = Some(Held::at(at));
            }
            Some(held) if held.epoch == at.leader_epoch && held.ring.end() == at.next_token => {}
            // Committed before the events the ring holds, by another task appending to the
            // context, and filled late: the ring is ahead already.
            Some(held)
                if at.leader_epoch < held.epoch
                    || (at.leader_epoch == held.epoch && at.next_token < held.ring.end()) =>
            {
                return;
            }
            _ => {
                self.empty();
                self.held = Some(Held::at(at));
            }
        }
        let Some(Held { ring, .. }) = self.held.as_mut() else {
            return;
        };
        let mut contiguous = true;
        for (sequence, event) in &committed.accepted {
            if *sequence != ring.end() {
                contiguous = false;
                break;
            }
            ring.push((*event).clone());
        }
        if !contiguous || ring.end() != committed.next {
            self.empty();
        }
    }

    /// Whether nothing is kept for the context, so that it can go.
    fn idle(&self) -> bool {
        self.held.is_none() && self.writing == 0
    }
}

#[derive(Debug, Default)]
struct State {
    contexts: HashMap<String, Context>,
    /// Change feeds open on the store. Without one the tail answers nothing.
    listening: usize,
    /// How often every ring was emptied, so that an append committed before cannot fill one.
    emptied: u64,
}

impl State {
    fn empty_all(&mut self) {
        self.emptied += 1;
        for context in self.contexts.values_mut() {
            context.empty();
        }
        self.contexts.retain(|_, context| !context.idle());
    }

    /// Records that an append left the context `name` at `head`, if its announcement says.
    /// Returns whether this node made it: the ring reaches that far, or will once the
    /// appends under way are in it.
    fn appended(&mut self, name: &str, head: Option<i64>) -> bool {
        let Some(context) = self.contexts.get_mut(name) else {
            return false;
        };
        // An append announced without its position may lie anywhere.
        let head = head.unwrap_or(i64::MAX);
        context.heard = context.heard.max(head);
        let behind = context.ring().is_some_and(|ring| ring.end() < context.heard);
        if behind && context.writing == 0 {
            context.empty();
            if context.idle() {
                self.contexts.remove(name);
            }
            return false;
        }
        context.held.is_some()
    }

    /// The context to read from, if the tail answers reads at all.
    fn readable(&self, context: &str) -> Option<&Context> {
        if self.listening == 0 {
            return None;
        }
        self.contexts.get(context)
    }
}

/// The last events this node committed to each context; see the module.
#[derive(Debug, Default)]
pub(crate) struct Tail {
    state: Mutex<State>,
    /// What this node read of other nodes' appends. Told while the state is locked, so that
    /// both hear of everything in one order.
    shared: Shared,
}

/// A transaction of appends to one context under way, from before it is written until what
/// it committed is in the tail. Dropped unfinished, it empties the context's ring: what it
/// committed is unknown.
#[derive(Debug)]
pub(crate) struct Writing {
    tail: Arc<Tail>,
    context: String,
    /// How often every ring, and this context's, had been emptied when it began.
    emptied: (u64, u64),
    finished: bool,
}

impl Writing {
    /// Adds what was `committed`, in order, to the ring of the context, unless the ring was
    /// emptied since the transaction began. With `uncertain`, a commit failed, which may
    /// have stored appends that are not among them, and the ring is emptied instead.
    pub(crate) fn finish(mut self, committed: &[Committed<'_>], uncertain: bool) {
        self.finished = true;
        let mut state = self.tail.lock();
        let (all, listening) = (state.emptied, state.listening);
        if !committed.is_empty() {
            self.tail.shared.appended_here(&self.context);
        }
        let Some(context) = state.contexts.get_mut(&self.context) else {
            return;
        };
        context.writing = context.writing.saturating_sub(1);
        if uncertain {
            context.empty();
        } else if self.emptied == (all, context.emptied) && listening > 0 {
            for committed in committed {
                context.fill(committed);
            }
        } else if !committed.is_empty() {
            // The ring is behind what was just committed, and is no longer at the head.
            context.empty();
        }
        if context.writing == 0 && context.ring().is_some_and(|ring| ring.end() < context.heard) {
            // An append was announced beyond what this node appended: another node's.
            context.empty();
        }
        if context.idle() {
            state.contexts.remove(&self.context);
        }
    }
}

impl Drop for Writing {
    fn drop(&mut self) {
        if !self.finished {
            let mut state = self.tail.lock();
            if let Some(context) = state.contexts.get_mut(&self.context) {
                context.writing = context.writing.saturating_sub(1);
                context.empty();
                if context.idle() {
                    state.contexts.remove(&self.context);
                }
            }
        }
    }
}

impl Tail {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// What this node read of other nodes' appends.
    pub(crate) fn shared(&self) -> &Shared {
        &self.shared
    }

    /// Records that a change feed was opened. What happened before it was not heard of, so
    /// every ring starts again.
    pub(crate) fn listen(&self) {
        let mut state = self.lock();
        state.listening += 1;
        state.empty_all();
        self.shared.start_over(true, Instant::now());
    }

    /// Records that a change feed was closed.
    pub(crate) fn unlisten(&self) {
        let mut state = self.lock();
        state.listening = state.listening.saturating_sub(1);
        if state.listening == 0 {
            state.empty_all();
            self.shared.start_over(false, Instant::now());
        }
    }

    /// Records what the change feed heard, before it is passed on: `head` is the position an
    /// announced append left its context at, if the announcement says. Returns whether that
    /// append is for the reader of the shared context to see to, and not for its streams.
    pub(crate) fn heard(&self, change: &Change, head: Option<i64>) -> bool {
        let now = Instant::now();
        let mut state = self.lock();
        match change {
            Change::Appended(name) => {
                let own = state.appended(name, head);
                return self.shared.announced(name, head, own, now);
            }
            Change::Created(name) | Change::Deleted(name) => {
                Self::forget_in(&mut state, name);
                self.shared.forget(name, now);
            }
            Change::Tagged(name, position) => self.shared.retagged(name, *position),
            // Another node may lead now, and append and change tags.
            Change::Leader(_) => {
                state.empty_all();
                self.shared.start_over(state.listening > 0, now);
            }
            Change::Interrupted => {
                state.empty_all();
                self.shared.start_over(false, now);
            }
            Change::Shared(_)
            | Change::Stream(_)
            | Change::Instruction(_)
            | Change::InstructionResult(_)
            | Change::Handlers(_) => {}
        }
        false
    }

    /// Records that a transaction of appends to `context` begins.
    pub(crate) fn writing(self: &Arc<Self>, context: &str) -> Writing {
        let mut state = self.lock();
        let all = state.emptied;
        let entry = state.contexts.entry(context.to_owned()).or_default();
        entry.writing += 1;
        Writing {
            tail: Arc::clone(self),
            context: context.to_owned(),
            emptied: (all, entry.emptied),
            finished: false,
        }
    }

    /// Forgets `context`, which was deleted, or created anew under its name.
    pub(crate) fn forget(&self, context: &str) {
        let mut state = self.lock();
        Self::forget_in(&mut state, context);
        self.shared.forget(context, Instant::now());
    }

    fn forget_in(state: &mut State, name: &str) {
        if let Some(context) = state.contexts.get_mut(name) {
            context.empty();
            // Positions start again with the context.
            context.heard = i64::MIN;
            if context.idle() {
                state.contexts.remove(name);
            }
        }
    }

    /// Forgets the event at `sequence` of `context`, whose tags are about to change, and
    /// the events before it, so that the ring stays contiguous.
    pub(crate) fn retag(&self, context: &str, sequence: i64) {
        let mut state = self.lock();
        if let Some(held) = state
            .contexts
            .get_mut(context)
            .and_then(|context| context.held.as_mut())
        {
            held.ring.forget_through(sequence);
        }
    }

    /// The positions of the events of `context` that reads are served from memory, if any.
    pub(crate) fn held(&self, context: &str) -> Option<std::ops::Range<i64>> {
        let state = self.lock();
        let ring = state.readable(context)?.ring()?;
        Some(ring.start()..ring.end())
    }

    /// The identifier of `context` as it was when this node appended the events that reads are
    /// served from memory, if any. It may have been deleted and made anew since.
    pub(crate) fn id(&self, context: &str) -> Option<i64> {
        let state = self.lock();
        Some(state.readable(context)?.held.as_ref()?.id)
    }

    /// Up to `limit` events in `from..before` that match `criteria`, in order, with their
    /// tags if `tags` is set, as the database would read them; `None` if the ring of the
    /// context does not hold the range.
    pub(crate) fn read(
        &self,
        context: &str,
        from: i64,
        before: i64,
        criteria: &[Criterion],
        limit: i64,
        tags: bool,
    ) -> Option<EventPage> {
        let found = {
            let state = self.lock();
            let (ring, at_head) = state.readable(context)?.ring_from(from)?;
            let found = ring.matching(from, before, criteria, limit)?;
            // Past the end, only a ring at the head knows there is nothing more. A read that
            // stops at a position past the end may know of a later head than was heard of here.
            if before > ring.end() && !found.full && (before != i64::MAX || !at_head) {
                return None;
            }
            found
        };
        Some(found.page(tags))
    }

    /// Up to `limit` events below `before` that match `criteria`, newest first, with their
    /// tags if `tags` is set, as the database would read them; `None` if the ring of the
    /// context does not hold them all.
    pub(crate) fn read_backward(
        &self,
        context: &str,
        before: i64,
        criteria: &[Criterion],
        limit: i64,
        tags: bool,
    ) -> Option<EventPage> {
        let found = {
            let state = self.lock();
            let context = state.readable(context)?;
            let ring = context.ring()?;
            // Past the end as in `read`.
            let past_end = before > ring.end() && (before != i64::MAX || ring.end() < context.heard);
            if before < ring.start() || past_end {
                return None;
            }
            let found = ring.matching_backward(before, criteria, limit)?;
            // Short of the limit, the events before the ring would have to be looked at, of
            // which there are none only if the ring starts at the first.
            if !found.full && ring.start() > 0 {
                return None;
            }
            found
        };
        Some(found.page(tags))
    }

    /// The head of `context` and up to `limit` events from `from` that match `criteria`, as
    /// [`Tail::read`] reads them below the head; `None` if the ring does not hold them or is
    /// not known to be at the head.
    pub(crate) fn read_with_head(
        &self,
        context: &str,
        from: i64,
        criteria: &[Criterion],
        limit: i64,
        tags: bool,
    ) -> Option<(i64, EventPage)> {
        let (head, found) = {
            let state = self.lock();
            let (ring, at_head) = state.readable(context)?.ring_from(from)?;
            if !at_head {
                return None;
            }
            (ring.end(), ring.matching(from, ring.end(), criteria, limit)?)
        };
        Some((head, found.page(tags)))
    }

    /// The tags of the events at `sequences`, as `(sequence, tag)` pairs ordered by sequence,
    /// each event's in the order they were given; `None` if the ring does not hold every one.
    pub(crate) fn tags_of(&self, context: &str, sequences: &[i64]) -> Option<Vec<(i64, Tag)>> {
        let mut sequences = sequences.to_vec();
        sequences.sort_unstable();
        sequences.dedup();
        let events: Vec<(i64, Arc<NewDcbEvent>)> = {
            let state = self.lock();
            let ring = state.readable(context)?.ring()?;
            if sequences.first().is_some_and(|first| *first < ring.start())
                || sequences.last().is_some_and(|last| *last >= ring.end())
            {
                return None;
            }
            sequences
                .iter()
                .map(|sequence| (*sequence, Arc::clone(ring.get(*sequence))))
                .collect()
        };
        Some(
            events
                .iter()
                .flat_map(|(sequence, event)| event.tags.iter().map(|tag| (*sequence, tag.clone())))
                .collect(),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::Tail;
    use crate::append::{Committed, Locked};
    use crate::dcb::{Criterion, NewDcbEvent, Tag};
    use crate::ring::{MAX_BYTES, MAX_EVENTS};
    use crate::{Change, EventPage};

    fn tag(key: &str, value: &str) -> Tag {
        Tag {
            key: key.as_bytes().to_vec(),
            value: value.as_bytes().to_vec(),
        }
    }

    fn event(name: &str, tags: Vec<Tag>) -> NewDcbEvent {
        NewDcbEvent {
            timestamp: 0,
            name: name.to_owned(),
            tags,
            body: name.as_bytes().to_vec(),
        }
    }

    fn criterion(names: &[&str], tags: Vec<Tag>) -> Criterion {
        Criterion {
            names: names.iter().map(|name| (*name).to_owned()).collect(),
            tags,
        }
    }

    fn at(next_token: i64, leader_epoch: i64) -> Locked {
        Locked {
            id: 1,
            next_token,
            leader_epoch,
            revision: 1,
        }
    }

    /// A tail with a change feed open.
    fn tail() -> Arc<Tail> {
        let tail = Arc::new(Tail::default());
        tail.listen();
        tail
    }

    /// Commits `events` to `c` from `head` in term 1, as one transaction.
    fn commit(tail: &Arc<Tail>, head: i64, events: &[NewDcbEvent]) {
        commit_in(tail, at(head, 1), events);
    }

    fn commit_in(tail: &Arc<Tail>, head: Locked, events: &[NewDcbEvent]) {
        let writing = tail.writing("c");
        let accepted: Vec<(i64, &NewDcbEvent)> = (head.next_token..).zip(events).collect();
        let committed = Committed {
            at: head,
            next: head.next_token + i64::try_from(events.len()).unwrap(),
            accepted,
        };
        writing.finish(&[committed], false);
    }

    fn positions(read: Option<EventPage>) -> Option<Vec<i64>> {
        read.map(|page| page.events.iter().map(|event| event.position).collect())
    }

    fn read(tail: &Tail, from: i64, before: i64) -> Option<Vec<i64>> {
        positions(tail.read("c", from, before, &[], 100, false))
    }

    #[test]
    fn committed_events_are_read_from_where_the_ring_starts() {
        let tail = tail();
        commit(&tail, 10, &[event("a", vec![tag("k", "1")]), event("b", Vec::new())]);
        commit(&tail, 12, &[event("c", Vec::new())]);

        assert_eq!(read(&tail, 10, 13), Some(vec![10, 11, 12]));
        assert_eq!(read(&tail, 11, i64::MAX), Some(vec![11, 12]));
        // At the head: nothing more, and no question to the database.
        assert_eq!(read(&tail, 13, i64::MAX), Some(Vec::new()));
        // Before the ring, or beyond the head, the database answers.
        assert_eq!(read(&tail, 9, 13), None);
        assert_eq!(read(&tail, 14, i64::MAX), None);
        assert_eq!(
            tail.read_with_head("c", 12, &[], 10, false).map(|(head, _)| head),
            Some(13)
        );
        assert_eq!(read(&tail, 12, 11), Some(Vec::new()));

        let read = tail.read("c", 10, 11, &[], 1, true).unwrap().events;
        assert_eq!(read[0].body, b"a");
        assert_eq!(read[0].tags, Some(vec![tag("k", "1")]));
        assert_eq!(tail.read("c", 10, 11, &[], 1, false).unwrap().events[0].tags, None);
    }

    #[test]
    fn nothing_is_answered_without_a_change_feed() {
        let tail = Arc::new(Tail::default());
        commit(&tail, 0, &[event("a", Vec::new())]);
        assert_eq!(read(&tail, 0, 1), None);

        tail.listen();
        commit(&tail, 0, &[event("a", Vec::new())]);
        assert_eq!(read(&tail, 0, 1), Some(vec![0]));
        // A feed that closes leaves nothing to tell of other nodes' appends.
        tail.unlisten();
        assert_eq!(read(&tail, 0, 1), None);
        tail.listen();
        assert_eq!(read(&tail, 0, 1), None);
    }

    #[test]
    fn an_append_from_elsewhere_than_the_end_starts_the_ring_again() {
        let tail = tail();
        commit(&tail, 0, &[event("a", Vec::new()), event("b", Vec::new())]);
        // Another node appended 2..5.
        commit(&tail, 5, &[event("c", Vec::new())]);
        assert_eq!(read(&tail, 0, 6), None);
        assert_eq!(read(&tail, 5, 6), Some(vec![5]));

        // A new term starts the ring again even from its end.
        commit_in(&tail, at(6, 2), &[event("d", Vec::new())]);
        assert_eq!(read(&tail, 5, 7), None);
        assert_eq!(read(&tail, 6, 7), Some(vec![6]));

        // An append committed before the ring's events, filled late, changes nothing.
        commit_in(&tail, at(4, 1), &[event("x", Vec::new())]);
        commit_in(&tail, at(5, 2), &[event("x", Vec::new())]);
        assert_eq!(read(&tail, 6, i64::MAX), Some(vec![6]));
    }

    /// The database lost its last commits, and other events came to their positions.
    #[test]
    fn an_append_in_another_history_starts_the_ring_again() {
        let tail = tail();
        commit(&tail, 0, &[event("a", Vec::new()), event("lost", Vec::new())]);
        let went_back = Locked {
            revision: 2,
            ..at(1, 1)
        };
        commit_in(&tail, went_back, &[event("new", Vec::new())]);
        let read = tail.read("c", 1, 2, &[], 1, false).unwrap().events;
        assert_eq!(read[0].body, b"new");
        assert!(tail.read("c", 0, 2, &[], 2, false).is_none());
    }

    #[test]
    fn appends_that_may_not_be_what_was_stored_empty_the_ring() {
        let tail = tail();
        commit(&tail, 0, &[event("a", Vec::new())]);
        tail.writing("c").finish(&[], true);
        assert_eq!(read(&tail, 0, 1), None);

        commit(&tail, 1, &[event("b", Vec::new())]);
        drop(tail.writing("c"));
        assert_eq!(read(&tail, 1, 2), None);

        // Refused or repeated appends commit nothing and leave the ring as it is.
        commit(&tail, 1, &[event("b", Vec::new())]);
        tail.writing("c").finish(&[], false);
        assert_eq!(read(&tail, 1, i64::MAX), Some(vec![1]));
    }

    #[test]
    fn appends_announced_beyond_the_end_stop_reads_past_it() {
        let tail = tail();
        commit(&tail, 0, &[event("a", Vec::new()), event("b", Vec::new())]);
        let appended = Change::Appended("c".to_owned());

        // This node's own appends, announced while they are being written: the ring is not
        // at the head until they are in it.
        let writing = tail.writing("c");
        tail.heard(&appended, Some(3));
        assert_eq!(read(&tail, 0, i64::MAX), None);
        assert_eq!(read(&tail, 0, 2), Some(vec![0, 1]));
        assert!(tail.read_with_head("c", 0, &[], 10, false).is_none());
        let third = event("c", Vec::new());
        writing.finish(
            &[Committed {
                at: at(2, 1),
                accepted: vec![(2, &third)],
                next: 3,
            }],
            false,
        );
        assert_eq!(read(&tail, 0, i64::MAX), Some(vec![0, 1, 2]));
        // Announced late, an append already in the ring changes nothing.
        tail.heard(&appended, Some(2));
        assert_eq!(read(&tail, 3, i64::MAX), Some(Vec::new()));

        // Another node's append, with nothing written here.
        tail.heard(&appended, Some(4));
        assert_eq!(read(&tail, 0, 3), None);
        // An announcement that does not say how far is as far as can be.
        commit(&tail, 4, &[event("d", Vec::new())]);
        tail.heard(&appended, None);
        assert_eq!(read(&tail, 4, 5), None);
    }

    #[test]
    fn a_change_of_leader_or_an_interrupted_feed_empties_every_ring() {
        for change in [
            Change::Leader("g".to_owned()),
            Change::Interrupted,
            Change::Deleted("c".to_owned()),
            Change::Created("c".to_owned()),
        ] {
            let tail = tail();
            commit(&tail, 0, &[event("a", Vec::new())]);
            // Committed before the change and filled after it: it may no longer be the head.
            let writing = tail.writing("c");
            tail.heard(&change, None);
            assert_eq!(read(&tail, 0, 1), None, "{change:?}");
            let late = event("b", Vec::new());
            writing.finish(
                &[Committed {
                    at: at(1, 1),
                    accepted: vec![(1, &late)],
                    next: 2,
                }],
                false,
            );
            assert_eq!(read(&tail, 1, 2), None, "{change:?}");
            commit(&tail, 2, &[event("c", Vec::new())]);
            assert_eq!(read(&tail, 2, 3), Some(vec![2]), "{change:?}");
        }
    }

    #[test]
    fn a_tag_change_forgets_the_event_and_those_before_it() {
        let tail = tail();
        commit(
            &tail,
            0,
            &[
                event("a", vec![tag("k", "1")]),
                event("b", vec![tag("k", "1")]),
                event("c", vec![tag("k", "1")]),
            ],
        );
        tail.retag("c", 1);
        assert_eq!(read(&tail, 1, 3), None);
        assert_eq!(read(&tail, 2, i64::MAX), Some(vec![2]));
        // Events the ring does not hold change nothing.
        tail.retag("c", 0);
        tail.retag("c", 3);
        assert_eq!(read(&tail, 2, i64::MAX), Some(vec![2]));
        tail.retag("c", 2);
        assert_eq!(read(&tail, 3, i64::MAX), Some(Vec::new()));
        assert_eq!(tail.tags_of("c", &[2]), None);
    }

    #[test]
    fn the_ring_is_bounded_by_events_and_by_bytes() {
        let tail = tail();
        let events: Vec<NewDcbEvent> = (0..=MAX_EVENTS).map(|_| event("a", Vec::new())).collect();
        commit(&tail, 0, &events);
        let count = i64::try_from(MAX_EVENTS).unwrap();
        assert_eq!(read(&tail, 0, 2), None);
        assert_eq!(
            tail.read("c", 1, i64::MAX, &[], i64::MAX, false).unwrap().events.len(),
            MAX_EVENTS
        );

        let large = NewDcbEvent {
            body: vec![0; MAX_BYTES / 3],
            ..event("a", Vec::new())
        };
        commit(&tail, count + 1, &[large.clone(), large.clone(), large.clone()]);
        assert_eq!(read(&tail, count + 1, i64::MAX), None);
        assert_eq!(read(&tail, count + 2, i64::MAX), Some(vec![count + 2, count + 3]));

        // One event larger than the bound leaves the ring empty, at the head.
        let huge = NewDcbEvent {
            body: vec![0; MAX_BYTES + 1],
            ..event("a", Vec::new())
        };
        commit(&tail, count + 4, &[huge]);
        assert_eq!(read(&tail, count + 4, i64::MAX), None);
        assert_eq!(read(&tail, count + 5, i64::MAX), Some(Vec::new()));
    }

    #[test]
    fn criteria_select_what_the_database_selects() {
        let tail = tail();
        let events = [
            event("a", vec![tag("k", "1"), tag("k", "1"), tag("j", "1")]),
            event("b", vec![tag("k", "1")]),
            event("a", vec![tag("k", "2")]),
            event("c", Vec::new()),
        ];
        commit(&tail, 0, &events);
        let select =
            |criteria: &[Criterion], from: i64, limit: i64| positions(tail.read("c", from, 4, criteria, limit, true));
        // Every tag of a criterion, and one of its names if it has any; any criterion.
        assert_eq!(select(&[criterion(&[], vec![tag("k", "1")])], 0, 10), Some(vec![0, 1]));
        assert_eq!(
            select(&[criterion(&[], vec![tag("k", "1"), tag("j", "1")])], 0, 10),
            Some(vec![0])
        );
        assert_eq!(
            select(&[criterion(&["a", "c"], Vec::new())], 0, 10),
            Some(vec![0, 2, 3])
        );
        assert_eq!(select(&[criterion(&["b"], vec![tag("k", "1")])], 0, 10), Some(vec![1]));
        assert_eq!(
            select(
                &[criterion(&["c"], Vec::new()), criterion(&[], vec![tag("k", "2")])],
                0,
                10
            ),
            Some(vec![2, 3])
        );
        // A criterion asking for nothing selects everything; the limit counts matches.
        assert_eq!(
            select(&[criterion(&["x"], Vec::new()), Criterion::default()], 1, 2),
            Some(vec![1, 2])
        );
        assert_eq!(select(&[criterion(&[], vec![tag("k", "1")])], 1, 1), Some(vec![1]));
        assert_eq!(select(&[], 0, 0), None);
        // A tag given twice is held once.
        let read = tail.read("c", 0, 1, &[], 1, true).unwrap().events;
        assert_eq!(read[0].tags, Some(vec![tag("k", "1"), tag("j", "1")]));
        assert_eq!(
            tail.tags_of("c", &[1, 0, 1]),
            Some(vec![(0, tag("k", "1")), (0, tag("j", "1")), (1, tag("k", "1"))])
        );
        assert_eq!(tail.tags_of("c", &[3, 4]), None);
    }

    #[test]
    fn the_newest_events_are_read_back_from_the_end() {
        let tail = tail();
        commit(
            &tail,
            0,
            &[
                event("a", vec![tag("k", "1")]),
                event("b", Vec::new()),
                event("a", vec![tag("k", "1")]),
            ],
        );
        let backward = |before: i64, criteria: &[Criterion], limit: i64| {
            positions(tail.read_backward("c", before, criteria, limit, true))
        };
        let by_tag = [criterion(&[], vec![tag("k", "1")])];
        assert_eq!(backward(i64::MAX, &by_tag, 1), Some(vec![2]));
        assert_eq!(backward(2, &by_tag, 5), Some(vec![0]));
        assert_eq!(backward(3, &[], 2), Some(vec![2, 1]));
        // From the first event on, too few matches are all there are.
        assert_eq!(backward(3, &[criterion(&["x"], Vec::new())], 1), Some(Vec::new()));

        // A ring that starts later knows nothing of what lies before it.
        commit(&tail, 7, &[event("a", vec![tag("k", "1")]), event("b", Vec::new())]);
        assert_eq!(backward(i64::MAX, &by_tag, 1), Some(vec![7]));
        assert_eq!(backward(i64::MAX, &by_tag, 2), None);
        assert_eq!(backward(6, &by_tag, 1), None);
        let writing = tail.writing("c");
        tail.heard(&Change::Appended("c".to_owned()), Some(10));
        assert_eq!(backward(i64::MAX, &by_tag, 1), None);
        assert_eq!(backward(9, &by_tag, 1), Some(vec![7]));
        drop(writing);
    }

    #[test]
    fn a_read_up_to_a_position_beyond_the_ring_is_not_answered_from_what_the_ring_has() {
        let tail = tail();
        commit(&tail, 0, &[event("a", Vec::new()), event("b", Vec::new())]);

        // Whoever stops at 5 may have been told by the database that the context is there
        // already. The announcement of what lies between is still on its way.
        assert_eq!(positions(tail.read("c", 0, 5, &[], 9, false)), None);
        assert_eq!(positions(tail.read_backward("c", 5, &[], 1, false)), None);
        assert_eq!(positions(tail.read("c", 0, 5, &[], 2, false)), Some(vec![0, 1]));
        assert_eq!(positions(tail.read("c", 0, i64::MAX, &[], 9, false)), Some(vec![0, 1]));
        assert_eq!(positions(tail.read("c", 0, 2, &[], 9, false)), Some(vec![0, 1]));
    }

    #[test]
    fn a_read_past_the_end_that_fills_its_limit_needs_no_head() {
        let tail = tail();
        commit(&tail, 0, &[event("a", Vec::new()), event("b", Vec::new())]);
        tail.heard(&Change::Appended("c".to_owned()), Some(9));
        // Another node appended: the ring was emptied, there being no append of this node's
        // to wait for.
        assert_eq!(read(&tail, 0, 1), None);

        commit(&tail, 9, &[event("a", Vec::new()), event("b", Vec::new())]);
        let writing = tail.writing("c");
        tail.heard(&Change::Appended("c".to_owned()), Some(20));
        assert_eq!(positions(tail.read("c", 9, i64::MAX, &[], 1, false)), Some(vec![9]));
        assert_eq!(positions(tail.read("c", 9, i64::MAX, &[], 3, false)), None);
        writing.finish(&[], false);
        assert_eq!(positions(tail.read("c", 9, i64::MAX, &[], 1, false)), None);
    }
}

//! What the node that writes a context knows of the context's recent events, so that it can
//! tell without asking the database that an append's condition is met.
//!
//! The node that leads a context makes every append to it, so it sees every event as it is
//! written. For each context it remembers, from some position on, the last position of each
//! tag and each event name it wrote. A condition asks that no event matching its criteria lie
//! at or after its marker; a criterion matches only events that carry all of its tags and, if
//! it names any, one of its names. So if one of a criterion's tags was last written before the
//! marker, or none of its names was, no event matches it, and the database need not be asked.
//!
//! What is known here only ever proves that a condition is met. When it cannot, because the
//! marker lies before what is known, or a tag was written at or after the marker, the
//! database decides as it did before. That keeps it safe to know too much: a tag that was
//! removed from an event, or added to it by a write that then failed, only sends the
//! condition to the database.
//!
//! What is known holds for one position, one term and one history of the context: those its
//! last append left it at, which the statement that stores the next append checks. If another
//! node appended in between, another term began, or the database went back, that statement
//! stores nothing, and the appends go the long way. The first of them that stores begins
//! another history (`contexts.revision`), and what is known starts again with it. A position
//! that was only read is never known: another node may have written up to it, or this one,
//! before the database lost events and others came in their place.
//!
//! Tags added to stored events do not move the position. They are made by the leader in its
//! term, through the same handle, which records them here before it writes them.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Mutex, PoisonError};

use crate::append::{Locked, Write};
use crate::dcb::{Criterion, NewDcbEvent, Tag, selects_everything};

/// Most tags, and separately most names, remembered for one context. Past it, the half last
/// written longest ago is forgotten, and what is known starts after them.
const CAPACITY: usize = 16_384;

/// What is known of one context.
#[derive(Debug)]
struct Context {
    /// The position, term and history this is known for.
    head: Locked,
    /// The first position from which every event written is known. Below it nothing is.
    from: i64,
    /// The last position at or after `from` of an event carrying each tag.
    tags: HashMap<Tag, i64>,
    /// The last position at or after `from` of an event with each name.
    names: HashMap<String, i64>,
}

impl Context {
    /// Knows nothing yet of a context at `head`.
    fn at(head: Locked) -> Self {
        Self {
            head,
            from: head.next_token,
            tags: HashMap::new(),
            names: HashMap::new(),
        }
    }

    /// Records `event`, written at `sequence`.
    fn record(&mut self, sequence: i64, event: &NewDcbEvent) {
        for tag in &event.tags {
            raise(&mut self.tags, tag, sequence);
        }
        raise(&mut self.names, &event.name, sequence);
        self.from = self
            .from
            .max(forget_oldest(&mut self.tags))
            .max(forget_oldest(&mut self.names));
    }

    /// Whether the condition of `write` is known to be met, before the events of any other
    /// append of its transaction: it has none, or no event matching it lies at or after its
    /// marker.
    fn proves(&self, write: &Write) -> bool {
        let Some((marker, criteria)) = &write.condition else {
            return true;
        };
        let marker = *marker;
        if criteria.is_empty() || marker == self.head.next_token {
            // Nothing to match, or nothing at or after the marker.
            return true;
        }
        if marker < self.from || marker > self.head.next_token {
            return false;
        }
        !selects_everything(criteria) && criteria.iter().all(|criterion| self.unmatched(criterion, marker))
    }

    /// Whether no event at or after `marker` matches `criterion`.
    fn unmatched(&self, criterion: &Criterion, marker: i64) -> bool {
        let before = |last: Option<&i64>| last.is_none_or(|last| *last < marker);
        criterion.tags.iter().any(|tag| before(self.tags.get(tag)))
            || (!criterion.names.is_empty() && criterion.names.iter().all(|name| before(self.names.get(name))))
    }
}

/// Raises the last position of `key` to `sequence`.
fn raise<K, Q>(last: &mut HashMap<K, i64>, key: &Q, sequence: i64)
where
    K: Hash + Eq + std::borrow::Borrow<Q>,
    Q: Hash + Eq + ToOwned<Owned = K> + ?Sized,
{
    match last.get_mut(key) {
        Some(at) => *at = (*at).max(sequence),
        None => {
            last.insert(key.to_owned(), sequence);
        }
    }
}

/// Forgets the older half of `last` if it holds more than [`CAPACITY`], and returns the
/// position from which what remains is complete: one past the last forgotten.
fn forget_oldest<K>(last: &mut HashMap<K, i64>) -> i64 {
    if last.len() <= CAPACITY {
        return i64::MIN;
    }
    let mut positions: Vec<i64> = last.values().copied().collect();
    let (_, cut, _) = positions.select_nth_unstable(last.len() / 2);
    let cut = *cut;
    last.retain(|_, at| *at > cut);
    cut + 1
}

/// What this node knows of the contexts it appends to.
#[derive(Debug, Default)]
pub(crate) struct Known {
    contexts: Mutex<HashMap<String, Context>>,
}

impl Known {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Context>> {
        self.contexts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The position, term and history of `context` as this node's last append left it, if it
    /// knows.
    pub(crate) fn head(&self, context: &str) -> Option<Locked> {
        self.lock().get(context).map(|known| known.head)
    }

    /// For each of `writes`, whether its condition is known to be met on `context` at
    /// `head`. None is if what is known is for another position, term or history.
    pub(crate) fn proven(&self, context: &str, head: Locked, writes: &[&Write]) -> Vec<bool> {
        let contexts = self.lock();
        match contexts.get(context).filter(|known| same(known.head, head)) {
            Some(known) => writes.iter().map(|write| known.proves(write)).collect(),
            None => vec![false; writes.len()],
        }
    }

    /// Whether `context` stands at `head` as this node's last append left it.
    pub(crate) fn left_at(&self, context: &str, head: Locked) -> bool {
        self.lock().get(context).is_some_and(|known| same(known.head, head))
    }

    /// Records the events `accepted` that were appended to `context` at `head`, which leaves
    /// it at `next`. What was known for another position starts again from `head`.
    pub(crate) fn appended(&self, context: &str, head: Locked, accepted: &[(i64, &NewDcbEvent)], next: i64) {
        let mut contexts = self.lock();
        if !contexts.get(context).is_some_and(|known| same(known.head, head)) {
            contexts.insert(context.to_owned(), Context::at(head));
        }
        let Some(known) = contexts.get_mut(context) else { return };
        for (sequence, event) in accepted {
            known.record(*sequence, event);
        }
        known.head.next_token = next;
    }

    /// Records that the event at `sequence` of `context` carries `tags`, before they are
    /// written: an append decided in between then asks the database.
    pub(crate) fn tagged(&self, context: &str, sequence: i64, tags: &[Tag]) {
        if let Some(known) = self.lock().get_mut(context) {
            for tag in tags {
                raise(&mut known.tags, tag, sequence);
            }
            known.from = known.from.max(forget_oldest(&mut known.tags));
        }
    }

    /// Forgets what is known of `context`.
    pub(crate) fn forget(&self, context: &str) {
        self.lock().remove(context);
    }
}

fn same(a: Locked, b: Locked) -> bool {
    a.next_token == b.next_token && a.leader_epoch == b.leader_epoch && a.revision == b.revision
}

#[cfg(test)]
mod tests {
    use super::{CAPACITY, Known};
    use crate::append::{Locked, Write};
    use crate::dcb::{Criterion, NewDcbEvent, Tag};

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
            body: Vec::new(),
        }
    }

    fn criterion(names: &[&str], tags: Vec<Tag>) -> Criterion {
        Criterion {
            names: names.iter().map(|name| (*name).to_owned()).collect(),
            tags,
        }
    }

    fn conditional(marker: i64, criteria: Vec<Criterion>) -> Write {
        Write {
            epoch: None,
            receipt: None,
            command: None,
            condition: Some((marker, criteria)),
            events: Vec::new(),
        }
    }

    fn at(next_token: i64) -> Locked {
        Locked {
            id: 1,
            next_token,
            leader_epoch: 1,
            revision: 1,
        }
    }

    /// A context found at 10, then appended to: `a` at 10, `b` at 11, both tagged k=1, and
    /// `a` at 12 tagged k=2 and j=1.
    fn known() -> Known {
        let known = Known::default();
        let events = [
            event("a", vec![tag("k", "1")]),
            event("b", vec![tag("k", "1")]),
            event("a", vec![tag("k", "2"), tag("j", "1")]),
        ];
        let accepted: Vec<(i64, &NewDcbEvent)> = (10..).zip(&events).collect();
        known.appended("c", at(10), &accepted, 13);
        known
    }

    fn proves(known: &Known, write: &Write) -> bool {
        known.proven("c", at(13), &[write])[0]
    }

    #[test]
    fn a_tag_last_written_before_the_marker_proves_a_condition() {
        let known = known();
        assert!(proves(
            &known,
            &conditional(12, vec![criterion(&[], vec![tag("k", "1")])])
        ));
        assert!(!proves(
            &known,
            &conditional(11, vec![criterion(&[], vec![tag("k", "1")])])
        ));
        // Never written since what is known began.
        assert!(proves(
            &known,
            &conditional(10, vec![criterion(&[], vec![tag("x", "1")])])
        ));
        // One tag of the criterion suffices, as an event must carry all of them.
        assert!(proves(
            &known,
            &conditional(11, vec![criterion(&[], vec![tag("k", "1"), tag("x", "1")])])
        ));
        // Every criterion must be unmatched.
        assert!(!proves(
            &known,
            &conditional(
                11,
                vec![criterion(&[], vec![tag("x", "1")]), criterion(&[], vec![tag("j", "1")])]
            )
        ));
    }

    #[test]
    fn names_prove_a_condition_when_none_was_written_since_the_marker() {
        let known = known();
        assert!(proves(
            &known,
            &conditional(12, vec![criterion(&["b", "c"], Vec::new())])
        ));
        assert!(!proves(
            &known,
            &conditional(11, vec![criterion(&["b", "c"], Vec::new())])
        ));
        // The tag was written since, but not under that name.
        assert!(proves(
            &known,
            &conditional(11, vec![criterion(&["c"], vec![tag("k", "1")])])
        ));
    }

    #[test]
    fn what_is_not_known_proves_nothing() {
        let known = known();
        let everything = conditional(12, vec![Criterion::default()]);
        let by_tag = conditional(9, vec![criterion(&[], vec![tag("x", "1")])]);
        assert!(!proves(&known, &everything));
        // Before what is known began.
        assert!(!proves(&known, &by_tag));
        // Beyond the head, which the decision refuses.
        assert!(!proves(
            &known,
            &conditional(14, vec![criterion(&[], vec![tag("x", "1")])])
        ));
        // Known for another position or term.
        assert!(!known.proven("c", at(12), &[&conditional(12, Vec::new())])[0]);
        let other_term = Locked {
            leader_epoch: 2,
            ..at(13)
        };
        assert!(!known.proven("c", other_term, &[&conditional(13, Vec::new())])[0]);
        let other_history = Locked { revision: 2, ..at(13) };
        assert!(!known.proven("c", other_history, &[&conditional(13, Vec::new())])[0]);
        // A marker at the head: nothing lies at or after it.
        assert!(proves(&known, &conditional(13, vec![Criterion::default()])));
    }

    #[test]
    fn a_tag_added_to_a_stored_event_counts_from_its_position() {
        let known = known();
        let write = conditional(11, vec![criterion(&[], vec![tag("x", "1")])]);
        assert!(proves(&known, &write));
        known.tagged("c", 12, &[tag("x", "1")]);
        assert!(!proves(&known, &write));
    }

    #[test]
    fn appends_from_a_head_not_known_start_again_from_it() {
        let known = known();
        let event = event("a", vec![tag("k", "1")]);
        known.appended("c", at(20), &[(20, &event)], 21);
        assert_eq!(known.head("c").map(|head| head.next_token), Some(21));
        // Before 20 nothing is known any more, from 20 on everything is.
        let write = conditional(15, vec![criterion(&[], vec![tag("j", "1")])]);
        assert!(!known.proven("c", at(21), &[&write])[0]);
        let write = conditional(20, vec![criterion(&[], vec![tag("j", "1")])]);
        assert!(known.proven("c", at(21), &[&write])[0]);
    }

    #[test]
    fn past_its_capacity_what_is_known_starts_after_the_tags_it_forgets() {
        let known = Known::default();
        let events: Vec<NewDcbEvent> = (0..=CAPACITY)
            .map(|index| event("a", vec![tag("k", &index.to_string())]))
            .collect();
        let accepted: Vec<(i64, &NewDcbEvent)> = (0..).zip(&events).collect();
        let next = i64::try_from(events.len()).unwrap();
        known.appended("c", at(0), &accepted, next);

        let by = |marker: i64, value: &str| conditional(marker, vec![criterion(&[], vec![tag("k", value)])]);
        // The first tag is forgotten, and with it what was known before the cut.
        assert!(!known.proven("c", at(next), &[&by(0, "x")])[0]);
        assert!(known.proven("c", at(next), &[&by(next - 1, "x")])[0]);
        assert!(!known.proven("c", at(next), &[&by(next - 1, &CAPACITY.to_string())])[0]);
    }
}

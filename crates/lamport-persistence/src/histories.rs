//! The bodies of the events that reads of tagged events returned, kept in the node's memory
//! so that the next read of the same criteria asks the database for the positions only.
//!
//! A stored event's body never changes, and a context's identifier is never given to
//! another context. The one thing that puts another event at a position is a database that
//! goes back: one that lost its last commits, or was restored. The first append after that
//! gives the context another revision, so a body kept under an identifier, a revision and a
//! position ([`Origin`]) is the body the database holds there. Nothing else is taken from memory:
//! which context a name stands for, where its head is, and which events match the criteria
//! are asked of the database on every read, because tags change, through other nodes too,
//! and a context can be deleted and made anew under its name.
//!
//! What is kept is a [`History`] per context name and criteria: the range of positions a
//! read covered, and the bodies of the matches in it. A read that continues one asks the
//! database for bodies from the end of that range only ([`Reading::bodies_from`]), takes the
//! others from the history ([`Reading::resolve`]), reads by position what is missing after
//! all (an event tagged since, and a body too large to come with its position), and keeps the
//! result ([`Reading::finish`]). A history is held whole or not at all, so when memory ran out
//! only bodies of more than [`SENT_ALONG`](crate::page::SENT_ALONG) bytes cost a read a second
//! statement.
//!
//! Nothing here does I/O. The engine that reads through it runs the statements.

use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher as _, Hash as _, Hasher as _, RandomState};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use crate::page::{Body, Found};
use crate::{Criterion, EventCacheUsage, EventPage};

/// Parts the histories are divided over, so that reads on different threads seldom wait
/// for each other.
const SHARDS: usize = 16;

/// What a kept history costs besides its bodies: itself, its key, its place in the order.
const HISTORY: usize = 160;

/// What a kept body costs besides its bytes: its position and the count of its holders.
const BODY: usize = 40;

/// Where bodies come from: the identifier of the context, and which history of its events was
/// read. Under one origin a position has one body.
pub(crate) type Origin = (i64, i64);

/// The matches of some criteria in a range of positions of a context, with their bodies.
#[derive(Debug)]
struct History {
    /// Where the bodies were read from.
    origin: Origin,
    /// Every match at or after this position and before `through` was read.
    from: i64,
    through: i64,
    /// The bodies read, by position, in order.
    bodies: Vec<(i64, Arc<[u8]>)>,
    /// The bytes of memory the history is counted as.
    cost: usize,
    /// Whether a read used the history since it last came up for forgetting.
    used: AtomicBool,
}

impl History {
    /// A history from `origin` that covers `from..through` with `bodies`, and counts
    /// as used: it was just read.
    fn new(origin: Origin, from: i64, through: i64, bodies: Vec<(i64, Arc<[u8]>)>) -> Self {
        let cost = HISTORY + bodies.iter().map(|(_, body)| body.len() + BODY).sum::<usize>();
        Self {
            origin,
            from,
            through,
            bodies,
            cost,
            used: AtomicBool::new(true),
        }
    }
}

#[derive(Debug, Default)]
struct Shard {
    histories: HashMap<u64, Arc<History>>,
    /// The keys in the order they come up for forgetting, next first.
    order: VecDeque<u64>,
    bytes: usize,
}

impl Shard {
    /// Keeps `history` under `key` in place of what was kept there, and returns what was
    /// forgotten to stay within `budget`, for the caller to drop once the shard is unlocked.
    ///
    /// Forgotten first is the history that went longest without a read using it: one that
    /// was used since it last came up is passed over once.
    fn keep(&mut self, key: u64, history: History, budget: usize) -> Vec<Arc<History>> {
        let mut forgotten = Vec::new();
        let cost = history.cost;
        if cost > budget {
            if let Some(replaced) = self.histories.remove(&key) {
                self.bytes = self.bytes.saturating_sub(replaced.cost);
                forgotten.push(replaced);
            }
            return forgotten;
        }
        match self.histories.insert(key, Arc::new(history)) {
            Some(replaced) => {
                self.bytes = self.bytes.saturating_sub(replaced.cost);
                forgotten.push(replaced);
            }
            None => self.order.push_back(key),
        }
        self.bytes += cost;
        while self.bytes > budget {
            let Some(next) = self.order.pop_front() else { break };
            let Some(candidate) = self.histories.get(&next) else {
                continue;
            };
            if candidate.used.swap(false, Ordering::Relaxed) {
                self.order.push_back(next);
            } else if let Some(removed) = self.histories.remove(&next) {
                self.bytes = self.bytes.saturating_sub(removed.cost);
                forgotten.push(removed);
            }
        }
        forgotten
    }
}

/// Histories of tagged events by context name and criteria, within a budget of memory.
#[derive(Debug)]
pub(crate) struct Histories {
    shards: Box<[Mutex<Shard>]>,
    /// Bytes one shard may hold; nothing is kept at zero.
    budget: usize,
    hasher: RandomState,
    held: AtomicU64,
    read: AtomicU64,
    missed: AtomicU64,
}

impl Histories {
    /// Returns a cache that keeps up to `bytes` bytes of histories, or nothing at zero.
    pub(crate) fn new(bytes: usize) -> Self {
        Self::divided(bytes, SHARDS)
    }

    /// Returns a cache of `bytes` bytes divided over `shards` parts, each with its share.
    fn divided(bytes: usize, shards: usize) -> Self {
        Self {
            shards: (0..shards).map(|_| Mutex::default()).collect(),
            budget: bytes / shards,
            hasher: RandomState::new(),
            held: AtomicU64::new(0),
            read: AtomicU64::new(0),
            missed: AtomicU64::new(0),
        }
    }

    /// Whether anything is kept.
    pub(crate) fn enabled(&self) -> bool {
        self.budget > 0
    }

    /// Begins a read of the events of `context` that match `criteria`, from `from`.
    pub(crate) fn begin(&self, context: &str, criteria: &[Criterion], from: i64) -> Reading<'_> {
        let mut hasher = self.hasher.build_hasher();
        context.hash(&mut hasher);
        for criterion in criteria {
            criterion.names.hash(&mut hasher);
            criterion.tags.hash(&mut hasher);
            // Keeps the names of one criterion apart from the tags of the next.
            hasher.write_u8(0xff);
        }
        let key = hasher.finish();
        let shard = self.shard(key).lock().unwrap_or_else(PoisonError::into_inner);
        // A read continues a history if it starts inside it or where it ends: then the two
        // together still cover one range without a gap.
        let known = shard
            .histories
            .get(&key)
            .filter(|history| history.from <= from && from <= history.through)
            .cloned();
        drop(shard);
        if let Some(history) = &known {
            history.used.store(true, Ordering::Relaxed);
        }
        Reading {
            histories: self,
            key,
            from,
            bodies_from: known.as_ref().map_or(from, |history| history.through),
            known,
            origin: None,
        }
    }

    /// Returns how the cache was used since it was made, and what it holds now.
    pub(crate) fn usage(&self) -> EventCacheUsage {
        let bytes: usize = self
            .shards
            .iter()
            .map(|shard| shard.lock().unwrap_or_else(PoisonError::into_inner).bytes)
            .sum();
        EventCacheUsage {
            held: self.held.load(Ordering::Relaxed),
            read: self.read.load(Ordering::Relaxed),
            missed: self.missed.load(Ordering::Relaxed),
            bytes: u64::try_from(bytes).unwrap_or(u64::MAX),
        }
    }

    fn shard(&self, key: u64) -> &Mutex<Shard> {
        let count = u64::try_from(self.shards.len()).unwrap_or(1);
        let index = usize::try_from(key % count).unwrap_or(0);
        &self.shards[index]
    }

    fn keep(&self, key: u64, history: History) {
        let mut shard = self.shard(key).lock().unwrap_or_else(PoisonError::into_inner);
        let forgotten = shard.keep(key, history, self.budget);
        drop(shard);
        // Freed here, not under the lock: a history may hold hundreds of bodies.
        drop(forgotten);
    }
}

/// A read of tagged events under way, which takes from memory what an earlier read of the
/// same criteria left there.
#[derive(Debug)]
pub(crate) struct Reading<'a> {
    histories: &'a Histories,
    key: u64,
    from: i64,
    /// The position from which the database sends the bodies with the positions.
    bodies_from: i64,
    /// The history this read continues, if there is one.
    known: Option<Arc<History>>,
    /// Where the database's answer came from.
    origin: Option<Origin>,
}

impl Reading<'_> {
    /// Returns the position from which the database has to send the bodies with the
    /// positions; the bodies of earlier matches are expected in memory.
    pub(crate) fn bodies_from(&self) -> i64 {
        self.bodies_from
    }

    /// Takes the database's answer: the events of the context of `origin` that match, in order,
    /// each with what the database says of its body. Those it says nothing of get the body held
    /// for them, if there is one.
    pub(crate) fn resolve(&mut self, origin: Origin, found: &mut [Found]) {
        self.origin = Some(origin);
        // Another identifier under the name: the context was made anew, and what was kept is
        // another context's. Another revision: other events may have come to its positions.
        if self.known.as_ref().is_some_and(|history| history.origin != origin) {
            self.known = None;
        }
        let mut held = self.held();
        for event in found.iter_mut().filter(|event| event.body == Body::Missing) {
            if let Some(body) = held(event.position) {
                event.body = Body::Held(Arc::clone(body));
            }
        }
    }

    /// Looks the bodies of the known history up, by positions that are asked for in order.
    fn held<'a>(&'a self) -> impl FnMut(i64) -> Option<&'a Arc<[u8]>> {
        let known = self.known.as_ref().map_or(&[][..], |history| history.bodies.as_slice());
        let mut held = known.iter().peekable();
        move |position| {
            while held.next_if(|(at, _)| *at < position).is_some() {}
            held.next_if(|(at, _)| *at == position).map(|(_, body)| body)
        }
    }

    /// Counts where the bodies of `page` came from, which is what the read returns, and keeps
    /// them for the reads that continue it. It covers the matches up to `head`, or up to its last
    /// event if there may be more.
    pub(crate) fn finish(mut self, head: i64, page: &EventPage) {
        let Some(origin) = self.origin else { return };
        let mut held = self.held();
        let mut fresh = Vec::new();
        for event in &page.events {
            if held(event.position).is_none() {
                fresh.push((event.position, Arc::from(event.body.as_slice())));
            }
        }
        drop(held);
        let missed = fresh
            .iter()
            .filter(|(position, _)| *position < self.bodies_from)
            .count();
        let count = |counter: &AtomicU64, bodies: usize| {
            counter.fetch_add(u64::try_from(bodies).unwrap_or(u64::MAX), Ordering::Relaxed);
        };
        count(&self.histories.held, page.events.len() - fresh.len());
        count(&self.histories.read, fresh.len() - missed);
        count(&self.histories.missed, missed);
        // Nothing new: what is kept already says all of it. That the head moved on is not
        // worth a new history, as a later read asks for bodies from the old end and gets none.
        if fresh.is_empty() {
            return;
        }
        let through = match page.events.last() {
            Some(last) if page.more => last.position + 1,
            _ => head,
        };
        let history = match self.known.take() {
            Some(known) => History::new(
                origin,
                known.from,
                known.through.max(through),
                merged(&known.bodies, fresh),
            ),
            None => History::new(origin, self.from, through, fresh),
        };
        self.histories.keep(self.key, history);
    }
}

/// Merges two runs of bodies in order of position into one, with a position that is in
/// both taken from `fresh`.
fn merged(kept: &[(i64, Arc<[u8]>)], fresh: Vec<(i64, Arc<[u8]>)>) -> Vec<(i64, Arc<[u8]>)> {
    let mut all = Vec::with_capacity(kept.len() + fresh.len());
    let mut kept = kept.iter().peekable();
    for (position, body) in fresh {
        while let Some(earlier) = kept.next_if(|(at, _)| *at < position) {
            all.push(earlier.clone());
        }
        // The same position: the same body, once.
        let _same = kept.next_if(|(at, _)| *at == position);
        all.push((position, body));
    }
    all.extend(kept.cloned());
    all
}

#[cfg(test)]
mod tests {
    use super::{BODY, HISTORY, Histories, Origin};
    use crate::page::{Body, Draft, Found};
    use crate::{Criterion, EventPage, Tag};

    /// Where the bodies the tests read come from: the context they call `c`.
    const ID: Origin = (1, 1);

    fn tagged(value: &str) -> Vec<Criterion> {
        vec![Criterion {
            names: Vec::new(),
            tags: vec![Tag {
                key: b"k".to_vec(),
                value: value.as_bytes().to_vec(),
            }],
        }]
    }

    /// An event whose body the database sent.
    fn with(position: i64, body: &[u8]) -> Found {
        Found {
            position,
            body: Body::Read(body.to_vec()),
            tags: None,
        }
    }

    /// An event whose body the database was not asked for.
    fn without(position: i64) -> Found {
        Found {
            body: Body::Missing,
            ..with(position, b"")
        }
    }

    /// The page of the events `found`, whose bodies are all there, with none behind them.
    fn page<const N: usize>(found: [Found; N]) -> EventPage {
        Draft::of(found.into(), i64::MAX).page().expect("every body is there")
    }

    /// Reads the events `found` of the criteria `value` of the context `c` from the start, as the
    /// database answered them, up to `through`, and returns what the read returns.
    fn read<const N: usize>(histories: &Histories, value: &str, mut found: [Found; N], through: i64) -> EventPage {
        let mut reading = histories.begin("c", &tagged(value), 0);
        reading.resolve(ID, &mut found);
        let page = page(found);
        reading.finish(through, &page);
        page
    }

    /// Where a read of the criteria `value` of the context `c` from `from` asks for bodies.
    fn bodies_from(histories: &Histories, value: &str, from: i64) -> i64 {
        histories.begin("c", &tagged(value), from).bodies_from()
    }

    fn bytes(count: usize) -> u64 {
        u64::try_from(count).expect("a small number")
    }

    /// A cache of one part that holds `count` histories of one body of `size` bytes.
    fn holding(count: usize, size: usize) -> Histories {
        Histories::divided(count * (HISTORY + BODY + size), 1)
    }

    #[test]
    fn a_read_asks_for_the_bodies_after_the_last_read_of_its_criteria_and_has_the_others() {
        let histories = Histories::new(1 << 20);
        assert_eq!(bodies_from(&histories, "a", 0), 0);
        read(&histories, "a", [with(3, b"three"), with(9, b"nine")], 12);

        assert_eq!(bodies_from(&histories, "a", 0), 12);
        let again = read(&histories, "a", [without(3), without(9)], 15);
        assert_eq!(again, page([with(3, b"three"), with(9, b"nine")]));
    }

    #[test]
    fn what_was_read_is_kept_per_context_and_criteria() {
        let histories = Histories::new(1 << 20);
        read(&histories, "a", [with(3, b"three")], 12);

        assert_eq!(bodies_from(&histories, "b", 0), 0, "other criteria");
        assert_eq!(
            histories.begin("d", &tagged("a"), 0).bodies_from(),
            0,
            "another context"
        );
    }

    /// The database lost its last commits, and another event came to the position of one that
    /// a read has in memory, or is about to keep.
    #[test]
    fn a_read_from_before_the_database_went_back_leaves_nothing_for_the_reads_after() {
        let after: Origin = (ID.0, ID.1 + 1);
        let histories = Histories::new(1 << 20);
        read(&histories, "a", [with(3, b"lost")], 12);

        let mut late = histories.begin("c", &tagged("a"), 0);
        let mut found = [without(3), with(13, b"later")];
        late.resolve(ID, &mut found);
        let mut first = histories.begin("c", &tagged("a"), 0);
        let mut again = [without(3)];
        first.resolve(after, &mut again);
        assert_eq!(again, [without(3)]);
        first.finish(4, &page([with(3, b"new")]));
        late.finish(14, &page(found));

        histories.begin("c", &tagged("a"), 0).resolve(after, &mut again);
        assert_eq!(again, [without(3)]);
    }

    #[test]
    fn a_read_continues_what_was_read_only_from_inside_it_or_from_its_end() {
        let histories = Histories::new(1 << 20);
        let mut reading = histories.begin("c", &tagged("a"), 10);
        reading.resolve(ID, &mut [with(11, b"eleven")]);
        reading.finish(20, &page([with(11, b"eleven")]));

        assert_eq!(bodies_from(&histories, "a", 10), 20);
        assert_eq!(bodies_from(&histories, "a", 15), 20);
        assert_eq!(bodies_from(&histories, "a", 20), 20);
        assert_eq!(bodies_from(&histories, "a", 4), 4, "the events before were never read");
        assert_eq!(bodies_from(&histories, "a", 25), 25, "nor were those in between");
    }

    #[test]
    fn events_stored_since_are_kept_with_the_ones_read_before() {
        let histories = Histories::new(1 << 20);
        read(&histories, "a", [with(3, b"three")], 5);
        read(&histories, "a", [without(3), with(7, b"seven")], 8);

        assert_eq!(bodies_from(&histories, "a", 0), 8);
        let third = read(&histories, "a", [without(3), without(7)], 8);
        assert_eq!(third, page([with(3, b"three"), with(7, b"seven")]));
    }

    #[test]
    fn a_page_that_was_cut_is_continued_from_its_last_event() {
        let histories = Histories::new(1 << 20);
        let mut reading = histories.begin("c", &tagged("a"), 0);
        reading.resolve(ID, &mut [with(3, b"three"), with(9, b"nine")]);
        let cut = EventPage {
            more: true,
            ..page([with(3, b"three")])
        };
        reading.finish(12, &cut);
        assert_eq!(bodies_from(&histories, "a", 0), 4);
    }

    #[test]
    fn a_body_that_is_not_held_after_all_stays_missing_and_is_kept_once_it_is_read() {
        let histories = Histories::new(1 << 20);
        read(&histories, "a", [with(3, b"three"), with(9, b"nine")], 12);

        // The event at 5 was given the tag since.
        let mut found = [without(3), without(5), without(9)];
        let mut reading = histories.begin("c", &tagged("a"), 0);
        reading.resolve(ID, &mut found);
        assert_eq!(found[1], without(5));
        let whole = page([with(3, b"three"), with(5, b"five"), with(9, b"nine")]);
        reading.finish(12, &whole);

        let again = read(&histories, "a", [without(3), without(5), without(9)], 12);
        assert_eq!(again, whole);
    }

    #[test]
    fn a_context_made_anew_under_its_name_is_given_none_of_the_bodies_kept() {
        let histories = Histories::new(1 << 20);
        read(&histories, "a", [with(3, b"three")], 12);

        let anew = (ID.0 + 1, ID.1);
        let mut found = [without(3)];
        let mut reading = histories.begin("c", &tagged("a"), 0);
        reading.resolve(anew, &mut found);
        assert_eq!(found, [without(3)]);
        reading.finish(4, &page([with(3, b"another")]));

        histories.begin("c", &tagged("a"), 0).resolve(anew, &mut found);
        assert_eq!(page(found), page([with(3, b"another")]));
    }

    #[test]
    fn the_history_that_went_longest_unread_is_forgotten_once_the_budget_is_spent() {
        let histories = holding(3, 100);
        for value in ["a", "b", "c", "d"] {
            read(&histories, value, [with(1, &[0; 100])], 2);
        }
        let kept: Vec<_> = ["a", "b", "c", "d"]
            .into_iter()
            .filter(|value| bodies_from(&histories, value, 0) == 2)
            .collect();
        assert_eq!(kept, ["b", "c", "d"]);
        assert_eq!(histories.usage().bytes, bytes(3 * (HISTORY + BODY + 100)));
    }

    #[test]
    fn a_history_read_since_outlasts_one_that_was_not() {
        let histories = holding(3, 100);
        for value in ["a", "b", "c", "d"] {
            read(&histories, value, [with(1, &[0; 100])], 2);
        }
        // Forgetting `a` passed over the others once. Since then only `b` is read.
        read(&histories, "b", [without(1)], 2);
        read(&histories, "e", [with(1, &[0; 100])], 2);

        let kept: Vec<_> = ["b", "c", "d", "e"]
            .into_iter()
            .filter(|value| bodies_from(&histories, value, 0) == 2)
            .collect();
        assert_eq!(kept, ["b", "d", "e"]);
    }

    #[test]
    fn a_history_that_outgrows_the_budget_is_forgotten_whole() {
        let histories = holding(1, 100);
        read(&histories, "a", [with(1, &[0; 100])], 2);
        assert_eq!(bodies_from(&histories, "a", 0), 2);

        read(&histories, "a", [without(1), with(2, &[0; 100])], 3);
        assert_eq!(bodies_from(&histories, "a", 0), 0);
        assert_eq!(histories.usage().bytes, 0);
    }

    #[test]
    fn nothing_is_kept_without_a_budget() {
        let histories = Histories::new(0);
        assert!(!histories.enabled());
        read(&histories, "a", [with(3, b"three")], 12);
        assert_eq!(bodies_from(&histories, "a", 0), 0);
    }

    #[test]
    fn the_bodies_are_counted_by_where_they_came_from() {
        let histories = Histories::new(1 << 20);
        read(&histories, "a", [with(3, b"three"), with(9, b"nine")], 12);

        let mut reading = histories.begin("c", &tagged("a"), 0);
        reading.resolve(ID, &mut [without(3), without(5), without(9), with(12, b"twelve")]);
        reading.finish(
            13,
            &page([
                with(3, b"three"),
                with(5, b"five"),
                with(9, b"nine"),
                with(12, b"twelve"),
            ]),
        );

        let usage = histories.usage();
        assert_eq!((usage.held, usage.read, usage.missed), (2, 3, 1));
        let bodies = b"three".len() + b"five".len() + b"nine".len() + b"twelve".len();
        assert_eq!(usage.bytes, bytes(HISTORY + 4 * BODY + bodies));
    }
}

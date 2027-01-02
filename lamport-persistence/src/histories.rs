//! The events that reads returned, in memory, so that a repeated read gets only later ones from the database.
//!
//! The events are kept by context and criterion. A [`History`] is every match of its criterion from a position on, up
//! to its last event. Stored events and their tags never change, so only two things can be new for it: later events, or
//! a database that has lost its latest commits. Each read asks the database for both: for the matches after the last
//! event of each history, and for that event itself, with a checksum in place of its body. If it is still there, so is
//! every event before it, as only the latest commits can be lost.
//!
//! That isn't so if an application stored the same event at the same position again after the loss. So everything is
//! dropped when the subscription to changes ends, and a read that was under way then starts again.
//!
//! A [`Reading`] is one page. This module runs no statement.

use std::collections::{BTreeMap, HashMap};
use std::mem;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use sha2::{Digest as _, Sha256};

use crate::memory::{Began, Gate, looked_up};
use crate::page::{Body, Found, PAGE_BYTES};
use crate::{Criterion, EventPage, PageQuery, StoredEvent, Tag};

/// Number of bytes of the events of one criterion at most. Later events are not kept.
const MAX_BYTES: usize = 16 << 20;

/// Approximate number of bytes of a history beside its events and its criterion: itself, its proof and its places in
/// the maps.
const OVERHEAD: usize = 512;

/// What the database says of an event that is in memory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Proof {
    pub(crate) position: i64,
    /// SHA-256 of the body.
    pub(crate) checksum: Vec<u8>,
    pub(crate) tags: Vec<Tag>,
}

impl Proof {
    fn of(event: &StoredEvent) -> Self {
        Self {
            position: event.position,
            checksum: Sha256::digest(&event.body).to_vec(),
            tags: event.tags.clone(),
        }
    }
}

/// The events of a context that match a criterion, from a position on, without a gap.
#[derive(Debug)]
struct History {
    /// Identifier of the context. A later context with the same name has another one.
    context_id: i64,
    /// Every match at or after this position is here, up to the last one here.
    from: i64,
    /// At least one.
    events: Vec<Arc<StoredEvent>>,
    /// Whether the next match had no room here.
    full: bool,
    /// What the database has to say of the last event.
    last: Arc<Proof>,
    /// Number of bytes of the events and of the criterion.
    bytes: usize,
    /// The moment of the latest change.
    changed: u64,
    /// The moment of the latest read.
    used: u64,
}

type ByCriterion = HashMap<Arc<Criterion>, History>;

#[derive(Debug, Default)]
struct State {
    histories: HashMap<Arc<str>, ByCriterion>,
    /// The histories by [`History::used`].
    order: BTreeMap<u64, (Arc<str>, Arc<Criterion>)>,
    /// Number of bytes of all histories.
    bytes: usize,
    /// Counts changes and reads.
    moment: u64,
    gate: Gate,
}

impl State {
    /// Removes the history that was not read for the longest time.
    fn remove_oldest(&mut self) -> Option<History> {
        let (_, (context, criterion)) = self.order.pop_first()?;
        let of_context = self.histories.get_mut(&context)?;
        let history = of_context.remove(&criterion)?;
        if of_context.is_empty() {
            self.histories.remove(&context);
        }
        self.bytes -= history.bytes;
        Some(history)
    }

    /// Removes everything, and returns it. Freeing it can take half a second, which is too long under the lock.
    fn empty(&mut self) -> impl Sized + use<> {
        self.bytes = 0;
        (mem::take(&mut self.histories), mem::take(&mut self.order))
    }
}

/// The events that reads returned; see the module.
#[derive(Debug)]
pub(crate) struct Histories {
    /// Number of bytes of all events at most.
    limit: usize,
    state: Mutex<State>,
}

/// What is in memory for a criterion when a read begins.
#[derive(Debug, Default)]
struct Known {
    /// [`History::changed`] of the history that is there, also if the read can't use it.
    changed: Option<u64>,
    /// Whether the events of the read replace those of the history: it starts earlier, or after a gap, as a read from a
    /// newer snapshot does. Not after the gap if the history is full, or each page past its end would remove it.
    replaced: bool,
    /// The identifier of the context and the last event, if the read continues the history.
    last: Option<(i64, Arc<Proof>)>,
    /// Number of bytes of that history.
    bytes: usize,
}

/// A read of a page, and what is in memory for it.
#[derive(Debug)]
pub(crate) struct Reading<'a> {
    histories: &'a Histories,
    context: &'a str,
    query: PageQuery<'a>,
    began: Began,
    /// In the order of the criteria.
    known: Vec<Known>,
    /// The events in memory that the page can have, by position.
    events: BTreeMap<i64, Arc<StoredEvent>>,
    /// The position below which the database looks for matches.
    pub(crate) before: i64,
}

impl Histories {
    /// Keeps up to `limit` bytes of events.
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            state: Mutex::default(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // No code under the lock panics halfway through a change.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The number of bytes of all events.
    pub(crate) fn bytes(&self) -> usize {
        self.state().bytes
    }

    /// Notes that a subscription to changes was opened, and removes everything.
    pub(crate) fn open(&self) {
        let mut state = self.state();
        state.gate.open();
        let removed = state.empty();
        drop(state);
        drop(removed);
    }

    /// Notes that a subscription to changes ended, and removes everything.
    pub(crate) fn close(&self) {
        let mut state = self.state();
        state.gate.close();
        let removed = state.empty();
        drop(state);
        drop(removed);
    }

    /// Removes the events of `context`, which was deleted or has lost some. Those of reads under way are not kept.
    pub(crate) fn forget(&self, context: &str) {
        let mut state = self.state();
        state.gate.emptied();
        let removed = state.histories.remove(context).unwrap_or_default();
        for history in removed.values() {
            state.bytes -= history.bytes;
            state.order.remove(&history.used);
        }
        drop(state);
        drop(removed);
    }

    /// Begins to read a page. Returns `None` if nothing can be kept for it: a criterion has no tag, or the page has the
    /// newest event first.
    pub(crate) fn begin<'a>(&'a self, context: &'a str, query: PageQuery<'a>) -> Option<Reading<'a>> {
        let limit = usize::try_from(query.limit).ok().filter(|limit| *limit > 0)?;
        let every_one_has_a_tag = query.criteria.iter().all(|criterion| !criterion.tags.is_empty());
        if self.limit == 0 || query.newest_first || query.criteria.is_empty() || !every_one_has_a_tag {
            return None;
        }
        let before = query.before.unwrap_or(i64::MAX);
        let mut events = BTreeMap::new();
        let mut state = self.state();
        let began = state.gate.begin();
        let known = query.criteria.iter().map(|criterion| {
            let State {
                histories,
                order,
                moment,
                ..
            } = &mut *state;
            let Some(history) = histories
                .get_mut(context)
                .and_then(|of_context| of_context.get_mut(criterion))
            else {
                return Known::default();
            };
            let next = history.last.position + 1;
            let mut known = Known {
                changed: Some(history.changed),
                replaced: query.from < history.from || (query.from > next && !history.full),
                ..Known::default()
            };
            if (history.from..=next).contains(&query.from) {
                *moment += 1;
                if let Some(names) = order.remove(&history.used) {
                    order.insert(*moment, names);
                }
                history.used = *moment;
                known.last = Some((history.context_id, Arc::clone(&history.last)));
                known.bytes = history.bytes;
                let first = history.events.partition_point(|event| event.position < query.from);
                let in_range = history.events[first..]
                    .iter()
                    .take_while(|event| event.position < before);
                events.extend(in_range.take(limit).map(|event| (event.position, Arc::clone(event))));
            }
            known
        });
        let known: Vec<Known> = known.collect();
        drop(state);
        looked_up("reads", known.iter().any(|known| known.last.is_some()));
        // Without this, each page of a long history would also get a page of later events, which it has no room for.
        let end = end_of_page(&events, limit);
        if let Some(end) = end {
            events.split_off(&(end + 1));
        }
        Some(Reading {
            histories: self,
            context,
            query,
            began,
            known,
            events,
            before: end.unwrap_or(before),
        })
    }
}

/// The position of the event that ends a page of `events`, if they fill it: the last one that it has, or the first one
/// that is too much.
fn end_of_page(events: &BTreeMap<i64, Arc<StoredEvent>>, limit: usize) -> Option<i64> {
    let mut bytes = 0;
    let end = events.values().enumerate().find(|(index, event)| {
        bytes += event.size();
        index + 1 == limit || (bytes > PAGE_BYTES && *index > 0)
    });
    end.map(|(_, event)| event.position)
}

impl Reading<'_> {
    /// For each criterion, the position from which on the database looks for matches.
    pub(crate) fn starts(&self) -> impl Iterator<Item = i64> {
        let after = |known: &Known| known.last.as_ref().map(|(_, last)| last.position + 1);
        self.known
            .iter()
            .map(move |known| after(known).unwrap_or(self.query.from))
    }

    /// The positions of the events that the database has to prove.
    pub(crate) fn to_prove(&self) -> Vec<i64> {
        let mut positions: Vec<_> = self.lasts().map(|(_, last)| last.position).collect();
        positions.sort_unstable();
        positions.dedup();
        positions
    }

    fn lasts(&self) -> impl Iterator<Item = &(i64, Arc<Proof>)> {
        self.known.iter().filter_map(|known| known.last.as_ref())
    }

    /// Whether the context with the identifier `context_id` has every event that is in memory, by the `proofs` that the
    /// database returned.
    pub(crate) fn is_proven_by(&self, context_id: i64, proofs: &[Proof]) -> bool {
        let proofs: HashMap<_, _> = proofs.iter().map(|proof| (proof.position, proof)).collect();
        self.lasts()
            .all(|(known_in, last)| *known_in == context_id && proofs.get(&last.position) == Some(&&**last))
    }

    /// The events of the page, in order: those in memory and the `matches`, of which there can be too many.
    pub(crate) fn merged(&self, matches: Vec<Found>) -> Vec<Found> {
        let from_memory = self.events.values().map(|event| Found {
            position: event.position,
            body: Body::Read(event.body.clone()),
            tags: event.tags.clone(),
        });
        let new = matches
            .into_iter()
            .filter(|found| !self.events.contains_key(&found.position));
        let mut merged: Vec<_> = from_memory.chain(new).collect();
        merged.sort_unstable_by_key(|found| found.position);
        merged.truncate(usize::try_from(self.query.limit).unwrap_or(usize::MAX));
        merged
    }

    /// Keeps the events of `page`, whose new ones match the criteria in `matched`, by position. Returns `false` if the
    /// page can have lost events from memory, because something was dropped since the read began.
    pub(crate) fn finish(mut self, page: &EventPage, matched: &[(i64, Vec<i32>)]) -> bool {
        let mut new: Vec<Vec<Arc<StoredEvent>>> = vec![Vec::new(); self.known.len()];
        for (position, criteria) in matched {
            let Ok(index) = page.events.binary_search_by_key(position, |event| event.position) else {
                // The page ends before it.
                continue;
            };
            let event = self
                .events
                .remove(position)
                .unwrap_or_else(|| Arc::new(page.events[index].clone()));
            for criterion in criteria {
                if let Some(new) = usize::try_from(*criterion).ok().and_then(|number| new.get_mut(number)) {
                    new.push(Arc::clone(&event));
                }
            }
        }
        // All of this before the lock: checksums of large events take their time.
        let limit = self.histories.limit.min(MAX_BYTES);
        let grown = self.query.criteria.iter().zip(&self.known).zip(new);
        let grown = grown.filter_map(|((criterion, known), events)| {
            Growth::of(page.context_id, self.query.from, criterion, known, events, limit)
        });
        let grown: Vec<_> = grown.collect();
        let uses_memory = self.lasts().next().is_some();

        let mut removed = Vec::new();
        let mut state = self.histories.state();
        if !state.gate.allows(self.began) {
            return !uses_memory;
        }
        for growth in grown {
            removed.extend(state.grow(self.context, growth));
        }
        // A single history is within the limit, so this ends before the latest one.
        while state.bytes > self.histories.limit {
            let Some(oldest) = state.remove_oldest() else { break };
            removed.push(oldest);
        }
        drop(state);
        drop(removed);
        true
    }
}

/// New events for a criterion.
struct Growth<'a> {
    criterion: &'a Criterion,
    /// [`Known::changed`], which the history still has to have.
    expected: Option<u64>,
    /// Whether the events follow those that are there.
    continues: bool,
    context_id: i64,
    /// The position from which on the read has every match.
    from: i64,
    events: Vec<Arc<StoredEvent>>,
    /// What the database has to say of the last event, if there is one.
    last: Option<Arc<Proof>>,
    /// Number of bytes of the events.
    bytes: usize,
    /// Whether the next match had no room.
    full: bool,
}

impl<'a> Growth<'a> {
    /// `events` as far as the history can take them, if it can take any.
    fn of(
        context_id: i64,
        from: i64,
        criterion: &'a Criterion,
        known: &Known,
        mut events: Vec<Arc<StoredEvent>>,
        limit: usize,
    ) -> Option<Self> {
        let continues = known.last.is_some();
        if known.changed.is_some() && !continues && !known.replaced {
            return None;
        }
        let there = if continues {
            known.bytes
        } else {
            OVERHEAD + criterion.cost()
        };
        let mut bytes = there;
        let fitting = events.iter().take_while(|event| {
            bytes += event.cost();
            bytes <= limit
        });
        let fitting = fitting.count();
        let full = fitting < events.len();
        events.truncate(fitting);
        if events.is_empty() && !(continues && full) {
            return None;
        }
        Some(Self {
            criterion,
            expected: known.changed,
            continues,
            context_id,
            from,
            last: events.last().map(|last| Arc::new(Proof::of(last))),
            bytes: events.iter().map(|event| event.cost()).sum(),
            events,
            full,
        })
    }
}

impl State {
    /// Adds `growth` to the history that it continues, or stores it in place of that one. Returns what it replaced.
    ///
    /// Does nothing if another read has changed the history in the meantime. One of the two can have read from the
    /// database before it lost commits, and the other one after that.
    fn grow(&mut self, context: &str, growth: Growth<'_>) -> Option<History> {
        let there = self
            .histories
            .get_mut(context)
            .and_then(|of_context| of_context.get_mut(growth.criterion));
        if there.as_ref().map(|history| history.changed) != growth.expected {
            return None;
        }
        self.moment += 1;
        let moment = self.moment;
        if let Some(history) = there.filter(|_| growth.continues) {
            history.events.extend(growth.events);
            if let Some(last) = growth.last {
                history.last = last;
            }
            history.full = growth.full;
            history.bytes += growth.bytes;
            self.bytes += growth.bytes;
            history.changed = moment;
            return None;
        }
        let new = History {
            context_id: growth.context_id,
            from: growth.from,
            events: growth.events,
            full: growth.full,
            last: growth.last?,
            bytes: OVERHEAD + growth.criterion.cost() + growth.bytes,
            changed: moment,
            used: moment,
        };
        self.bytes += new.bytes;
        let context = self
            .histories
            .get_key_value(context)
            .map_or_else(|| Arc::from(context), |(name, _)| Arc::clone(name));
        let criterion = Arc::new(growth.criterion.clone());
        self.order
            .insert(moment, (Arc::clone(&context), Arc::clone(&criterion)));
        let replaced = self.histories.entry(context).or_default().insert(criterion, new)?;
        self.bytes -= replaced.bytes;
        self.order.remove(&replaced.used);
        Some(replaced)
    }
}

#[cfg(test)]
mod tests {
    use super::{Histories, MAX_BYTES, Proof, Reading};
    use crate::page::{Body, Draft, Found};
    use crate::{Criterion, EventPage, PageQuery, StoredEvent, Tag};

    const LIMIT: usize = 64 << 20;
    const MIB: usize = 1 << 20;

    fn tag(value: &str) -> Tag {
        Tag {
            key: b"k".to_vec(),
            value: value.as_bytes().to_vec(),
        }
    }

    fn by_tag(value: &str) -> Criterion {
        Criterion {
            names: Vec::new(),
            tags: vec![tag(value)],
        }
    }

    fn page(criteria: &[Criterion]) -> PageQuery<'_> {
        PageQuery {
            context_id: None,
            criteria,
            from: 0,
            before: None,
            limit: 256,
            newest_first: false,
        }
    }

    /// A memory with an open subscription.
    fn listening(limit: usize) -> Histories {
        let histories = Histories::new(limit);
        histories.open();
        histories
    }

    /// The events of a context, whose positions are their indexes. It answers as a database does.
    #[derive(Clone, Default)]
    struct Context(Vec<StoredEvent>);

    /// What a database returned for a read.
    struct Answer {
        new: Vec<(i64, Vec<i32>)>,
        proofs: Vec<Proof>,
        /// The events as they were.
        context: Context,
    }

    impl Context {
        fn push(&mut self, value: &str, body: Vec<u8>) {
            self.0.push(StoredEvent {
                position: i64::try_from(self.0.len()).unwrap(),
                body,
                tags: vec![tag(value)],
            });
        }

        fn of(events: &[(&str, usize)]) -> Self {
            let mut context = Self::default();
            for (value, bytes) in events {
                context.push(value, vec![1; *bytes]);
            }
            context
        }

        fn answer(&self, query: PageQuery<'_>, reading: &Reading<'_>) -> Answer {
            let starts: Vec<_> = reading.starts().collect();
            let matches = |event: &StoredEvent| {
                let criteria = query.criteria.iter().zip(&starts).enumerate();
                let matching = criteria.filter(|(_, (criterion, from))| {
                    (**from..reading.before).contains(&event.position) && event.tags == criterion.tags
                });
                let numbers: Vec<_> = matching.map(|(number, _)| i32::try_from(number).unwrap()).collect();
                (!numbers.is_empty()).then_some((event.position, numbers))
            };
            let new = self
                .0
                .iter()
                .filter_map(matches)
                .take(usize::try_from(query.limit).unwrap());
            let to_prove = reading.to_prove();
            Answer {
                new: new.collect(),
                proofs: self
                    .0
                    .iter()
                    .filter(|event| to_prove.contains(&event.position))
                    .map(Proof::of)
                    .collect(),
                context: self.clone(),
            }
        }
    }

    /// The page of `reading` after `answer`, if memory has lost nothing.
    fn complete(query: PageQuery<'_>, reading: Reading<'_>, answer: &Answer) -> Option<EventPage> {
        if !reading.is_proven_by(1, &answer.proofs) {
            return None;
        }
        let found = |(position, _): &(i64, Vec<i32>)| {
            let event = answer.context.0[usize::try_from(*position).unwrap()].clone();
            Found {
                position: *position,
                body: Body::Read(event.body),
                tags: event.tags,
            }
        };
        let draft = Draft::of(reading.merged(answer.new.iter().map(found).collect()), query.limit);
        let page = EventPage {
            context_id: 1,
            head: i64::try_from(answer.context.0.len()).unwrap(),
            more: draft.more,
            events: draft.with_bodies([]).unwrap(),
        };
        reading.finish(&page, &answer.new).then_some(page)
    }

    /// Reads a page, and returns its positions and how many of its events came from the database.
    fn read(histories: &Histories, context: &Context, query: PageQuery<'_>) -> (Vec<i64>, usize) {
        let reading = histories.begin("c", query).unwrap();
        let answer = context.answer(query, &reading);
        let new = answer.new.len();
        let page = complete(query, reading, &answer).expect("nothing is lost");
        (page.events.iter().map(|event| event.position).collect(), new)
    }

    #[test]
    fn a_repeated_read_needs_only_what_is_new() {
        let histories = listening(LIMIT);
        let mut context = Context::of(&[("a", 1), ("b", 1), ("a", 1)]);
        let criteria = [by_tag("a")];
        assert_eq!(read(&histories, &context, page(&criteria)), (vec![0, 2], 2));
        assert_eq!(read(&histories, &context, page(&criteria)), (vec![0, 2], 0));
        context.push("a", vec![2]);
        assert_eq!(read(&histories, &context, page(&criteria)), (vec![0, 2, 3], 1));
        // The first page is full, so later events aren't asked for.
        context.push("a", vec![3]);
        let first = PageQuery {
            limit: 2,
            ..page(&criteria)
        };
        assert_eq!(read(&histories, &context, first), (vec![0, 2], 0));
        // Each criterion has events of its own.
        let both = [by_tag("b"), by_tag("a")];
        assert_eq!(read(&histories, &context, page(&both)), (vec![0, 1, 2, 3, 4], 2));
        assert_eq!(read(&histories, &context, page(&both)), (vec![0, 1, 2, 3, 4], 0));
    }

    #[test]
    fn nothing_is_kept_for_a_read_that_a_repeated_one_gains_nothing_from() {
        let criteria = [by_tag("a")];
        let without_a_tag = [by_tag("a"), Criterion::default()];
        for query in [
            page(&[]),
            page(&without_a_tag),
            PageQuery {
                newest_first: true,
                ..page(&criteria)
            },
            PageQuery {
                limit: 0,
                ..page(&criteria)
            },
        ] {
            assert!(listening(LIMIT).begin("c", query).is_none(), "{query:?}");
        }
        assert!(listening(0).begin("c", page(&criteria)).is_none());
    }

    /// As a client does that reads from a snapshot, whose position is the head at the time.
    #[test]
    fn a_read_from_a_later_position_replaces_what_ends_before_it() {
        let histories = listening(LIMIT);
        let mut context = Context::of(&[("a", 1), ("b", 1), ("b", 1)]);
        let criteria = [by_tag("a")];
        let whole = page(&criteria);
        let from_snapshot = PageQuery { from: 3, ..whole };
        assert_eq!(read(&histories, &context, whole), (vec![0], 1));
        // There is nothing to keep yet.
        assert_eq!(read(&histories, &context, from_snapshot), (vec![], 0));
        assert_eq!(read(&histories, &context, whole), (vec![0], 0));
        context.push("a", vec![2]);
        assert_eq!(read(&histories, &context, from_snapshot), (vec![3], 1));
        assert_eq!(read(&histories, &context, from_snapshot), (vec![3], 0));
        assert_eq!(read(&histories, &context, whole), (vec![0, 3], 2));
    }

    #[test]
    fn a_criterion_keeps_its_oldest_events_up_to_its_limit() {
        let histories = listening(LIMIT);
        let context = Context::of(&[("a", MIB); 24]);
        let criteria = [by_tag("a")];
        let pages = || {
            let (mut query, mut new) = (page(&criteria), Vec::new());
            while query.from < 24 {
                let (positions, from_database) = read(&histories, &context, query);
                assert_eq!(positions[0], query.from);
                query.from = positions.last().unwrap() + 1;
                new.push((positions.len(), from_database > 0));
            }
            new
        };
        // A page has less than 4 MiB of bodies, beside their tags.
        assert_eq!(pages(), [(3, true); 8]);
        // The first 15 events are in memory. The last of them leave room in their page, so later ones are asked for.
        let again = [false, false, false, false, true, true, true, true];
        assert_eq!(pages(), again.map(|from_database| (3, from_database)));
        assert!(histories.state().bytes <= MAX_BYTES);

        // An event that is too large stays out, and so does what follows it.
        let histories = listening(LIMIT);
        let context = Context::of(&[("a", 1), ("a", MAX_BYTES), ("a", 1)]);
        for from in [0, 1, 2] {
            read(
                &histories,
                &context,
                PageQuery {
                    from,
                    ..page(&criteria)
                },
            );
        }
        let first = PageQuery {
            before: Some(1),
            ..page(&criteria)
        };
        assert_eq!(read(&histories, &context, first), (vec![0], 0));
        assert!(histories.state().bytes < MIB);
    }

    #[test]
    fn at_the_limit_for_all_the_criterion_that_was_not_read_for_the_longest_time_goes() {
        let histories = listening(3 * MIB);
        let mut context = Context::of(&[("a", MIB), ("b", MIB), ("c", MIB)]);
        let from_database = |context: &Context, value| read(&histories, context, page(&[by_tag(value)])).1;
        assert_eq!(["a", "b", "a"].map(|value| from_database(&context, value)), [1, 1, 0]);
        // It takes the place of `b`, which was read before `a`.
        assert_eq!(["c", "a", "c"].map(|value| from_database(&context, value)), [1, 0, 0]);
        // Alone, one criterion can have as much as all together.
        context.push("a", vec![1; MIB + MIB / 2]);
        assert_eq!(
            ["a", "a", "c", "b"].map(|value| from_database(&context, value)),
            [1, 0, 1, 1]
        );

        histories.forget("c");
        let state = histories.state();
        assert_eq!((state.bytes, state.order.len(), state.histories.len()), (0, 0, 0));
    }

    /// The first read gets its answer before the database loses its last commits, and the second one after that.
    /// Together, their events would end with one that the database has, after one that it has lost.
    #[test]
    fn two_reads_at_once_do_not_mix_lost_events_with_new_ones() {
        let criteria = [by_tag("a")];
        let query = page(&criteria);
        let kept = Context::of(&[("a", 1)]);
        let (mut before, mut after) = (kept.clone(), kept.clone());
        before.push("a", b"lost".to_vec());
        after.push("a", b"new".to_vec());
        after.push("a", b"newer".to_vec());
        for known in [true, false] {
            for lost_first in [true, false] {
                let histories = listening(LIMIT);
                if known {
                    read(&histories, &kept, query);
                }
                let readings = [&before, &after].map(|context| {
                    let reading = histories.begin("c", query).unwrap();
                    let answer = context.answer(query, &reading);
                    (reading, answer)
                });
                let [lost, new] = readings;
                let pages = if lost_first { [lost, new] } else { [new, lost] };
                for (reading, answer) in pages {
                    assert!(complete(query, reading, &answer).is_some());
                }
                let reading = histories.begin("c", query).unwrap();
                let answer = after.answer(query, &reading);
                let page = complete(query, reading, &answer);
                // Otherwise the database shows that events were lost.
                assert_eq!(page.is_none(), lost_first, "known: {known}");
                let bodies = page.map(|page| page.events.into_iter().map(|event| event.body).collect::<Vec<_>>());
                assert!(bodies.is_none_or(|bodies| bodies[1..] == [b"new".to_vec(), b"newer".to_vec()]));
            }
        }
    }

    #[test]
    fn a_read_under_way_while_events_are_dropped_keeps_nothing_and_does_not_use_them() {
        let criteria = [by_tag("a")];
        let query = page(&criteria);
        let context = Context::of(&[("a", 1)]);
        let drops: [fn(&Histories); 2] = [
            |histories| histories.forget("c"),
            |histories| {
                histories.close();
                histories.open();
            },
        ];
        for drop in drops {
            let histories = listening(LIMIT);
            for known in [false, true] {
                let reading = histories.begin("c", query).unwrap();
                let answer = context.answer(query, &reading);
                drop(&histories);
                assert_eq!(complete(query, reading, &answer).is_some(), !known);
                assert!(histories.state().histories.is_empty());
                read(&histories, &context, query);
            }
        }
    }

    #[test]
    fn nothing_is_kept_without_a_subscription() {
        let histories = Histories::new(LIMIT);
        let context = Context::of(&[("a", 1)]);
        let criteria = [by_tag("a")];
        let from_database = || read(&histories, &context, page(&criteria)).1;
        assert_eq!([from_database(), from_database()], [1, 1]);
        histories.open();
        assert_eq!([from_database(), from_database()], [1, 0]);
        histories.close();
        assert_eq!([from_database(), from_database()], [1, 1]);
    }
}

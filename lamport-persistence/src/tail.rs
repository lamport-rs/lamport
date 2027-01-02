//! The last events of each context in memory, for those who follow it.
//!
//! Every append to a database goes through this server. Once a transaction has committed, its events are added here,
//! and then the followers are woken. A page that begins among these events, or right after them, is answered without
//! the database.
//!
//! The events of a context are in a [`Ring`], one after another, and its end is the head of the context. So a stored
//! append that isn't added removes the ring: nobody follows the context, its commit failed, or it was under way when
//! something else emptied the memory. Followers then read from the database, and the next append begins a new ring.
//! A fault here costs reads, and no events.
//!
//! The database can have lost its latest commits. Then the next append doesn't begin where the ring ends, and begins a
//! new one. Until then, only the end of the subscription to changes tells of it. So without a subscription, nothing is
//! kept.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::events::selects_everything;
use crate::{EventPage, NewEvent, PageQuery, StoredEvent};

/// Number of events of one context at most. The oldest are removed first.
const MAX_EVENTS: usize = 4096;

/// Number of bytes of the events of one context at most. The oldest are removed first, and a larger event is not kept.
///
/// Not more than a page has, so that no page from here is larger than one from the database.
const MAX_BYTES: usize = crate::page::PAGE_BYTES;

/// The last events of one context, from `start` on without a gap.
#[derive(Debug)]
struct Ring {
    /// Identifier of the context. A later context with the same name has another one.
    context_id: i64,
    /// Position of the first event.
    start: i64,
    events: VecDeque<Arc<NewEvent>>,
    /// Number of bytes of the events.
    bytes: usize,
    /// The number of the latest append, counted over all contexts.
    appended: u64,
}

impl Ring {
    /// A ring without events, which the event at `start` continues.
    fn at(context_id: i64, start: i64) -> Self {
        Self {
            context_id,
            start,
            events: VecDeque::new(),
            bytes: 0,
            appended: 0,
        }
    }

    /// The position after the last event.
    fn end(&self) -> i64 {
        self.start + distance(self.events.len())
    }

    fn push(&mut self, event: Arc<NewEvent>, limit: usize) {
        self.bytes += event.cost();
        self.events.push_back(event);
        while self.events.len() > MAX_EVENTS || self.bytes > limit {
            let Some(oldest) = self.events.pop_front() else { break };
            self.bytes -= oldest.cost();
            self.start += 1;
        }
    }
}

/// The distance between the positions of two events with `events` from one to the other.
fn distance(events: usize) -> i64 {
    i64::try_from(events).unwrap_or(i64::MAX)
}

#[derive(Debug, Default)]
struct State {
    rings: HashMap<String, Ring>,
    /// Number of bytes of all rings.
    bytes: usize,
    /// Number of appends so far.
    appends: u64,
    /// Number of open subscriptions to changes.
    listening: usize,
    /// How often something other than an append emptied the memory.
    emptied: u64,
}

impl State {
    fn remove(&mut self, context: &str) -> Option<Ring> {
        let ring = self.rings.remove(context)?;
        self.bytes -= ring.bytes;
        Some(ring)
    }

    fn empty(&mut self) {
        self.emptied += 1;
        self.rings.clear();
        self.bytes = 0;
    }
}

/// The last events of each context; see the module.
#[derive(Debug)]
pub(crate) struct Tail {
    /// Number of bytes of all events at most.
    limit: usize,
    state: Mutex<State>,
}

/// The moment before a transaction of appends, if its events can be kept.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Began(Option<u64>);

/// The events of an append that a transaction stored.
#[derive(Debug)]
pub(crate) struct Stored {
    /// Identifier of the context.
    pub(crate) context_id: i64,
    /// Position of the first event.
    pub(crate) first: i64,
    pub(crate) events: Vec<NewEvent>,
}

/// An open subscription to changes. Dropping it empties the memory.
#[derive(Debug)]
pub(crate) struct Listening(Arc<Tail>);

impl Listening {
    /// Removes the events of a deleted context, as [`Tail::forget`] does.
    pub(crate) fn deleted(&self, context: &str) {
        self.0.forget(context);
    }
}

impl Drop for Listening {
    fn drop(&mut self) {
        let mut state = self.0.state();
        state.listening -= 1;
        state.empty();
    }
}

impl Tail {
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

    /// Notes that a transaction of appends begins.
    pub(crate) fn begin(&self) -> Began {
        let state = self.state();
        Began((self.limit > 0 && state.listening > 0).then_some(state.emptied))
    }

    /// Adds the events of `appends`, in order, which transactions that `began` then stored in `context`.
    pub(crate) fn extend(&self, began: Began, context: &str, appends: impl IntoIterator<Item = Stored>) {
        let events = |append: Stored| {
            let events: Vec<_> = append.events.into_iter().map(as_stored).map(Arc::new).collect();
            (append.context_id, append.first, events)
        };
        let appends: Vec<_> = appends.into_iter().map(events).collect();
        if appends.is_empty() {
            return;
        }
        let mut state = self.state();
        let mut kept = state.remove(context);
        if began.0 != Some(state.emptied) {
            return;
        }
        for (context_id, first, events) in appends {
            let continued = kept.filter(|ring| ring.context_id == context_id && ring.end() == first);
            let mut ring = continued.unwrap_or_else(|| Ring::at(context_id, first));
            for event in events {
                ring.push(event, self.limit.min(MAX_BYTES));
            }
            kept = Some(ring);
        }
        let Some(mut ring) = kept else { return };
        state.appends += 1;
        ring.appended = state.appends;
        state.bytes += ring.bytes;
        state.rings.insert(context.to_owned(), ring);
        // A single ring is within the limit, so this ends before the new one.
        // ponytail: looks at every ring for each one that goes. An ordered set, if thousands of contexts are followed.
        while state.bytes > self.limit {
            let oldest = state.rings.iter().min_by_key(|(_, ring)| ring.appended);
            let Some(oldest) = oldest.map(|(context, _)| context.clone()) else {
                break;
            };
            state.remove(&oldest);
        }
    }

    /// Removes the events of `context`, because an append is not added to them.
    pub(crate) fn remove(&self, context: &str) {
        self.state().remove(context);
    }

    /// Removes the events of `context`, which was deleted or has lost some. Appends under way are not added either.
    pub(crate) fn forget(&self, context: &str) {
        let mut state = self.state();
        state.emptied += 1;
        state.remove(context);
    }

    /// Notes that a subscription to changes was opened. What happened before it is unknown.
    pub(crate) fn listen(self: &Arc<Self>) -> Listening {
        let mut state = self.state();
        state.listening += 1;
        state.empty();
        Listening(Arc::clone(self))
    }

    /// Returns the page that the database would return for `query`, if its events are here.
    ///
    /// Only for a page after another one, whose context it names, oldest first and up to the head.
    pub(crate) fn read(&self, context: &str, query: PageQuery<'_>) -> Option<EventPage> {
        let PageQuery {
            context_id: Some(context_id),
            before: None,
            newest_first: false,
            ..
        } = query
        else {
            return None;
        };
        let limit = usize::try_from(query.limit).ok().filter(|limit| *limit > 0)?;
        let (head, events): (i64, Vec<_>) = {
            let state = self.state();
            let ring = state.rings.get(context).filter(|ring| ring.context_id == context_id)?;
            let skipped = usize::try_from(query.from.checked_sub(ring.start)?).ok()?;
            if skipped > ring.events.len() {
                return None;
            }
            (ring.end(), ring.events.range(skipped..).map(Arc::clone).collect())
        };
        let everything = selects_everything(query.criteria);
        let events: Vec<_> = (query.from..)
            .zip(events)
            .filter(|(_, event)| everything || query.criteria.iter().any(|criterion| criterion.matches(event)))
            .take(limit)
            .map(|(position, event)| StoredEvent {
                position,
                body: event.body.clone(),
                tags: event.tags.clone(),
            })
            .collect();
        Some(EventPage {
            context_id,
            head,
            more: events.len() == limit,
            events,
        })
    }
}

/// Returns `event` as the database has it: with each tag once, where it was given first.
fn as_stored(mut event: NewEvent) -> NewEvent {
    let mut given = HashSet::with_capacity(event.tags.len());
    let first: Vec<bool> = event.tags.iter().map(|tag| given.insert(tag)).collect();
    let mut first = first.into_iter();
    event.tags.retain(|_| first.next().unwrap_or(true));
    event
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{Began, Listening, MAX_BYTES, MAX_EVENTS, Stored, Tail};
    use crate::{Criterion, EventPage, NewEvent, PageQuery, Tag};

    const LIMIT: usize = 64 << 20;

    fn tag(value: &str) -> Tag {
        Tag {
            key: b"k".to_vec(),
            value: value.as_bytes().to_vec(),
        }
    }

    fn event(name: &str) -> NewEvent {
        NewEvent {
            timestamp: 0,
            name: name.to_owned(),
            tags: vec![tag(name)],
            body: name.as_bytes().to_vec(),
        }
    }

    fn of_size(bytes: usize) -> NewEvent {
        NewEvent {
            body: vec![0; bytes],
            ..event("large")
        }
    }

    /// A memory with an open subscription.
    fn listening(limit: usize) -> (Arc<Tail>, Listening) {
        let tail = Arc::new(Tail::new(limit));
        let listening = tail.listen();
        (tail, listening)
    }

    fn extend(tail: &Tail, began: Began, context: &str, context_id: i64, first: i64, events: Vec<NewEvent>) {
        let stored = Stored {
            context_id,
            first,
            events,
        };
        tail.extend(began, context, [stored]);
    }

    /// Adds events with these names to the context 1, which is called `c`.
    fn append(tail: &Tail, first: i64, names: &[&str]) {
        extend(
            tail,
            tail.begin(),
            "c",
            1,
            first,
            names.iter().map(|name| event(name)).collect(),
        );
    }

    fn from(from: i64) -> PageQuery<'static> {
        PageQuery {
            context_id: Some(1),
            criteria: &[],
            from,
            before: None,
            limit: 100,
            newest_first: false,
        }
    }

    fn summary(page: &EventPage) -> (Vec<i64>, i64, bool) {
        let positions = page.events.iter().map(|event| event.position).collect();
        (positions, page.head, page.more)
    }

    fn read(tail: &Tail, query: PageQuery<'_>) -> Option<(Vec<i64>, i64, bool)> {
        tail.read("c", query).as_ref().map(summary)
    }

    #[test]
    fn appended_events_are_read_from_the_first_one_to_the_head() {
        let (tail, _open) = listening(LIMIT);
        append(&tail, 10, &["a", "b"]);
        append(&tail, 12, &["c"]);
        assert_eq!(read(&tail, from(10)), Some((vec![10, 11, 12], 13, false)));
        assert_eq!(read(&tail, from(12)), Some((vec![12], 13, false)));
        // At the head there is nothing new, which the database isn't asked either.
        assert_eq!(read(&tail, from(13)), Some((vec![], 13, false)));
        assert_eq!(read(&tail, from(9)), None, "the first event here is at 10");
        assert_eq!(read(&tail, from(14)), None, "the database can have more by now");
        let page = tail.read("c", from(11)).unwrap();
        assert_eq!(page.context_id, 1);
        assert_eq!(
            (page.events[0].body.as_slice(), &page.events[0].tags),
            (&b"b"[..], &vec![tag("b")])
        );
    }

    #[test]
    fn a_page_that_does_not_continue_another_one_is_left_to_the_database() {
        let (tail, _open) = listening(LIMIT);
        append(&tail, 0, &["a", "b"]);
        for query in [
            PageQuery {
                context_id: None,
                ..from(0)
            },
            PageQuery {
                context_id: Some(2),
                ..from(0)
            },
            PageQuery {
                before: Some(1),
                ..from(0)
            },
            PageQuery {
                newest_first: true,
                ..from(0)
            },
            PageQuery { limit: 0, ..from(0) },
        ] {
            assert_eq!(read(&tail, query), None, "{query:?}");
        }
        assert!(tail.read("other", from(0)).is_none());
    }

    #[test]
    fn criteria_and_the_limit_select_as_in_the_database() {
        let (tail, _open) = listening(LIMIT);
        append(&tail, 0, &["a", "b", "a", "c"]);
        let by_name = |name: &str| Criterion {
            names: vec![name.to_owned()],
            tags: Vec::new(),
        };
        let by_tag = Criterion {
            names: Vec::new(),
            tags: vec![tag("c")],
        };
        for (criteria, limit, expected) in [
            (vec![by_name("a")], 100, (vec![0, 2], 4, false)),
            (vec![by_name("b"), by_tag], 100, (vec![1, 3], 4, false)),
            (
                vec![by_name("a"), Criterion::default()],
                100,
                (vec![0, 1, 2, 3], 4, false),
            ),
            (vec![by_name("x")], 100, (vec![], 4, false)),
            (vec![by_name("a")], 1, (vec![0], 4, true)),
            (vec![], 4, (vec![0, 1, 2, 3], 4, true)),
        ] {
            let query = PageQuery {
                criteria: &criteria,
                limit,
                ..from(0)
            };
            assert_eq!(read(&tail, query), Some(expected), "{criteria:?}");
        }
    }

    #[test]
    fn a_tag_given_twice_is_kept_once() {
        let (tail, _open) = listening(LIMIT);
        let twice = NewEvent {
            tags: vec![tag("1"), tag("2"), tag("1"), tag("3"), tag("2")],
            ..event("a")
        };
        extend(&tail, tail.begin(), "c", 1, 0, vec![twice]);
        let page = tail.read("c", from(0)).unwrap();
        assert_eq!(page.events[0].tags, [tag("1"), tag("2"), tag("3")]);
    }

    /// The database lost its latest commits, and other events get their positions.
    #[test]
    fn an_append_that_does_not_begin_at_the_end_replaces_what_is_there() {
        let (tail, _open) = listening(LIMIT);
        append(&tail, 0, &["a", "lost", "lost"]);
        append(&tail, 1, &["new"]);
        assert_eq!(read(&tail, from(0)), None);
        assert_eq!(read(&tail, from(1)), Some((vec![1], 2, false)));
        assert_eq!(tail.read("c", from(1)).unwrap().events[0].body, b"new");
    }

    #[test]
    fn a_new_context_of_the_same_name_has_nothing_of_the_old_one() {
        let (tail, _open) = listening(LIMIT);
        append(&tail, 0, &["a"]);
        extend(&tail, tail.begin(), "c", 2, 1, vec![event("b")]);
        assert_eq!(read(&tail, from(0)), None);
        assert_eq!(
            read(&tail, from(1)),
            None,
            "the follower of the old one has to learn of its end"
        );
        let new = PageQuery {
            context_id: Some(2),
            ..from(1)
        };
        assert_eq!(read(&tail, new), Some((vec![1], 2, false)));
    }

    #[test]
    fn nothing_is_kept_without_a_subscription() {
        let tail = Arc::new(Tail::new(LIMIT));
        append(&tail, 0, &["a"]);
        assert_eq!(read(&tail, from(0)), None);
        let (first, second) = (tail.listen(), tail.listen());
        append(&tail, 1, &["b"]);
        assert_eq!(read(&tail, from(1)), Some((vec![1], 2, false)));
        // Either of them can have missed something.
        drop(first);
        assert_eq!(read(&tail, from(1)), None);
        append(&tail, 2, &["c"]);
        assert_eq!(read(&tail, from(2)), Some((vec![2], 3, false)));
        drop(second);
        append(&tail, 3, &["d"]);
        assert_eq!(read(&tail, from(3)), None);
    }

    /// Otherwise a follower could find a deleted context here after it was woken, and never learn of the deletion.
    #[test]
    fn an_append_under_way_while_the_memory_is_emptied_is_not_kept() {
        let (tail, open) = listening(LIMIT);
        let late = || vec![event("late")];
        append(&tail, 0, &["a"]);
        let began = tail.begin();
        tail.forget("c");
        assert_eq!(read(&tail, from(0)), None);
        extend(&tail, began, "c", 1, 1, late());
        assert_eq!(read(&tail, from(1)), None);

        append(&tail, 2, &["b"]);
        let began = tail.begin();
        drop(open);
        let _again = tail.listen();
        extend(&tail, began, "c", 1, 3, late());
        assert_eq!(read(&tail, from(3)), None);

        // What is there by then doesn't end at the head.
        let began = tail.begin();
        append(&tail, 4, &["c"]);
        tail.forget("other");
        extend(&tail, began, "c", 1, 5, late());
        assert_eq!(read(&tail, from(4)), None);
        append(&tail, 6, &["d"]);
        assert_eq!(read(&tail, from(6)), Some((vec![6], 7, false)));
    }

    #[test]
    fn an_append_that_is_not_added_leaves_nothing() {
        let (tail, _open) = listening(LIMIT);
        append(&tail, 0, &["a"]);
        let other = tail.begin();
        tail.remove("c");
        assert_eq!(read(&tail, from(0)), None);
        // This happens all the time in contexts that nobody follows, and concerns no other one.
        extend(&tail, other, "c", 1, 1, vec![event("b")]);
        assert_eq!(read(&tail, from(1)), Some((vec![1], 2, false)));
    }

    #[test]
    fn a_context_has_a_limit_of_events_and_bytes() {
        let (tail, _open) = listening(LIMIT);
        extend(&tail, tail.begin(), "c", 1, 0, vec![event("a"); MAX_EVENTS + 1]);
        assert_eq!(read(&tail, from(0)), None);
        let many = PageQuery {
            limit: 10_000,
            ..from(1)
        };
        assert_eq!(tail.read("c", many).unwrap().events.len(), MAX_EVENTS);

        let head = i64::try_from(MAX_EVENTS).unwrap() + 1;
        extend(&tail, tail.begin(), "c", 1, head, vec![of_size(MAX_BYTES / 3); 3]);
        assert_eq!(read(&tail, from(head)), None);
        assert_eq!(
            read(&tail, from(head + 1)),
            Some((vec![head + 1, head + 2], head + 3, false))
        );

        // Who waits for it reads it from the database, and then continues here.
        extend(&tail, tail.begin(), "c", 1, head + 3, vec![of_size(MAX_BYTES)]);
        assert_eq!(read(&tail, from(head + 3)), None);
        assert_eq!(read(&tail, from(head + 4)), Some((vec![], head + 4, false)));
    }

    #[test]
    fn at_the_limit_for_all_the_context_whose_last_append_is_the_oldest_goes() {
        let (tail, _open) = listening(3 << 20);
        let append = |context: &str, first: i64, bytes: usize| {
            extend(&tail, tail.begin(), context, 1, first, vec![of_size(bytes)]);
        };
        let kept = || ["a", "b", "c"].map(|context| tail.read(context, from(1)).is_some());
        append("a", 0, 1 << 20);
        append("b", 0, 1 << 20);
        append("a", 1, 1);
        assert_eq!(kept(), [true, true, false]);
        append("c", 0, 1 << 20);
        assert_eq!(kept(), [true, false, true]);
        // Alone, one context keeps as much as all together can.
        append("c", 1, 2 << 20);
        assert_eq!(kept(), [false, false, true]);
        tail.forget("c");
        for context in ["a", "b"] {
            append(context, 0, 1 << 20);
        }
        assert_eq!(kept(), [true, true, false], "what was removed counts no more");
    }

    #[test]
    fn a_limit_of_zero_keeps_nothing() {
        let (tail, _open) = listening(0);
        append(&tail, 0, &["a"]);
        assert_eq!(read(&tail, from(0)), None);
        assert_eq!(read(&tail, from(1)), None);
    }
}

//! What other nodes appended last, read from the database once for all streams of this node.
//!
//! A node hears of an append of another node by its announcement. Without this, every stream
//! that follows the context is woken then, and each reads the new events for itself. In a
//! context that is shared ([`Shared::share`]) one reader fetches them instead, whole and a
//! page at a time. Each page goes into the memory of the context, and only then are the
//! streams woken, which take their events from there.
//!
//! **Memory answers only while the reader sees to everything beyond its end.** A stream at
//! that end is told that there is nothing more, and sleeps until it is woken. So whenever the
//! reader does not get on, memory is forgotten, its end included, and then the streams are
//! woken, which read for themselves. What makes that hold:
//!
//! - An announced append that memory does not hold is missing ([`Missing`]) until a page that
//!   was read after the announcement has settled where the head is. An announced position
//!   beyond that head is not waited for: it may come late, from before the database lost its
//!   last commits.
//! - Memory begins where a read finds the head, empty, and never at an announced position. The
//!   streams are woken once it has begun, as an append may have come between their last look
//!   and its beginning.
//! - Every page says which context it is of, and which history of it. Another one, or a head
//!   below where memory ends, means that memory holds events the database does not.
//! - While there is no memory every announcement wakes the streams at once.
//!
//! What this node appended itself stays apart, in the [`Tail`](crate::tail::Tail). An append
//! made here forgets the memory, because the reader does not read it, and wakes the streams.
//!
//! Nothing here does I/O or looks at a clock: [`Store::fill`](crate::Store::fill) reads the
//! pages, as [`Shared::step`] says.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use crate::EventPage;
use crate::dcb::{Criterion, NewDcbEvent};
use crate::ring::{self, MAX_BYTES, Ring};

/// Most contexts with a memory at a time. Each holds up to [`MAX_BYTES`], together 64 MiB.
///
/// The streams of the others read for themselves. A context gets its memory with the next append
/// after there is room, which one that got nothing for a while makes ([`make_room`]). One whose
/// appends are made here has none.
const MAX_CONTEXTS: usize = 16;

/// Most events of a page.
const PAGE: i64 = 256;

/// Events of the first page, while nothing is known of how large they are.
const FIRST_PAGE: i64 = 16;

/// How long an announced append may be missing before the streams read for themselves.
const PATIENCE: Duration = Duration::from_secs(2);

/// Pages in a row that are dropped because tags changed meanwhile, before the streams read
/// for themselves.
const MAX_DROPS: u32 = 2;

/// Where an append left its context if its announcement does not say: beyond any position.
const ANYWHERE: i64 = i64::MAX;

/// What one read of the database found: the events of a context from some position on.
#[derive(Debug)]
pub(crate) struct Page {
    /// The identifier of the context, and the history of its events.
    pub(crate) of: (i64, i64),
    /// The position the context hands out next.
    pub(crate) head: i64,
    /// The events with their positions, in order.
    pub(crate) events: Vec<(i64, NewDcbEvent)>,
    /// Whether the page ended for its number of events or its size, so that there may be more.
    pub(crate) more: bool,
}

impl Page {
    /// The events of `page`, each with its time and its name from `rest`, which goes on for as long
    /// as the events did before the page was cut.
    pub(crate) fn of(of: (i64, i64), head: i64, page: EventPage, rest: Vec<(i64, String)>) -> Self {
        let events = page.events.into_iter().zip(rest);
        let events = events.map(|(stored, (timestamp, name))| {
            let event = NewDcbEvent {
                timestamp,
                name,
                tags: stored.tags.unwrap_or_default(),
                body: stored.body,
            };
            (stored.position, event)
        });
        Self {
            of,
            head,
            events: events.collect(),
            more: page.more,
        }
    }
}

/// A page to read.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Fill {
    number: u64,
    /// The position to read from; none to find out only where the head is.
    pub(crate) from: Option<i64>,
    /// Most events to read.
    pub(crate) limit: i64,
    /// When the streams are to read for themselves ([`Shared::overdue`]) if the page has not
    /// come by then.
    pub(crate) deadline: Option<Instant>,
}

/// What the reader of a shared context has to do next.
#[derive(Debug)]
pub(crate) enum Step {
    /// Wake the streams of the context.
    Wake,
    /// Read a page, and tell what came of it ([`Shared::finish`]).
    Read(Fill),
    /// Nothing, until another append is announced.
    Rest,
}

/// Appends that were announced and that memory does not hold.
#[derive(Debug, Clone, Copy)]
struct Missing {
    /// The highest position they left the context at.
    head: i64,
    /// Since when the reader has brought nothing.
    since: Instant,
}

impl Missing {
    /// Whatever there is: where the head is has to be found out.
    fn anything(now: Instant) -> Self {
        Self {
            head: ANYWHERE,
            since: now,
        }
    }
}

/// A page under way.
#[derive(Debug)]
struct Reading {
    number: u64,
    from: Option<i64>,
    /// The highest position announced since the read began, which it may not have seen.
    announced: Option<i64>,
    /// The lowest position at or after `from` whose tags changed since the read began.
    retagged: Option<i64>,
    /// Memory was forgotten since the read began.
    stale: bool,
}

#[derive(Debug)]
struct Memory {
    /// The context and the history its events are of, as [`Page::of`] says.
    of: (i64, i64),
    ring: Ring,
    /// Where the ring ended when old events were last forgotten ([`Shared::age`]); before that, a
    /// position it never ended at, as the time before the first is not a whole one.
    aged: i64,
    /// Nothing had come by then since the time before, and nothing has since.
    idle: bool,
}

/// What is known of a shared context.
#[derive(Debug)]
struct Context {
    memory: Option<Memory>,
    missing: Option<Missing>,
    reading: Option<Reading>,
    /// The streams are to be woken, and the reader has not done it yet.
    wake: bool,
    /// Pages dropped in a row because tags changed.
    drops: u32,
    /// Most events of the next page.
    limit: i64,
}

impl Context {
    fn new(missing: Option<Missing>) -> Self {
        Self {
            memory: None,
            missing,
            reading: None,
            wake: false,
            drops: 0,
            limit: FIRST_PAGE,
        }
    }

    /// Forgets the memory and the page under way, and goes on with `missing`. Returns whether
    /// there was a memory, so that streams may sleep that were told there is nothing more.
    fn forget(&mut self, missing: Option<Missing>) -> bool {
        if let Some(reading) = &mut self.reading {
            reading.stale = true;
        }
        self.missing = missing;
        self.drops = 0;
        self.limit = FIRST_PAGE;
        self.memory.take().is_some()
    }

    /// Forgets as [`Context::forget`] does, for something that wakes the streams by itself, or
    /// comes to nothing. An append that was left to the reader still has them woken by it.
    fn forget_but_wake(&mut self, missing: Option<Missing>) {
        let owed = self.missing.is_some();
        self.wake |= self.forget(missing) && owed;
    }

    /// Goes on after the page `fill`, with `reading` as it ended.
    fn end(&mut self, reading: &Reading, fill: &Fill, page: Option<Page>, now: Instant) {
        match (page, fill.from) {
            (None, _) => {
                // Read again for an append announced since, and for no other: a database that
                // fails is not asked over and over.
                let missing = reading.announced.map(|head| Missing { head, since: now });
                self.wake |= self.forget(missing);
            }
            (Some(page), None) => {
                self.memory = Some(Memory {
                    of: page.of,
                    ring: Ring::at(page.head),
                    aged: page.head - 1,
                    idle: false,
                });
                self.missing = beyond(page.head, reading.announced, now);
                self.wake = true;
            }
            (Some(page), Some(from)) => self.take(page, from, fill.limit, reading, now),
        }
    }

    /// Takes the `page` that was read from `from` on, with `reading` as it ended.
    fn take(&mut self, page: Page, from: i64, limit: i64, reading: &Reading, now: Instant) {
        let Some(memory) = &mut self.memory else {
            return;
        };
        let count = page.events.len();
        let end = from + i64::try_from(count).unwrap_or(i64::MAX);
        let one_after_another = page.events.iter().map(|(position, _)| *position).eq(from..end);
        let whole = one_after_another && (end == page.head || (page.more && count > 0));
        if memory.of != page.of || memory.ring.end() != from || !whole {
            // Another context, or another history of this one, also when the head is lower.
            self.wake |= self.forget(Some(Missing::anything(now)));
            return;
        }
        if reading.retagged.is_some_and(|position| position < end) {
            self.drops += 1;
            if self.drops >= MAX_DROPS {
                self.wake |= self.forget(Some(Missing::anything(now)));
            }
            // What is missing still is, for as long as it was.
            return;
        }
        self.drops = 0;
        let bytes: usize = page.events.iter().map(|(_, event)| ring::cost(event)).sum();
        if count > 0 {
            // As many as fill half of what memory takes, so that streams can take a page before
            // the next one pushes it out. More than last time only if there were that many.
            let fitting = (MAX_BYTES / 2).saturating_mul(count) / bytes.max(1);
            let fitting = i64::try_from(fitting).unwrap_or(i64::MAX);
            let most = if end < page.head { limit * 2 } else { limit };
            self.limit = fitting.min(most).clamp(1, PAGE);
        }
        memory.idle &= count == 0;
        for (_, event) in page.events {
            memory.ring.push(event);
        }
        self.missing = beyond(end, reading.announced.max(Some(page.head)), now);
        self.wake |= count > 0;
    }
}

/// Whether there is room for the memory of one context more. A context without news makes it, if
/// there is one.
fn make_room(contexts: &mut HashMap<String, Context>) -> bool {
    // One whose memory is about to begin has its place already.
    let in_use = |context: &&Context| context.memory.is_some() || context.reading.is_some();
    if contexts.values().filter(in_use).count() < MAX_CONTEXTS {
        return true;
    }
    let idle = contexts.values_mut().find(|context| {
        let is_idle = |memory: &Memory| memory.idle && context.missing.is_none();
        context.memory.as_ref().is_some_and(is_idle)
    });
    // Its streams have all there is, and without memory the next announcement wakes them.
    idle.is_some_and(|context| context.forget(None))
}

/// What is missing once memory reaches up to `end`, with the highest position `announced`.
fn beyond(end: i64, announced: Option<i64>, now: Instant) -> Option<Missing> {
    announced
        .filter(|head| *head > end)
        .map(|head| Missing { head, since: now })
}

/// Where the streams that follow the head of a context got their events since the node started.
///
/// Each read of such a stream is counted once. A context that several streams follow costs the
/// database `once`, and only what memory could not answer costs it `themselves`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FollowerReads {
    /// Reads answered from the events this node appended last.
    pub appended: u64,
    /// Reads answered from the events of other nodes that were read once for all streams.
    pub shared: u64,
    /// Reads of the database, or of the replica, that a stream made for itself.
    pub themselves: u64,
    /// Reads of the database made for all streams of a context at once.
    pub once: u64,
}

/// Counts what [`FollowerReads`] tells.
#[derive(Debug, Default)]
pub(crate) struct Counted {
    pub(crate) appended: AtomicU64,
    pub(crate) shared: AtomicU64,
    pub(crate) themselves: AtomicU64,
    pub(crate) once: AtomicU64,
}

impl Counted {
    fn so_far(&self) -> FollowerReads {
        let count = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        FollowerReads {
            appended: count(&self.appended),
            shared: count(&self.shared),
            themselves: count(&self.themselves),
            once: count(&self.once),
        }
    }
}

#[derive(Debug, Default)]
struct State {
    contexts: HashMap<String, Context>,
    /// Whether appends are heard of. Without that nothing tells the reader what to read.
    listening: bool,
    /// Pages begun so far, which numbers them.
    pages: u64,
}

/// The shared contexts of a node; see the module.
#[derive(Debug, Default)]
pub(crate) struct Shared {
    state: Mutex<State>,
    pub(crate) counted: Counted,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Shares `context` from now on. The reader has something to do then: memory begins with its
    /// first read.
    pub(crate) fn share(&self, context: &str, now: Instant) {
        let mut state = self.lock();
        let missing = state.listening.then(|| Missing::anything(now));
        state
            .contexts
            .entry(context.to_owned())
            .or_insert_with(|| Context::new(missing));
    }

    /// Shares `context` no longer. Its streams are to be woken then.
    pub(crate) fn unshare(&self, context: &str) {
        self.lock().contexts.remove(context);
    }

    /// Forgets every memory, because appends may have been missed or the one who announces
    /// them has changed, and says whether appends are heard of from now on. The streams of
    /// every context are to be woken once they are.
    pub(crate) fn start_over(&self, listening: bool, now: Instant) {
        let mut state = self.lock();
        state.listening = listening;
        for context in state.contexts.values_mut() {
            context.forget(listening.then(|| Missing::anything(now)));
        }
    }

    /// Forgets the memory of `context`, which was deleted, or created anew under its name.
    pub(crate) fn forget(&self, context: &str, now: Instant) {
        let mut state = self.lock();
        let missing = state.listening.then(|| Missing::anything(now));
        if let Some(context) = state.contexts.get_mut(context) {
            context.forget_but_wake(missing);
        }
    }

    /// Records that this node appended to `context` itself.
    ///
    /// That append is announced as well, and wakes the streams then. If it was announced
    /// already, or another append is missing, the reader does.
    pub(crate) fn appended_here(&self, context: &str) {
        if let Some(context) = self.lock().contexts.get_mut(context) {
            context.forget_but_wake(None);
        }
    }

    /// Records that an append left `context` at `head`, if the announcement says, and whether
    /// it may be one of this node's `own`, which are in the [`Tail`](crate::tail::Tail) or soon will be.
    ///
    /// Returns whether the streams are left to the reader. If not, they are to be woken. They
    /// always are for an append of this node: the tail may have hidden it from them until now,
    /// also when memory had it.
    pub(crate) fn announced(&self, context: &str, head: Option<i64>, own: bool, now: Instant) -> bool {
        let mut state = self.lock();
        let Some(context) = state.contexts.get_mut(context) else {
            return false;
        };
        let head = head.unwrap_or(ANYWHERE);
        let end = context.memory.as_ref().map(|memory| memory.ring.end());
        if let Some(reading) = &mut context.reading {
            reading.announced = reading.announced.max(Some(head));
        }
        if end.is_some_and(|end| head <= end) {
            // The streams were woken when memory got it.
            return !own;
        }
        if end.is_none() && own {
            return false;
        }
        context.missing = Some(Missing {
            head: context.missing.map_or(head, |missing| missing.head.max(head)),
            since: context.missing.map_or(now, |missing| missing.since),
        });
        end.is_some() && !own
    }

    /// Forgets the event at `position` of `context`, whose tags changed, and those before it.
    pub(crate) fn retagged(&self, context: &str, position: i64) {
        let mut state = self.lock();
        let Some(context) = state.contexts.get_mut(context) else {
            return;
        };
        if let Some(memory) = &mut context.memory {
            memory.ring.forget_through(position);
        }
        if let Some(reading) = &mut context.reading
            && reading.from.is_some_and(|from| position >= from)
        {
            let lowest = reading.retagged.map_or(position, |lowest| lowest.min(position));
            reading.retagged = Some(lowest);
        }
    }

    /// Forgets the events of `context` that were in memory at the last call already. Where memory
    /// ends stays known, so streams at that end are answered from it as before, unless another
    /// context needs the place of one that got nothing since.
    pub(crate) fn age(&self, context: &str) {
        let mut state = self.lock();
        if let Some(memory) = state
            .contexts
            .get_mut(context)
            .and_then(|context| context.memory.as_mut())
        {
            memory.ring.forget_through(memory.aged - 1);
            memory.idle = memory.aged == memory.ring.end();
            memory.aged = memory.ring.end();
        }
    }

    /// What the reader of `context` has to do next. One page is under way at a time.
    pub(crate) fn step(&self, context: &str) -> Step {
        let mut state = self.lock();
        let State {
            contexts,
            listening,
            pages,
        } = &mut *state;
        let Some(shared) = contexts.get_mut(context) else {
            return Step::Rest;
        };
        if std::mem::take(&mut shared.wake) {
            return Step::Wake;
        }
        let Some(missing) = shared.missing.filter(|_| *listening && shared.reading.is_none()) else {
            return Step::Rest;
        };
        let from = shared.memory.as_ref().map(|memory| memory.ring.end());
        let has_room = from.is_some() || make_room(contexts);
        let Some(context) = contexts.get_mut(context) else {
            return Step::Rest;
        };
        if !has_room {
            context.missing = None;
            return Step::Rest;
        }
        let number = *pages;
        *pages += 1;
        let fill = Fill {
            number,
            from,
            limit: context.limit,
            // Without memory the streams were woken already.
            deadline: from.map(|_| missing.since + PATIENCE),
        };
        context.reading = Some(Reading {
            number,
            from,
            announced: None,
            retagged: None,
            stale: false,
        });
        Step::Read(fill)
    }

    /// Forgets the memory of `context` if an announced append has been missing for too long.
    /// Returns whether the streams are to be woken, for that or since something else forgot it.
    ///
    /// The reader rests then until another append is announced, once the page under way has
    /// ended. It is not cut short: a database that is slow already gets no second one.
    pub(crate) fn overdue(&self, context: &str, now: Instant) -> bool {
        let mut state = self.lock();
        let Some(context) = state.contexts.get_mut(context) else {
            return false;
        };
        let overdue = context.memory.is_some()
            && context
                .missing
                .is_some_and(|missing| now.duration_since(missing.since) >= PATIENCE);
        if overdue {
            context.forget_but_wake(None);
        }
        std::mem::take(&mut context.wake)
    }

    /// Records what came of the page `fill` of `context`: the `page`, or nothing if it could
    /// not be read. Returns whether the streams are to be woken.
    pub(crate) fn finish(&self, context: &str, fill: &Fill, page: Option<Page>, now: Instant) -> bool {
        let mut state = self.lock();
        let Some(context) = state.contexts.get_mut(context) else {
            return false;
        };
        let reading = context.reading.take_if(|reading| reading.number == fill.number);
        // Whoever forgot the memory meanwhile said what is missing since.
        if let Some(reading) = reading.filter(|reading| !reading.stale) {
            context.end(&reading, fill, page, now);
        }
        std::mem::take(&mut context.wake)
    }

    /// How often streams were answered from where.
    pub(crate) fn reads(&self) -> FollowerReads {
        self.counted.so_far()
    }

    /// The positions of the events of `context` in memory, if it has one.
    pub(crate) fn held(&self, context: &str) -> Option<std::ops::Range<i64>> {
        let state = self.lock();
        let ring = &state.contexts.get(context)?.memory.as_ref()?.ring;
        Some(ring.start()..ring.end())
    }

    /// The identifier of `context` as memory has it, the end of that memory, which its streams
    /// take for the head, and up to `limit` events from `from` on that match `criteria`, in
    /// order, with their tags if `tags` is set; `None` if memory does not hold them all, or does
    /// not reach up to `from`.
    ///
    /// Memory may be of a context that was deleted and made anew since. Whoever reads makes sure
    /// that it is of the one meant.
    pub(crate) fn read(
        &self,
        context: &str,
        from: i64,
        criteria: &[Criterion],
        limit: i64,
        tags: bool,
    ) -> Option<(i64, i64, EventPage)> {
        let (id, head, found) = {
            let state = self.lock();
            let Memory { of: (id, _), ring, .. } = state.contexts.get(context)?.memory.as_ref()?;
            if from < ring.start() || from > ring.end() {
                return None;
            }
            (*id, ring.end(), ring.matching(from, ring.end(), criteria, limit)?)
        };
        Some((id, head, found.page(tags)))
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Range;
    use std::time::Duration;

    use tokio::time::Instant;

    use super::{FIRST_PAGE, Fill, MAX_CONTEXTS, MAX_DROPS, PAGE, PATIENCE, Page, Shared, Step};
    use crate::dcb::{Criterion, NewDcbEvent, Tag};
    use crate::ring::{MAX_BYTES, MAX_EVENTS};

    /// The context and the history the events are of, unless a test says otherwise.
    const OF: (i64, i64) = (1, 1);

    fn event(position: i64) -> NewDcbEvent {
        NewDcbEvent {
            timestamp: position,
            name: if position % 2 == 0 { "even" } else { "odd" }.to_owned(),
            tags: vec![Tag {
                key: b"position".to_vec(),
                value: position.to_string().into_bytes(),
            }],
            body: position.to_string().into_bytes(),
        }
    }

    /// A page of the events at `positions`, below `head`.
    fn page_of(of: (i64, i64), positions: Range<i64>, head: i64) -> Page {
        Page {
            of,
            head,
            events: positions.map(|position| (position, event(position))).collect(),
            more: false,
        }
    }

    fn page(positions: Range<i64>, head: i64) -> Page {
        page_of(OF, positions, head)
    }

    /// One that ended before the head, for its number of events.
    fn full_page(positions: Range<i64>, head: i64) -> Page {
        Page {
            more: true,
            ..page(positions, head)
        }
    }

    /// The context `c`, shared by a node that hears of appends.
    struct Node {
        shared: Shared,
        now: Instant,
    }

    impl Node {
        fn new() -> Self {
            let node = Self {
                shared: Shared::default(),
                now: Instant::now(),
            };
            node.shared.start_over(true, node.now);
            node.shared.share("c", node.now);
            node
        }

        /// One with a memory that begins, empty, at `head`.
        fn at(head: i64) -> Self {
            let node = Self::new();
            node.begin(head);
            node
        }

        /// Has memory begin at `head`.
        fn begin(&self, head: i64) {
            let fill = self.reads();
            assert_eq!(fill.from, None);
            assert!(self.finish(&fill, page(0..0, head)));
            self.rests();
        }

        /// The page the reader has to read now.
        fn reads(&self) -> Fill {
            match self.shared.step("c") {
                Step::Read(fill) => fill,
                other => panic!("no page to read: {other:?}"),
            }
        }

        fn rests(&self) {
            let step = self.shared.step("c");
            assert!(matches!(step, Step::Rest), "{step:?}");
        }

        /// Whether the streams are to be woken after the page `fill` brought `page`.
        fn finish(&self, fill: &Fill, page: Page) -> bool {
            self.shared.finish("c", fill, Some(page), self.now)
        }

        /// Whether they are to be woken after it could not be read.
        fn fails(&self, fill: &Fill) -> bool {
            self.shared.finish("c", fill, None, self.now)
        }

        /// Whether the reader sees to the append that left the context at `head`.
        fn announced(&self, head: impl Into<Option<i64>>) -> bool {
            self.shared.announced("c", head.into(), false, self.now)
        }

        /// What a stream at `from` reads: the head, and the positions of the events.
        fn read(&self, from: i64) -> Option<(i64, Vec<i64>)> {
            let (_, head, page) = self.shared.read("c", from, &[], 10_000, true)?;
            Some((head, page.events.iter().map(|event| event.position).collect()))
        }
    }

    #[test]
    fn memory_begins_where_the_head_is_and_the_streams_are_woken_until_it_does() {
        let node = Node::new();
        // Whatever is announced before is for the streams to read. The position says nothing.
        assert!(!node.announced(7));
        let fill = node.reads();
        assert_eq!((fill.from, fill.deadline), (None, None));
        assert!(!node.announced(8));
        assert_eq!(node.read(8), None);
        // One that looked before may have missed what memory begins after.
        assert!(node.finish(&fill, page(0..0, 9)));
        assert_eq!(node.shared.held("c"), Some(9..9));
        assert_eq!(node.read(9), Some((9, vec![])));
        node.rests();

        // The next append is the first one shared: nobody is woken before it is in memory.
        assert!(node.announced(11));
        assert_eq!(node.read(9), Some((9, vec![])));
        let fill = node.reads();
        assert_eq!(fill.from, Some(9));
        assert!(node.finish(&fill, page(9..11, 11)));
        assert_eq!(node.read(9), Some((11, vec![9, 10])));
        assert_eq!(node.read(11), Some((11, vec![])));
        node.rests();
    }

    #[test]
    fn a_change_of_leader_or_a_lost_subscription_forgets_and_begins_again() {
        for lost in [false, true] {
            let node = Node::at(5);
            assert!(node.announced(6));
            assert!(node.finish(&node.reads(), page(5..6, 6)));
            if lost {
                node.shared.start_over(false, node.now);
                assert_eq!(node.read(6), None);
                // Nothing would tell the reader what it missed.
                node.rests();
                assert!(!node.announced(7));
                node.rests();
            }
            node.shared.start_over(true, node.now);
            assert_eq!(node.read(6), None);
            assert!(!node.announced(8));
            node.begin(8);
            node.rests();
        }
    }

    #[test]
    fn what_is_announced_while_a_page_is_read_is_read_after_it() {
        let node = Node::at(5);
        assert!(node.announced(6));
        let fill = node.reads();
        assert!(node.announced(8));
        // One page at a time.
        node.rests();
        assert!(node.finish(&fill, page(5..6, 6)));
        let fill = node.reads();
        assert_eq!(fill.from, Some(6));
        // Seen by the page already.
        assert!(node.announced(7));
        assert!(node.finish(&fill, page(6..8, 8)));
        node.rests();
        // Announced late.
        assert!(node.announced(8));
        node.rests();
    }

    #[test]
    fn a_read_after_the_announcement_says_where_the_head_is() {
        // Beyond the head, as after a failover that lost the last commits, or not said at all.
        for announced in [Some(1_000), None] {
            let node = Node::at(5);
            assert!(node.announced(announced));
            assert!(!node.finish(&node.reads(), page(5..5, 5)));
            node.rests();
            assert_eq!(node.read(5), Some((5, vec![])));

            // Not if the read began before.
            assert!(node.announced(6));
            let fill = node.reads();
            assert!(node.announced(announced));
            assert!(node.finish(&fill, page(5..6, 6)));
            assert_eq!(node.reads().from, Some(6));
        }
        // The same while memory begins.
        let node = Node::new();
        let fill = node.reads();
        assert!(!node.announced(None));
        assert!(node.finish(&fill, page(0..0, 3)));
        assert_eq!(node.reads().from, Some(3));
    }

    #[test]
    fn events_are_forgotten_up_to_the_one_whose_tags_changed() {
        let node = Node::at(5);
        assert!(node.announced(9));
        assert!(node.finish(&node.reads(), page(5..9, 9)));
        node.shared.retagged("c", 6);
        assert_eq!(node.shared.held("c"), Some(7..9));
        assert_eq!(node.read(6), None);
        assert_eq!(node.read(7), Some((9, vec![7, 8])));
        // One that was forgotten already, and one that is not there yet.
        node.shared.retagged("c", 3);
        node.shared.retagged("c", 9);
        assert_eq!(node.shared.held("c"), Some(7..9));
        node.rests();
    }

    #[test]
    fn a_page_is_dropped_if_the_tags_of_one_of_its_events_change_meanwhile() {
        let node = Node::at(5);
        assert!(node.announced(8));
        let fill = node.reads();
        node.shared.retagged("c", 4);
        node.shared.retagged("c", 8);
        assert!(node.finish(&fill, page(5..8, 8)), "it reads neither event");

        assert!(node.announced(10));
        let fill = node.reads();
        node.shared.retagged("c", 9);
        node.shared.retagged("c", 20);
        assert!(!node.finish(&fill, page(8..10, 10)));
        assert_eq!(node.shared.held("c"), Some(5..8));
        // It is read again, and the streams sleep on.
        let fill = node.reads();
        assert_eq!(fill.from, Some(8));
        assert!(node.finish(&fill, page(8..10, 10)));

        // After a second one in a row the streams read for themselves.
        assert!(node.announced(11));
        for drop in 1..=MAX_DROPS {
            let fill = node.reads();
            node.shared.retagged("c", 10);
            assert_eq!(node.finish(&fill, page(10..11, 11)), drop == MAX_DROPS);
        }
        assert_eq!(node.read(10), None);
        node.begin(11);
    }

    #[test]
    fn a_page_is_dropped_if_memory_was_forgotten_meanwhile() {
        type Forget = fn(&Node);
        // Whether the reader has to wake the streams, or whoever has the memory forgotten does.
        let forget: [(Forget, bool); 3] = [
            (|node| node.shared.start_over(true, node.now), false),
            (|node| node.shared.forget("c", node.now), true),
            (
                |node| {
                    node.shared.unshare("c");
                    node.shared.share("c", node.now);
                },
                false,
            ),
        ];
        for (forget, wakes) in forget {
            let node = Node::at(5);
            assert!(node.announced(6));
            let fill = node.reads();
            forget(&node);
            assert_eq!(node.finish(&fill, page(5..6, 6)), wakes);
            assert_eq!(node.shared.held("c"), None);

            // Also if there was no memory yet.
            let fill = node.reads();
            assert_eq!(fill.from, None);
            forget(&node);
            assert!(!node.finish(&fill, page(0..0, 6)));
            assert_eq!(node.shared.held("c"), None);
            node.begin(6);
        }
    }

    #[test]
    fn events_that_are_not_what_memory_goes_on_with_empty_it() {
        let pages = [
            // The context was made anew, or the database lost its last commits.
            page_of((2, OF.1), 7..8, 8),
            page_of((OF.0, 2), 7..8, 8),
            page(0..0, 6),
            // What never happens: positions without an event.
            page(8..9, 8),
            page(8..9, 9),
            page(7..8, 9),
        ];
        for found in pages {
            let node = Node::at(5);
            assert!(node.announced(7));
            assert!(node.finish(&node.reads(), page(5..7, 7)));
            assert!(node.announced(8));
            let fill = node.reads();
            let described = format!("{found:?}");
            assert!(node.finish(&fill, found), "{described}");
            assert_eq!(node.read(5), None, "{described}");
            assert_eq!(node.read(7), None, "{described}");
            node.begin(6);
        }
    }

    #[test]
    fn a_context_made_anew_is_not_silenced_by_what_was_announced_of_the_old_one() {
        let node = Node::at(1_000);
        node.shared.forget("c", node.now);
        assert_eq!(node.read(1_000), None);
        let fill = node.reads();
        // Late, of the old one.
        assert!(!node.announced(1_001));
        assert!(node.finish(&fill, page_of((2, 0), 0..0, 0)));
        assert!(!node.finish(&node.reads(), page_of((2, 0), 0..0, 0)));
        node.rests();
        assert!(node.announced(1));
        assert!(node.finish(&node.reads(), page_of((2, 0), 0..1, 1)));
        assert_eq!(node.read(0), Some((1, vec![0])));
    }

    #[test]
    fn a_failed_read_leaves_the_streams_to_themselves_until_the_next_append() {
        let node = Node::at(5);
        assert!(node.announced(6));
        assert!(node.fails(&node.reads()));
        assert_eq!(node.read(5), None);
        node.rests();
        node.rests();

        // Failing once more, it wakes nobody who was not sent to sleep.
        assert!(!node.announced(7));
        assert!(!node.fails(&node.reads()));
        node.rests();
        assert!(!node.announced(8));
        node.begin(8);

        // Announced while it failed.
        assert!(node.announced(9));
        let fill = node.reads();
        assert!(node.announced(10));
        assert!(node.fails(&fill));
        node.begin(10);
    }

    #[test]
    fn an_append_of_this_node_forgets_what_others_appended() {
        let node = Node::at(5);
        node.shared.appended_here("c");
        assert_eq!(node.read(5), None);
        // Its announcement wakes the streams, and there is nothing to read.
        node.rests();
        assert!(!node.shared.announced("c", Some(6), true, node.now));
        node.rests();
        // One of another node.
        assert!(!node.announced(7));
        node.begin(7);

        // The reader wakes the streams if an announcement was left to it.
        for reading in [false, true] {
            assert!(node.announced(8));
            if reading {
                let fill = node.reads();
                node.shared.appended_here("c");
                assert!(node.finish(&fill, page(7..8, 8)));
            } else {
                node.shared.appended_here("c");
                let step = node.shared.step("c");
                assert!(matches!(step, Step::Wake), "{step:?}");
            }
            assert_eq!(node.read(7), None);
            node.rests();
            assert!(!node.announced(9));
            node.begin(7);
        }
    }

    /// The deletion of a context may fail once its memory is forgotten, and the way of an append
    /// of this node to its caller may end.
    #[test]
    fn a_wake_up_the_streams_are_owed_outlasts_the_memory() {
        type Forget = fn(&Node);
        let forget: [Forget; 2] = [
            |node| node.shared.forget("c", node.now),
            |node| node.shared.appended_here("c"),
        ];
        for forget in forget {
            // The page under way does not come in time.
            let node = Node::at(5);
            assert!(node.announced(6));
            let fill = node.reads();
            forget(&node);
            forget(&node);
            assert!(node.shared.overdue("c", node.now + PATIENCE));
            assert!(!node.shared.overdue("c", node.now + PATIENCE), "once");
            assert!(!node.finish(&fill, page(5..6, 6)));

            // It cannot be read.
            let node = Node::at(5);
            assert!(node.announced(6));
            let fill = node.reads();
            forget(&node);
            assert!(node.fails(&fill));

            // Nothing was announced that they were not woken for.
            let node = Node::at(5);
            forget(&node);
            assert!(!node.shared.overdue("c", node.now + PATIENCE));
        }
    }

    /// Two appends that were to be written together are written one by one, and both are in
    /// the tail only after the second. The first may be announced before.
    #[test]
    fn an_append_of_this_node_may_be_announced_before_the_tail_has_it() {
        let own = |node: &Node, head| node.shared.announced("c", Some(head), true, node.now);
        // Memory began after it, and the tail told the streams that there is nothing more.
        let node = Node::at(6);
        assert!(!own(&node, 6));
        node.rests();
        assert!(
            node.announced(6),
            "of another node, as they were woken with it in memory"
        );

        // The page under way did not see it.
        let node = Node::new();
        let fill = node.reads();
        assert!(!own(&node, 6));
        assert!(node.finish(&fill, page(0..0, 5)));
        assert_eq!(node.reads().from, Some(5));

        // Memory ends before it, and says so to whoever is woken now.
        let node = Node::at(5);
        assert!(!own(&node, 6));
        assert_eq!(node.read(5), Some((5, vec![])));
        assert!(node.finish(&node.reads(), page(5..6, 6)));
    }

    #[test]
    fn a_node_has_memory_for_so_many_contexts_and_no_more() {
        let node = Node::at(5);
        for other in 1..MAX_CONTEXTS {
            let other = other.to_string();
            node.shared.share(&other, node.now);
            // One that is about to begin has its place already.
            assert!(matches!(node.shared.step(&other), Step::Read(_)));
        }
        node.shared.share("one more", node.now);
        let steps = |context| match node.shared.step(context) {
            Step::Read(fill) => Some(fill.from),
            _ => None,
        };
        assert_eq!(steps("one more"), None);
        assert!(!node.shared.announced("one more", Some(1), false, node.now));
        assert_eq!(steps("one more"), None);
        // The others go on.
        assert!(node.announced(6));
        assert!(node.finish(&node.reads(), page(5..6, 6)));

        // One that this node leads by now leaves its place to whoever has news next.
        node.shared.appended_here("c");
        assert!(!node.shared.announced("one more", Some(2), false, node.now));
        assert_eq!(steps("one more"), Some(None));
        assert!(!node.announced(8));
        node.rests();
    }

    /// Or contexts in which nothing happens would keep the others out for as long as they are shared.
    #[test]
    fn a_context_without_news_leaves_its_place_to_one_that_has_some() {
        let node = Node::at(5);
        for other in 1..MAX_CONTEXTS {
            let other = other.to_string();
            node.shared.share(&other, node.now);
            assert!(matches!(node.shared.step(&other), Step::Read(_)));
        }
        node.shared.share("busy", node.now);
        let is_let_in = || {
            assert!(!node.shared.announced("busy", Some(1), false, node.now));
            matches!(node.shared.step("busy"), Step::Read(_))
        };
        assert!(!is_let_in(), "every place is taken");
        // One that began since the last look, or got something, is missing something or is reading it.
        node.shared.age("c");
        assert!(!is_let_in());
        assert!(node.announced(6));
        assert!(node.finish(&node.reads(), page(5..6, 6)));
        node.shared.age("c");
        assert!(!is_let_in());
        node.shared.age("c");
        assert!(node.announced(7));
        assert!(!is_let_in());
        let fill = node.reads();
        assert!(!is_let_in());
        assert!(node.finish(&fill, page(6..7, 7)));
        assert!(!is_let_in());
        node.shared.age("c");
        assert!(!is_let_in());
        assert_eq!(node.read(6), Some((7, vec![6])));

        node.shared.age("c");
        assert!(is_let_in());
        assert_eq!(node.shared.held("c"), None);
        // Its streams have all there is, and are woken for what comes next.
        node.rests();
        assert!(!node.announced(8));
        node.rests();
    }

    #[test]
    fn a_context_that_is_shared_no_longer_has_no_memory() {
        let node = Node::at(5);
        assert!(node.announced(6));
        let fill = node.reads();
        node.shared.unshare("c");
        assert_eq!(node.read(5), None);
        assert!(!node.finish(&fill, page(5..6, 6)));
        assert!(!node.announced(7));
        node.rests();
    }

    #[test]
    fn a_context_shared_again_does_not_take_what_was_read_for_it_before() {
        let node = Node::at(5);
        assert!(node.announced(6));
        let earlier = node.reads();
        node.shared.unshare("c");
        node.shared.share("c", node.now);
        let fill = node.reads();
        assert!(!node.finish(&earlier, page(5..6, 6)));
        // Nor does that end the read that is under way now.
        node.rests();
        assert!(node.finish(&fill, page(0..0, 6)));
        assert_eq!(node.shared.held("c"), Some(6..6));
    }

    #[test]
    fn a_burst_comes_page_after_page_and_leaves_the_last_events() {
        let node = Node::at(0);
        let head = i64::try_from(MAX_EVENTS).unwrap() + 1_000;
        assert!(node.announced(head));
        let (mut from, mut pages) = (0, Vec::new());
        while from < head {
            let fill = node.reads();
            assert_eq!(fill.from, Some(from));
            let end = (from + fill.limit).min(head);
            assert!(node.finish(&fill, full_page(from..end, head)));
            // A stream that keeps up finds every event.
            assert_eq!(node.read(from), Some((end, (from..end).collect())));
            pages.push(fill.limit);
            from = end;
        }
        node.rests();
        // Twice as many at a time while events are small.
        assert_eq!(pages[..5], [FIRST_PAGE, 32, 64, 128, PAGE]);
        assert!(pages[5..].iter().all(|limit| *limit == PAGE));
        // One that does not reads for itself.
        assert_eq!(node.shared.held("c"), Some(1_000..head));
        assert_eq!(node.read(999), None);
        assert!(node.read(1_000).is_some());
        // One that is ahead does too.
        assert_eq!(node.read(head + 1), None);
    }

    #[test]
    fn events_are_forgotten_after_a_while_and_the_end_is_not() {
        let node = Node::at(5);
        assert!(node.announced(7));
        assert!(node.finish(&node.reads(), page(5..7, 7)));
        node.shared.age("c");
        assert_eq!(node.shared.held("c"), Some(5..7));
        assert!(node.announced(8));
        assert!(node.finish(&node.reads(), page(7..8, 8)));
        node.shared.age("c");
        assert_eq!(node.shared.held("c"), Some(7..8));
        node.shared.age("c");
        assert_eq!(node.shared.held("c"), Some(8..8));
        assert_eq!(node.read(8), Some((8, vec![])));
        node.rests();
        // The reader goes on from there.
        assert!(node.announced(9));
        assert!(node.finish(&node.reads(), page(8..9, 9)));
        assert_eq!(node.read(8), Some((9, vec![8])));
    }

    #[test]
    fn a_page_of_large_events_is_small() {
        let node = Node::at(0);
        let large = |position| NewDcbEvent {
            body: vec![0; MAX_BYTES / 4],
            ..event(position)
        };
        let page = |positions: Range<i64>, head| Page {
            of: OF,
            head,
            events: positions.map(|position| (position, large(position))).collect(),
            more: true,
        };
        assert!(node.announced(40));
        let fill = node.reads();
        assert_eq!(fill.limit, FIRST_PAGE);
        // Cut for its size.
        assert!(node.finish(&fill, page(0..3, 40)));
        assert_eq!(node.shared.held("c"), Some(0..3));
        // Half of what memory takes.
        let fill = node.reads();
        assert_eq!((fill.from, fill.limit), (Some(3), 1));
        assert!(node.finish(&fill, page(3..4, 40)));
        assert_eq!(node.shared.held("c"), Some(1..4));
    }

    /// Whatever is appended next may be a burst of large ones.
    #[test]
    fn a_few_small_events_say_nothing_of_the_next() {
        let node = Node::at(0);
        for position in 0..20 {
            assert!(node.announced(position + 1));
            let fill = node.reads();
            assert_eq!(fill.limit, FIRST_PAGE);
            assert!(node.finish(&fill, page(position..position + 1, position + 1)));
        }
        // Nor does what was read before the database failed.
        assert!(node.announced(120));
        assert!(node.finish(&node.reads(), full_page(20..36, 120)));
        let fill = node.reads();
        assert_eq!(fill.limit, 32);
        assert!(node.fails(&fill));
        assert!(!node.announced(121));
        node.begin(121);
        assert!(node.announced(122));
        assert_eq!(node.reads().limit, FIRST_PAGE);
    }

    #[test]
    fn an_append_that_is_missing_for_too_long_is_for_the_streams_to_read() {
        let mut node = Node::at(5);
        let began = node.now;
        assert!(node.announced(6));
        node.now += Duration::from_secs(1);
        // Announcements and dropped pages do not put it off.
        assert!(node.announced(7));
        let fill = node.reads();
        assert_eq!(fill.deadline, Some(began + PATIENCE));
        node.shared.retagged("c", 5);
        assert!(!node.finish(&fill, page(5..7, 7)));
        let fill = node.reads();
        assert_eq!(fill.deadline, Some(began + PATIENCE));
        assert!(!node.shared.overdue("c", began + PATIENCE - Duration::from_millis(1)));
        assert!(node.shared.overdue("c", began + PATIENCE));
        assert_eq!(node.read(5), None);
        // The database is slow, and gets no second read before it has answered.
        assert!(!node.announced(8));
        node.rests();
        assert!(!node.finish(&fill, page(5..7, 7)));
        node.begin(8);

        // Each page gives it time again.
        let long = i64::from(u8::MAX);
        assert!(node.announced(long));
        for page_ended in 1..4_u32 {
            let fill = node.reads();
            let from = fill.from.unwrap();
            node.now += PATIENCE / 2;
            assert!(!node.shared.overdue("c", node.now));
            assert!(
                node.finish(&fill, full_page(from..from + fill.limit, long)),
                "{page_ended}"
            );
        }
        let fill = node.reads();
        assert_eq!(fill.deadline, Some(node.now + PATIENCE));
    }

    #[test]
    fn what_is_read_from_memory_is_what_the_criteria_select() {
        let node = Node::at(4);
        assert!(node.announced(9));
        assert!(node.finish(&node.reads(), page(4..9, 9)));
        let odd = [Criterion {
            names: vec!["odd".to_owned()],
            tags: Vec::new(),
        }];
        let (id, head, page) = node.shared.read("c", 4, &odd, 10, true).unwrap();
        assert_eq!((id, head), (OF.0, 9));
        for (found, position) in page.events.iter().zip([5, 7]) {
            let expected = event(position);
            assert_eq!(found.position, position);
            assert_eq!(found.body, expected.body);
            assert_eq!(found.tags.as_ref(), Some(&expected.tags));
        }
        assert_eq!((page.events.len(), page.more), (2, false));
        let (.., page) = node.shared.read("c", 6, &odd, 1, false).unwrap();
        assert_eq!((page.events[0].position, &page.events[0].tags), (7, &None));
        assert!(page.more, "it has as many as were asked for");
        assert!(node.shared.read("other", 4, &odd, 1, false).is_none());
    }
}

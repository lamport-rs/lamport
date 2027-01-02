//! Delivers the events of subscriptions to their consumers.
//!
//! The events of a subscription are divided into segments ([`segment_of`]), and its consumers share the segments. The
//! database stores how far each segment is, and the server keeps in memory which consumer has it (`division.rs`).
//! [`consume`] serves one consumer: it reads the events of the segments that the consumer has, stores what the consumer
//! confirms, and gives a segment back once the consumer is done with it. What each step leads to is decided without I/O
//! (`grants.rs`).
//!
//! The types of the protocol stay outside. A caller turns what clients send into [`Asked`], and [`Said`] into what they
//! receive.

mod division;
mod grants;
mod groups;
mod outbox;

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use futures_util::Stream;
use lamport_persistence::{Criterion, Error, EventPage, PageQuery, StoredEvent};
use lamport_telemetry::{Counted, names};
use tokio::sync::watch;
use tokio::task::JoinError;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::task::AbortOnDropHandle;

use self::division::Over;
use self::grants::{Grants, Settled, Storing, Taken, Turn, or_never};
pub(crate) use self::groups::Groups;
use self::groups::Membership;
pub use self::outbox::{Outbox, Replies, outbox};
use crate::record::selection::Order;
use crate::{AppendWatch, EventStore, Watch};

/// How often a position is stored that moved on because events didn't match, or are for other segments. If it is lost,
/// the events are only read again.
const STORE_PASSED: Duration = Duration::from_secs(5);

/// Number of events that are read at once.
const PAGE_EVENTS: i64 = 256;

/// Number of waiting messages of a consumer that are taken together, before what they confirm is stored.
const MESSAGES: usize = 256;

/// A consumer that opens a subscription.
#[derive(Debug)]
pub struct Consumer {
    /// The context of the subscription.
    pub context: String,
    /// The name of the subscription.
    pub subscription: String,
    /// The name of the consumer, which lists show.
    pub name: String,
    /// The selection of the subscription, in its stored form. Once the subscription has another one, it is over for the
    /// consumer.
    pub selection: Vec<u8>,
    /// The criteria of the selection.
    pub criteria: Vec<Criterion>,
    /// The order of the selection.
    pub order: Order,
    /// Number of events of a segment that can be delivered and not confirmed.
    pub window: usize,
    /// Whether the events are delivered with their tags.
    pub tags: bool,
}

/// What a consumer sends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Asked {
    /// Every event of a grant below a position is done.
    Confirm {
        /// The grant.
        grant: i64,
        /// The position after the last event that is done.
        next: i64,
    },
    /// The consumer can't handle an event.
    Failed {
        /// The grant of the event.
        grant: i64,
        /// The reason, which lists show.
        failure: String,
    },
    /// The consumer is done with a grant that is being revoked.
    Release {
        /// The grant.
        grant: i64,
    },
}

/// What a consumer is told.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Said {
    /// The subscription is open. The consumer can still be without a segment.
    Opened,
    /// The consumer has a segment.
    Granted {
        /// Identifies this assignment of the segment. A number is used once for a consumer.
        grant: i64,
        /// The segment.
        segment: i32,
        /// The position from which events are delivered.
        next: i64,
        /// What the events are from.
        source: Source,
    },
    /// Events of a grant, in the order of their positions.
    Events {
        /// The grant.
        grant: i64,
        /// The events.
        events: Vec<StoredEvent>,
    },
    /// Every event of a grant below a position is done, and that is stored.
    Confirmed {
        /// The grant.
        grant: i64,
        /// The position.
        next: i64,
    },
    /// The consumer is about to lose a segment.
    Revoking {
        /// The grant.
        grant: i64,
        /// Why.
        reason: Reason,
        /// When the grant ends at the latest.
        until: Instant,
    },
    /// A grant has ended.
    Ended {
        /// The grant.
        grant: i64,
        /// Why.
        reason: Reason,
    },
}

/// Why a consumer loses a segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reason {
    /// Another consumer gets it, or the server stops. Confirmations count until the end.
    Moved,
    /// The subscription was reset or has another number of segments, or the database lost its last commits.
    /// Confirmations no longer count.
    Restarted,
    /// The subscription has another selection. Confirmations no longer count.
    Changed,
    /// The subscription is paused. Confirmations count until the end.
    Paused,
}

/// A subscription between two resets. An event that comes again from the same source is a duplicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Source {
    /// Identifier of the subscription.
    pub subscription: i64,
    /// How often it was reset.
    pub resets: i64,
}

/// What only a faulty client sends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Misuse {
    /// It names a grant that was never given.
    NeverGiven(i64),
    /// It confirms events that it didn't receive.
    Beyond {
        /// The position that it confirms.
        next: i64,
        /// The position after the last event that was delivered.
        sent: i64,
    },
    /// It gives back a grant that is not being revoked.
    NotRevoking(i64),
}

impl fmt::Display for Misuse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NeverGiven(grant) => write!(f, "the grant {grant} was never given"),
            Self::Beyond { next, sent } => {
                write!(
                    f,
                    "the position {next} can't be confirmed, the delivered events are below {sent}"
                )
            }
            Self::NotRevoking(grant) => write!(f, "the grant {grant} is not being revoked"),
        }
    }
}

/// Why a consumer is no longer served.
#[derive(Debug)]
pub enum End<E> {
    /// The consumer left.
    Left,
    /// The consumer left something unread for too long.
    Stuck,
    /// The subscription has another selection.
    Changed,
    /// The subscription was deleted.
    Deleted,
    /// The context was deleted.
    ContextMissing,
    /// The server stops.
    Stopping,
    /// The task that divides the segments has failed.
    Undivided,
    /// The consumer sent something that makes no sense.
    Misuse(Misuse),
    /// What the consumer sent couldn't be read.
    Broken(E),
    /// The database failed.
    Failed(Error),
}

impl<E> From<Error> for End<E> {
    fn from(error: Error) -> Self {
        match error {
            Error::ContextMissing(_) => Self::ContextMissing,
            error => Self::Failed(error),
        }
    }
}

impl<E> From<Misuse> for End<E> {
    fn from(misuse: Misuse) -> Self {
        Self::Misuse(misuse)
    }
}

/// Returns which of `segments` the event belongs to. This has to be the same in every version of Lamport.
///
/// With the order of a tag, the first value of the tag decides, and events without it belong together.
fn segment_of(order: &Order, event: &StoredEvent, segments: i32) -> i32 {
    let Order::Tag(key) = order else { return 0 };
    let value = event.tags.iter().find(|tag| tag.key == *key);
    let hash = stable_hash(value.map_or(&[], |tag| tag.value.as_slice()));
    let segments = u64::try_from(segments.max(1)).unwrap_or(1);
    i32::try_from(hash % segments).unwrap_or(0)
}

/// FNV-1a, a hash that is the same in every version of Lamport.
#[must_use]
pub fn stable_hash(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// Serves `consumer` until it leaves, or there is nothing more for it. `context` is a watch on its context.
///
/// The consumer is told what happens through `outbox`. What it sends comes from `requests`, whose end is how a consumer
/// leaves: what it confirmed before is still stored and answered. When `stopping` has a time, the consumer can finish
/// the events that it has until then.
///
/// Run this to its end. Its segments are free for others when it returns, and not before the last statement for them
/// has ended.
pub async fn consume<E>(
    store: &EventStore,
    consumer: Consumer,
    context: Watch,
    requests: impl Stream<Item = Result<Asked, E>> + Unpin,
    outbox: Outbox,
    stopping: watch::Receiver<Option<Instant>>,
) -> End<E> {
    let consumer = Arc::new(consumer);
    outbox.say(Said::Opened);
    // Before the first read, so that no append is missed in between.
    let appends = store.watch_appends(&consumer.context);
    let labels = [
        ("context", consumer.context.clone()),
        ("subscription", consumer.subscription.clone()),
    ];
    let _counted = Counted::new(metrics::gauge!(names::SUBSCRIPTION_CONSUMERS, &labels));
    let mut service = Service {
        store,
        grants: Grants::new(consumer.window),
        membership: store.groups.join(store.store(), Arc::clone(&consumer)),
        consumer,
        outbox,
    };
    let Err(end) = service.serve(requests, context, appends, stopping).await;
    end
}

/// The service of one consumer.
struct Service<'a> {
    store: &'a EventStore,
    consumer: Arc<Consumer>,
    membership: Membership,
    grants: Grants,
    outbox: Outbox,
}

impl Service<'_> {
    /// Serves the consumer until something ends that.
    ///
    /// One page is read at a time, and only after the client has received everything before. Confirmations and changes
    /// of the segments have their turn also during a read, and while the client reads nothing.
    async fn serve<E>(
        &mut self,
        mut requests: impl Stream<Item = Result<Asked, E>> + Unpin,
        mut context: Watch,
        mut appends: AppendWatch,
        mut stopping: watch::Receiver<Option<Instant>>,
    ) -> Result<std::convert::Infallible, End<E>> {
        let mut store_passed = tokio::time::interval(STORE_PASSED);
        store_passed.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut changed = false;
        let mut reading: Option<Reading> = None;
        loop {
            let stop = *stopping.borrow_and_update();
            if let Some(until) = stop
                && !self.grants.is_leaving()
            {
                self.membership.leaving();
                let taken = self.grants.leave(Instant::now(), until);
                self.tell(taken);
            }
            let ended = self.grants.end(Instant::now());
            self.tell(ended);
            if changed && self.grants.is_empty() {
                return Err(End::Changed);
            }
            if self.grants.is_leaving() && self.grants.is_empty() {
                return Err(End::Stopping);
            }
            if self.outbox.is_closed() {
                return Err(End::Left);
            }
            if reading.is_none() && self.outbox.wants_more() {
                reading = self.grants.next_turn().map(|turn| self.read(turn));
            }
            let deadline = or_never(self.grants.deadline());
            let patience = or_never(self.outbox.patience());
            tokio::select! {
                asked = next(&mut requests) => self.hear(asked, &mut requests).await?,
                page = finished(&mut reading) => self.deliver(page?),
                divided = self.membership.divided() => {
                    if !divided {
                        return Err(End::Undivided);
                    }
                    let (claims, over) = self.membership.claims();
                    match over {
                        // The consumer hears nothing more about its grants.
                        Some(Over::Deleted) => return Err(End::Deleted),
                        Some(Over::ContextMissing) => return Err(End::ContextMissing),
                        Some(Over::Changed) => changed = true,
                        None => {}
                    }
                    let taken = self.grants.take(&claims);
                    self.tell(taken);
                }
                () = appends.changed() => self.grants.wake(),
                _ = store_passed.tick() => {
                    let passed = self.grants.passed();
                    self.store_positions(passed, false).await?;
                }
                () = self.outbox.wanted() => {}
                () = context.deleted() => return Err(End::ContextMissing),
                () = stopped(&mut stopping), if !self.grants.is_leaving() => {}
                () = tokio::time::sleep_until(deadline) => {}
                () = tokio::time::sleep_until(patience) => return Err(End::Stuck),
            }
        }
    }

    /// Tells the consumer what was taken, and gives back what it has no more.
    fn tell(&mut self, taken: Taken) {
        for said in taken.said {
            self.outbox.say(said);
        }
        self.membership.release(&taken.released);
    }

    /// Takes what the consumer sent, with what it has sent since. Stores what it confirmed, also if its stream ends.
    async fn hear<E>(
        &mut self,
        first: Option<Result<Asked, E>>,
        requests: &mut (impl Stream<Item = Result<Asked, E>> + Unpin),
    ) -> Result<(), End<E>> {
        let heard = self.take_in(first, requests).await;
        self.settle().await?;
        if matches!(heard, Err(End::Left)) {
            let passed = self.grants.passed();
            self.store_positions(passed, false).await?;
        }
        heard
    }

    /// Takes what the consumer sent, with what it has sent since. Without a message the consumer has ended its side.
    async fn take_in<E>(
        &mut self,
        first: Option<Result<Asked, E>>,
        requests: &mut (impl Stream<Item = Result<Asked, E>> + Unpin),
    ) -> Result<(), End<E>> {
        let mut asked = first;
        for taken in 1.. {
            match asked.transpose().map_err(End::Broken)? {
                Some(Asked::Confirm { grant, next }) => self.grants.confirm(grant, next)?,
                Some(Asked::Release { grant }) => self.grants.release(grant)?,
                Some(Asked::Failed { grant, failure }) => {
                    let segment = self.grants.segment(grant)?;
                    // What was confirmed before would remove the failure.
                    self.settle().await?;
                    if let Some((segment, generation)) = segment {
                        let Consumer {
                            context, subscription, ..
                        } = &*self.consumer;
                        let store = self.store.store();
                        store
                            .report_failure(context, subscription, generation, segment, &failure)
                            .await?;
                    }
                }
                None => return Err(End::Left),
            }
            if taken >= MESSAGES {
                break;
            }
            match ready(requests).await {
                Some(more) => asked = more,
                None => break,
            }
        }
        Ok(())
    }

    /// Stores what the consumer confirmed, and answers it.
    async fn settle<E>(&mut self) -> Result<(), End<E>> {
        let mut storing = Vec::new();
        for (grant, settled) in self.grants.settle() {
            match settled {
                Settled::Store(position) => storing.push(position),
                Settled::Known(next) => self.outbox.say(Said::Confirmed { grant, next }),
                Settled::Void => {}
            }
        }
        self.store_positions(storing, true).await
    }

    /// Stores positions, and tells the consumer if `answer` is set.
    async fn store_positions<E>(&mut self, mut storing: Vec<Storing>, answer: bool) -> Result<(), End<E>> {
        let Consumer {
            context, subscription, ..
        } = &*self.consumer;
        // Mostly one. A grant that was revoked before a reset can still be from before it.
        while let Some(generation) = storing.first().map(|first| first.generation) {
            let (same, others) = storing
                .into_iter()
                .partition::<Vec<_>, _>(|one| one.generation == generation);
            storing = others;
            let positions: Vec<_> = same.iter().map(|one| (one.segment, one.next)).collect();
            let read = same.iter().map(|one| one.read).max().unwrap_or(0);
            let store = self.store.store();
            if !store
                .confirm(context, subscription, generation, read, &positions)
                .await?
            {
                // The subscription was changed, or the database lost commits.
                self.membership.look();
                continue;
            }
            for one in same {
                self.grants.stored(one);
                if answer {
                    let Storing { grant, next, .. } = one;
                    self.outbox.say(Said::Confirmed { grant, next });
                }
            }
        }
        Ok(())
    }

    /// Starts to read a page.
    ///
    /// In a task of its own, because a read that waits for its turn here would keep its connection, which a
    /// confirmation can need.
    fn read(&self, turn: Turn) -> Reading {
        let (store, consumer) = (self.store.store().clone(), Arc::clone(&self.consumer));
        let page = tokio::spawn(async move {
            let query = PageQuery {
                context_id: Some(turn.context_id),
                criteria: &consumer.criteria,
                from: turn.from,
                before: None,
                limit: turn.room.min(PAGE_EVENTS),
                newest_first: false,
            };
            store.read_next(&consumer.context, query).await
        });
        Reading {
            turn,
            page: AbortOnDropHandle::new(page),
        }
    }

    /// Delivers the events of a page that are for the segments of the consumer.
    fn deliver(&mut self, (turn, page): (Turn, EventPage)) {
        let covered = match page.events.last() {
            Some(last) if page.more => last.position + 1,
            _ => page.head.max(turn.from),
        };
        let delivered = self
            .grants
            .deliver(&self.consumer.order, turn.from, covered, page.head, page.events);
        self.membership.read(self.grants.read());
        for mut said in delivered {
            if let Said::Events { events, .. } = &mut said
                && !self.consumer.tags
            {
                for event in events {
                    event.tags = Vec::new();
                }
            }
            self.outbox.say(said);
        }
        if page.head < turn.from {
            // The database lost its last commits, and the segments have to start again.
            self.membership.look();
        }
    }
}

/// A page that is being read. The read ends when this is dropped.
struct Reading {
    turn: Turn,
    page: AbortOnDropHandle<Result<EventPage, Error>>,
}

/// Waits for the page that is being read.
async fn finished(reading: &mut Option<Reading>) -> Result<(Turn, EventPage), Error> {
    let Some(Reading { turn, page }) = reading else {
        return std::future::pending().await;
    };
    let (turn, page) = (*turn, page.await);
    *reading = None;
    match page.map_err(JoinError::try_into_panic) {
        Ok(page) => Ok((turn, page?)),
        Err(Ok(panic)) => std::panic::resume_unwind(panic),
        // The runtime ends, and this with it.
        Err(Err(_cancelled)) => std::future::pending().await,
    }
}

/// Waits until the server stops.
async fn stopped(stopping: &mut watch::Receiver<Option<Instant>>) {
    if stopping.wait_for(Option::is_some).await.is_err() {
        // Without a sender, there is no stop to wait for.
        std::future::pending::<()>().await;
    }
}

/// Waits for the next item of `stream`.
async fn next<S: Stream + Unpin>(stream: &mut S) -> Option<S::Item> {
    std::future::poll_fn(|context| Pin::new(&mut *stream).poll_next(context)).await
}

/// Returns the next item of `stream`, or its end, if it is there already.
async fn ready<S: Stream + Unpin>(stream: &mut S) -> Option<Option<S::Item>> {
    std::future::poll_fn(|context| match Pin::new(&mut *stream).poll_next(context) {
        Poll::Ready(item) => Poll::Ready(Some(item)),
        Poll::Pending => Poll::Ready(None),
    })
    .await
}

#[cfg(test)]
mod tests {
    use lamport_persistence::{StoredEvent, Tag};

    use super::{segment_of, stable_hash};
    use crate::record::{Everything, selection::Order};

    fn event(tags: &[(&str, &str)]) -> StoredEvent {
        let tags = tags.iter().map(|(key, value)| Tag {
            key: key.as_bytes().to_vec(),
            value: value.as_bytes().to_vec(),
        });
        StoredEvent {
            position: 7,
            body: Vec::new(),
            tags: tags.collect(),
        }
    }

    /// Otherwise an event could move to another segment with an upgrade, and be skipped there.
    #[test]
    fn the_segment_of_an_event_is_the_same_in_every_version() {
        assert_eq!(stable_hash(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(stable_hash(b"foobar"), 0x8594_4171_f739_67e8);
        let order = Order::Tag(b"order".to_vec());
        let segments = ["1", "2", "3", "4"].map(|value| segment_of(&order, &event(&[("order", value)]), 16));
        assert_eq!(segments, [12, 5, 2, 3]);
    }

    #[test]
    fn the_first_value_of_the_tag_decides_and_events_without_it_belong_together() {
        let order = Order::Tag(b"order".to_vec());
        let of = |tags: &[(&str, &str)]| segment_of(&order, &event(tags), 1_000);
        assert_eq!(
            of(&[("customer", "9"), ("order", "1"), ("order", "2")]),
            of(&[("order", "1")])
        );
        assert_ne!(of(&[("order", "1")]), of(&[("order", "2")]));
        assert_eq!(of(&[]), of(&[("customer", "9")]));
        let everything = Order::Everything(Everything {});
        assert_eq!(segment_of(&everything, &event(&[("order", "2")]), 1), 0);
    }
}

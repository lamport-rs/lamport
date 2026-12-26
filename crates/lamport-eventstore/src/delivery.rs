//! Which events a consumer of a subscription gets, and when a segment moves to another.
//!
//! A subscription is a stream of the store with a selection. Its events are divided over
//! segments ([`segment_of`]), and its consumers, on any node, share the segments: the database
//! says who has which ([`Store::rebalance_stream`]). [`consume`] serves one consumer. It reads
//! the events for the segments the consumer has, stores how far those are done, and gives a
//! segment up once the consumer is done with it. What each step comes to is decided without I/O
//! (`grants.rs`).
//!
//! Events are read from the database and never from a replica, because a position is stored for
//! what was looked at. A replica may still show a context that was deleted and made anew under
//! its name, and the events of the new one would be passed over.
//!
//! Nothing here knows a wire type. A frontend turns what its clients send into [`Asked`], and
//! [`Said`] into what they are sent.
//!
//! [`Store::rebalance_stream`]: lamport_persistence::Store::rebalance_stream

mod grants;

use std::collections::VecDeque;
use std::fmt;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use lamport_persistence::{Criterion, Error, Following, Stored};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, MissedTickBehavior};
use tokio_stream::Stream;
use uuid::Uuid;

use self::grants::{Grants, Settled, Storing, until};
use crate::{EventStore, Watch};

/// How often a consumer renews its claim on its segments and looks at the subscription. The
/// others take one for gone that did not for 10 seconds.
const REFRESH: Duration = Duration::from_secs(2);

/// How often a position is stored that moved on only because events were not for the segment.
/// What is lost of it with a consumer costs a read, so this need not be often.
const STORE_PASSED: Duration = Duration::from_secs(5);

/// The most events read from the database at a time.
const PAGE: i64 = 256;

/// Events read at first, when nothing is known of their size.
const FIRST_PAGE: i64 = 32;

/// About how many bytes a page is to have, however large the events are. A page waits in memory
/// for a client that is slow, and what it is told of its segments waits behind it.
const PAGE_BYTES: usize = 4 * 1024 * 1024;

/// The most messages of a consumer that are taken in before what it confirmed is stored.
const TAKEN_IN: usize = 256;

/// The most events of a segment that are sent and not confirmed, whatever the consumer asks for.
/// The position of each is kept in memory.
const LARGEST_WINDOW: usize = 10_000;

/// Which events of a subscription are delivered one after the other.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Order {
    /// All of them. Such a subscription has one segment.
    Everything,
    /// Those with the same value of the tag with this key.
    Tag(Vec<u8>),
}

/// What a consumer opens.
#[derive(Debug, Clone)]
pub struct Consumer {
    /// The context of the subscription.
    pub context: String,
    /// The name of the subscription.
    pub subscription: String,
    /// The consumer as listings show it.
    pub name: String,
    /// The selection of the subscription as it is stored. The consumer is served while the
    /// subscription has the same.
    pub selection: Vec<u8>,
    /// What the selection says of the events.
    pub criteria: Vec<Criterion>,
    /// What the selection says of their order.
    pub order: Order,
    /// How many events of a segment may be sent and not confirmed.
    pub window: usize,
    /// Whether events are to come with their tags.
    pub tags: bool,
}

/// What a consumer sends once it is served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Asked {
    /// Every event of a grant below a position is done.
    Confirm {
        /// The grant.
        grant: i64,
        /// The position after the last event that is done.
        next: i64,
    },
    /// The consumer cannot handle an event.
    Failed {
        /// The grant the event is of.
        grant: i64,
        /// Why, for listings.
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
    /// It takes part, though there may be no segment for it.
    Opened,
    /// It has a segment.
    Granted {
        /// Names this one hand-out of the segment. A number is used once for a consumer.
        grant: i64,
        /// The segment.
        segment: i32,
        /// The first position that is not done.
        next: i64,
        /// The subscription, as it is between two resets.
        source: Source,
    },
    /// Events of a grant, ordered by position.
    Events {
        /// The grant.
        grant: i64,
        /// The events.
        events: Vec<Stored>,
    },
    /// Every event of a grant below a position is done, and that is stored.
    Confirmed {
        /// The grant.
        grant: i64,
        /// The position.
        next: i64,
    },
    /// The segment of a grant is about to go, and is waited for.
    Revoking {
        /// The grant.
        grant: i64,
        /// Why.
        reason: Reason,
        /// Until when.
        until: Instant,
    },
    /// A grant is over.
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
    /// Another consumer gets it, or the node stops. What is confirmed until then counts.
    Moved,
    /// The subscription was reset or divided anew, or the database lost its last events. What is
    /// confirmed does not count.
    Restarted,
    /// The subscription selects other events. What is confirmed does not count.
    Changed,
}

/// Tells an event that comes again from one that is to be handled anew.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Source {
    /// What tells the subscription from every other there was.
    pub incarnation: i64,
    /// How often it was reset.
    pub resets: i64,
}

/// What only a faulty client sends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Misuse {
    /// It names a grant that was never given.
    #[error("the grant {0} was never given")]
    NeverGiven(i64),
    /// It confirms events it was not sent.
    #[error("the position {next} cannot be confirmed: the events that were sent are below {sent}")]
    Beyond {
        /// What it confirmed.
        next: i64,
        /// The position after the last event it was sent.
        sent: i64,
    },
    /// It releases a segment nobody asked it for.
    #[error("the grant {0} is not being revoked")]
    NotRevoking(i64),
}

/// How the service of a consumer ended.
#[derive(Debug)]
pub enum End<E> {
    /// The consumer left.
    Left,
    /// The consumer took nothing for so long that its segments went to others.
    Stuck,
    /// The subscription has another selection.
    Changed,
    /// The subscription is gone, or its context.
    Deleted,
    /// The others took the consumer for gone, because this node did not reach the database.
    Lost,
    /// This node stops.
    Stopping,
    /// The consumer sent what makes no sense.
    Misuse(Misuse),
    /// What the consumer sent could not be read.
    Broken(E),
    /// The database failed.
    Failed(Error),
}

impl<E> From<Error> for End<E> {
    fn from(error: Error) -> Self {
        Self::Failed(error)
    }
}

impl<E> From<Misuse> for End<E> {
    fn from(misuse: Misuse) -> Self {
        Self::Misuse(misuse)
    }
}

/// Returns the segment, of `segments`, that `event` is for. Every node has to come to the same
/// one, in every version.
///
/// By a tag, an event goes by the first value it has of it, and those without go together. A
/// tag that is added to an event that has a value comes after it. Given its first value or
/// losing it once it is stored, an event may be for a segment that is past it already.
fn segment_of(order: &Order, event: &Stored, segments: i32) -> i32 {
    let Order::Tag(key) = order else { return 0 };
    let mut tags = event.tags.iter().flatten();
    let value = tags.find(|tag| tag.key == *key).map(|tag| tag.value.as_slice());
    let count = u64::try_from(segments.max(1)).unwrap_or(1);
    i32::try_from(stable_hash(value.unwrap_or_default()) % count).unwrap_or(0)
}

/// FNV-1a: a hash that is the same on every node and in every version.
#[must_use]
pub fn stable_hash(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// Serves `consumer` until it leaves or the subscription is no longer what it opened.
///
/// It is told what happens over `replies`, and what it sends comes over `requests`, whose end is
/// how a consumer stops: what it confirmed before is still answered. By the time this returns its
/// segments are free for others, or are as soon as the database is back. If the node stops, that is
/// once the consumer is done with the events it has, or its time for that is up.
///
/// `taking` says by when the consumer is to have taken what it was given last, and nothing while
/// it waits for something. Only the caller knows: what the consumer left may fit into `replies`.
pub async fn consume<E>(
    store: Arc<EventStore>,
    consumer: Consumer,
    requests: impl Stream<Item = Result<Asked, E>> + Unpin,
    replies: mpsc::Sender<Said>,
    taking: watch::Receiver<Option<Instant>>,
) -> End<E> {
    if store.stopping.borrow().is_some() {
        return End::Stopping;
    }
    let (context, name) = (consumer.context.clone(), consumer.subscription.clone());
    // Heard before the first look, or what happens in between would go unnoticed. Until it has a
    // segment it reads nothing.
    let appended = store.watch_costing(&context, 0);
    let changed = store.watch_stream(&context, &name);
    let connection = Uuid::new_v4().to_string();
    let connected = store
        .store()
        .connect_to_stream(&context, &name, &connection, &consumer.name, Some(&consumer.selection))
        .await;
    if let Err(error) = connected {
        if !error.is_refusal() {
            store.leave_stream(&context, &name, &connection).await;
        }
        // One database says so itself, the other that it refers to nothing.
        return match store.store().stream(&context, &name).await {
            Ok(None) => End::Deleted,
            _ => End::Failed(error),
        };
    }
    let mut service = Service {
        store: Arc::clone(&store),
        grants: Grants::new(consumer.window.clamp(1, LARGEST_WINDOW)),
        following: Arc::new(store.store().following(&context)),
        consumer: Arc::new(consumer),
        connection,
        page: FIRST_PAGE,
        renewed: Instant::now(),
        stored_passed: Instant::now(),
        untold: VecDeque::new(),
        replies,
        taking,
    };
    let Err(end) = service.serve(requests, appended, changed).await;
    store.leave_stream(&context, &name, &service.connection).await;
    service.part().await;
    end
}

/// The service of one consumer.
struct Service {
    store: Arc<EventStore>,
    /// What it reads events with. They are of the context that the claims are in, and of no
    /// other of its name, because positions are stored for them.
    following: Arc<Following>,
    consumer: Arc<Consumer>,
    /// Names the consumer in the database.
    connection: String,
    grants: Grants,
    /// How many events to read at a time, by the size of those that were.
    page: i64,
    /// When the claim on the segments was last renewed, or was to be.
    renewed: Instant,
    /// When positions were last stored of segments that events were passed over for.
    stored_passed: Instant,
    /// What the consumer is to be told, and there was no room for yet. No events are read
    /// meanwhile, so this is a page of them at most, and little else.
    untold: VecDeque<Said>,
    replies: mpsc::Sender<Said>,
    /// By when the consumer is to have taken what it was given last.
    taking: watch::Receiver<Option<Instant>>,
}

impl fmt::Debug for Service {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Service")
            .field("consumer", &self.consumer)
            .field("connection", &self.connection)
            .finish_non_exhaustive()
    }
}

impl Service {
    /// Serves the consumer until something ends that.
    ///
    /// A turn reads one page of events at most, and then what the consumer sent, what became of
    /// the subscription and the claim on the segments have theirs. They have it also while the
    /// consumer takes nothing: what it confirms counts, and it hears of its segments in time.
    async fn serve<E>(
        &mut self,
        mut requests: impl Stream<Item = Result<Asked, E>> + Unpin,
        mut appended: Watch,
        mut changed: watch::Receiver<u64>,
    ) -> Result<std::convert::Infallible, End<E>> {
        let first = self.claims().await?;
        self.say(Said::Opened)?;
        self.tell(first)?;
        let store = Arc::clone(&self.store);
        let mut stopping = store.stopping.subscribe();
        let mut refresh = tokio::time::interval(REFRESH);
        refresh.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            // One read serves every segment it has, and without one it reads nothing.
            appended.costs(usize::from(self.grants.has_any()));
            // Before any events are read: there is no time to lose.
            let stop = *stopping.borrow_and_update();
            if let Some(until) = stop
                && !self.grants.is_leaving()
            {
                self.leave(until)?;
            }
            if self.grants.is_any_done() {
                self.settle().await?;
            }
            if self.grants.is_over() {
                return Err(End::Changed);
            }
            if self.grants.has_left() {
                return Err(End::Stopping);
            }
            let more = self.untold.is_empty() && self.deliver(&appended).await?;
            let deadline = until(self.grants.deadline());
            tokio::select! {
                asked = next(&mut requests) => self.hear(asked, &mut requests).await?,
                woken = appended.changed() => {
                    if woken.is_err() {
                        return Err(End::Deleted);
                    }
                    self.grants.wake();
                }
                _ = changed.changed() => self.rebalance().await?,
                _ = refresh.tick() => {
                    if self.is_stuck() {
                        return Err(End::Stuck);
                    }
                    self.rebalance().await?;
                    if self.stored_passed.elapsed() >= STORE_PASSED {
                        self.store_passed().await?;
                    }
                }
                () = tokio::time::sleep_until(deadline) => self.settle().await?,
                () = room(&self.replies), if !self.untold.is_empty() => self.hand_over()?,
                () = self.replies.closed() => return Err(End::Left),
                () = stopped(&mut stopping), if !self.grants.is_leaving() => {}
                // Is not ready at once, so whatever else is goes first.
                () = tokio::task::yield_now(), if more => {}
            }
        }
    }

    /// Asks for the segments back, because the node stops. Nothing here waits: the time that the
    /// consumer has is running.
    ///
    /// How far events were passed over is not stored. The next consumer looks at them again.
    fn leave<E>(&mut self, until: Instant) -> Result<(), End<E>> {
        let said = self.grants.leave(Instant::now(), until);
        self.withdraw(&said);
        self.tell(said)
    }

    /// Takes back the events there was no room for yet, of the segments that `said` says are to
    /// go. Whoever gets the segment gets them, and the consumer hears sooner that it is to go.
    fn withdraw(&mut self, said: &[Said]) {
        for said in said {
            let Said::Revoking { grant, .. } = said else { continue };
            let mut from = None;
            self.untold.retain(|untold| match untold {
                Said::Events { grant: of, events } if of == grant => {
                    from = from.or_else(|| events.first().map(|event| event.position));
                    false
                }
                _ => true,
            });
            if let Some(from) = from {
                self.grants.withdraw(*grant, from);
            }
        }
    }

    /// Whether the consumer took nothing for so long that others are to have its segments.
    fn is_stuck(&self) -> bool {
        self.taking.borrow().is_some_and(|until| until <= Instant::now())
    }

    /// Waits for `work`, and renews the claim on the segments meanwhile: a consumer that waits
    /// for the database is not gone.
    ///
    /// The two run side by side, because both may need a connection to the database, and `work`
    /// may have the last. A renewal that has begun is waited for, also when `work` is done: given
    /// up, it would keep its connection until the database is through with it.
    async fn holding<T, E>(&mut self, work: impl Future<Output = T>) -> Result<T, End<E>> {
        let mut work = pin!(work);
        loop {
            tokio::select! {
                biased;
                done = &mut work => return Ok(done),
                () = self.replies.closed() => return Err(End::Left),
                () = tokio::time::sleep_until(self.renewed + REFRESH) => {}
            }
            if self.is_stuck() {
                return Err(End::Stuck);
            }
            self.renewed = Instant::now();
            let mut renewing = pin!(self.store.store().renew_stream_connection(&self.connection));
            let mut done = None;
            let renewed = loop {
                tokio::select! {
                    biased;
                    renewed = &mut renewing => break renewed,
                    outcome = &mut work, if done.is_none() => done = Some(outcome),
                    () = self.replies.closed() => return Err(End::Left),
                }
            };
            // What keeps the database from answering shows at the next look.
            if matches!(renewed, Ok(false)) {
                return Err(End::Lost);
            }
            if let Some(done) = done {
                return Ok(done);
            }
        }
    }

    /// Renews the claim on the segments if that is due. Called between statements of which there
    /// may be one for each segment.
    async fn stay<E>(&mut self) -> Result<(), End<E>> {
        if self.renewed.elapsed() < REFRESH {
            return Ok(());
        }
        self.renewed = Instant::now();
        match self.store.store().renew_stream_connection(&self.connection).await {
            Ok(false) => Err(End::Lost),
            Ok(true) | Err(_) => Ok(()),
        }
    }

    /// Tells the consumer something, now or once it leaves room for that.
    fn say<E>(&mut self, said: Said) -> Result<(), End<E>> {
        add(&mut self.untold, said);
        self.hand_over()
    }

    fn tell<E>(&mut self, said: Vec<Said>) -> Result<(), End<E>> {
        for said in said {
            self.say(said)?;
        }
        Ok(())
    }

    /// Hands over as much of what the consumer is to be told as there is room for.
    fn hand_over<E>(&mut self) -> Result<(), End<E>> {
        while let Some(said) = self.untold.pop_front() {
            match self.replies.try_send(said) {
                Ok(()) => {}
                Err(TrySendError::Closed(_)) => return Err(End::Left),
                Err(TrySendError::Full(said)) => {
                    self.untold.push_front(said);
                    break;
                }
            }
        }
        Ok(())
    }

    /// Tells the consumer the last of what there is to tell, for as long as it takes something.
    /// Its segments are free by then, so it gets no more events.
    async fn part(&mut self) {
        self.untold.retain(|said| !matches!(said, Said::Events { .. }));
        while self.hand_over::<()>().is_ok() && !self.untold.is_empty() && !self.is_stuck() {
            tokio::select! {
                () = room(&self.replies) => {}
                () = tokio::time::sleep(REFRESH) => {}
            }
        }
    }

    /// Asks the database which segments the consumer has now, and returns what there is to tell.
    async fn claims<E>(&mut self) -> Result<Vec<Said>, End<E>> {
        let asked = Instant::now();
        let Consumer {
            context, subscription, ..
        } = &*self.consumer;
        let assignment = self
            .store
            .store()
            .rebalance_stream(
                context,
                subscription,
                &self.connection,
                &self.grants.unconfirmed(),
                &self.grants.read(),
            )
            .await?;
        self.renewed = asked;
        let Some(assignment) = assignment else {
            return Err(match self.store.store().stream(context, subscription).await? {
                None => End::Deleted,
                Some(_) => End::Lost,
            });
        };
        let said = self.grants.take(&assignment, &self.consumer.selection, asked);
        if self.grants.is_over() && said.is_empty() {
            return Err(End::Changed);
        }
        Ok(said)
    }

    async fn rebalance<E>(&mut self) -> Result<(), End<E>> {
        if self.grants.has_left() {
            // There is little time left, and nothing to learn.
            return Ok(());
        }
        let said = self.claims().await?;
        self.withdraw(&said);
        self.tell(said)
    }

    /// Takes in what the consumer sent, with what it sent since, and stores what it confirmed.
    ///
    /// Without a message the consumer is done: it ended its side.
    async fn hear<E>(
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
                    // What was confirmed before clears the failure of before.
                    self.settle().await?;
                    if let Some((segment, epoch)) = segment {
                        self.report(segment, epoch, &failure).await?;
                    }
                }
                None => {
                    self.settle().await?;
                    self.store_passed().await?;
                    return Err(End::Left);
                }
            }
            if taken >= TAKEN_IN {
                break;
            }
            match ready(requests).await {
                Some(more) => asked = more,
                None => break,
            }
        }
        self.settle().await
    }

    async fn report<E>(&self, segment: i32, epoch: i64, failure: &str) -> Result<(), End<E>> {
        let Consumer {
            context, subscription, ..
        } = &*self.consumer;
        self.store
            .store()
            .report_stream_error(context, subscription, &self.connection, segment, epoch, failure)
            .await?;
        Ok(())
    }

    /// Stores what the consumer confirmed, answers it, and ends the grants that are over.
    async fn settle<E>(&mut self) -> Result<(), End<E>> {
        let mut look = false;
        for grant in self.grants.unsettled() {
            match self.grants.settle(grant) {
                None | Some(Settled::Void) => {}
                Some(Settled::Known(next)) => self.say(Said::Confirmed { grant, next })?,
                Some(Settled::Store(storing)) => {
                    if self.store_position(storing).await? {
                        let next = storing.next;
                        self.say(Said::Confirmed { grant, next })?;
                    } else {
                        // Something happened to the segment that was not heard of yet.
                        look |= self.grants.is_kept(grant);
                    }
                }
            }
        }
        while let Some((segment, ended)) = self.grants.end(Instant::now()) {
            if let Some(segment) = segment {
                self.stay().await?;
                let Consumer {
                    context, subscription, ..
                } = &*self.consumer;
                self.store
                    .store()
                    .release_stream_segment(context, subscription, &self.connection, segment)
                    .await?;
            }
            self.say(ended)?;
            look = true;
        }
        if look { self.rebalance().await } else { Ok(()) }
    }

    /// Stores a position. Returns whether the database took it.
    async fn store_position<E>(&mut self, storing: Storing) -> Result<bool, End<E>> {
        self.stay().await?;
        let Consumer {
            context, subscription, ..
        } = &*self.consumer;
        // The store keeps the last position that is done.
        let last = storing.next - 1;
        let stored = self
            .store
            .store()
            .confirm_stream_position(
                context,
                subscription,
                &self.connection,
                storing.segment,
                storing.epoch,
                last,
            )
            .await?;
        if stored {
            self.grants.stored(storing);
        }
        Ok(stored)
    }

    /// Stores how far segments are that events were passed over for.
    async fn store_passed<E>(&mut self) -> Result<(), End<E>> {
        self.stored_passed = Instant::now();
        for storing in self.grants.passed() {
            // One that is not taken is of a segment that is no longer the consumer's.
            self.store_position(storing).await?;
        }
        Ok(())
    }

    /// Reads a page of events and sends the consumer those that are for its segments. Returns
    /// whether there may be more to send.
    async fn deliver<E>(&mut self, appended: &Watch) -> Result<bool, End<E>> {
        let Some((from, room)) = self.grants.next_turn() else {
            return Ok(false);
        };
        let consumer = Arc::clone(&self.consumer);
        let Consumer {
            criteria, order, tags, ..
        } = &*consumer;
        let with_tags = *tags || *order != Order::Everything;
        let limit = room.min(self.page);
        let (store, following) = (Arc::clone(&self.store), Arc::clone(&self.following));
        let reading = following.read_dcb_head_and_events(from, criteria, limit, with_tags);
        let mut stopping = store.stopping.subscribe();
        let read = tokio::select! {
            biased;
            // Whatever it finds is not for this consumer any more.
            () = stopped(&mut stopping) => return Ok(false),
            read = self.holding(reading) => read?,
        };
        // What was found may be of a context made anew under the name.
        if appended.has_changed().is_err() {
            return Err(End::Deleted);
        }
        let (head, events) = match read {
            Ok(read) => read,
            Err(Error::UnknownContext(_)) => return Err(End::Deleted),
            Err(error) => return Err(End::Failed(error)),
        };
        let full = i64::try_from(events.len()).is_ok_and(|count| count >= limit);
        self.page = next_page(self.page, &events);
        let covered = match events.last() {
            Some(last) if full => last.position + 1,
            _ => head.max(from),
        };
        let mut said = self.grants.deliver(order, from, covered, head, events);
        if with_tags && !tags {
            for said in &mut said {
                if let Said::Events { events, .. } = said {
                    for event in events {
                        event.tags = None;
                    }
                }
            }
        }
        self.tell(said)?;
        if head < from {
            // The database lost its last events, and the segments have to start again. That shows
            // only until as many others are stored.
            self.rebalance().await?;
        }
        Ok(self.grants.wants_any())
    }
}

/// Returns how many events to read at a time after a page of `page` brought `events`: about
/// [`PAGE_BYTES`] of the like, and at most twice as many as before, as the next may be larger.
fn next_page(page: i64, events: &[Stored]) -> i64 {
    let size = |event: &Stored| {
        let tags = event.tags.iter().flatten();
        event.body.len() + tags.map(|tag| tag.key.len() + tag.value.len()).sum::<usize>()
    };
    let bytes: usize = events.iter().map(size).sum();
    if events.is_empty() {
        return page;
    }
    let fitting = PAGE_BYTES.saturating_mul(events.len()) / bytes.max(1);
    let fitting = i64::try_from(fitting).unwrap_or(i64::MAX);
    fitting.min(page * 2).clamp(1, PAGE)
}

/// Adds `said` to what a consumer is to be told.
///
/// The last confirmation of a grant says what those before it do, so there is one of each at the
/// most, however many are asked for by a consumer that takes nothing.
fn add(untold: &mut VecDeque<Said>, said: Said) {
    if let Said::Confirmed { grant, next } = said {
        let before = untold.iter_mut().find_map(|untold| match untold {
            Said::Confirmed { grant: of, next } if *of == grant => Some(next),
            _ => None,
        });
        if let Some(before) = before {
            *before = next.max(*before);
            return;
        }
    }
    untold.push_back(said);
}

/// Waits until there is room in `replies`, which nobody else takes, or nobody is there any more.
async fn room(replies: &mpsc::Sender<Said>) {
    let _room = replies.reserve().await;
}

/// Waits until the node stops.
async fn stopped(stopping: &mut watch::Receiver<Option<Instant>>) {
    // The store it is told by is held by whoever waits, so it is there.
    let _told = stopping.wait_for(Option::is_some).await;
}

/// Waits for the next item of `stream`.
async fn next<S: Stream + Unpin>(stream: &mut S) -> Option<S::Item> {
    std::future::poll_fn(|context| Pin::new(&mut *stream).poll_next(context)).await
}

/// Returns the next item of `stream`, or its end, if that is there already.
async fn ready<S: Stream + Unpin>(stream: &mut S) -> Option<Option<S::Item>> {
    std::future::poll_fn(|context| match Pin::new(&mut *stream).poll_next(context) {
        Poll::Ready(item) => Poll::Ready(Some(item)),
        Poll::Pending => Poll::Ready(None),
    })
    .await
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use lamport_persistence::{Stored, Tag};

    use super::{FIRST_PAGE, Order, PAGE, PAGE_BYTES, Reason, Said, add, next_page, segment_of, stable_hash};

    fn event(tags: &[(&str, &str)]) -> Stored {
        let tags = tags.iter().map(|(key, value)| Tag {
            key: key.as_bytes().to_vec(),
            value: value.as_bytes().to_vec(),
        });
        Stored {
            position: 7,
            body: Vec::new(),
            tags: Some(tags.collect()),
        }
    }

    #[test]
    fn a_page_is_as_long_as_the_size_of_the_events_allows() {
        let of = |count: usize, bytes: usize| {
            let event = Stored {
                body: vec![0; bytes],
                ..event(&[])
            };
            vec![event; count]
        };
        assert_eq!(next_page(FIRST_PAGE, &of(32, 100)), 64, "it grows step by step");
        assert_eq!(next_page(PAGE, &of(256, 100)), PAGE);
        assert_eq!(next_page(PAGE, &of(4, PAGE_BYTES / 2)), 2);
        assert_eq!(next_page(2, &of(1, PAGE_BYTES * 3)), 1);
        assert_eq!(next_page(1, &of(1, 0)), 2);
        assert_eq!(next_page(7, &[]), 7);
    }

    #[test]
    fn a_consumer_that_takes_nothing_is_kept_one_confirmation_of_each_grant() {
        let confirmed = |grant, next| Said::Confirmed { grant, next };
        let ended = Said::Ended {
            grant: 1,
            reason: Reason::Moved,
        };
        let mut untold = VecDeque::new();
        for said in [
            confirmed(1, 3),
            confirmed(2, 9),
            confirmed(1, 5),
            ended.clone(),
            confirmed(2, 9),
        ] {
            add(&mut untold, said);
        }
        assert_eq!(untold, [confirmed(1, 5), confirmed(2, 9), ended]);
    }

    #[test]
    fn the_segment_of_an_event_is_the_same_in_every_version() {
        assert_eq!(stable_hash(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(stable_hash(b"foobar"), 0x8594_4171_f739_67e8);
        let order = Order::Tag(b"order".to_vec());
        let segments = ["1", "2", "3", "4"].map(|value| segment_of(&order, &event(&[("order", value)]), 16));
        assert_eq!(
            segments,
            ["1", "2", "3", "4"].map(|value| i32::try_from(stable_hash(value.as_bytes()) % 16).unwrap())
        );
    }

    #[test]
    fn an_event_goes_by_the_first_value_of_the_tag_and_those_without_go_together() {
        let order = Order::Tag(b"order".to_vec());
        let of = |tags: &[(&str, &str)]| segment_of(&order, &event(tags), 1_000);
        assert_eq!(
            of(&[("customer", "9"), ("order", "1"), ("order", "2")]),
            of(&[("order", "1")])
        );
        assert_ne!(of(&[("order", "1")]), of(&[("order", "2")]));
        assert_eq!(of(&[]), of(&[("customer", "9")]));
        assert_eq!(segment_of(&Order::Everything, &event(&[("order", "2")]), 1), 0);
    }
}

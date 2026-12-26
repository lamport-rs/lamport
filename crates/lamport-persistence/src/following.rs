//! Reads for streams that follow the head of a context, and the reader that serves them all.

use std::ops::Range;
use std::pin::pin;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::time::Instant;

use crate::dcb::selects_everything;
use crate::shared::{Counted, Fill, FollowerReads, Page, Shared, Step};
use crate::{Criterion, Error, Result, Store, Stored};

/// A failed read is made again if it took no longer than this: its connection had broken, most
/// likely, and the next one may not have.
const FAILS_AT_ONCE: Duration = Duration::from_secs(1);

/// What a node reads once for all its streams.
impl Store {
    /// Shares the reads of what other nodes append to `context` from now on: [`Store::fill`]
    /// reads each new event once and keeps it in memory, where the streams of this node take
    /// it from ([`Store::following`]). A node has memory for so many contexts at a time. The
    /// streams of the others read for themselves until there is room.
    ///
    /// Whoever shares a context listens to the changes ([`Store::changes`]), and fills it now and
    /// whenever it is reported as appended to. Filling a context without news costs nothing.
    pub fn share(&self, context: &str) {
        self.shared().share(context, Instant::now());
    }

    /// Shares the reads of `context` no longer. Its streams have to be woken then: some may
    /// have been told that there is nothing more, and wait for what is no longer read for them.
    pub fn unshare(&self, context: &str) {
        self.shared().unshare(context);
    }

    /// Forgets the events of `context` in shared memory that were there at the last call already.
    /// Called every few seconds, it keeps no event for long that nobody reads any more.
    pub fn forget_shared_events(&self, context: &str) {
        self.shared().age(context);
    }

    /// Returns the positions of the events of `context` that are in memory because it is
    /// shared, if there is a memory of it. An empty range says where the next one goes.
    #[must_use]
    pub fn in_shared_memory(&self, context: &str) -> Option<Range<i64>> {
        self.shared().held(context)
    }

    /// Reads what is new in `context` into the shared memory, a page at a time, until there is
    /// nothing more. Calls `wake` each time the streams of the context have to be woken.
    ///
    /// They are woken after each page, and whenever they have to read for themselves: because the
    /// database does not answer in time, or fails, or holds other events than memory did. So
    /// a stream that is woken for every change but [`Change::Shared`](crate::Change::Shared), and
    /// by this, misses nothing. If another call reads the context already, that one sees to
    /// it, and this one returns.
    ///
    /// If it is given up before it returns, the streams are woken to read for themselves.
    pub async fn fill(&self, context: &str, wake: impl Fn() + Send + Sync) {
        let shared = self.shared();
        loop {
            let fill = match shared.step(context) {
                Step::Rest => return,
                Step::Wake => {
                    wake();
                    continue;
                }
                Step::Read(fill) => fill,
            };
            let mut under_way = UnderWay {
                shared,
                context,
                fill,
                wake: &wake,
                page: None,
            };
            let mut reading = pin!(self.read_page(context, &fill));
            let in_time = match fill.deadline {
                Some(deadline) => tokio::time::timeout_at(deadline, &mut reading).await.ok(),
                None => None,
            };
            under_way.page = if let Some(page) = in_time {
                page
            } else {
                if shared.overdue(context, Instant::now()) {
                    wake();
                }
                reading.await
            };
        }
    }

    /// Returns what a stream that opens now, and follows the head of `context`, reads with until
    /// it ends.
    #[must_use]
    pub fn following(&self, context: &str) -> Following {
        Following {
            store: self.clone(),
            context: context.to_owned(),
            of: OnceLock::new(),
        }
    }

    /// Returns where the streams that follow the head of a context got their events since the
    /// node started.
    #[must_use]
    pub fn follower_reads(&self) -> FollowerReads {
        self.shared().reads()
    }

    fn shared(&self) -> &Shared {
        self.engine.tail().shared()
    }

    async fn read_page(&self, context: &str, fill: &Fill) -> Option<Page> {
        let page = || {
            count(&self.shared().counted.once);
            self.engine.read_dcb_page(context, fill.from, fill.limit)
        };
        let began = Instant::now();
        let mut read = page().await;
        if !matches!(read, Ok(_) | Err(Error::UnknownContext(_))) && began.elapsed() < FAILS_AT_ONCE {
            read = page().await;
        }
        match read {
            Ok(page) => Some(page),
            // Its streams hear of that by themselves.
            Err(Error::UnknownContext(_)) => None,
            Err(error) => {
                tracing::warn!(
                    name: "store.shared_read.failed", context, error = %error,
                    "cannot read new events for the streams of a context; each reads for itself"
                );
                None
            }
        }
    }
}

fn count(counter: &AtomicU64) {
    counter.fetch_add(1, Ordering::Relaxed);
}

/// A page that is being read. Whatever ends it, it is recorded.
struct UnderWay<'a, W: Fn()> {
    shared: &'a Shared,
    context: &'a str,
    fill: Fill,
    wake: &'a W,
    /// What was read, if it was.
    page: Option<Page>,
}

impl<W: Fn()> Drop for UnderWay<'_, W> {
    fn drop(&mut self) {
        let page = self.page.take();
        if self.shared.finish(self.context, &self.fill, page, Instant::now()) {
            (self.wake)();
        }
    }
}

/// Reads for a stream that follows the head of a context, and that is woken as
/// [`Store::fill`] says.
///
/// Its answers may come from the memory of a shared context, and end where that does: an append
/// that another node confirmed a moment ago may be missing, and the stream is woken once it is
/// there. Whoever decides something by what it reads asks the [`Store`].
///
/// They are never of another context than the stream follows. One may be deleted, and made
/// anew under its name, before this node hears of it. So a stream finds out which one it follows
/// when memory first has an answer for it.
#[derive(Debug)]
pub struct Following {
    store: Store,
    context: String,
    /// The identifier of the context, once it had to be known.
    of: OnceLock<i64>,
}

impl Following {
    /// Reads up to `limit` tagged events from `from` on that match `criteria`, in order, as
    /// [`Store::read_dcb_events_tagged`] does.
    ///
    /// # Errors
    ///
    /// Returns an error if the database fails.
    pub async fn read_dcb_events_tagged(&self, from: i64, criteria: &[Criterion], limit: i64) -> Result<Vec<Stored>> {
        let (engine, context) = (&self.store.engine, &self.context);
        let tags = engine.rows_hold_tags() || !selects_everything(criteria);
        if self.follows(engine.tail().id(context)).await?
            && let Some(read) = engine.tail().read(context, from, i64::MAX, criteria, limit, tags)
        {
            count(&self.counted().appended);
            return Ok(read);
        }
        if let Some((_, read)) = self.shared(from, criteria, limit, tags).await? {
            count(&self.counted().shared);
            return Ok(read);
        }
        count(&self.counted().themselves);
        engine
            .read_dcb_events(context, from, i64::MAX, criteria, limit, tags)
            .await
    }

    /// Reads the head of the context and up to `limit` tagged events from `from` on that match
    /// `criteria`, in order, as [`Store::read_dcb_head_and_events`] does. The head is that of the
    /// memory if they come from there.
    ///
    /// # Errors
    ///
    /// Returns [`Error::UnknownContext`] if the context does not exist.
    pub async fn read_dcb_head_and_events(
        &self,
        from: i64,
        criteria: &[Criterion],
        limit: i64,
        tags: bool,
    ) -> Result<(i64, Vec<Stored>)> {
        let (engine, context) = (&self.store.engine, &self.context);
        if self.follows(engine.tail().id(context)).await?
            && let Some(read) = engine.tail().read_with_head(context, from, criteria, limit, tags)
        {
            count(&self.counted().appended);
            return Ok(read);
        }
        if let Some(read) = self.shared(from, criteria, limit, tags).await? {
            count(&self.counted().shared);
            return Ok(read);
        }
        count(&self.counted().themselves);
        engine
            .read_dcb_head_and_events(context, from, criteria, limit, tags)
            .await
    }

    fn counted(&self) -> &Counted {
        &self.store.shared().counted
    }

    /// Reads from the memory of a shared context. A stream that reads from a replica does not:
    /// it is woken once the replica shows an append, and memory may still end before it.
    async fn shared(
        &self,
        from: i64,
        criteria: &[Criterion],
        limit: i64,
        tags: bool,
    ) -> Result<Option<(i64, Vec<Stored>)>> {
        if self.store.engine.reads_replica() {
            return Ok(None);
        }
        let shared = self.store.shared();
        let Some((of, head, events)) = shared.read(&self.context, from, criteria, limit, tags) else {
            return Ok(None);
        };
        Ok(self.follows(Some(of)).await?.then_some((head, events)))
    }

    /// Returns whether a memory is of the context this stream follows, by the identifier of
    /// what it holds. Asks the database which one that is at first, and never again: a stream
    /// ends with its context.
    ///
    /// Memory may become a later context's between this and a read of it. The database would
    /// answer with the events of that one as well.
    async fn follows(&self, of: Option<i64>) -> Result<bool> {
        let Some(of) = of else { return Ok(false) };
        if self.of.get().is_none() {
            let heads = self.store.heads(std::slice::from_ref(&self.context)).await?;
            let Some(context) = heads.first() else {
                return Ok(false);
            };
            // Another read of the stream may have found out meanwhile, and counts then.
            let _found = self.of.set(context.id);
        }
        Ok(self.of.get() == Some(&of))
    }
}

#[cfg(test)]
mod tests {
    use crate::dcb::{NewDcbEvent, Tag};
    use crate::{Database, Error, Store, Stored};

    fn event(name: &str, tags: &[&str]) -> NewDcbEvent {
        NewDcbEvent {
            timestamp: 1_000,
            name: name.to_owned(),
            tags: tags
                .iter()
                .map(|value| Tag {
                    key: b"k".to_vec(),
                    value: value.as_bytes().to_vec(),
                })
                .collect(),
            body: name.as_bytes().to_vec(),
        }
    }

    /// The development engine has no other node whose appends could be shared, so the store's
    /// contract holds the page to its other reads on PostgreSQL only.
    #[tokio::test]
    async fn a_page_on_turso_holds_the_events_as_they_were_appended() {
        let store = Store::open(&Database::Embedded { path: None }).await.unwrap();
        for context in ["c", "other"] {
            assert!(store.create_context(context).await.unwrap());
        }
        let events = vec![
            event("a", &["1", "2"]),
            event("b", &[]),
            event("c", &["3"]),
            event("d", &["2", "1"]),
        ];
        let other = vec![event("x", &["9"]); 4];
        store.append_dcb_events("other", None, None, None, other).await.unwrap();
        store
            .append_dcb_events("c", None, None, None, events.clone())
            .await
            .unwrap();

        for (from, limit, expected) in [(0, 10, 0..4), (1, 2, 1..3), (3, 1, 3..4), (4, 10, 4..4)] {
            let page = store.engine.read_dcb_page("c", Some(from), limit).await.unwrap();
            assert_eq!(page.head, 4);
            let positions: Vec<i64> = page.events.iter().map(|(position, _)| *position).collect();
            assert_eq!(positions, expected.collect::<Vec<_>>(), "from {from}");
            for (position, found) in &page.events {
                let appended = &events[usize::try_from(*position).unwrap()];
                assert_eq!(
                    (found.timestamp, &found.name, &found.tags, &found.body),
                    (appended.timestamp, &appended.name, &appended.tags, &appended.body)
                );
            }
            // As its other reads have them.
            let read = store
                .engine
                .read_dcb_events("c", from, i64::MAX, &[], limit, true)
                .await
                .unwrap();
            let paged = page.events.into_iter().map(|(position, event)| Stored {
                position,
                body: event.body,
                tags: Some(event.tags),
            });
            assert_eq!(paged.collect::<Vec<_>>(), read);
        }
        let head = store.engine.read_dcb_page("c", None, 10).await.unwrap();
        assert_eq!((head.head, head.events.len()), (4, 0));
        let unknown = store.engine.read_dcb_page("d", None, 10).await;
        assert!(matches!(unknown, Err(Error::UnknownContext(_))), "{unknown:?}");
    }
}

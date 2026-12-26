//! Reading what other nodes append once for all streams of a context.
//!
//! Every stream that follows a context reads each new event. From the database that is a
//! statement per stream and append, on every node that did not store the event. So once
//! enough streams follow a context here, the node reads its new events once, into memory
//! ([`Store::fill`]), and wakes the streams when they are there.
//!
//! [`Followed`] knows which contexts have that many streams, and [`Readers`] keeps a task for
//! each that reads.

use std::collections::{HashMap, HashSet};
use std::pin::pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use lamport_persistence::Store;
use tokio::sync::{Notify, watch};
use tokio::task::{AbortHandle, JoinSet};
use tokio::time::MissedTickBehavior;

use crate::watches::Watches;

/// Reads that an append to a context has to cost before the node makes one for all of them.
///
/// The one read fetches every event whole, also those no stream here wants. That costs the
/// database no more than two streams that read for themselves, however rare the events are that
/// they wait for: measured with events of 512 bytes and of 20 KB. It costs the node the traffic, and
/// one of the places there are for contexts with a memory. A stream that is alone would have to pay
/// for both, and get nothing for it when the events are large.
const SHARED_FROM: usize = 2;

/// How often events are forgotten that were in memory the last time already. Streams that
/// follow the head read them long before.
const FORGET_AFTER: Duration = Duration::from_secs(5);

/// A stream's watch on a context: it changes whenever there is something new to read.
///
/// While it lives, the stream counts among those that follow the context on this node.
#[derive(Debug)]
pub struct Watch {
    changes: watch::Receiver<u64>,
    /// None for a stream that reads from a replica, which has to read for itself.
    follower: Option<Follower>,
}

impl Watch {
    pub(crate) fn new(changes: watch::Receiver<u64>, follower: Follower) -> Self {
        Self {
            changes,
            follower: Some(follower),
        }
    }

    /// Waits until something was appended since this was last asked.
    ///
    /// # Errors
    ///
    /// Returns an error once the context is deleted.
    pub async fn changed(&mut self) -> Result<(), watch::error::RecvError> {
        self.changes.changed().await
    }

    /// Returns whether something was appended since [`Watch::changed`] last returned.
    ///
    /// # Errors
    ///
    /// Returns an error once the context is deleted.
    pub fn has_changed(&self) -> Result<bool, watch::error::RecvError> {
        self.changes.has_changed()
    }

    /// Says that the stream makes this many reads for each append from now on, and not one:
    /// one for each segment it has, say.
    pub fn costs(&mut self, reads: usize) {
        if let Some(follower) = &mut self.follower {
            follower.costs(reads);
        }
    }
}

/// The watch of a stream that reads for itself whatever happens, and doesn't count.
impl From<watch::Receiver<u64>> for Watch {
    fn from(changes: watch::Receiver<u64>) -> Self {
        Self {
            changes,
            follower: None,
        }
    }
}

/// The reads that the streams of this node make for each append, by context.
#[derive(Debug, Default)]
pub(crate) struct Followed {
    reads: Mutex<HashMap<String, usize>>,
    /// Told when a context gets enough of them to be shared, or has too few.
    changed: Notify,
}

impl Followed {
    /// Counts a stream that follows `context`, with so many `reads` for each append.
    pub(crate) fn follower(self: &Arc<Self>, context: &str, reads: usize) -> Follower {
        let mut follower = Follower {
            followed: Arc::clone(self),
            context: context.to_owned(),
            reads: 0,
        };
        follower.costs(reads);
        follower
    }

    /// The contexts to share.
    fn enough(&self) -> Vec<String> {
        let reads = self.lock();
        let enough = reads.iter().filter(|(_, reads)| **reads >= SHARED_FROM);
        enough.map(|(context, _)| context.clone()).collect()
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, usize>> {
        self.reads.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A stream among those that follow a context, until it is dropped.
#[derive(Debug)]
pub(crate) struct Follower {
    followed: Arc<Followed>,
    context: String,
    reads: usize,
}

impl Follower {
    fn costs(&mut self, reads: usize) {
        if reads == self.reads {
            return;
        }
        let mut all = self.followed.lock();
        let before = all.get(&self.context).copied().unwrap_or(0);
        let after = before - self.reads + reads;
        if after == 0 {
            all.remove(&self.context);
        } else {
            all.insert(self.context.clone(), after);
        }
        drop(all);
        self.reads = reads;
        if (before >= SHARED_FROM) != (after >= SHARED_FROM) {
            self.followed.changed.notify_one();
        }
    }
}

impl Drop for Follower {
    fn drop(&mut self) {
        self.costs(0);
    }
}

/// Where the task that reads a context for its streams hears of news.
#[derive(Debug, Default)]
pub(crate) struct News(Mutex<HashMap<String, Arc<Notify>>>);

impl News {
    /// Has the reader of `context` look, if it has one.
    pub(crate) fn of(&self, context: &str) {
        if let Some(reader) = self.lock().get(context) {
            reader.notify_one();
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, Arc<Notify>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Reads the contexts that enough streams follow, each in a task of its own. Never returns.
///
/// # Panics
///
/// Panics if one of the tasks did: its context would have streams that nobody wakes.
pub(crate) async fn run(store: &Store, followed: &Followed, news: &News, watches: &Arc<Watches>) {
    let mut readers = Readers {
        store,
        news,
        watches,
        tasks: JoinSet::new(),
        running: HashMap::new(),
    };
    loop {
        readers.share_only(followed.enough());
        tokio::select! {
            () = followed.changed.notified() => {}
            Some(ended) = readers.tasks.join_next() => if let Err(error) = ended
                && error.is_panic()
            {
                std::panic::resume_unwind(error.into_panic());
            },
        }
    }
}

/// The tasks that read, one for each shared context.
struct Readers<'a> {
    store: &'a Store,
    news: &'a News,
    watches: &'a Arc<Watches>,
    tasks: JoinSet<()>,
    running: HashMap<String, AbortHandle>,
}

impl Readers<'_> {
    /// Shares the contexts `enough` and no others.
    fn share_only(&mut self, enough: Vec<String>) {
        let enough: HashSet<String> = enough.into_iter().collect();
        let ended: Vec<String> = {
            let ended = self.running.keys().filter(|context| !enough.contains(*context));
            ended.cloned().collect()
        };
        for context in ended {
            self.end(&context);
        }
        for context in enough {
            if self.running.contains_key(&context) {
                continue;
            }
            self.store.share(&context);
            let told = Arc::new(Notify::new());
            self.news.lock().insert(context.clone(), Arc::clone(&told));
            let reader = keep_read(self.store.clone(), Arc::clone(self.watches), context.clone(), told);
            self.running.insert(context, self.tasks.spawn(reader));
        }
    }

    fn end(&mut self, context: &str) {
        self.news.lock().remove(context);
        if let Some(reader) = self.running.remove(context) {
            reader.abort();
        }
        self.store.unshare(context);
        // Those that are left may have been told that there is nothing more.
        self.watches.changed(context);
    }
}

/// Reads what is new in `context` for all its streams, at first and whenever it is `told`.
async fn keep_read(store: Store, watches: Arc<Watches>, context: String, told: Arc<Notify>) {
    let mut forget = tokio::time::interval(FORGET_AFTER);
    forget.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        let mut round = pin!(async {
            store.fill(&context, || watches.changed(&context)).await;
            told.notified().await;
        });
        // Also while there is always more to read.
        loop {
            tokio::select! {
                () = &mut round => break,
                _ = forget.tick() => store.forget_shared_events(&context),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use lamport_persistence::Database;

    use super::*;

    /// Whether the contexts to share changed since this was last asked.
    async fn is_told(followed: &Followed) -> bool {
        let told = followed.changed.notified();
        tokio::time::timeout(Duration::ZERO, told).await.is_ok()
    }

    #[tokio::test]
    async fn a_context_is_shared_from_so_many_reads_on() {
        let followed = Arc::new(Followed::default());
        let mut streams: Vec<_> = (1..SHARED_FROM).map(|_| followed.follower("c", 1)).collect();
        let _other = followed.follower("d", 1);
        assert_eq!(followed.enough(), Vec::<String>::new());
        assert!(!is_told(&followed).await);

        streams.push(followed.follower("c", 1));
        assert_eq!(followed.enough(), ["c"]);
        assert!(is_told(&followed).await);
        streams.push(followed.follower("c", 1));
        assert!(!is_told(&followed).await, "it is shared already");

        streams.truncate(SHARED_FROM);
        assert_eq!(followed.enough(), ["c"]);
        assert!(!is_told(&followed).await);
        streams.pop();
        assert_eq!(followed.enough(), Vec::<String>::new());
        assert!(is_told(&followed).await);

        streams.clear();
        assert_eq!(
            followed.lock().keys().collect::<Vec<_>>(),
            ["d"],
            "nothing is kept of it"
        );
    }

    /// Some may have been told that there is nothing more, and nobody tells them of more any longer.
    #[tokio::test]
    async fn the_streams_that_are_left_are_woken_once_nothing_is_read_for_them() {
        let store = Store::open(&Database::Embedded { path: None }).await.unwrap();
        store.create_context("c").await.unwrap();
        let _changes = store.changes().await.unwrap();
        let watches = Arc::new(Watches::new());
        let mut stream = watches.subscribe("c".to_owned());
        let news = News::default();
        let mut readers = Readers {
            store: &store,
            news: &news,
            watches: &watches,
            tasks: JoinSet::new(),
            running: HashMap::new(),
        };
        readers.share_only(vec!["c".to_owned()]);
        stream.changed().await.unwrap();
        assert_eq!(store.in_shared_memory("c"), Some(0..0), "memory began");

        readers.share_only(vec!["c".to_owned()]);
        assert!(!stream.has_changed().unwrap(), "it is shared already");
        assert_eq!(readers.tasks.len(), 1, "by one reader");
        readers.share_only(Vec::new());
        assert!(stream.has_changed().unwrap());
        assert_eq!(store.in_shared_memory("c"), None);
        assert!(news.lock().is_empty());
        let ended = tokio::time::timeout(Duration::from_secs(5), readers.tasks.join_next()).await;
        assert!(ended.expect("its task ends").unwrap().unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn a_stream_counts_as_often_as_it_reads() {
        let followed = Arc::new(Followed::default());
        let (_changes, receiver) = watch::channel(0);
        let mut stream = Watch::new(receiver, followed.follower("c", 1));
        stream.costs(SHARED_FROM);
        assert_eq!(followed.enough(), ["c"]);
        assert!(is_told(&followed).await);
        // Without a segment it reads nothing.
        stream.costs(0);
        assert_eq!(followed.enough(), Vec::<String>::new());
        assert!(is_told(&followed).await);
        stream.costs(SHARED_FROM + 1);
        drop(stream);
        assert_eq!(followed.enough(), Vec::<String>::new());
        assert!(followed.lock().is_empty());
    }
}

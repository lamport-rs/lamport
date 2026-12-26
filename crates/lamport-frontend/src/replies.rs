//! The queue between whoever reads events and the client that takes them.
//!
//! The replies a client has not taken yet wait in the node. Their number has a limit, and so have
//! their bytes: with a limit in number alone, 64 events of 1 MiB would wait for each slow client.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use prost::Message;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt as _};
use tonic::Status;

/// Number of replies that wait for the client before the producer does.
const WAITING: usize = 64;

/// Size above which a reply takes room from [`ROOM`]. As many smaller ones as may wait have no
/// more bytes than that together, and cost nothing to count.
const LARGE: usize = 32 << 10;

/// Bytes of large replies that wait. One that is larger takes all of it.
const ROOM: u32 = 2 << 20;

// What `LARGE` says of the replies that are not counted.
const _: () = assert!(WAITING * LARGE <= ROOM as usize);

/// A stream of replies sent to a client.
pub(crate) type ReplyStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// The client has gone away.
#[derive(Debug)]
pub(crate) struct Gone;

/// A reply that waits, with the room it takes until the transport asks for it.
#[derive(Debug)]
struct Waiting<T> {
    reply: Result<T, Status>,
    room: Option<OwnedSemaphorePermit>,
}

/// Sends a client its replies, and waits while too many or too large ones wait for it.
#[derive(Debug)]
pub(crate) struct Replies<T> {
    queue: mpsc::Sender<Waiting<T>>,
    room: Arc<Semaphore>,
    taken: Arc<AtomicU64>,
}

impl<T> Clone for Replies<T> {
    fn clone(&self) -> Self {
        Self {
            queue: self.queue.clone(),
            room: Arc::clone(&self.room),
            taken: Arc::clone(&self.taken),
        }
    }
}

/// Room for one reply.
#[derive(Debug)]
pub(crate) struct Space<'a, T> {
    queue: mpsc::Permit<'a, Waiting<T>>,
    room: Option<OwnedSemaphorePermit>,
}

impl<T> Space<'_, T> {
    pub(crate) fn send(self, reply: T) {
        self.queue.send(Waiting {
            reply: Ok(reply),
            room: self.room,
        });
    }
}

impl<T: Message> Replies<T> {
    /// Sends `reply` once there is room for it.
    pub(crate) async fn send(&self, reply: Result<T, Status>) -> Result<(), Gone> {
        let room = self.room_for(reply.as_ref().map_or(0, Message::encoded_len)).await?;
        self.queue.send(Waiting { reply, room }).await.map_err(|_closed| Gone)
    }

    /// Sends `reply`, which is small, if there is room for it now. Returns it if there is not.
    pub(crate) fn try_send(&self, reply: T) -> Result<(), T> {
        let waiting = Waiting {
            reply: Ok(reply),
            room: None,
        };
        match self.queue.try_send(waiting) {
            Err(mpsc::error::TrySendError::Full(Waiting { reply: Ok(reply), .. })) => Err(reply),
            _ => Ok(()),
        }
    }

    /// Waits until there is room for a reply of `size` bytes. Given up, it takes none.
    pub(crate) async fn reserve(&self, size: usize) -> Result<Space<'_, T>, Gone> {
        let room = self.room_for(size).await?;
        let queue = self.queue.reserve().await.map_err(|_closed| Gone)?;
        Ok(Space { queue, room })
    }

    /// How many replies the transport has taken so far. While it takes some, its client reads,
    /// even if a large reply still finds no room.
    pub(crate) fn taken(&self) -> u64 {
        self.taken.load(Ordering::Relaxed)
    }

    /// Waits until the client has gone away.
    pub(crate) async fn closed(&self) {
        self.queue.closed().await;
    }

    async fn room_for(&self, size: usize) -> Result<Option<OwnedSemaphorePermit>, Gone> {
        if size <= LARGE {
            return Ok(None);
        }
        let size = u32::try_from(size).unwrap_or(ROOM).min(ROOM);
        tokio::select! {
            room = Arc::clone(&self.room).acquire_many_owned(size) => room.map(Some).map_err(|_closed| Gone),
            // What waits in the queue is dropped with it, but only by who drops the stream.
            () = self.queue.closed() => Err(Gone),
        }
    }
}

/// Creates the sending half and the client-facing half of a stream of events, or of replies as
/// large as events.
pub(crate) fn reply_queue<T: Send + 'static>() -> (Replies<T>, ReplyStream<T>) {
    let (queue, waiting) = mpsc::channel(WAITING);
    let replies = Replies {
        queue,
        room: Arc::new(Semaphore::new(ROOM as usize)),
        taken: Arc::default(),
    };
    let taken = Arc::clone(&replies.taken);
    let stream = ReceiverStream::new(waiting).map(move |Waiting { reply, room }| {
        drop(room);
        taken.fetch_add(1, Ordering::Relaxed);
        reply
    });
    (replies, Box::pin(stream))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::timeout;
    use tokio_stream::StreamExt as _;

    use super::{Replies, reply_queue};

    /// Sends replies of `size` bytes until there is no room for another, and returns how many.
    async fn fill(replies: &Replies<Vec<u8>>, size: usize) -> usize {
        let mut sent = 0;
        while let Ok(outcome) = timeout(Duration::ZERO, replies.send(Ok(vec![1; size]))).await {
            outcome.expect("the client is there");
            sent += 1;
        }
        sent
    }

    #[tokio::test]
    async fn what_waits_for_a_client_has_a_limit_in_replies_and_in_bytes() {
        for (size, expected) in [(10, 64), (32_000, 64), (500_000, 4), (1 << 20, 1), (5 << 20, 1)] {
            let (sender, mut stream) = reply_queue();
            assert_eq!(fill(&sender, size).await, expected, "replies of {size} bytes");
            // Each that is taken makes room for another.
            for _ in 0..3 {
                assert_eq!(stream.next().await.unwrap().unwrap().len(), size);
                assert_eq!(fill(&sender, size).await, 1, "replies of {size} bytes");
            }
        }
    }

    #[tokio::test]
    async fn small_replies_pass_while_there_is_no_room_for_a_large_one() {
        let (sender, mut stream) = reply_queue();
        let large = 1 << 20;
        assert_eq!(fill(&sender, large).await, 1);
        timeout(Duration::ZERO, sender.reserve(large)).await.unwrap_err();
        sender.try_send(vec![1]).unwrap();
        drop(timeout(Duration::ZERO, sender.reserve(0)).await.unwrap().unwrap());

        assert_eq!(stream.next().await.unwrap().unwrap().len(), large);
        let space = timeout(Duration::ZERO, sender.reserve(large)).await.unwrap().unwrap();
        space.send(vec![2; large]);
        let lengths = [stream.next().await, stream.next().await];
        assert_eq!(lengths.map(|reply| reply.unwrap().unwrap().len()), [1, large]);
    }

    #[tokio::test]
    async fn whoever_waits_for_room_hears_that_the_client_has_gone() {
        let (sender, stream) = reply_queue();
        assert_eq!(fill(&sender, 1 << 20).await, 1);
        let waiting = tokio::spawn({
            let sender = sender.clone();
            async move { sender.send(Ok(vec![1; 1 << 20])).await }
        });
        tokio::task::yield_now().await;
        drop(stream);
        let outcome = timeout(Duration::from_secs(5), waiting).await.unwrap().unwrap();
        outcome.unwrap_err();
        sender.closed().await;
    }
}

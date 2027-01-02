//! Limits what the server holds of messages that clients don't complete.
//!
//! The gRPC library collects a message in memory until its last byte arrives, before any check of the
//! request. A client could start any number of messages and leave each one incomplete. The library also
//! keeps a buffer as large as the largest message of a stream, so [`Inbound`] reads streams instead. It reads
//! appends as well, because the limits of an append are settings, which the library can't check before it
//! decodes the message.
//!
//! The first bytes of a message are not counted, so small messages are accepted when the limit is reached,
//! too.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::BoxError;
use axum::body::{Body, BodyDataStream, Bytes};
use axum::extract::Request;
use futures_util::StreamExt as _;
use futures_util::stream::unfold;
use prost::{Message, Name};
use tokio::time::{Instant, timeout_at};
use tonic::{Code, Status};

use crate::Passed;
use crate::codec::{decode, is_stream};
use crate::expiry::{Expired, Expiry, token_expired};
use crate::failure::{failed, invalid, too_large};
use crate::proto::common::ErrorReason;
use crate::request::MAX_MESSAGE_BYTES;

/// Bytes before each message: whether it is compressed, and its length.
const PREFIX_BYTES: usize = 5;

/// Bytes of a message that are not counted: the largest frame of HTTP/2. A client that sends many small
/// messages at once can have any of them split by the end of a frame.
const FREE_BYTES: usize = 16 * 1024;

/// The path of the call whose message can be larger than all others.
const APPEND: &str = "/lamport.events.v1.EventsService/Append";

/// A message without content. The library sees it in place of an append.
const PLACEHOLDER: &[u8] = &[0; PREFIX_BYTES];

/// Limits for messages that are not complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReceiveLimits {
    /// Bytes of the incomplete messages of all clients, without the first 16 KiB of each. 256 MiB by default.
    pub bytes: usize,
    /// Time from the first byte of a message to its last one, or from the start of a call that has a single
    /// message. 30 seconds by default.
    pub timeout: Duration,
}

impl Default for ReceiveLimits {
    fn default() -> Self {
        Self {
            bytes: 256 * 1024 * 1024,
            timeout: Duration::from_secs(30),
        }
    }
}

/// The incomplete messages of all clients.
#[derive(Debug)]
pub(crate) struct Receiving {
    limits: ReceiveLimits,
    bytes: AtomicUsize,
}

impl Receiving {
    pub(crate) fn new(limits: ReceiveLimits) -> Self {
        Self {
            limits,
            bytes: AtomicUsize::new(0),
        }
    }
}

/// Applies the limits to the messages of `request`. Those of a stream are passed on as [`Inbound`], and so is an
/// append, which can have `largest_append` bytes.
pub(crate) fn limit(request: Request, receiving: Arc<Receiving>, largest_append: usize) -> Request {
    // The library waits for the end of such a call before it handles the message. A client that doesn't
    // end it would keep the message in memory, so the end is taken for granted.
    let single = !is_stream(request.uri().path());
    let append = request.uri().path() == APPEND;
    let until = single.then(|| Instant::now() + receiving.limits.timeout);
    // A call with a single message goes on until it is done.
    let expiry = request.extensions().get::<Expiry>().copied().unwrap_or_default();
    let mut inbound = None;
    let mut request = request.map(|body| {
        let message = Incomplete {
            receiving,
            prefix: 0,
            length: 0,
            received: 0,
            counted: 0,
            until,
        };
        let state = Some((body.into_data_stream(), message));
        let body = Body::from_stream(unfold(state, move |state| next(state, single)));
        if append {
            inbound = Some(Passed::new(Inbound::new(body, largest_append, Expiry::default())));
            return Body::from(PLACEHOLDER);
        }
        if single {
            return body;
        }
        inbound = Some(Passed::new(Inbound::new(body, MAX_MESSAGE_BYTES, expiry)));
        Body::empty()
    });
    if let Some(inbound) = inbound {
        request.extensions_mut().insert(inbound);
    }
    request
}

type State = Option<(BodyDataStream, Incomplete)>;

/// Returns the next bytes of a request, or the status that it is rejected with.
async fn next(state: State, single: bool) -> Option<(Result<Bytes, BoxError>, State)> {
    let (mut body, mut message) = state?;
    let bytes = match message.until {
        None => body.next().await?,
        Some(until) => match timeout_at(until, body.next()).await {
            Ok(bytes) => bytes?,
            Err(_elapsed) => return Some((Err(message.too_slow().into()), None)),
        },
    };
    match bytes {
        Err(error) => Some((Err(error.into()), None)),
        Ok(bytes) => match message.receive(&bytes) {
            Err(status) => Some((Err(status.into()), None)),
            Ok(completed) => Some((Ok(bytes), (!(single && completed)).then_some((body, message)))),
        },
    }
}

/// The messages of a stream, or the one of an append.
pub(crate) struct Inbound {
    body: BodyDataStream,
    /// Bytes that a message can have.
    largest: usize,
    expired: Expired,
    /// Bytes that belong to no message yet.
    arrived: Bytes,
    /// The bytes of the next message that were taken from `arrived`, with its prefix.
    message: Vec<u8>,
}

impl Inbound {
    fn new(body: Body, largest: usize, expiry: Expiry) -> Self {
        Self {
            body: body.into_data_stream(),
            largest,
            expired: expiry.expired(),
            arrived: Bytes::new(),
            message: Vec::new(),
        }
    }

    /// Takes the messages of `request`, which [`limit`] passed on.
    pub(crate) fn of<T>(request: &tonic::Request<T>) -> Result<Self, Status> {
        let inbound = request.extensions().get::<Passed<Self>>().and_then(Passed::take);
        inbound.ok_or_else(|| failed(ErrorReason::Internal, "the server failed"))
    }

    /// Returns the next message, or none at the end. No message is lost if the future is dropped.
    ///
    /// Fails with [`token_expired`] once the token has expired, also if more messages have arrived.
    pub(crate) async fn next<T: Message + Name + Default>(&mut self) -> Result<Option<T>, Status> {
        if !self.arrive().await? {
            return Ok(None);
        }
        let message = decode(&self.message[PREFIX_BYTES..]);
        self.message.clear();
        // Small messages share the memory. A large one must not keep it.
        self.message.shrink_to(FREE_BYTES);
        message.map(Some)
    }

    /// Returns the first message, encoded.
    pub(crate) async fn first(mut self) -> Result<Bytes, Status> {
        if !self.arrive().await? {
            return Err(invalid("the call has no message"));
        }
        Ok(Bytes::from(self.message).slice(PREFIX_BYTES..))
    }

    /// Waits until a message is complete. Returns `false` at the end.
    async fn arrive(&mut self) -> Result<bool, Status> {
        loop {
            if self.expired.is_over() {
                return Err(token_expired());
            }
            if self.complete()? {
                return Ok(true);
            }
            let bytes = tokio::select! {
                bytes = self.body.next() => bytes,
                () = &mut self.expired => return Err(token_expired()),
            };
            match bytes {
                Some(Ok(bytes)) => self.arrived = bytes,
                Some(Err(error)) => {
                    let status = Status::from_error(error.into());
                    // The client is gone.
                    return if status.code() == Code::Cancelled {
                        Ok(false)
                    } else {
                        Err(status)
                    };
                }
                None if self.message.is_empty() => return Ok(false),
                None => return Err(invalid("the last message is not complete")),
            }
        }
    }

    /// Takes bytes until the message is complete. Returns whether it is.
    fn complete(&mut self) -> Result<bool, Status> {
        self.take(PREFIX_BYTES);
        let Some(([compressed, length @ ..], _)) = self.message.split_first_chunk::<PREFIX_BYTES>() else {
            return Ok(false);
        };
        if *compressed != 0 {
            return Err(invalid(
                "a message is marked as compressed, but the call names no compression",
            ));
        }
        let length = usize::try_from(u32::from_be_bytes(*length)).unwrap_or(usize::MAX);
        if length > self.largest {
            return Err(too_large(format!(
                "the message can have at most {} bytes",
                self.largest
            )));
        }
        self.take(PREFIX_BYTES + length);
        Ok(self.message.len() == PREFIX_BYTES + length)
    }

    /// Takes the bytes that `message` needs to have `length`, as far as they have arrived.
    fn take(&mut self, length: usize) {
        let missing = length.saturating_sub(self.message.len());
        let taken = self.arrived.split_to(missing.min(self.arrived.len()));
        self.message.extend_from_slice(&taken);
    }
}

/// The message of a request that is being received.
struct Incomplete {
    receiving: Arc<Receiving>,
    /// Bytes of the prefix that have arrived.
    prefix: usize,
    /// Length in the prefix.
    length: usize,
    /// Bytes after the prefix that have arrived.
    received: usize,
    /// Bytes that this message has in the sum of all.
    counted: usize,
    /// When the message has to be complete. Absent while a stream has no message that has started.
    until: Option<Instant>,
}

impl Incomplete {
    /// Takes the next `bytes`. Returns whether a message was completed.
    fn receive(&mut self, bytes: &[u8]) -> Result<bool, Status> {
        let completed = self.advance(bytes);
        self.count(self.received.saturating_sub(FREE_BYTES))?;
        if self.prefix == 0 {
            self.until = None;
        } else if completed || self.until.is_none() {
            self.until = Some(Instant::now() + self.receiving.limits.timeout);
        }
        Ok(completed)
    }

    fn advance(&mut self, mut bytes: &[u8]) -> bool {
        let mut completed = false;
        while let Some((first, rest)) = bytes.split_first() {
            if self.prefix < PREFIX_BYTES {
                // The first byte is no part of the length.
                self.length = if self.prefix == 0 {
                    0
                } else {
                    self.length << 8 | usize::from(*first)
                };
                self.prefix += 1;
                bytes = rest;
            } else {
                let taken = bytes.len().min(self.length - self.received);
                self.received += taken;
                bytes = &bytes[taken..];
            }
            if self.prefix == PREFIX_BYTES && self.received == self.length {
                (self.prefix, self.received) = (0, 0);
                completed = true;
            }
        }
        completed
    }

    /// Changes what this message has in the sum of all to `bytes`.
    fn count(&mut self, bytes: usize) -> Result<(), Status> {
        let sum = &self.receiving.bytes;
        if bytes > self.counted {
            let more = bytes - self.counted;
            // The sum is all that the threads share, so no order with other memory is needed.
            if sum.fetch_add(more, Ordering::Relaxed) + more > self.receiving.limits.bytes {
                sum.fetch_sub(more, Ordering::Relaxed);
                return Err(failed(
                    ErrorReason::NodeBusy,
                    "the server is receiving too many large messages",
                ));
            }
        } else {
            sum.fetch_sub(self.counted - bytes, Ordering::Relaxed);
        }
        self.counted = bytes;
        Ok(())
    }

    fn too_slow(&self) -> Status {
        let seconds = self.receiving.limits.timeout.as_secs_f64();
        failed(
            ErrorReason::RequestTooSlow,
            format!("a message has to be complete within {seconds} seconds"),
        )
    }
}

impl Drop for Incomplete {
    fn drop(&mut self) {
        self.receiving.bytes.fetch_sub(self.counted, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use axum::body::{Body, Bytes};
    use futures_util::StreamExt as _;
    use futures_util::stream::{iter, pending};
    use prost::Message as _;
    use tokio::time::{Instant, timeout};
    use tonic::{Code, Status};

    use super::{Inbound, Incomplete, ReceiveLimits, Receiving};
    use crate::expiry::Expiry;
    use crate::proto::commands::{HandleRequest, Unsubscribe, handle_request::Kind};
    use crate::request::MAX_MESSAGE_BYTES;

    fn receiving(bytes: usize) -> Arc<Receiving> {
        Arc::new(Receiving::new(ReceiveLimits {
            bytes,
            ..ReceiveLimits::default()
        }))
    }

    fn incomplete(receiving: &Arc<Receiving>) -> Incomplete {
        Incomplete {
            receiving: Arc::clone(receiving),
            prefix: 0,
            length: 0,
            received: 0,
            counted: 0,
            until: None,
        }
    }

    fn message(length: u16) -> Vec<u8> {
        let [high, low] = length.to_be_bytes();
        let mut message = vec![0, 0, 0, high, low];
        // Bytes that would be a long message if they were read as a prefix.
        message.resize(5 + usize::from(length), 0xff);
        message
    }

    #[test]
    fn messages_are_found_wherever_their_bytes_are_split() {
        // One is empty, and one has a length of two bytes and more than is free.
        let lengths = [3, 0, 40_000, 300];
        let bytes = lengths.map(message).concat();
        let mut end = 0;
        let ends = lengths.map(|length| {
            end += 5 + usize::from(length);
            end
        });
        for size in [1, 2, 3, 4, 5, 6, 7, 11, 1_000, 16_384, bytes.len()] {
            let receiving = receiving(40_000);
            let mut incomplete = incomplete(&receiving);
            let mut position = 0;
            for part in bytes.chunks(size) {
                let before = position;
                position += part.len();
                let completed = incomplete.receive(part).unwrap();
                assert_eq!(completed, ends.iter().any(|end| (before + 1..=position).contains(end)));
                let start = ends.iter().rfind(|end| **end <= position).copied().unwrap_or(0);
                let counted = (position - start).saturating_sub(5 + 16_384);
                let sum = receiving.bytes.load(Ordering::Relaxed);
                assert_eq!(sum, counted, "{position} in parts of {size}");
                assert_eq!(
                    incomplete.until.is_some(),
                    position > start,
                    "{position} in parts of {size}"
                );
            }
            assert_eq!(position, bytes.len());
        }
    }

    /// A handler sends many small answers at once, and the end of a frame can split any of them.
    #[test]
    fn a_small_message_is_accepted_in_parts_when_the_limit_is_reached() {
        let receiving = receiving(0);
        let mut answers = incomplete(&receiving);
        answers.receive(&message(16_384)[..16_000]).unwrap();
        answers.receive(&message(16_384)[16_000..]).unwrap();
        assert!(answers.receive(&message(16_385)).unwrap(), "a whole message");
        answers.receive(&message(20_000)[..5 + 16_384]).unwrap();
        assert_eq!(answers.receive(&[0]).unwrap_err().code(), Code::ResourceExhausted);
    }

    #[tokio::test(start_paused = true)]
    async fn a_message_that_arrives_in_small_parts_gets_no_more_time() {
        let receiving = receiving(1000);
        let mut incomplete = incomplete(&receiving);
        let start = Instant::now();
        for part in message(20)[..20].chunks(1) {
            incomplete.receive(part).unwrap();
            assert_eq!(incomplete.until, Some(start + Duration::from_secs(30)));
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        // The rest, and the start of the next message.
        incomplete.receive(&[0; 8]).unwrap();
        assert_eq!(incomplete.until, Some(start + Duration::from_secs(50)));
    }

    fn inbound(parts: Vec<Vec<u8>>) -> Inbound {
        let parts = parts.into_iter().map(|part| Ok::<_, Status>(Bytes::from(part)));
        let body = Body::from_stream(iter(parts));
        Inbound::new(body, MAX_MESSAGE_BYTES, Expiry::default())
    }

    fn unsubscribe(bytes: usize) -> HandleRequest {
        let names = vec!["n".repeat(bytes)];
        HandleRequest {
            kind: Some(Kind::Unsubscribe(Unsubscribe { names })),
        }
    }

    fn sent(message: &HandleRequest) -> Vec<u8> {
        let length = u32::try_from(message.encoded_len()).unwrap();
        [&[0][..], &length.to_be_bytes(), &message.encode_to_vec()].concat()
    }

    #[tokio::test]
    async fn the_messages_of_a_stream_are_read_wherever_their_bytes_are_split() {
        let messages = [
            unsubscribe(1),
            HandleRequest::default(),
            unsubscribe(40_000),
            unsubscribe(300),
        ];
        let bytes = messages.each_ref().map(sent).concat();
        for size in [1, 4, 5, 6, 1_000, 16_384, bytes.len()] {
            let mut inbound = inbound(bytes.chunks(size).map(<[u8]>::to_vec).collect());
            for message in &messages {
                let read = inbound.next::<HandleRequest>().await.unwrap();
                assert!(read.as_ref() == Some(message), "in parts of {size}");
            }
            assert_eq!(inbound.next::<HandleRequest>().await.unwrap(), None);
        }
    }

    /// The stream stays open, and two messages have arrived.
    fn open_for_a_minute() -> Inbound {
        let message = sent(&unsubscribe(1));
        let arrived = iter([Ok::<_, Status>(Bytes::from(message.repeat(2)))]);
        let body = Body::from_stream(arrived.chain(pending()));
        Inbound::new(body, MAX_MESSAGE_BYTES, Expiry::after(Duration::from_secs(60)))
    }

    #[tokio::test(start_paused = true)]
    async fn a_stream_that_waits_ends_once_its_token_has_expired() {
        let (mut inbound, start) = (open_for_a_minute(), Instant::now());
        for _ in 0..2 {
            inbound.next::<HandleRequest>().await.unwrap().unwrap();
        }
        let end = timeout(Duration::from_secs(120), inbound.next::<HandleRequest>()).await;
        let end = end.expect("the stream stays open").unwrap_err();
        assert_eq!(end.code(), Code::Unauthenticated);
        assert_eq!(start.elapsed().as_secs(), 60);
    }

    #[tokio::test(start_paused = true)]
    async fn a_message_that_arrived_is_not_accepted_after_the_expiry() {
        let mut inbound = open_for_a_minute();
        inbound.next::<HandleRequest>().await.unwrap().unwrap();
        tokio::time::advance(Duration::from_secs(61)).await;
        let end = inbound.next::<HandleRequest>().await.unwrap_err();
        assert_eq!(end.code(), Code::Unauthenticated);
    }

    #[tokio::test]
    async fn a_stream_keeps_no_memory_of_a_large_message() {
        let mut inbound = inbound(
            sent(&unsubscribe(4_000_000))
                .chunks(16_384)
                .map(<[u8]>::to_vec)
                .collect(),
        );
        inbound.next::<HandleRequest>().await.unwrap().unwrap();
        assert!(inbound.message.capacity() <= 16_384, "{}", inbound.message.capacity());
        assert!(inbound.arrived.is_empty());
    }

    #[tokio::test]
    async fn a_stream_fails_after_a_message_that_can_not_be_read() {
        let largest = 4 * 1024 * 1024_u32;
        let prefix = |compressed: u8, length: u32| [&[compressed][..], &length.to_be_bytes()].concat();
        for (bytes, expected) in [
            (prefix(1, 0), Code::InvalidArgument),
            (prefix(2, 0), Code::InvalidArgument),
            (prefix(0, largest + 1), Code::ResourceExhausted),
            // The end comes too early.
            (prefix(0, largest), Code::InvalidArgument),
            (vec![0], Code::InvalidArgument),
        ] {
            let mut inbound = inbound(vec![bytes.clone()]);
            let failure = inbound.next::<HandleRequest>().await.unwrap_err();
            assert_eq!(failure.code(), expected, "{bytes:?}");
        }
    }

    #[test]
    fn the_sum_of_all_messages_has_a_limit() {
        let receiving = receiving(100);
        let part = &message(20_000)[..5 + 16_384 + 60];
        let (mut first, mut second) = (incomplete(&receiving), incomplete(&receiving));
        first.receive(part).unwrap();
        assert_eq!(second.receive(part).unwrap_err().code(), Code::ResourceExhausted);
        drop(second);
        assert_eq!(receiving.bytes.load(Ordering::Relaxed), 60);
        drop(first);
        assert_eq!(receiving.bytes.load(Ordering::Relaxed), 0);
        let mut most = incomplete(&receiving);
        most.receive(&message(20_000)[..5 + 16_384 + 100]).unwrap();
        most.receive(&[0]).unwrap_err();
    }
}

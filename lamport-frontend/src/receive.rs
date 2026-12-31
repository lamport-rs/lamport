//! Limits what the server holds of messages that clients don't complete.
//!
//! The gRPC library collects a message in memory until its last byte arrives, before any check of the
//! request. A client could start any number of messages and leave each one incomplete.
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
use tokio::time::{Instant, timeout_at};
use tonic::Status;

use crate::codec::is_stream;
use crate::failure::failed;
use crate::proto::common::ErrorReason;

/// Bytes before each message: whether it is compressed, and its length.
const PREFIX_BYTES: usize = 5;

/// Bytes of a message that are not counted: the largest frame of HTTP/2. A client that sends many small
/// messages at once can have any of them split by the end of a frame.
const FREE_BYTES: usize = 16 * 1024;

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

/// Applies the limits to the messages of `request`.
pub(crate) fn limit(request: Request, receiving: Arc<Receiving>) -> Request {
    // The library waits for the end of such a call before it handles the message. A client that doesn't
    // end it would keep the message in memory, so the end is taken for granted.
    let single = !is_stream(request.uri().path());
    let until = single.then(|| Instant::now() + receiving.limits.timeout);
    request.map(|body| {
        let message = Incomplete {
            receiving,
            prefix: 0,
            length: 0,
            received: 0,
            counted: 0,
            until,
        };
        let state = Some((body.into_data_stream(), message));
        Body::from_stream(unfold(state, move |state| next(state, single)))
    })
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

    use tokio::time::Instant;
    use tonic::Code;

    use super::{Incomplete, ReceiveLimits, Receiving};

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

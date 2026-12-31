//! Limits what the server holds of messages that clients don't read.
//!
//! The gRPC library encodes a message in one piece, which stays in memory until the client has read it. It
//! also keeps a buffer as large as the largest message of a stream. This module encodes the messages
//! instead, and passes them on in small pieces.
//!
//! The library stops asking for more once a client stops reading. What is left of a large message is
//! therefore shared with [`Sending`], which can drop it at any time.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::mem;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, ready};

use axum::body::{Body, Bytes, HttpBody};
use axum::http::HeaderMap;
use futures_util::{Stream, StreamExt as _};
use http_body::Frame;
use prost::Message;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::PollSemaphore;
use tonic::{Response, Status};

use crate::Passed;
use crate::failure::failed;
use crate::proto::common::ErrorReason;

/// Bytes that are passed on at once of a large message: the largest frame of HTTP/2 by default.
const PIECE_BYTES: usize = 16 * 1024;

/// Bytes up to which messages are passed on in one piece, and not counted.
const FREE_BYTES: usize = 2 * PIECE_BYTES;

/// Pieces of a call that can wait for the network.
const PIECES: usize = 4;

/// The large messages of all clients that are not read completely.
#[derive(Debug)]
pub(crate) struct Sending {
    /// Bytes that the messages can have in sum.
    limit: usize,
    unread: Mutex<Unread>,
}

#[derive(Debug, Default)]
struct Unread {
    bytes: usize,
    /// The turn of the message that made progress last.
    last: u64,
    /// By the turn in which each made progress, so the first one has made none for the longest time.
    messages: BTreeMap<u64, Large>,
}

#[derive(Debug)]
struct Large {
    bytes: usize,
    call: Arc<dyn Discard>,
}

/// A call whose messages can be dropped.
trait Discard: Send + Sync + std::fmt::Debug {
    fn discard(&self);
}

impl Sending {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            unread: Mutex::default(),
        }
    }

    fn unread(&self) -> MutexGuard<'_, Unread> {
        // No code under the lock panics halfway through a change.
        self.unread.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Counts a message of `call`, and returns its turn. Drops other messages if there are too many bytes.
    fn add(&self, bytes: usize, call: Arc<dyn Discard>) -> u64 {
        let mut dropped = Vec::new();
        let mut unread = self.unread();
        unread.bytes += bytes;
        let turn = unread.insert(Large { bytes, call });
        // The new message is the last one, so it stays.
        while unread.bytes > self.limit && unread.messages.len() > 1 {
            let Some((_, large)) = unread.messages.pop_first() else {
                break;
            };
            unread.bytes -= large.bytes;
            dropped.push(large.call);
        }
        drop(unread);
        // Without the lock, because the end of a call can take other locks.
        for call in dropped {
            call.discard();
        }
        turn
    }

    /// Returns the new turn of a message that made progress in `turn`, unless it was dropped.
    fn progress(&self, turn: u64) -> Option<u64> {
        let mut unread = self.unread();
        let large = unread.messages.remove(&turn)?;
        Some(unread.insert(large))
    }

    fn remove(&self, turn: u64) {
        let mut unread = self.unread();
        if let Some(large) = unread.messages.remove(&turn) {
            unread.bytes -= large.bytes;
        }
    }
}

impl Unread {
    fn insert(&mut self, large: Large) -> u64 {
        self.last += 1;
        self.messages.insert(self.last, large);
        self.last
    }
}

/// Returns a response with `messages`. The library only sees the `placeholder`.
///
/// The call fails with the reason `dropped` if its messages are dropped.
pub(crate) fn respond<T, S, M>(sending: &Arc<Sending>, dropped: ErrorReason, placeholder: T, messages: S) -> Response<T>
where
    S: Stream<Item = Result<M, Status>> + Send + Unpin + 'static,
    M: Message + 'static,
{
    let mut response = Response::new(placeholder);
    let body = Body::new(Messages::new(Arc::clone(sending), dropped, messages));
    response.extensions_mut().insert(Passed::new(body));
    response
}

/// The body of a response.
struct Messages<S> {
    sending: Arc<Sending>,
    pieces: PollSemaphore,
    /// Absent once the messages were dropped.
    call: Arc<Call<S>>,
    /// The turn of the large message that is being sent.
    turn: Option<u64>,
    dropped: ErrorReason,
    ended: bool,
}

struct Call<S>(Mutex<Option<State<S>>>);

struct State<S> {
    messages: S,
    /// Encoded messages.
    ready: Vec<u8>,
    /// Bytes of `ready` that were passed on.
    passed: usize,
    /// How the call ends after `ready`.
    end: Option<Status>,
}

impl<S> std::fmt::Debug for Call<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Call").finish_non_exhaustive()
    }
}

impl<S> Call<S> {
    fn state(&self) -> MutexGuard<'_, Option<State<S>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<S: Send> Discard for Call<S> {
    fn discard(&self) {
        let state = self.state().take();
        // Without the lock, because this ends the stream of a handler.
        drop(state);
    }
}

impl<S> Messages<S> {
    fn new(sending: Arc<Sending>, dropped: ErrorReason, messages: S) -> Self {
        Self {
            sending,
            dropped,
            pieces: PollSemaphore::new(Arc::new(Semaphore::new(PIECES))),
            call: Arc::new(Call(Mutex::new(Some(State {
                messages,
                ready: Vec::new(),
                passed: 0,
                end: None,
            })))),
            turn: None,
            ended: false,
        }
    }
}

impl<S, M> State<S>
where
    S: Stream<Item = Result<M, Status>> + Unpin,
    M: Message,
{
    /// Encodes the next messages, as many as fit into a piece.
    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<()> {
        while self.end.is_none() && self.ready.len() < PIECE_BYTES {
            match self.messages.poll_next_unpin(context) {
                Poll::Pending if self.ready.is_empty() => return Poll::Pending,
                Poll::Pending => break,
                Poll::Ready(None) => self.end = Some(Status::ok("")),
                Poll::Ready(Some(Err(status))) => self.end = Some(status),
                Poll::Ready(Some(Ok(message))) => {
                    if encode(&message, &mut self.ready).is_none() {
                        self.end = Some(failed(ErrorReason::Internal, "a message is too large to be sent"));
                    }
                }
            }
        }
        Poll::Ready(())
    }
}

/// Appends `message` with its prefix to `ready`, unless its length doesn't fit into the prefix.
fn encode(message: &impl Message, ready: &mut Vec<u8>) -> Option<()> {
    let length = message.encoded_len();
    let prefix = u32::try_from(length).ok()?.to_be_bytes();
    ready.reserve(1 + prefix.len() + length);
    // Not compressed.
    ready.push(0);
    ready.extend_from_slice(&prefix);
    message.encode(ready).ok()
}

impl<S, M> HttpBody for Messages<S>
where
    S: Stream<Item = Result<M, Status>> + Send + Unpin + 'static,
    M: Message + 'static,
{
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        let this = self.get_mut();
        if this.ended {
            return Poll::Ready(None);
        }
        // Before the next message, so that a command stays in its queue until there is room.
        let Some(permit) = ready!(this.pieces.poll_acquire(cx)) else {
            return Poll::Ready(None);
        };
        let mut call = this.call.state();
        let Some(state) = call.as_mut() else {
            this.ended = true;
            let dropped = failed(
                this.dropped,
                "the client did not read a large message, and the server needed its memory",
            );
            return Poll::Ready(Some(Ok(trailers(&dropped))));
        };
        if state.ready.is_empty() {
            ready!(state.poll_ready(cx));
        }
        let (length, first) = (state.ready.len(), state.passed == 0);
        let bytes = if length == 0 {
            this.ended = true;
            let end = state.end.take().unwrap_or_else(|| Status::ok(""));
            return Poll::Ready(Some(Ok(trailers(&end))));
        } else if length <= FREE_BYTES {
            mem::take(&mut state.ready)
        } else {
            // A copy, because a part of the message would keep all of it in memory.
            let left = &state.ready[state.passed..];
            let piece = left[..left.len().min(PIECE_BYTES)].to_vec();
            state.passed += piece.len();
            piece
        };
        let last = state.passed == state.ready.len();
        if last {
            (state.ready, state.passed) = (Vec::new(), 0);
        }
        // `Sending` locks calls, so this one must not be locked here.
        drop(call);
        if last {
            if let Some(turn) = this.turn.take() {
                this.sending.remove(turn);
            }
        } else if first {
            this.turn = Some(this.sending.add(length, Arc::clone(&this.call) as Arc<dyn Discard>));
        } else {
            this.turn = this.turn.and_then(|turn| this.sending.progress(turn));
        }
        let piece = Piece { bytes, _permit: permit };
        Poll::Ready(Some(Ok(Frame::data(Bytes::from_owner(piece)))))
    }
}

impl<S> Drop for Messages<S> {
    fn drop(&mut self) {
        if let Some(turn) = self.turn {
            self.sending.remove(turn);
        }
    }
}

/// Bytes that wait for the network, and their share of the pieces of the call.
struct Piece {
    bytes: Vec<u8>,
    _permit: OwnedSemaphorePermit,
}

impl AsRef<[u8]> for Piece {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

fn trailers(status: &Status) -> Frame<Bytes> {
    let mut trailers = HeaderMap::new();
    if status.add_header(&mut trailers).is_err() {
        trailers.insert("grpc-status", (tonic::Code::Internal as i32).into());
    }
    Frame::trailers(trailers)
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::Poll;

    use axum::body::{Bytes, HttpBody as _};
    use futures_util::FutureExt as _;
    use futures_util::stream::{self, BoxStream, StreamExt as _};
    use tonic::{Code, Status};

    use super::{Messages, Sending};
    use crate::failure::invalid;
    use crate::proto::common::ErrorReason;

    type Sent = Messages<BoxStream<'static, Result<Vec<u8>, Status>>>;

    const LARGE: usize = 100_000;

    fn call(sending: &Arc<Sending>, messages: impl IntoIterator<Item = Result<Vec<u8>, Status>>) -> Sent {
        let messages: Vec<_> = messages.into_iter().collect();
        messages_of(sending, stream::iter(messages).boxed())
    }

    fn messages_of(sending: &Arc<Sending>, messages: BoxStream<'static, Result<Vec<u8>, Status>>) -> Sent {
        Messages::new(Arc::clone(sending), ErrorReason::LeftUnread, messages)
    }

    fn large(sending: &Arc<Sending>) -> Sent {
        call(sending, [Ok(vec![7; LARGE])])
    }

    enum Next {
        Data(Bytes),
        End(Code),
        Waits,
    }

    fn next(call: &mut Sent) -> Next {
        let frame = std::future::poll_fn(|context| Pin::new(&mut *call).poll_frame(context));
        match frame.now_or_never() {
            None => Next::Waits,
            Some(frame) => match frame.expect("the end was read").unwrap().into_data() {
                Ok(data) => Next::Data(data),
                Err(frame) => {
                    let status = Status::from_header_map(frame.trailers_ref().unwrap());
                    let code = status.unwrap().code();
                    let after = std::future::poll_fn(|context| Pin::new(&mut *call).poll_frame(context));
                    assert!(after.now_or_never().unwrap().is_none(), "nothing follows the end");
                    Next::End(code)
                }
            },
        }
    }

    fn data(call: &mut Sent) -> Bytes {
        match next(call) {
            Next::Data(data) => data,
            Next::End(code) => panic!("ended: {code}"),
            Next::Waits => panic!("no data"),
        }
    }

    /// Reads `call` to its end. Returns the length of each piece, all bytes, and the end.
    fn read(call: &mut Sent) -> (Vec<usize>, Vec<u8>, Code) {
        let (mut pieces, mut bytes) = (Vec::new(), Vec::new());
        loop {
            match next(call) {
                Next::Data(data) => {
                    pieces.push(data.len());
                    bytes.extend_from_slice(&data);
                }
                Next::End(code) => return (pieces, bytes, code),
                Next::Waits => panic!("no end"),
            }
        }
    }

    /// `messages` as gRPC sends them. The length and the bytes are the field 1 of the message.
    fn encoded(messages: &[Vec<u8>]) -> Vec<u8> {
        let mut bytes = Vec::new();
        for message in messages {
            let message = prost::Message::encode_to_vec(message);
            bytes.push(0);
            bytes.extend_from_slice(&u32::try_from(message.len()).unwrap().to_be_bytes());
            bytes.extend_from_slice(&message);
        }
        bytes
    }

    fn unread(sending: &Sending) -> (usize, usize) {
        let unread = sending.unread();
        (unread.bytes, unread.messages.len())
    }

    #[test]
    fn small_messages_are_sent_together_and_large_ones_in_pieces() {
        let sending = Arc::new(Sending::new(0));
        let messages = [
            vec![1; 10],
            Vec::new(),
            vec![2; 20_000],
            vec![3; 9_000],
            vec![4; 9_000],
            vec![5; LARGE],
            vec![6; 5],
        ];
        let mut call = call(&sending, messages.clone().map(Ok));
        let (pieces, bytes, end) = read(&mut call);
        assert!(bytes == encoded(&messages), "the bytes differ");
        assert_eq!(end, Code::Ok);
        assert_eq!(pieces[..2], [20_031, 18_016]);
        assert!(pieces[2..8].iter().all(|piece| *piece == 16_384), "{pieces:?}");
        assert_eq!(pieces.len(), 10, "{pieces:?}");
        assert_eq!(unread(&sending), (0, 0));
    }

    #[test]
    fn the_messages_before_a_failure_are_sent() {
        let sending = Arc::new(Sending::new(0));
        let mut call = call(&sending, [Ok(vec![1; 10]), Err(invalid("no")), Ok(vec![2; 10])]);
        let (_, bytes, end) = read(&mut call);
        assert_eq!(bytes, encoded(&[vec![1; 10]]));
        assert_eq!(end, Code::InvalidArgument);
    }

    #[test]
    fn a_message_is_sent_before_the_next_one_exists() {
        let sending = Arc::new(Sending::new(0));
        let messages = stream::iter([Ok(vec![1; 10])]).chain(stream::pending());
        let mut call = messages_of(&sending, messages.boxed());
        assert_eq!(data(&mut call), encoded(&[vec![1; 10]]));
        assert!(matches!(next(&mut call), Next::Waits));
    }

    #[test]
    fn a_call_has_four_pieces_that_wait_for_the_network() {
        let sending = Arc::new(Sending::new(LARGE * 2));
        let mut call = large(&sending);
        let mut waiting: Vec<_> = (0..4).map(|_| data(&mut call)).collect();
        assert!(matches!(next(&mut call), Next::Waits));
        waiting.pop();
        waiting.push(data(&mut call));
        assert!(matches!(next(&mut call), Next::Waits));
    }

    #[test]
    fn the_message_without_progress_for_the_longest_time_is_dropped() {
        let sending = Arc::new(Sending::new(LARGE * 3));
        let [mut first, mut second] = [large(&sending), large(&sending)];
        data(&mut first);
        data(&mut second);
        data(&mut first);
        let bytes = unread(&sending).0;
        assert!(bytes > LARGE * 2, "{bytes}");

        // Two more don't fit. The second message has waited longest.
        let mut third = large(&sending);
        data(&mut third);
        assert_eq!(unread(&sending).1, 2);
        assert!(
            second.call.state().is_none(),
            "the memory is free before the client reads on"
        );
        assert!(matches!(next(&mut second), Next::End(Code::ResourceExhausted)));
        for call in [&mut first, &mut third] {
            assert_eq!(read(call).2, Code::Ok);
        }
        assert_eq!(unread(&sending), (0, 0));
    }

    #[test]
    fn a_message_above_the_limit_is_sent_if_it_is_the_only_one() {
        let sending = Arc::new(Sending::new(1));
        let mut call = large(&sending);
        assert_eq!(read(&mut call).2, Code::Ok);
    }

    #[test]
    fn a_client_that_leaves_frees_its_messages() {
        let sending = Arc::new(Sending::new(LARGE * 2));
        let mut call = large(&sending);
        data(&mut call);
        assert_eq!(unread(&sending).1, 1);
        drop(call);
        assert_eq!(unread(&sending), (0, 0));
    }

    /// Otherwise the bus would keep the handler, and send it commands.
    #[test]
    fn the_source_of_the_messages_is_dropped_with_them() {
        let sending = Arc::new(Sending::new(1));
        let source = Arc::new(());
        let held = Arc::clone(&source);
        let messages = stream::poll_fn(move |_| {
            drop(Arc::clone(&held));
            Poll::Ready(Some(Ok(vec![7; LARGE])))
        });
        let mut call = messages_of(&sending, messages.boxed());
        data(&mut call);
        assert_eq!(Arc::strong_count(&source), 2);
        data(&mut large(&sending));
        assert_eq!(Arc::strong_count(&source), 1);
    }
}

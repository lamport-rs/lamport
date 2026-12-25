//! Whether a client completed its request stream or cancelled it.
//!
//! To a handler, a request stream the client cancelled ends as one it completed: the
//! decoder reports the end of the stream either way. A client rolls an append back by
//! cancelling the call instead of completing it, so an append must not be written when the
//! client cancelled. [`watch`] wraps the body of every call and notes, in the call's
//! extensions, whether the body ended without the client ending it; [`Ending::failed`]
//! reads that note.
//!
//! A body does so in two ways. It ends in an error when the client cancels the call or its
//! connection breaks. It ends as if it were complete when this node gives the connection
//! up, because the client stopped answering, or when a client resets the call with the
//! code for no error. Then only the missing end of the stream tells. An append taken for
//! whole there would store half of a transaction, and store it for good: a node that sends
//! an append on names it, and would be told that it had succeeded.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use axum::body::{Body, Bytes};
use axum::http::Request;
use http_body::{Frame, SizeHint};

/// How the body of a call ended, as far as it has been read.
#[derive(Debug, Clone, Default)]
pub(crate) struct Ending(Arc<AtomicBool>);

impl Ending {
    /// Whether the body ended without the client ending it, such as by the client
    /// cancelling the call or by its connection being given up.
    pub(crate) fn failed(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// Returns whether the body of the call `extensions` belong to ended without the client
/// ending it.
pub(crate) fn failed(extensions: &axum::http::Extensions) -> bool {
    extensions.get::<Ending>().is_some_and(Ending::failed)
}

/// Wraps the body of `request` so that how it ends is noted in its extensions.
pub(crate) fn watch(request: Request<Body>) -> Request<Body> {
    let ending = Ending::default();
    let (mut parts, body) = request.into_parts();
    parts.extensions.insert(ending.clone());
    Request::from_parts(parts, Body::new(Watched { body, ending }))
}

/// A body that notes when it ends without the client ending it.
#[derive(Debug)]
struct Watched {
    body: Body,
    ending: Ending,
}

impl http_body::Body for Watched {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let polled = Pin::new(&mut self.body).poll_frame(cx);
        let failed = match &polled {
            Poll::Ready(Some(Err(_))) => true,
            Poll::Ready(None) => !self.body.is_end_stream(),
            Poll::Ready(Some(Ok(_))) | Poll::Pending => false,
        };
        if failed {
            self.ending.0.store(true, Ordering::Release);
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Reads `body` to its end through [`watch`] and returns whether it ended as failed.
    async fn read_as_failed(body: Body) -> bool {
        let (parts, body) = watch(Request::new(body)).into_parts();
        axum::body::to_bytes(body, usize::MAX).await.unwrap();
        failed(&parts.extensions)
    }

    #[tokio::test]
    async fn a_body_that_ends_without_the_client_ending_it_has_failed() {
        assert!(!read_as_failed(Body::from("whole")).await);

        // A stream reports no end of its own, as a body does whose connection was given up.
        let cut = tokio_stream::iter([Ok::<_, std::io::Error>("half")]);
        assert!(read_as_failed(Body::from_stream(cut)).await);
    }
}

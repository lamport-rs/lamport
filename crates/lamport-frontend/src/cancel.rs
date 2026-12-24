//! Whether a client completed its request stream or cancelled it.
//!
//! To a handler, a request stream the client cancelled ends as one it completed: the
//! decoder reports the end of the stream either way. A client rolls an append back by
//! cancelling the call instead of completing it, so an append must not be written when the
//! client cancelled. [`watch`] wraps the body of every call and notes, in the call's
//! extensions, whether the body ended in an error; [`Ending::failed`] reads that note.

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
    /// Whether the body ended in an error, such as the client cancelling the call, rather
    /// than with the client completing it.
    pub(crate) fn failed(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// Returns whether the body of the call `extensions` belong to ended in an error.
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

/// A body that notes an error it ends in.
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
        if let Poll::Ready(Some(Err(_))) = &polled {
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

//! Counts and times every call.

use std::pin::Pin;
use std::task::{Context, Poll, ready};

use axum::body::{Body, Bytes, HttpBody};
use axum::extract::Request;
use axum::http::HeaderMap;
use axum::middleware::Next;
use axum::response::Response;
use http_body::{Frame, SizeHint};
use lamport_telemetry::{Timer, names};

use crate::codec;

/// The names of the gRPC codes, in order.
const STATUS_NAMES: [&str; 17] = [
    "OK",
    "CANCELLED",
    "UNKNOWN",
    "INVALID_ARGUMENT",
    "DEADLINE_EXCEEDED",
    "NOT_FOUND",
    "ALREADY_EXISTS",
    "PERMISSION_DENIED",
    "RESOURCE_EXHAUSTED",
    "FAILED_PRECONDITION",
    "ABORTED",
    "OUT_OF_RANGE",
    "UNIMPLEMENTED",
    "INTERNAL",
    "UNAVAILABLE",
    "DATA_LOSS",
    "UNAUTHENTICATED",
];

/// Measures a call until its response has ended or the client has left.
pub(crate) async fn measure(request: Request, next: Next) -> Response {
    let mut call = Call::begin(request.uri().path());
    let response = next.run(request).await;
    // Only a response without a message has its status here.
    call.status = status(response.headers());
    response.map(|body| Body::new(Measured { body, call }))
}

/// Returns the name of the status in `headers`, which can also be trailers.
fn status(headers: &HeaderMap) -> Option<&'static str> {
    let code = headers.get("grpc-status")?.to_str().ok()?.parse::<usize>().ok()?;
    STATUS_NAMES.get(code).copied()
}

/// A call, which is recorded when this is dropped.
struct Call {
    service: &'static str,
    method: &'static str,
    /// Absent until the end of the response.
    status: Option<&'static str>,
    _timer: Timer,
}

impl Call {
    fn begin(path: &str) -> Self {
        // A client can call methods of any name, and each would add series.
        let (service, method) =
            codec::method(path).map_or(("unknown", "unknown"), |method| (&method.service, &method.name));
        let duration = metrics::histogram!(names::CALL_DURATION, "service" => service, "method" => method);
        Self {
            service,
            method,
            status: None,
            _timer: Timer::start(duration),
        }
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        // Without a status, the client has left before the end.
        let status = self.status.unwrap_or("CANCELLED");
        let labels = [("service", self.service), ("method", self.method), ("status", status)];
        metrics::counter!(names::CALLS, &labels).increment(1);
    }
}

/// The body of the response to a call.
struct Measured {
    body: Body,
    call: Call,
}

impl HttpBody for Measured {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        let frame = ready!(Pin::new(&mut self.body).poll_frame(cx));
        if let Some(Ok(frame)) = &frame
            && let Some(trailers) = frame.trailers_ref()
        {
            self.call.status = status(trailers);
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

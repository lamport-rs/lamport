//! Counts and times every call, and begins its span.
//!
//! A client can send any name for a context, and each would add series. So a name is shown from the first call on that
//! proves that the context exists, and `unknown` before.

use std::collections::HashSet;
use std::pin::Pin;
use std::sync::{Arc, PoisonError, RwLock};
use std::task::{Context, Poll, ready};

use axum::body::{Body, Bytes, HttpBody};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::Next;
use axum::response::Response;
use http_body::{Frame, SizeHint};
use lamport_telemetry::trace::CallSpan;
use lamport_telemetry::{Counted, names};
use metrics::SharedString;
use tokio::time::Instant;

use crate::proto::admin::contexts_service_server::SERVICE_NAME as CONTEXTS;
use crate::proto::events::events_service_server::SERVICE_NAME as EVENTS;
use crate::proto::snapshots::snapshots_service_server::SERVICE_NAME as SNAPSHOTS;
use crate::proto::subscriptions::subscriptions_service_server::SERVICE_NAME as SUBSCRIPTIONS;
use crate::{codec, request};

/// The label for everything that a client may have invented.
const UNKNOWN: &str = "unknown";

/// The RPCs whose calls can stay open for days. Their spans end with the first response.
const LONG: [&str; 4] = ["Handle", "Consume", "Follow", "Watch"];

/// The gRPC code of a call whose client has left before the end.
const CANCELLED: u8 = 1;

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

/// The names of the contexts that a call has found.
#[derive(Debug, Default)]
pub(crate) struct Found(RwLock<HashSet<Arc<str>>>);

impl Found {
    fn get(&self, context: &str) -> Option<Arc<str>> {
        let found = self.0.read().unwrap_or_else(PoisonError::into_inner);
        found.get(context).cloned()
    }

    fn add(&self, context: &str) -> Arc<str> {
        let context: Arc<str> = context.into();
        let mut found = self.0.write().unwrap_or_else(PoisonError::into_inner);
        found.insert(Arc::clone(&context));
        context
    }
}

/// Measures a call until its response has ended or the client has left.
pub(crate) async fn measure(State(found): State<Arc<Found>>, request: Request, next: Next) -> Response {
    let context = request.headers().get(request::CONTEXT);
    let context = context.and_then(|context| context.to_str().ok()).unwrap_or_default();
    let mut call = Call::begin(request.uri().path(), found.get(context));
    call.span = CallSpan::begin(call.service, call.method, context, request.headers());
    let to_find = (call.context.as_ref() == UNKNOWN && call.fails_without_context()).then(|| context.to_owned());
    let response = match &call.span {
        Some(span) => span.run(next.run(request)).await,
        None => next.run(request).await,
    };
    // Only a response without a message has its status here.
    call.status = status(response.headers());
    if let Some(context) = to_find
        && response.status() == StatusCode::OK
        && !response.headers().contains_key("grpc-status")
    {
        call.belongs_to(found.add(&context).into());
    }
    response.map(|body| Body::new(Measured { body, call }))
}

/// Returns the gRPC code in `headers`, which can also be trailers.
fn status(headers: &HeaderMap) -> Option<u8> {
    headers.get("grpc-status")?.to_str().ok()?.parse().ok()
}

/// A call, which is recorded when this is dropped.
struct Call {
    service: &'static str,
    method: &'static str,
    context: SharedString,
    /// Absent until the end of the response.
    status: Option<u8>,
    began: Instant,
    in_progress: Counted,
    /// Absent if the call is not traced.
    span: Option<CallSpan>,
}

impl Call {
    /// Begins the call of the method at `path`, in `context` if that is known to exist.
    fn begin(path: &str, context: Option<Arc<str>>) -> Self {
        // A client can call methods of any name, and each would add series.
        let (service, method) =
            codec::method(path).map_or((UNKNOWN, UNKNOWN), |method| (&method.service, &method.name));
        let context = match context {
            // These calls are about contexts, and belong to none.
            _ if service == CONTEXTS => "".into(),
            Some(context) => context.into(),
            None => UNKNOWN.into(),
        };
        Self {
            service,
            method,
            status: None,
            began: Instant::now(),
            in_progress: in_progress(service, method, &context),
            context,
            span: None,
        }
    }

    /// Whether a response proves that the context exists. A command or a query is answered without it: no handler.
    fn fails_without_context(&self) -> bool {
        [EVENTS, SNAPSHOTS, SUBSCRIPTIONS].contains(&self.service) || self.method == "Handle"
    }

    /// Counts the call under `context` from now on.
    fn belongs_to(&mut self, context: SharedString) {
        self.in_progress = in_progress(self.service, self.method, &context);
        self.context = context;
    }
}

fn in_progress(service: &'static str, method: &'static str, context: &SharedString) -> Counted {
    let labels = labels(service, method, context);
    Counted::new(metrics::gauge!(names::CALLS_IN_PROGRESS, &labels))
}

fn labels(service: &'static str, method: &'static str, context: &SharedString) -> [(&'static str, SharedString); 3] {
    [
        ("service", service.into()),
        ("method", method.into()),
        ("context", context.clone()),
    ]
}

impl Drop for Call {
    fn drop(&mut self) {
        let [service, method, context] = labels(self.service, self.method, &self.context);
        let code = self.status.unwrap_or(CANCELLED);
        if let Some(span) = &self.span {
            span.end(Some(code));
        }
        let status = STATUS_NAMES.get(usize::from(code)).copied().unwrap_or("UNKNOWN");
        let status = ("status", status.into());
        let duration = [service.clone(), method.clone(), context.clone()];
        metrics::histogram!(names::CALL_DURATION, &duration).record(self.began.elapsed());
        metrics::counter!(names::CALLS, &[service, method, context, status]).increment(1);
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
        let within = self.call.span.as_ref().map(CallSpan::enter);
        let frame = ready!(Pin::new(&mut self.body).poll_frame(cx));
        drop(within);
        if let Some(Ok(frame)) = &frame
            && let Some(trailers) = frame.trailers_ref()
        {
            self.call.status = status(trailers);
        }
        if LONG.contains(&self.call.method)
            && let Some(span) = self.call.span.take()
        {
            span.end(self.call.status);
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

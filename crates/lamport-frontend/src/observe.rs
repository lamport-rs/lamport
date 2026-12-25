//! Tracing and measuring of every gRPC call.

use std::sync::Arc;
use std::time::Instant;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::HeaderMap;
use axum::middleware::Next;
use axum::response::Response;
use lamport_telemetry::Extractor;
use tracing::Instrument as _;
use tracing::field::Empty;

/// Names of the gRPC status codes, indexed by code.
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

/// Returns the name of a gRPC status code, such as `CANCELLED`.
pub(crate) fn status_name(code: tonic::Code) -> &'static str {
    usize::try_from(i32::from(code))
        .ok()
        .and_then(|index| STATUS_NAMES.get(index))
        .copied()
        .unwrap_or("UNKNOWN")
}

/// Reads trace context from the headers of an incoming call.
struct Headers<'a>(&'a HeaderMap);

impl Extractor for Headers<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|value| value.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(axum::http::HeaderName::as_str).collect()
    }
}

/// How the calls of one frontend are observed.
#[derive(Clone)]
struct Observing {
    node: Arc<str>,
    context_key: &'static str,
    serves: fn(&str, &str) -> bool,
}

/// Traces and measures every gRPC call `router` answers, whichever frontend it belongs to.
///
/// The frontend names the context of a call in the metadata `context_key`, and `serves` says
/// whether it has a method (its second argument) of a service. Calls of any other method are
/// measured together: a caller may make up any number of names.
pub fn observed(router: Router, node: &str, context_key: &'static str, serves: fn(&str, &str) -> bool) -> Router {
    let observing = Observing {
        node: Arc::from(node),
        context_key,
        serves,
    };
    router.layer(axum::middleware::from_fn_with_state(observing, rpc))
}

/// Wraps a gRPC call in a span and records its outcome and how long it took to answer.
///
/// The span continues the caller's trace when the call carries trace context. For a call
/// that streams its reply, the status and duration are those of the start of the reply; a
/// failure later in the stream reaches the client in its trailers and is not seen here.
async fn rpc(State(observing): State<Observing>, request: Request, next: Next) -> Response {
    let path = request.uri().path().trim_start_matches('/').to_owned();
    let (service, method) = path.rsplit_once('/').unwrap_or(("", path.as_str()));
    let context = request
        .headers()
        .get(observing.context_key)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let span = tracing::info_span!(
        "rpc",
        otel.name = %path,
        otel.kind = "server",
        rpc.system = "grpc",
        rpc.service = service,
        rpc.method = method,
        rpc.grpc.status_code = Empty,
        lamport.context = context,
        lamport.node = &*observing.node,
    );
    lamport_telemetry::continue_trace(&span, &Headers(request.headers()));

    let started = Instant::now();
    let response = next.run(request).instrument(span.clone()).await;
    // A reply that fails before it starts carries its status in the headers; otherwise the
    // call has started successfully.
    let code = response
        .headers()
        .get("grpc-status")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    span.record("rpc.grpc.status_code", code);
    let status = STATUS_NAMES.get(code).copied().unwrap_or("UNKNOWN");
    let known = (observing.serves)(service, method).then_some((service, method));
    crate::metrics::rpc(&observing.node, known, status, started.elapsed());
    response
}

//! Traces: the spans of calls, and of the database operations and the time in queues within them.
//!
//! Every span belongs to a call, and a call without a span has none within it. So a server that exports no traces
//! creates no span, and neither does a call that isn't sampled.
//!
//! A span has names and numbers, and never the contents of a message.

use std::sync::OnceLock;

use http::HeaderMap;
use opentelemetry::propagation::{Extractor, TextMapPropagator as _};
use opentelemetry::trace::{FutureExt as _, Link, Span as _, SpanBuilder, SpanKind, Status, TraceContextExt as _};
use opentelemetry::trace::{Tracer as _, WithContext};
use opentelemetry::{Context, ContextGuard, KeyValue};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{SdkTracer, Span as SdkSpan};

/// What creates spans, once traces are exported.
static TRACER: OnceLock<SdkTracer> = OnceLock::new();

/// Creates spans with `tracer` from now on.
pub(crate) fn start(tracer: SdkTracer) {
    let _already_started = TRACER.set(tracer);
}

/// Reads the trace of the caller from the headers of a call.
struct Headers<'a>(&'a HeaderMap);

impl Extractor for Headers<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key)?.to_str().ok()
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(http::HeaderName::as_str).collect()
    }
}

/// The span of a call. It ends with [`CallSpan::end`], or when the last work in it is dropped.
#[derive(Debug, Clone)]
pub struct CallSpan(Context);

impl CallSpan {
    /// Begins the span of a call to `method` of `service`, in the trace that `headers` name.
    #[must_use]
    pub fn begin(service: &'static str, method: &'static str, context: &str, headers: &HeaderMap) -> Option<Self> {
        let tracer = TRACER.get()?;
        let caller = TraceContextPropagator::new().extract_with_context(&Context::new(), &Headers(headers));
        let mut attributes = vec![
            KeyValue::new("rpc.system", "grpc"),
            KeyValue::new("rpc.service", service),
            KeyValue::new("rpc.method", method),
        ];
        if !context.is_empty() {
            attributes.push(KeyValue::new("lamport.context", context.to_owned()));
        }
        let span = SpanBuilder::from_name(format!("{service}/{method}"))
            .with_kind(SpanKind::Server)
            .with_attributes(attributes);
        let span = tracer.build_with_context(span, &caller);
        span.is_recording().then(|| Self(caller.with_span(span)))
    }

    /// Runs `work` within the call.
    pub fn run<F: Future>(&self, work: F) -> WithContext<F> {
        work.with_context(self.0.clone())
    }

    /// Lets this thread work within the call, until the result is dropped.
    #[must_use]
    pub fn enter(&self) -> ContextGuard {
        self.0.clone().attach()
    }

    /// Ends the span, with the gRPC code of the call if it is known. Anything after the first end has no effect.
    pub fn end(&self, code: Option<u8>) {
        /// The codes that are failures of the server, and not of the request.
        const FAILURES: [u8; 6] = [2, 4, 12, 13, 14, 15];

        let span = self.0.span();
        if let Some(code) = code {
            span.set_attribute(KeyValue::new("rpc.grpc.status_code", i64::from(code)));
            if FAILURES.contains(&code) {
                span.set_status(Status::error(""));
            }
        }
        span.end();
    }
}

/// Runs `work`, which a task of its own will do, within the current call.
pub fn carry<F: Future>(work: F) -> WithContext<F> {
    work.with_current_context()
}

/// Adds an attribute to the span of the current call.
pub fn note(name: &'static str, value: &str) {
    if TRACER.get().is_some() {
        Context::map_current(|call| call.span().set_attribute(KeyValue::new(name, value.to_owned())));
    }
}

/// A span within a call, until this is dropped.
#[derive(Debug)]
pub struct Span(SdkSpan);

impl Span {
    /// Begins the span `kind.what` in the current call, if that has a span that has not ended.
    #[must_use]
    pub fn begin(kind: &'static str, what: &'static str) -> Option<Self> {
        let tracer = TRACER.get()?;
        Context::map_current(|call| {
            let span = || SpanBuilder::from_name(format!("{kind}.{what}"));
            call.span()
                .is_recording()
                .then(|| Self(tracer.build_with_context(span(), call)))
        })
    }
}

/// The span of something that waits, until it is done together with what waits in other calls.
#[derive(Debug)]
pub struct Waiting {
    call: Context,
    span: SdkSpan,
}

impl Waiting {
    /// Like [`Span::begin`].
    #[must_use]
    pub fn begin(kind: &'static str, what: &'static str) -> Option<Self> {
        let Span(span) = Span::begin(kind, what)?;
        Some(Self {
            call: Context::current(),
            span,
        })
    }

    /// Ends the spans of `waited`, and begins the span `kind.what` of what is now done for all of them.
    ///
    /// It belongs to the first call and is linked to the others, and their spans are linked to it.
    pub fn together(kind: &'static str, what: &'static str, waited: impl IntoIterator<Item = Self>) -> Option<Span> {
        let mut waited = waited.into_iter();
        let first = waited.next()?;
        let mut others: Vec<_> = waited.collect();
        let links = others.iter().map(|other| other.call.span().span_context().clone());
        let links = links.map(|call| Link::new(call, Vec::new(), 0)).collect();
        let span = SpanBuilder::from_name(format!("{kind}.{what}")).with_links(links);
        let span = TRACER.get()?.build_with_context(span, &first.call);
        for other in &mut others {
            other.span.add_link(span.span_context().clone(), Vec::new());
        }
        Some(Span(span))
    }
}

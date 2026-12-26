//! Telemetry for Lamport: metrics, traces, and logs.
//!
//! Code records metrics through the `metrics` facade and describes its work with `tracing`
//! spans and events. This crate decides where those go:
//!
//! - **Prometheus.** Metrics are always kept for scraping; [`prometheus`] renders them.
//! - **OpenTelemetry.** [`init`] exports metrics, traces, and logs over OTLP when an endpoint
//!   is configured through the standard environment variables (`OTEL_EXPORTER_OTLP_ENDPOINT`,
//!   `OTEL_EXPORTER_OTLP_PROTOCOL`, `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`, and the
//!   per-signal variants). Without an endpoint nothing is exported and nothing is paid for it.
//!
//! A process that never calls [`init`], such as a test, still gets the Prometheus recorder
//! on first use.

mod bridge;

use std::sync::OnceLock;
use std::time::Duration;

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use metrics_util::MetricKindMask;
use metrics_util::layers::FanoutBuilder;
use opentelemetry::KeyValue;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge;
use opentelemetry_otlp::{LogExporter, MetricExporter, SpanExporter};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::logs::SdkLoggerProvider;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing_subscriber::Layer as _;
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

pub use opentelemetry::propagation::Extractor;

/// Quantiles the Prometheus rendering reports for durations.
const QUANTILES: [f64; 3] = [0.5, 0.95, 0.99];

/// How long a gauge that is no longer updated stays in the Prometheus rendering.
///
/// Gauges about things that can be deleted, such as a context or a persistent stream, would
/// otherwise report their last value forever. Gauges about things that still exist are
/// refreshed at every scrape, so this only needs to outlast the gap between two scrapes.
const GAUGE_IDLE_TIMEOUT: Duration = Duration::from_secs(300);

/// Name under which the instruments and spans of this process are registered.
const INSTRUMENTATION_NAME: &str = "lamport";

/// Failure to set up telemetry.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// `LAMPORT_LOG_LEVEL` names no level.
    #[error("{LOG_LEVEL} is not trace, debug, info, warn, error, or off: {0}")]
    Level(String),
    /// An OTLP exporter could not be built from the environment's settings.
    #[error("cannot set up OpenTelemetry export: {0}")]
    Exporter(#[from] opentelemetry_otlp::ExporterBuildError),
    /// Another logger or tracing subscriber is already installed in this process.
    #[error("cannot install the tracing subscriber: {0}")]
    Subscriber(#[from] tracing_subscriber::util::TryInitError),
}

/// What identifies this process in the telemetry it emits.
#[derive(Debug, Clone)]
pub struct Identity {
    /// Service name reported when `OTEL_SERVICE_NAME` does not set one.
    pub service_name: &'static str,
    /// Name of this instance of the service, such as the node name.
    pub instance: String,
    /// Version of the service.
    pub version: &'static str,
}

/// Running telemetry. Call [`Telemetry::shutdown`] before the process exits to flush what
/// has not been exported yet.
#[derive(Debug)]
pub struct Telemetry {
    providers: Option<Providers>,
}

#[derive(Debug)]
struct Providers {
    meters: SdkMeterProvider,
    tracers: SdkTracerProvider,
    loggers: SdkLoggerProvider,
}

impl Telemetry {
    /// Returns whether metrics, traces, and logs are being exported over OTLP.
    #[must_use]
    pub fn exporting(&self) -> bool {
        self.providers.is_some()
    }

    /// Flushes and stops the exporters. Does nothing if export was not configured.
    pub fn shutdown(self) {
        if let Some(providers) = self.providers {
            // Each signal is flushed on a best-effort basis: the process is exiting, and a
            // collector that is gone must not keep it from doing so.
            let _traces = providers.tracers.shutdown();
            let _metrics = providers.meters.shutdown();
            let _logs = providers.loggers.shutdown();
        }
    }
}

/// Environment variable naming the most detailed level that is logged and traced.
const LOG_LEVEL: &str = "LAMPORT_LOG_LEVEL";

/// Parses a level name. The level is `info` without one.
///
/// The default matters under load: at `debug` the database client reports every statement,
/// and writing those lines costs more processor time than executing the statements.
fn level(name: Option<&str>) -> Result<LevelFilter, Error> {
    let name = name.unwrap_or_default().trim();
    match name.to_ascii_lowercase().as_str() {
        "trace" => Ok(LevelFilter::TRACE),
        "debug" => Ok(LevelFilter::DEBUG),
        "" | "info" => Ok(LevelFilter::INFO),
        "warn" => Ok(LevelFilter::WARN),
        "error" => Ok(LevelFilter::ERROR),
        "off" => Ok(LevelFilter::OFF),
        _ => Err(Error::Level(name.to_owned())),
    }
}

/// Returns whether the environment asks for OTLP export.
fn export_configured() -> bool {
    let set = |name: &str| std::env::var(name).is_ok_and(|value| !value.trim().is_empty());
    let disabled = std::env::var("OTEL_SDK_DISABLED").is_ok_and(|value| value.eq_ignore_ascii_case("true"));
    !disabled
        && [
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
            "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
            "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
        ]
        .iter()
        .any(|name| set(name))
}

/// Returns whether the environment selects OTLP over HTTP instead of gRPC, the default.
fn over_http() -> bool {
    std::env::var("OTEL_EXPORTER_OTLP_PROTOCOL").is_ok_and(|protocol| protocol.starts_with("http"))
}

/// Builds the exporters and providers for all three signals.
fn providers(identity: &Identity) -> Result<Providers, Error> {
    let resource = Resource::builder()
        .with_service_name(identity.service_name)
        .with_attribute(KeyValue::new("service.instance.id", identity.instance.clone()))
        .with_attribute(KeyValue::new("service.version", identity.version))
        .build();
    let (spans, metrics, logs) = if over_http() {
        (
            SpanExporter::builder().with_http().build()?,
            MetricExporter::builder().with_http().build()?,
            LogExporter::builder().with_http().build()?,
        )
    } else {
        (
            SpanExporter::builder().with_tonic().build()?,
            MetricExporter::builder().with_tonic().build()?,
            LogExporter::builder().with_tonic().build()?,
        )
    };
    Ok(Providers {
        meters: SdkMeterProvider::builder()
            .with_periodic_exporter(metrics)
            .with_resource(resource.clone())
            .build(),
        tracers: SdkTracerProvider::builder()
            .with_batch_exporter(spans)
            .with_resource(resource.clone())
            .build(),
        loggers: SdkLoggerProvider::builder()
            .with_batch_exporter(logs)
            .with_resource(resource)
            .build(),
    })
}

/// Builds the Prometheus recorder and remembers its handle.
fn prometheus_recorder() -> (metrics_exporter_prometheus::PrometheusRecorder, PrometheusHandle) {
    let builder = PrometheusBuilder::new().idle_timeout(MetricKindMask::GAUGE, Some(GAUGE_IDLE_TIMEOUT));
    let recorder = builder
        .set_quantiles(&QUANTILES)
        .unwrap_or_else(|_| PrometheusBuilder::new())
        .build_recorder();
    let handle = recorder.handle();
    (recorder, handle)
}

static PROMETHEUS: OnceLock<PrometheusHandle> = OnceLock::new();

/// Returns the handle that renders the recorded metrics in the Prometheus text format.
///
/// If [`init`] has not installed a recorder, this installs one that only keeps metrics for
/// Prometheus.
pub fn prometheus() -> &'static PrometheusHandle {
    PROMETHEUS.get_or_init(|| {
        let (recorder, handle) = prometheus_recorder();
        if metrics::set_global_recorder(recorder).is_err() {
            tracing::warn!(name: "telemetry.recorder.taken", "another metrics recorder is installed; metrics will be empty");
        }
        handle
    })
}

/// Sets up logging, the metrics recorder, and, if configured, OpenTelemetry export.
///
/// Must be called at most once, from within a Tokio runtime, before anything is recorded.
/// Log lines always go to standard error. When an OTLP endpoint is configured, log lines,
/// spans, and metrics are exported to it as well, and incoming trace context is honored.
/// Lines and spans more detailed than `LAMPORT_LOG_LEVEL` (`info` unless set) are dropped.
///
/// # Errors
///
/// Returns an error if `LAMPORT_LOG_LEVEL` names no level, the exporters cannot be built from the environment's settings or a
/// tracing subscriber is already installed.
pub fn init(identity: &Identity) -> Result<Telemetry, Error> {
    let console = tracing_subscriber::fmt::layer().with_writer(std::io::stderr);
    let level = level(std::env::var(LOG_LEVEL).ok().as_deref())?;
    let providers = if export_configured() {
        Some(providers(identity)?)
    } else {
        None
    };

    let (recorder, handle) = prometheus_recorder();
    let installed = match &providers {
        Some(providers) => {
            opentelemetry::global::set_meter_provider(providers.meters.clone());
            opentelemetry::global::set_tracer_provider(providers.tracers.clone());
            opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());
            let bridge = bridge::Recorder::new(&opentelemetry::global::meter(INSTRUMENTATION_NAME));
            metrics::set_global_recorder(
                FanoutBuilder::default()
                    .add_recorder(recorder)
                    .add_recorder(bridge)
                    .build(),
            )
            .is_ok()
        }
        None => metrics::set_global_recorder(recorder).is_ok(),
    };
    if installed {
        let _already_set = PROMETHEUS.set(handle);
    }

    match &providers {
        Some(providers) => {
            let tracer = providers.tracers.tracer(INSTRUMENTATION_NAME);
            // The exporters log through `tracing` themselves; exporting those lines would
            // make every export produce more to export.
            let own_noise = tracing_subscriber::filter::filter_fn(|metadata| {
                !metadata.target().starts_with("opentelemetry") && !metadata.target().starts_with("h2")
            });
            tracing_subscriber::registry()
                .with(level)
                .with(console)
                .with(tracing_opentelemetry::layer().with_tracer(tracer))
                .with(OpenTelemetryTracingBridge::new(&providers.loggers).with_filter(own_noise))
                .try_init()?;
        }
        None => console_only(level).try_init()?,
    }
    Ok(Telemetry { providers })
}

/// The subscriber when nothing is exported: log lines up to `level` to standard error.
///
/// No span is built, because nothing would take it. Otherwise the console would format the
/// fields of every span as the span begins, for the lines that might be written within it,
/// which costs a tenth of what a call costs. A line then names no span it was written in.
///
/// Spans are disabled by a filter of the whole subscriber, not of the console alone: the
/// state that filters of single layers keep goes wrong when an event is written while
/// another is being handled, as the exporters do.
fn console_only(level: LevelFilter) -> impl tracing::Subscriber + Send + Sync + 'static {
    #[allow(
        clippy::redundant_closure_for_method_calls,
        reason = "the method is not general enough over lifetimes to be a filter"
    )]
    let lines = tracing_subscriber::filter::filter_fn(|metadata| metadata.is_event());
    tracing_subscriber::registry()
        .with(level)
        .with(lines)
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::stderr))
}

/// Makes `span` a child of the trace named by the headers of an incoming call, if any.
///
/// Without OpenTelemetry export this does nothing.
pub fn continue_trace(span: &tracing::Span, carrier: &dyn Extractor) {
    use tracing_opentelemetry::OpenTelemetrySpanExt as _;

    let parent = opentelemetry::global::get_text_map_propagator(|propagator| propagator.extract(carrier));
    let _unsupported = span.set_parent(parent);
}

#[cfg(test)]
mod tests {
    use tracing_subscriber::filter::LevelFilter;

    use super::{console_only, level};

    #[test]
    fn without_export_spans_are_not_built() {
        tracing::subscriber::with_default(console_only(LevelFilter::INFO), || {
            assert!(tracing::info_span!("call").is_disabled());
            assert!(tracing::event_enabled!(tracing::Level::INFO));
            assert!(!tracing::event_enabled!(tracing::Level::DEBUG));
        });
    }

    #[test]
    fn the_level_is_info_unless_another_is_named() {
        for (name, meant) in [
            (None, LevelFilter::INFO),
            (Some(""), LevelFilter::INFO),
            (Some(" "), LevelFilter::INFO),
            (Some("info"), LevelFilter::INFO),
            (Some(" Debug "), LevelFilter::DEBUG),
            (Some("off"), LevelFilter::OFF),
        ] {
            assert_eq!(level(name).unwrap(), meant, "{name:?}");
        }
    }

    /// Without the level somebody asked for, they would look for lines that are not written.
    #[test]
    fn a_level_that_there_is_not_is_refused() {
        let refusal = level(Some("verbose")).unwrap_err().to_string();
        assert_eq!(
            refusal,
            "LAMPORT_LOG_LEVEL is not trace, debug, info, warn, error, or off: verbose"
        );
    }
}

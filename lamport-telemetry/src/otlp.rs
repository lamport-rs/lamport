//! Export of metrics and traces over OpenTelemetry, with OTLP over gRPC.

use std::path::PathBuf;
use std::time::Duration;
use std::{fmt, io};

use http::uri::Scheme;
use http::{HeaderMap, HeaderName, HeaderValue, Uri};
use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider as _;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::tonic_types::metadata::MetadataMap;
use opentelemetry_otlp::tonic_types::transport::{Certificate, ClientTlsConfig};
use opentelemetry_otlp::{MetricExporter, SpanExporter, WithExportConfig as _, WithTonicConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{Instrument, MeterProviderBuilder, SdkMeterProvider, Stream};
use opentelemetry_sdk::resource::EnvResourceDetector;
use opentelemetry_sdk::trace::{IdGenerator as _, RandomIdGenerator, SdkTracerProvider, TracerProviderBuilder};
use percent_encoding::percent_decode_str;

use crate::{collect_for, trace};

/// Number of series that a metric can have. In the SDK, further ones share one series. It reserves address space for
/// this many, in each metric.
const MAX_SERIES: usize = 10_000;

/// Number of links that a span can have: one for each append in a transaction. The SDK drops further ones.
const MAX_LINKS: u32 = 256;

/// The first line of a certificate in a file.
const PEM: &[u8] = b"-----BEGIN CERTIFICATE-----";

/// Time for the last export when the process ends.
const LAST_EXPORT: Duration = Duration::from_secs(1);

/// The name of this program, for the collector.
const SCOPE: &str = "lamport";

/// What is exported over OpenTelemetry, and where to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Otlp {
    /// Whether metrics are exported. False by default.
    pub metrics: bool,
    /// Whether traces are exported. False by default.
    pub traces: bool,
    /// The URL of the collector. With `https`, the connection uses TLS. `http://localhost:4317` by default.
    pub endpoint: String,
    /// What each request to the collector contains, such as a token. Empty by default.
    pub headers: Headers,
    /// A file with certificates of authorities to trust, beside those of the system.
    pub ca_file: Option<PathBuf>,
    /// The name of this server at the collector. `lamport` by default.
    pub service_name: String,
}

impl Default for Otlp {
    fn default() -> Self {
        Self {
            metrics: false,
            traces: false,
            endpoint: "http://localhost:4317".to_owned(),
            headers: Headers::default(),
            ca_file: None,
            service_name: "lamport".to_owned(),
        }
    }
}

/// Headers in the form `name=value,name=value`, with values that are percent-encoded. They can contain a secret.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Headers(pub String);

impl fmt::Debug for Headers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Headers(...)")
    }
}

impl Headers {
    fn parse(&self) -> Result<HeaderMap, Error> {
        let header = |text: &str| {
            let (name, value) = text.split_once('=')?;
            let value = percent_decode_str(value.trim()).decode_utf8().ok()?;
            let mut value = HeaderValue::from_str(&value).ok()?;
            value.set_sensitive(true);
            Some((name.trim().parse::<HeaderName>().ok()?, value))
        };
        let texts = self.0.split(',').filter(|text| !text.trim().is_empty());
        texts.map(header).collect::<Option<_>>().ok_or(Error::Headers)
    }
}

/// Why metrics or traces can't be exported.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The headers have another form.
    #[error("the headers for the OpenTelemetry collector must have the form `name=value,name=value`")]
    Headers,
    /// The file with the certificates can't be read, or has none.
    #[error("cannot read {}, the certificates for the OpenTelemetry collector", path.display())]
    Certificates {
        /// The path of the file.
        path: PathBuf,
        /// What is wrong with the file.
        source: io::Error,
    },
    /// The library refuses the endpoint or the environment.
    #[error("cannot export to the OpenTelemetry collector")]
    Exporter(#[from] opentelemetry_otlp::ExporterBuildError),
}

/// What exports in the background. [`Exporters::shutdown`] exports what is left.
#[derive(Debug, Default)]
pub struct Exporters {
    metrics: Option<SdkMeterProvider>,
    traces: Option<SdkTracerProvider>,
}

/// Exports from now on what `otlp` says, and collects metrics `for_prometheus` as well.
///
/// Call this at most once in a process, in the runtime of Tokio that the exporters use, and before
/// [`prometheus`](crate::prometheus). The library reads further variables from the environment, such as
/// `OTEL_TRACES_SAMPLER` and `OTEL_METRIC_EXPORT_INTERVAL`.
///
/// # Errors
///
/// Returns an error if a setting is wrong. A collector that is unreachable is no error.
pub fn export(otlp: &Otlp, for_prometheus: bool) -> Result<Exporters, Error> {
    if !otlp.metrics && !otlp.traces {
        return Ok(Exporters::default());
    }
    let metadata = MetadataMap::from_headers(otlp.headers.parse()?);
    let tls = tls(otlp)?;
    // Two servers with the same name would send the same series otherwise. The environment can have a better one.
    let instance = RandomIdGenerator::default().new_trace_id().to_string();
    let resource = Resource::builder()
        .with_attribute(KeyValue::new("service.instance.id", instance))
        .with_detector(Box::new(EnvResourceDetector::new()))
        .with_service_name(otlp.service_name.clone())
        .with_attribute(KeyValue::new("service.version", env!("CARGO_PKG_VERSION")))
        .build();
    let mut exporters = Exporters::default();
    if otlp.traces {
        let exporter = SpanExporter::builder().with_tonic().with_endpoint(&otlp.endpoint);
        let exporter = reach(exporter, &metadata, tls.as_ref()).build()?;
        let provider = tracers()
            .with_batch_exporter(exporter)
            .with_resource(resource.clone())
            .build();
        trace::start(provider.tracer(SCOPE));
        exporters.traces = Some(provider);
    }
    if otlp.metrics {
        let exporter = MetricExporter::builder().with_tonic().with_endpoint(&otlp.endpoint);
        let exporter = reach(exporter, &metadata, tls.as_ref()).build()?;
        let provider = meters()
            .with_periodic_exporter(exporter)
            .with_resource(resource)
            .build();
        collect_for(provider.meter(SCOPE), for_prometheus);
        exporters.metrics = Some(provider);
    }
    Ok(exporters)
}

fn reach<B: WithTonicConfig>(exporter: B, metadata: &MetadataMap, tls: Option<&ClientTlsConfig>) -> B {
    let exporter = exporter.with_metadata(metadata.clone());
    match tls {
        Some(tls) => exporter.with_tls_config(tls.clone()),
        None => exporter,
    }
}

/// Returns how a collector at an endpoint with `https` is verified.
fn tls(otlp: &Otlp) -> Result<Option<ClientTlsConfig>, Error> {
    let endpoint = otlp.endpoint.parse::<Uri>();
    if !endpoint.is_ok_and(|url| url.scheme() == Some(&Scheme::HTTPS)) {
        return Ok(None);
    }
    let tls = ClientTlsConfig::new().with_native_roots();
    let Some(path) = &otlp.ca_file else {
        return Ok(Some(tls));
    };
    let certificates = std::fs::read(path).and_then(|content| {
        // The library ignores any other content.
        let has_one = content.windows(PEM.len()).any(|part| part == PEM);
        has_one
            .then_some(content)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "it has no certificate in the format PEM"))
    });
    let certificates = certificates.map_err(|source| Error::Certificates {
        path: path.clone(),
        source,
    })?;
    Ok(Some(tls.ca_certificate(Certificate::from_pem(certificates))))
}

/// Begins a provider of tracers whose spans can have [`MAX_LINKS`].
fn tracers() -> TracerProviderBuilder {
    SdkTracerProvider::builder().with_max_links_per_span(MAX_LINKS)
}

/// Begins a provider of meters whose metrics can have [`MAX_SERIES`].
pub(crate) fn meters() -> MeterProviderBuilder {
    let more_series = |_: &Instrument| Stream::builder().with_cardinality_limit(MAX_SERIES).build().ok();
    SdkMeterProvider::builder().with_view(more_series)
}

impl Exporters {
    /// Exports what was recorded until now, and blocks the thread until that is done.
    pub fn flush(&self) {
        // The library logs why an export fails.
        let _traces = self.traces.as_ref().map(SdkTracerProvider::force_flush);
        let _metrics = self.metrics.as_ref().map(SdkMeterProvider::force_flush);
    }

    /// Exports what is left, for at most one second, and ends the exports.
    pub async fn shutdown(self) {
        let Self { metrics, traces } = self;
        // Each blocks a thread, and waits longer by itself. An error is in the log already.
        let traces = tokio::task::spawn_blocking(move || traces.map(|traces| traces.shutdown()));
        let metrics = tokio::task::spawn_blocking(move || metrics.map(|metrics| metrics.shutdown()));
        let _in_time = tokio::time::timeout(LAST_EXPORT, async { tokio::join!(traces, metrics) }).await;
    }
}

#[cfg(test)]
mod tests {
    use opentelemetry::trace::{Link, Span as _, Tracer as _, TracerProvider as _};
    use opentelemetry_sdk::trace::InMemorySpanExporter;

    use super::{Error, Headers, MAX_LINKS, Otlp, export, tracers};

    #[test]
    fn a_span_keeps_the_links_of_a_full_transaction() {
        let exporter = InMemorySpanExporter::default();
        let provider = tracers().with_simple_exporter(exporter.clone()).build();
        let tracer = provider.tracer("test");
        let other = tracer.start("other").span_context().clone();
        let links = (0..MAX_LINKS).map(|_| Link::new(other.clone(), Vec::new(), 0));
        let span = tracer.span_builder("full").with_links(links.collect());
        drop(span.start(&tracer));
        let spans = exporter.get_finished_spans().unwrap();
        let full = spans.iter().find(|span| span.name == "full").unwrap();
        assert_eq!(full.links.len(), usize::try_from(MAX_LINKS).unwrap());
    }

    #[test]
    fn headers_are_pairs_and_can_contain_encoded_characters() {
        let headers = |text: &str| Headers(text.to_owned()).parse();
        let parsed = headers(" authorization=Bearer%20a=b, x-tenant = one ,").unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed["authorization"], "Bearer a=b");
        assert_eq!(parsed["x-tenant"], "one");
        assert!(headers("").unwrap().is_empty(), "no headers");
        for wrong in ["hunter2", "=hunter2", "a b=hunter2", "a=hunter2%0A"] {
            let error = headers(wrong).unwrap_err();
            assert!(matches!(error, Error::Headers), "{wrong}");
            assert!(!error.to_string().contains("hunter2"), "{error}");
        }
        let otlp = Otlp {
            headers: Headers("a=hunter2".to_owned()),
            ..Otlp::default()
        };
        assert!(!format!("{otlp:?}").contains("hunter2"), "{otlp:?}");
    }

    #[test]
    fn certificates_that_are_missing_are_an_error_only_if_something_is_exported_with_tls() {
        let missing = |traces, endpoint: &str| Otlp {
            traces,
            endpoint: endpoint.to_owned(),
            ca_file: Some("/missing/ca.pem".into()),
            ..Otlp::default()
        };
        let error = export(&missing(true, "https://localhost:1"), false).unwrap_err();
        assert!(error.to_string().starts_with("cannot read /missing/ca.pem"), "{error}");
        let error = export(&missing(true, "HTTPS://localhost:1"), false).unwrap_err();
        assert!(matches!(error, Error::Certificates { .. }), "{error}");
        export(&missing(false, "https://localhost:1"), false).unwrap();
    }

    /// The library would ignore the file, and the connection would fail at each export.
    #[test]
    fn a_file_without_a_certificate_is_an_error() {
        let path = std::env::temp_dir().join(format!("lamport-no-certificate-{}", std::process::id()));
        // Files with certificates can have comments in any encoding.
        std::fs::write(&path, b"hunter2 \xe9").unwrap();
        let otlp = Otlp {
            traces: true,
            endpoint: "https://localhost:1".to_owned(),
            ca_file: Some(path.clone()),
            ..Otlp::default()
        };
        let error = export(&otlp, false).unwrap_err();
        std::fs::remove_file(&path).unwrap();
        let cause = std::error::Error::source(&error).unwrap().to_string();
        assert_eq!(cause, "it has no certificate in the format PEM");
    }
}

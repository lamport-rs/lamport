//! An OpenTelemetry Collector in a container.

use std::path::{Path, PathBuf};

use testcontainers_modules::testcontainers::core::{IntoContainerPort as _, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner as _;
use testcontainers_modules::testcontainers::{ContainerAsync, GenericImage, ImageExt as _};

use crate::{Authority, Folder, free_port};

/// The file with the certificate of the authority.
const AUTHORITY: &str = "ca.pem";

/// Accepts OTLP over gRPC with and without TLS, and prints what it receives.
const CONFIG: &str = "
receivers:
  otlp/plain:
    protocols: { grpc: { endpoint: 0.0.0.0:4317 } }
  otlp/tls:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4318
        tls: { cert_file: /etc/otelcol/collector.pem, key_file: /etc/otelcol/collector.key }
exporters:
  debug: { verbosity: detailed }
service:
  pipelines:
    traces: { receivers: [otlp/plain, otlp/tls], exporters: [debug] }
    metrics: { receivers: [otlp/plain, otlp/tls], exporters: [debug] }
";

/// A collector in a container of its own, which is removed when this is dropped.
#[derive(Debug)]
pub struct Collector {
    container: ContainerAsync<GenericImage>,
    port: u16,
    tls_port: u16,
    authority: PathBuf,
    _folder: Folder,
}

impl Collector {
    /// Starts a collector whose certificate is for `localhost`, from an authority that nobody trusts.
    ///
    /// # Panics
    ///
    /// Panics if Docker can't start the container, or the file of the authority can't be written.
    pub async fn start() -> Self {
        let issuer = Authority::new();
        let certificate = issuer.issue("localhost");
        let folder = Folder::new();
        folder.write(AUTHORITY, issuer.pem());

        let (port, tls_port) = (free_port(), free_port());
        let container = GenericImage::new("otel/opentelemetry-collector", "0.115.1")
            .with_wait_for(WaitFor::message_on_stderr("Everything is ready"))
            .with_mapped_port(port, 4317.tcp())
            .with_mapped_port(tls_port, 4318.tcp())
            .with_copy_to("/etc/otelcol/config.yaml", CONFIG.as_bytes().to_vec())
            .with_copy_to("/etc/otelcol/collector.pem", certificate.certificate.into_bytes())
            .with_copy_to("/etc/otelcol/collector.key", certificate.key.into_bytes())
            .start()
            .await
            .expect("the collector starts");
        Self {
            container,
            port,
            tls_port,
            authority: folder.path(AUTHORITY),
            _folder: folder,
        }
    }

    /// The URL for connections without TLS.
    #[must_use]
    pub fn url(&self) -> String {
        format!("http://localhost:{}", self.port)
    }

    /// The URL for connections with TLS.
    #[must_use]
    pub fn tls_url(&self) -> String {
        format!("https://localhost:{}", self.tls_port)
    }

    /// The certificate of the authority, as PEM.
    #[must_use]
    pub fn authority(&self) -> &Path {
        &self.authority
    }

    /// Everything that the collector has received, as text.
    ///
    /// # Panics
    ///
    /// Panics if Docker doesn't return the output.
    pub async fn received(&self) -> String {
        let output = self.container.stderr_to_vec().await.expect("there is an output");
        String::from_utf8_lossy(&output).into_owned()
    }
}

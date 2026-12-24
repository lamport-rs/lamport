//! OpenTelemetry export, end to end: the server binary sends metrics, traces, and logs to a
//! collector over OTLP.
//!
//! This is the one integration test outside the `tests/` crate at the repository root: it
//! runs the `lamport` binary, which Cargo only hands to the tests of the crate that builds it.

use lamport_tests as common;

use std::process::{Child, Command, Stdio};
use std::time::Duration;

use common::event;
use lamport_frontend::metrics as metric;
use lamport_frontend::proto::compat::CONTEXT_METADATA_KEY;
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, GenericImage, ImageExt};
use tonic::Request;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;

/// A collector that accepts OTLP over gRPC and prints everything it receives.
const COLLECTOR_CONFIG: &str = "
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
exporters:
  debug:
    verbosity: detailed
service:
  pipelines:
    traces: { receivers: [otlp], exporters: [debug] }
    metrics: { receivers: [otlp], exporters: [debug] }
    logs: { receivers: [otlp], exporters: [debug] }
";

/// Trace the test's call belongs to, which the server's span must join.
const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

/// Stops the server process when the test ends, however it ends.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ignored = self.0.kill();
        let _ignored = self.0.wait();
    }
}

// Asked for on every address, as the server listens: a port taken on one address alone
// could be one the container runtime maps for a container.
fn free_port() -> u16 {
    std::net::TcpListener::bind("0.0.0.0:0")
        .expect("a port is free")
        .local_addr()
        .expect("the port is known")
        .port()
}

async fn collected(collector: &ContainerAsync<GenericImage>) -> String {
    let mut output = collector.stderr_to_vec().await.unwrap_or_default();
    output.extend(collector.stdout_to_vec().await.unwrap_or_default());
    String::from_utf8_lossy(&output).into_owned()
}

#[tokio::test]
async fn the_server_exports_metrics_traces_and_logs_over_otlp() {
    lamport_server::security::tls::install_default_provider();
    let postgres = Postgres::default()
        .with_tag("18.7")
        .start()
        .await
        .expect("PostgreSQL starts");
    let database = lamport_tests::mapped_address(&postgres, 5432).await;
    let collector = GenericImage::new("otel/opentelemetry-collector", "0.115.1")
        .with_exposed_port(4317.tcp())
        .with_wait_for(WaitFor::message_on_stderr("Everything is ready"))
        .with_copy_to("/etc/otelcol/config.yaml", COLLECTOR_CONFIG.as_bytes().to_vec())
        .start()
        .await
        .expect("the collector starts");
    let collector_address = lamport_tests::mapped_address(&collector, 4317).await;

    let (grpc_port, http_port, metrics_port) = (free_port(), free_port(), free_port());
    let _server = Server(
        Command::new(env!("CARGO_BIN_EXE_lamport"))
            .env(
                "LAMPORT_DATABASE_URL",
                format!("postgres://postgres:postgres@{database}/postgres"),
            )
            .env("LAMPORT_GRPC_PORT", grpc_port.to_string())
            .env("LAMPORT_HTTP_PORT", http_port.to_string())
            .env("LAMPORT_METRICS_PORT", metrics_port.to_string())
            .env("LAMPORT_NODE_NAME", "exporting-node")
            .env("OTEL_EXPORTER_OTLP_ENDPOINT", format!("http://{collector_address}"))
            .env("OTEL_METRIC_EXPORT_INTERVAL", "500")
            .env("OTEL_BSP_SCHEDULE_DELAY", "200")
            .env("OTEL_BLRP_SCHEDULE_DELAY", "200")
            .stderr(Stdio::null())
            .spawn()
            .expect("the server binary starts"),
    );

    let http = reqwest::Client::new();
    let base = format!("http://127.0.0.1:{http_port}");
    for _ in 0..100 {
        if http.get(format!("{base}/health")).send().await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let created = http
        .post(format!("{base}/api/v1/contexts"))
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await;
    assert_eq!(created.expect("the server is up").status(), 201);

    let channel = Channel::from_shared(format!("http://127.0.0.1:{grpc_port}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut store = EventStoreClient::with_interceptor(channel, |mut request: Request<()>| {
        request
            .metadata_mut()
            .insert(CONTEXT_METADATA_KEY, MetadataValue::from_static("orders"));
        let parent = format!("00-{TRACE_ID}-00f067aa0ba902b7-01");
        request
            .metadata_mut()
            .insert("traceparent", parent.parse().expect("valid header value"));
        Ok(request)
    });
    store
        .append_event(tokio_stream::iter(vec![event("a", 1), event("b", 2)]))
        .await
        .expect("the append succeeds");

    let wanted = [
        ("the call's span, in the caller's trace", TRACE_ID),
        ("the span's name", "EventStore/AppendEvent"),
        ("the storage span under it", "store.append_tagged_events"),
        ("the node as the service instance", "exporting-node"),
        (
            "a metric of an operation",
            metric::APPEND.count.expect("appends are counted"),
        ),
        ("a metric of lamport's own", "lamport_rpc_server_calls_total"),
        ("a log line", "serving gRPC on"),
    ];
    let mut output = String::new();
    for _ in 0..100 {
        output = collected(&collector).await;
        if wanted.iter().all(|(_, text)| output.contains(text)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    for (what, text) in wanted {
        assert!(output.contains(text), "the collector did not receive {what} ({text:?})");
    }
}

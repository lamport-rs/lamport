//! What the `lamport` command prints and exports, and how it exits.

use std::io::{BufRead as _, BufReader, Read, Write as _};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::Duration;

use lamport_frontend::proto::admin::contexts_service_client::ContextsServiceClient;
use lamport_frontend::proto::admin::{CreateContextRequest, DeleteContextRequest};
use lamport_frontend::proto::common::Value;
use lamport_frontend::proto::common::value::Kind;
use lamport_frontend::proto::events::events_service_client::EventsServiceClient;
use lamport_frontend::proto::events::{AppendRequest, Event, Tag};
use lamport_frontend::proto::subscriptions::order::By;
use lamport_frontend::proto::subscriptions::subscriptions_service_client::SubscriptionsServiceClient;
use lamport_frontend::proto::subscriptions::{
    ChangeRequest, CreateRequest, DeleteRequest, ListRequest, Order, PauseRequest, ResetRequest, ResumeRequest,
};
use lamport_testing::{Authority, Collector, Folder, PASSWORD, Postgres, free_port};
use tokio::time::Instant;
use tonic::Request;
use tonic::transport::Endpoint;

fn lamport(arguments: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_lamport"));
    command.args(arguments);
    // A free port or a file from the shell would start a server that never ends.
    for (name, _) in std::env::vars_os() {
        let name_of = name.to_string_lossy();
        if name_of.starts_with("LAMPORT_") || name_of.starts_with("OTEL_") {
            command.env_remove(name);
        }
    }
    // The servers of several tests run at once.
    command.env("LAMPORT_METRICS_PORT", free_port().to_string());
    command
}

fn output(command: &mut Command) -> (Output, String) {
    let output = command.output().expect("the command runs");
    let errors = String::from_utf8_lossy(&output.stderr).into_owned();
    (output, errors)
}

#[test]
fn prints_its_version() {
    let (output, _) = output(&mut lamport(&["--version"]));
    assert!(output.status.success(), "exits with success");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("lamport {}\n", lamport_server::VERSION)
    );
}

#[test]
fn allocates_memory_with_mimalloc() {
    // The allocator reports itself if it is asked to.
    let (_, errors) = output(lamport(&["--version"]).env("MIMALLOC_VERBOSE", "1"));
    assert!(errors.contains("mimalloc"), "{errors}");
}

#[test]
fn refuses_to_run_with_an_unknown_argument() {
    for arguments in [
        &["start"][..],
        &["--config-file"],
        &["--config-file="],
        &["--config-file", ""],
        &["--config-file", "a.yaml", "b.yaml"],
        &["config"],
        &["config", "check"],
        &["config", "check", "a.yaml", "b.yaml"],
        &["config", "template", "a.yaml"],
        &["schema"],
        &["schema", "update", "a.yaml"],
        &["--db-file", "dev.db"],
        &["--config-file", "a.yaml", "start-dev"],
        &["start-dev", "--db-file"],
        &["start-dev", "--db-file="],
        &["start-dev", "--db-file", "a.db", "--db-file", "b.db"],
        &["start-dev", "more"],
    ] {
        let (output, errors) = output(&mut lamport(arguments));
        assert_eq!(output.status.code(), Some(2), "{arguments:?}");
        assert!(errors.contains("--help"), "{arguments:?}: {errors}");
    }
}

#[test]
fn describes_each_command() {
    for (command, described) in [
        (&[][..], "--config-file <FILE>"),
        (&["start-dev"], "--db-file <FILE>"),
        (&["config"], "template"),
        (&["config", "check"], "<FILE>"),
        (&["config", "template"], "every setting"),
        (&["schema"], "update"),
        (&["schema", "update"], "--config-file <FILE>"),
        (&["schema", "version"], "--config-file <FILE>"),
    ] {
        let (output, errors) = output(&mut lamport(&[command, &["--help"]].concat()));
        assert!(output.status.success(), "{command:?}: {errors}");
        let help = String::from_utf8(output.stdout).unwrap();
        assert!(help.contains(described), "{command:?}: {help}");
    }
}

#[test]
fn does_not_start_with_an_invalid_setting() {
    let (output, errors) = output(lamport(&["start-dev"]).env("LAMPORT_SHUTDOWN_DRAIN_MS", "ten"));
    assert_eq!(output.status.code(), Some(1));
    assert!(
        errors.contains("LAMPORT_SHUTDOWN_DRAIN_MS must be a whole number"),
        "{errors}"
    );
}

#[test]
fn does_not_start_on_a_port_that_is_in_use() {
    let taken = TcpListener::bind("0.0.0.0:0").unwrap();
    let port = taken.local_addr().unwrap().port().to_string();
    let (output, errors) = output(lamport(&["start-dev"]).env("LAMPORT_GRPC_PORT", &port));
    assert_eq!(output.status.code(), Some(1));
    assert!(
        errors.contains(&format!("cannot listen on 0.0.0.0:{port}: ")),
        "{errors}"
    );
}

/// Writes a configuration file for the test `name`.
fn file(name: &str, text: &str) -> String {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}.yaml"));
    std::fs::write(&path, text).unwrap();
    path.into_os_string().into_string().unwrap()
}

/// Every port is in use, so the message shows which one the server read.
#[test]
fn starts_with_the_file_that_it_is_given_and_a_variable_overrides_it() {
    let taken = [(); 3].map(|()| TcpListener::bind("0.0.0.0:0").unwrap());
    let [first, second, third] = taken.each_ref().map(|taken| taken.local_addr().unwrap().port());
    let one = file("one", &format!("listen:\n  grpc_port: {first}\n"));
    let two = file("two", &format!("listen:\n  grpc_port: {second}\n"));
    let third = third.to_string();
    let with_equals = format!("--config-file={one}");
    let option = ["--config-file", &one];
    let as_option = [("LAMPORT_CONFIG_FILE", two.as_str())];
    let as_port = [("LAMPORT_GRPC_PORT", third.as_str())];
    let empty = [("LAMPORT_CONFIG_FILE", ""), as_port[0]];
    for (arguments, variables, port) in [
        (&option[..], &[][..], first.to_string()),
        (&[&with_equals], &[], first.to_string()),
        (&[], &as_option, second.to_string()),
        (&option, &as_option, first.to_string()),
        (&option, &as_port, third.clone()),
        (&[], &empty, third.clone()),
    ] {
        let arguments = [&["start-dev"], arguments].concat();
        let (output, errors) = output(lamport(&arguments).envs(variables.iter().copied()));
        assert_eq!(output.status.code(), Some(1));
        let expected = format!("cannot listen on 0.0.0.0:{port}: ");
        assert!(errors.contains(&expected), "{arguments:?} {variables:?}: {errors}");
    }
}

#[test]
fn does_not_start_with_a_file_that_is_wrong_or_missing() {
    let wrong = file("wrong", "limits:\n  connections: 0\n");
    let (output_of_wrong, errors) = output(&mut lamport(&["--config-file", &wrong]));
    assert_eq!(output_of_wrong.status.code(), Some(1));
    assert!(
        errors.contains("wrong.yaml: limits.connections must be a whole number"),
        "{errors}"
    );
    let (output_of_missing, errors) = output(&mut lamport(&["--config-file", "missing.yaml"]));
    assert_eq!(output_of_missing.status.code(), Some(1));
    assert!(errors.contains("cannot read missing.yaml: "), "{errors}");
}

#[test]
fn checks_a_file_without_a_start() {
    let right = file("right", "limits:\n  connections: 5\n");
    let wrong = file("unknown", "limits:\n  conections: 5\n");
    // Only the argument counts.
    let (output_of_right, errors) = output(lamport(&["config", "check", &right]).env("LAMPORT_CONFIG_FILE", &wrong));
    assert_eq!(output_of_right.status.code(), Some(0), "{errors}");
    assert_eq!(
        String::from_utf8_lossy(&output_of_right.stdout),
        "the settings are valid\nonly `lamport start-dev` can use them, because database.address is missing\n"
    );
    let named = file("named", "database:\n  address: db\n");
    let (output_of_named, errors) = output(&mut lamport(&["config", "check", &named]));
    assert_eq!(output_of_named.status.code(), Some(0), "{errors}");
    assert_eq!(
        String::from_utf8_lossy(&output_of_named.stdout),
        "the settings are valid\n"
    );

    let (output_of_wrong, errors) = output(&mut lamport(&["config", "check", &wrong]));
    assert_eq!(output_of_wrong.status.code(), Some(1));
    assert!(errors.contains("`conections` at line 2"), "{errors}");

    let (output_of_variable, errors) =
        output(lamport(&["config", "check", &right]).env("LAMPORT_LIMIT_CONNECTIONS", "0"));
    assert_eq!(output_of_variable.status.code(), Some(1));
    assert!(
        errors.contains("LAMPORT_LIMIT_CONNECTIONS must be a whole number"),
        "{errors}"
    );
}

#[test]
fn prints_a_template_that_can_be_used() {
    let (output_of_template, _) = output(&mut lamport(&["config", "template"]));
    assert!(output_of_template.status.success(), "exits with success");
    let text = String::from_utf8(output_of_template.stdout).unwrap();
    assert!(text.contains("#  grpc_port: 19780\n"), "{text}");
    let (output_of_check, errors) = output(&mut lamport(&["config", "check", &file("template", &text)]));
    assert_eq!(output_of_check.status.code(), Some(0), "{errors}");
}

#[test]
fn does_not_start_without_a_database() {
    let (output_without, errors) = output(&mut lamport(&[]));
    assert_eq!(output_without.status.code(), Some(1));
    assert!(errors.contains("LAMPORT_DATABASE_ADDRESS is required"), "{errors}");

    // The folder of a Unix socket.
    let (output_with_wrong, errors) = output(lamport(&[]).env("LAMPORT_DATABASE_ADDRESS", "/missing"));
    assert_eq!(output_with_wrong.status.code(), Some(1));
    assert!(errors.contains("cannot open the database: "), "{errors}");
    assert_eq!(
        errors.matches("(os error").count(),
        1,
        "the cause is there once: {errors}"
    );

    let url = "postgres://lamport:hunter2@db/lamport";
    let (output_with_url, errors) = output(lamport(&[]).env("LAMPORT_DATABASE_ADDRESS", url));
    assert_eq!(output_with_url.status.code(), Some(1));
    assert!(errors.contains("database.address must be a host"), "{errors}");
    assert!(!errors.contains("hunter2"), "{errors}");
}

#[test]
fn does_not_start_if_the_password_command_fails() {
    let text = "database:\n  address: db\n  password_command:\n    command: /missing/program\n    args: [hunter2]\n";
    let (output, errors) = output(&mut lamport(&["--config-file", &file("command", text)]));
    assert_eq!(output.status.code(), Some(1));
    let expected = "cannot open the database: the password command /missing/program cannot run: ";
    assert!(errors.contains(expected), "{errors}");
    assert!(!errors.contains("hunter2"), "{errors}");
}

/// Runs the command with the settings of `postgres`.
fn on(postgres: &Postgres, arguments: &[&str]) -> Command {
    let mut command = lamport(arguments);
    command
        .env("LAMPORT_DATABASE_ADDRESS", format!("127.0.0.1:{}", postgres.port()))
        .env("LAMPORT_DATABASE_PASSWORD", PASSWORD);
    command
}

fn create_schema(postgres: &Postgres) {
    let (output, errors) = output(&mut on(postgres, &["schema", "update"]));
    assert!(output.status.success(), "{errors}");
}

#[cfg(unix)]
#[tokio::test]
async fn postgres_a_server_starts_once_a_command_has_created_the_schema() {
    let postgres = Postgres::start().await;
    for arguments in [&["schema", "version"][..], &[]] {
        let (output, errors) = output(&mut on(&postgres, arguments));
        assert_eq!(output.status.code(), Some(1), "{arguments:?}");
        assert!(output.stdout.is_empty(), "{arguments:?}");
        assert!(errors.contains("has no schema"), "{errors}");
        assert!(errors.contains("`lamport schema update`"), "{errors}");
    }

    for arguments in [["schema", "update"], ["schema", "update"], ["schema", "version"]] {
        let (output, errors) = output(&mut on(&postgres, &arguments));
        assert_eq!(output.status.code(), Some(0), "{errors}");
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            "the schema has version 1, and version 1 is required\n"
        );
    }
    let mut server = Process::start(on(&postgres, &[]).env("LAMPORT_GRPC_PORT", free_port().to_string()));
    server.logs("the server accepts connections");
    server.stop("TERM");
}

#[test]
fn a_schema_command_needs_a_database() {
    for command in ["update", "version"] {
        let (output_without, errors) = output(&mut lamport(&["schema", command]));
        assert_eq!(output_without.status.code(), Some(1));
        assert!(errors.contains("LAMPORT_DATABASE_ADDRESS is required"), "{errors}");

        // The folder of a Unix socket.
        let missing = file("no_database", "database:\n  address: /missing\n");
        let (output_of_missing, errors) = output(&mut lamport(&["schema", command, "--config-file", &missing]));
        assert_eq!(output_of_missing.status.code(), Some(1));
        assert!(errors.contains("(os error"), "{errors}");
    }
}

/// A process with a server, which is killed at the end of the test.
#[cfg(unix)]
struct Process {
    child: Child,
    log: BufReader<Box<dyn Read>>,
}

#[cfg(unix)]
impl Process {
    fn start(command: &mut Command) -> Self {
        let mut child = command.stderr(Stdio::piped()).spawn().unwrap();
        let log: Box<dyn Read> = Box::new(child.stderr.take().unwrap());
        let log = BufReader::new(log);
        Self { child, log }
    }

    /// Starts a server that logs into the file at `path`.
    fn start_with_log_in(command: &mut Command, path: &Path) -> Self {
        let child = command.stderr(std::fs::File::create(path).unwrap()).spawn().unwrap();
        let log = BufReader::new(Box::new(std::io::empty()) as Box<dyn Read>);
        Self { child, log }
    }

    /// Returns the log up to the line that contains `text`.
    fn logs(&mut self, text: &str) -> String {
        let mut read = String::new();
        while !read.contains(text) {
            assert_ne!(self.log.read_line(&mut read).unwrap(), 0, "the server ended: {read}");
        }
        read
    }

    /// Sends `signal`, and returns the rest of the log once the server has ended with success.
    fn stop(mut self, signal: &str) -> String {
        let id = self.child.id().to_string();
        let sent = Command::new("kill").args(["-s", signal, &id]).status().unwrap();
        assert!(sent.success(), "the signal is sent");
        assert!(self.child.wait().unwrap().success(), "{signal}");
        let mut end = String::new();
        self.log.read_to_string(&mut end).unwrap();
        end
    }
}

#[cfg(unix)]
impl Drop for Process {
    fn drop(&mut self) {
        // Fails if the server has ended, which most tests wait for.
        let _ended = self.child.kill();
        let _status = self.child.wait();
    }
}

#[cfg(unix)]
#[test]
fn serves_until_it_is_asked_to_stop() {
    for signal in ["TERM", "INT"] {
        let (port, metrics_port) = (free_port(), free_port());
        let mut server = Process::start(
            lamport(&["start-dev"])
                .env("LAMPORT_GRPC_PORT", port.to_string())
                .env("LAMPORT_METRICS_PORT", metrics_port.to_string()),
        );
        let start = server.logs("access is open");
        assert!(start.contains("this is a development server"), "{start}");
        assert!(start.contains(&format!("0.0.0.0:{port}")), "{start}");
        assert!(!start.contains('\u{1b}'), "colors outside a terminal: {start:?}");
        assert!(start.contains(&format!("0.0.0.0:{metrics_port}")), "{start}");
        std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        std::net::TcpStream::connect(("127.0.0.1", metrics_port)).unwrap();

        let end = server.stop(signal);
        assert!(end.contains("the server has shut down"), "{end}");
    }
}

/// A server waits up to 30 seconds for its database.
#[cfg(unix)]
#[test]
fn stops_while_it_waits_for_the_database() {
    // Accepts connections, and never answers.
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = silent.local_addr().unwrap().port();
    let address = format!("127.0.0.1:{port}");
    let mut server = Process::start(lamport(&[]).env("LAMPORT_DATABASE_ADDRESS", address));
    let start = server.logs("opening the database");
    assert!(start.contains(&format!("port={port}")), "{start}");
    let _connection = silent.accept().unwrap();

    let asked = Instant::now();
    let end = server.stop("TERM");
    assert!(end.contains("before it had started"), "{end}");
    assert!(asked.elapsed() < Duration::from_secs(5), "{:?}", asked.elapsed());
}

/// The lookup of the database's name blocks a thread for as long as the resolver takes. So do the files in this
/// test, pipes that nobody writes to.
#[cfg(unix)]
#[test]
fn stops_while_its_start_blocks_a_thread() {
    let folder = Folder::new();
    for (setting, other, value) in [
        (
            "LAMPORT_DATABASE_TLS_CA_FILE",
            "LAMPORT_DATABASE_TLS_MODE",
            "verify-full",
        ),
        ("LAMPORT_GRPC_TLS_CERT_FILE", "LAMPORT_GRPC_TLS_KEY_FILE", "server.key"),
    ] {
        let pipe = folder.path(setting);
        assert!(Command::new("mkfifo").arg(&pipe).status().unwrap().success());
        let server = Process::start(
            lamport(&[])
                .env("LAMPORT_DATABASE_ADDRESS", "localhost")
                .env(setting, &pipe)
                .env(other, value),
        );
        // Returns when the other end is open.
        let _silent = std::fs::File::options().write(true).open(&pipe).unwrap();

        let end = server.stop("TERM");
        assert!(end.contains("before it had started"), "{setting}: {end}");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn postgres_accepts_the_password_of_the_settings_and_of_a_command() {
    let postgres = Postgres::start().await;
    create_schema(&postgres);
    let printed = file("password", &format!("{PASSWORD}\n"));
    let command = format!("database:\n  password_command:\n    command: cat\n    args: ['{printed}']\n");
    let command = file("with_command", &command);
    for (arguments, variables) in [
        (&[][..], &[("LAMPORT_DATABASE_PASSWORD", PASSWORD)][..]),
        (&["--config-file", &command], &[]),
    ] {
        let mut server = Process::start(
            lamport(arguments)
                .envs(variables.iter().copied())
                .env("LAMPORT_DATABASE_ADDRESS", format!("127.0.0.1:{}", postgres.port()))
                .env("LAMPORT_GRPC_PORT", free_port().to_string()),
        );
        let start = server.logs("the server accepts connections");
        assert!(!start.contains(PASSWORD), "{start}");
        let end = server.stop("TERM");
        assert!(end.contains("the server has shut down"), "{end}");
    }

    let (output, errors) = output(
        lamport(&[])
            .env("LAMPORT_DATABASE_PASSWORD", "hunter2")
            .env("LAMPORT_DATABASE_ADDRESS", format!("127.0.0.1:{}", postgres.port())),
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(errors.contains("password authentication failed"), "{errors}");
    assert!(!errors.contains("hunter2"), "{errors}");
}

/// Each part of the metrics or the spans that `collector` received from `service`.
#[cfg(unix)]
fn exported<'r>(received: &'r str, kind: &str, service: &str) -> Vec<&'r str> {
    let marker = format!("{kind} #0\n");
    let parts = received.split(&marker).skip(1);
    // Each part is followed by a line of the log of the collector.
    let parts = parts.map(|part| part.split("\tinfo\t").next().unwrap_or_default());
    let service = format!("service.name: Str({service})");
    parts.filter(|part| part.contains(&service)).collect()
}

/// The collector receives everything when the server ends, long before the next export would be due.
#[cfg(unix)]
#[tokio::test]
async fn a_collector_receives_the_metrics_and_traces_that_are_turned_on() {
    const SPANS: &str = "ResourceSpans";
    const METRICS: &str = "ResourceMetrics";
    const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

    let collector = Collector::start().await;
    let (url, tls_url) = (collector.url(), collector.tls_url());
    let authority = collector.authority().to_str().unwrap();
    for (service, variables) in [
        (
            "both",
            &[("LAMPORT_OTLP_METRICS", "true"), ("LAMPORT_OTLP_TRACES", "true")][..],
        ),
        (
            "metrics",
            &[
                ("LAMPORT_OTLP_METRICS", "true"),
                ("LAMPORT_PROMETHEUS", "false"),
                ("OTEL_EXPORTER_OTLP_ENDPOINT", &tls_url),
                ("OTEL_EXPORTER_OTLP_CERTIFICATE", authority),
                (
                    "OTEL_RESOURCE_ATTRIBUTES",
                    "service.instance.id=first,service.name=ignored",
                ),
            ],
        ),
        ("neither", &[]),
    ] {
        let (port, metrics_port) = (free_port(), free_port());
        let mut server = Process::start(
            lamport(&["start-dev"])
                .env("LAMPORT_GRPC_PORT", port.to_string())
                .env("LAMPORT_METRICS_PORT", metrics_port.to_string())
                .env("OTEL_EXPORTER_OTLP_ENDPOINT", &url)
                .env("OTEL_SERVICE_NAME", service)
                .envs(variables.iter().copied()),
        );
        server.logs("access is open");
        let channel = Endpoint::from_shared(format!("http://127.0.0.1:{port}")).unwrap();
        let mut contexts = ContextsServiceClient::new(channel.connect().await.unwrap());
        let mut request = Request::new(CreateContextRequest {
            name: "books".to_owned(),
        });
        let parent = format!("00-{TRACE}-00f067aa0ba902b7-01");
        request.metadata_mut().insert("traceparent", parent.parse().unwrap());
        contexts.create_context(request).await.unwrap();
        if service == "both" {
            let mut connection = std::net::TcpStream::connect(("127.0.0.1", metrics_port)).unwrap();
            connection
                .write_all(b"GET /metrics HTTP/1.1\r\nhost: a\r\n\r\n")
                .unwrap();
            let mut shown = String::new();
            connection.read_to_string(&mut shown).unwrap();
            assert!(shown.contains("\nlamport_calls_total{"), "{shown}");
        }
        let end = server.stop("TERM");
        assert!(!end.contains("opentelemetry"), "no export fails: {end}");
    }

    let received = collector.received().await;
    let spans = exported(&received, SPANS, "both").concat();
    assert!(spans.contains(TRACE), "{received}");
    assert!(
        spans.contains(": lamport.admin.v1.ContextsService/CreateContext\n"),
        "{spans}"
    );
    assert!(spans.contains(": database.create_context\n"), "{spans}");
    for service in ["both", "metrics"] {
        let metrics = exported(&received, METRICS, service).concat();
        for expected in [
            // Read every few seconds, also without Prometheus.
            "-> Name: lamport_process_cpu_seconds_total\n",
            "-> Name: lamport_call_duration_seconds\n",
            "-> Unit: s\n",
            "ExplicitBounds #0: 0.000100\n",
        ] {
            assert!(metrics.contains(expected), "{expected} from {service}: {metrics}");
        }
    }
    // Without it, a backend adds up or mixes the series of two servers.
    let instance = |service| {
        let exported = exported(&received, METRICS, service).concat();
        let (_, instance) = exported.split_once("service.instance.id: Str(").expect("there is one");
        instance.split(')').next().unwrap_or_default().to_owned()
    };
    assert_eq!(instance("both").len(), 32, "a random one");
    assert_eq!(instance("metrics"), "first");
    assert_eq!(exported(&received, SPANS, "metrics"), [""; 0]);
    assert!(!received.contains("Str(neither)"), "{received}");
}

#[cfg(unix)]
#[test]
fn a_collector_that_does_not_answer_delays_the_end_for_a_second_at_most() {
    // Accepts connections, and never answers.
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut server = Process::start(
        lamport(&["start-dev"])
            .env("LAMPORT_GRPC_PORT", free_port().to_string())
            .env("LAMPORT_OTLP_METRICS", "true")
            .env("LAMPORT_OTLP_TRACES", "true")
            .env(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                format!("http://{}", silent.local_addr().unwrap()),
            ),
    );
    server.logs("access is open");
    let asked = Instant::now();
    server.stop("TERM");
    assert!(asked.elapsed() < Duration::from_secs(3), "{:?}", asked.elapsed());
}

#[test]
fn does_not_start_with_a_wrong_setting_for_the_log() {
    for (name, values) in [
        ("LAMPORT_LOG_LEVEL", "trace, debug, info, warn, error, off"),
        ("LAMPORT_LOG_FORMAT", "text, json"),
    ] {
        let (output, errors) = output(lamport(&["start-dev"]).env(name, "verbose"));
        assert_eq!(output.status.code(), Some(1));
        assert!(errors.contains(&format!("{name} must be one of: {values}")), "{errors}");
    }
}

#[cfg(unix)]
#[test]
fn logs_the_lines_of_the_level_in_the_settings() {
    let mut server = Process::start(
        lamport(&["start-dev"])
            .env("LAMPORT_GRPC_PORT", free_port().to_string())
            .env("LAMPORT_LOG_LEVEL", "warn"),
    );
    let start = server.logs("access is open");
    assert_eq!(start.lines().count(), 1, "{start}");
    assert_eq!(server.stop("TERM"), "");
}

#[cfg(unix)]
#[test]
fn logs_lines_as_json() {
    let mut server = Process::start(
        lamport(&["start-dev"])
            .env("LAMPORT_GRPC_PORT", free_port().to_string())
            .env("LAMPORT_LOG_FORMAT", "json"),
    );
    let start = server.logs("access is open");
    let lines: Vec<serde_json::Value> = start
        .lines()
        .map(|line| serde_json::from_str(line).expect(line))
        .collect();
    let (first, last) = (&lines[0], &lines[lines.len() - 1]);
    assert_eq!(first["level"], "INFO", "{start}");
    assert!(first["timestamp"].is_string(), "{start}");
    let message = first["message"].as_str().expect(&start);
    assert!(message.starts_with("this is a development server"), "{start}");
    assert_eq!(last["level"], "WARN", "{start}");
    let listening = &lines[lines.len() - 2];
    assert!(listening["address"].as_str().expect(&start).starts_with("0.0.0.0:"));
}

/// Sends a request to a server on this computer, and returns the status line and the body of the response.
#[cfg(unix)]
fn asked(port: u16, request: &str) -> (String, String) {
    let mut connection = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    let request = format!("{request} HTTP/1.1\r\nhost: a\r\n\r\n");
    connection.write_all(request.as_bytes()).unwrap();
    let mut response = String::new();
    connection.read_to_string(&mut response).unwrap();
    let (head, body) = response.split_once("\r\n\r\n").expect(&response);
    (head.lines().next().unwrap_or_default().to_owned(), body.to_owned())
}

#[cfg(unix)]
#[test]
fn the_log_level_changes_while_the_server_runs() {
    let port = free_port();
    let mut server = Process::start(
        lamport(&["start-dev"])
            .env("LAMPORT_GRPC_PORT", free_port().to_string())
            .env("LAMPORT_METRICS_PORT", port.to_string())
            .env("LAMPORT_LOG_LEVEL", "error"),
    );
    let ok = "HTTP/1.1 200 OK".to_owned();
    // It logs nothing to wait for.
    let began = Instant::now();
    while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() || asked(port, "GET /health/ready").0 != ok {
        assert!(began.elapsed() < Duration::from_secs(20), "the server is not ready");
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(asked(port, "GET /log/level"), (ok.clone(), "error\n".to_owned()));

    assert_eq!(asked(port, "PUT /log/level/debug"), (ok.clone(), "debug\n".to_owned()));
    let first = server.logs("the log level changed");
    assert_eq!(first.lines().count(), 2, "{first}");
    assert!(first.contains("lamport::audit"), "{first}");
    assert!(first.contains("from=error to=debug"), "{first}");
    assert_eq!(asked(port, "GET /log/level"), (ok.clone(), "debug\n".to_owned()));

    // The line is written before the log gets quieter.
    assert_eq!(asked(port, "PUT /log/level/off"), (ok.clone(), "off\n".to_owned()));
    let quieter = server.logs("the log level changed");
    assert!(quieter.contains("from=debug to=off"), "{quieter}");

    let (status, body) = asked(port, "PUT /log/level/verbose");
    assert_eq!(status, "HTTP/1.1 400 Bad Request");
    assert_eq!(body, "the level must be one of: trace, debug, info, warn, error, off\n");
    for other in [
        "POST /log/level/info",
        "PUT /log/level",
        "PUT /log/level/info/more",
        "GET /log/level/info",
    ] {
        assert_eq!(asked(port, other).0, "HTTP/1.1 404 Not Found", "{other}");
    }
    // A browser sends the header also if a website has pointed its own name to this server.
    let from_browser = asked(port, "PUT /log/level/info HTTP/1.1\r\norigin: http://a.example\r\nx:");
    assert_eq!(from_browser.0, "HTTP/1.1 403 Forbidden");
    assert_eq!(asked(port, "GET /log/level"), (ok.clone(), "off\n".to_owned()));

    assert_eq!(asked(port, "PUT /log/level/info"), (ok, "info\n".to_owned()));
    let end = server.stop("TERM");
    assert!(end.contains("the server has shut down"), "{end}");
}

/// Presents `token` in the metadata of a call in the context `books`.
#[cfg(unix)]
fn with_token<T>(token: &str, message: T) -> Request<T> {
    let mut request = Request::new(message);
    let metadata = request.metadata_mut();
    metadata.insert("authorization", format!("Bearer {token}").parse().unwrap());
    metadata.insert("lamport-context", "books".parse().unwrap());
    request
}

/// Returns the entries of the audit log in `log`, which has no line about the end of the server.
#[cfg(unix)]
fn audited(log: &str) -> Vec<String> {
    let mut entries = Vec::new();
    for line in log.lines() {
        let line: serde_json::Value = serde_json::from_str(line).expect(line);
        assert!(!line.to_string().contains("shut down"), "the log is off: {line}");
        if line["target"] == "lamport::audit" {
            let field = |name: &str| line[name].as_str().unwrap_or("-").to_owned();
            let action = field("action").replace("/lamport.", "");
            let rest = ["context", "subscription", "subject", "outcome"].map(field);
            entries.push(format!("{action} {}", rest.join(" ")));
        }
    }
    entries
}

/// Otherwise someone who can turn the log off also hides what they change.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn each_change_is_in_the_audit_log_at_every_level() {
    let (port, metrics_port) = (free_port(), free_port());
    let mut server = Process::start(
        lamport(&["start-dev"])
            .env("LAMPORT_GRPC_PORT", port.to_string())
            .env("LAMPORT_METRICS_PORT", metrics_port.to_string())
            .env("LAMPORT_LOG_FORMAT", "json")
            .env("LAMPORT_ACCESS_TOKEN", "app")
            .env("LAMPORT_ADMIN_TOKEN", "admin"),
    );
    let start = server.logs("sent unencrypted");
    assert!(!start.contains("access is open"), "{start}");

    let change = |level: &str, token: &str| {
        let request = format!("PUT /log/level/{level} HTTP/1.1\r\nauthorization: {token}\r\nx:");
        asked(metrics_port, &request)
    };
    assert_eq!(asked(metrics_port, "PUT /log/level/off").0, "HTTP/1.1 401 Unauthorized");
    assert_eq!(change("off", "Bearer other").0, "HTTP/1.1 401 Unauthorized");
    assert_eq!(change("off", "Bearer app").0, "HTTP/1.1 403 Forbidden");
    let ok = ("HTTP/1.1 200 OK".to_owned(), "info\n".to_owned());
    assert_eq!(asked(metrics_port, "GET /log/level"), ok);
    assert_eq!(change("off", "Bearer admin").0, ok.0);

    let channel = Endpoint::from_shared(format!("http://127.0.0.1:{port}")).unwrap();
    let channel = channel.connect().await.unwrap();
    let mut contexts = ContextsServiceClient::new(channel.clone());
    let name = || "books".to_owned();
    let create = CreateContextRequest { name: name() };
    let refused = contexts.create_context(with_token("app", create.clone())).await;
    refused.unwrap_err();
    contexts.create_context(with_token("admin", create)).await.unwrap();
    let mut subscriptions = SubscriptionsServiceClient::new(channel);
    let order = Order {
        by: Some(By::Tag("isbn".into())),
    };
    let new = CreateRequest {
        name: "titles".to_owned(),
        segments: 1,
        order: Some(order),
        next: Some(0),
        ..CreateRequest::default()
    };
    let name = || "titles".to_owned();
    let created = subscriptions.create(with_token("app", new)).await.unwrap().into_inner();
    let change = ChangeRequest {
        name: name(),
        version: created.subscription.unwrap().version,
        segments: Some(2),
        ..ChangeRequest::default()
    };
    subscriptions.change(with_token("app", change)).await.unwrap();
    let pause = PauseRequest { name: name() };
    subscriptions.pause(with_token("app", pause)).await.unwrap();
    let resume = ResumeRequest { name: name() };
    subscriptions.resume(with_token("app", resume)).await.unwrap();
    let reset = ResetRequest {
        name: name(),
        next: Some(0),
    };
    subscriptions.reset(with_token("app", reset)).await.unwrap();
    let list = subscriptions.list(with_token("app", ListRequest {})).await;
    list.unwrap().into_inner().message().await.unwrap();
    let delete = DeleteRequest { name: name() };
    subscriptions.delete(with_token("app", delete)).await.unwrap();
    let delete = DeleteContextRequest {
        name: "books".to_owned(),
    };
    contexts.delete_context(with_token("admin", delete)).await.unwrap();

    let entries = audited(&server.stop("TERM"));
    let on_titles =
        |method: &str| format!("subscriptions.v1.SubscriptionsService/{method} books titles application token allowed");
    let expected = [
        "PUT /log/level/off - - application token denied".to_owned(),
        "PUT /log/level/off - - admin token allowed".to_owned(),
        "admin.v1.ContextsService/CreateContext books - application token denied".to_owned(),
        "admin.v1.ContextsService/CreateContext books - admin token allowed".to_owned(),
        on_titles("Create"),
        on_titles("Change"),
        on_titles("Pause"),
        on_titles("Resume"),
        on_titles("Reset"),
        on_titles("Delete"),
        "admin.v1.ContextsService/DeleteContext books - admin token allowed".to_owned(),
    ];
    assert_eq!(entries, expected);
}

/// Returns what a server with these arguments and variables logs at the most detailed level while it stores an event
/// that contains `secret` in its identifier, payload, tag and metadata. `secret` is also the token of the client.
#[cfg(unix)]
async fn traced(arguments: &[&str], variables: &[(&str, &str)], secret: &str) -> String {
    let port = free_port();
    // Not a pipe, which would fill while nobody reads it.
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("trace-{port}.log"));
    let mut command = lamport(arguments);
    command
        .env("LAMPORT_LOG_LEVEL", "trace")
        .env("LAMPORT_GRPC_PORT", port.to_string())
        .env("LAMPORT_ACCESS_TOKEN", secret)
        .envs(variables.iter().copied());
    let server = Process::start_with_log_in(&mut command, &path);
    let log = || std::fs::read_to_string(&path).unwrap();
    let began = Instant::now();
    while !log().contains("sent unencrypted") {
        assert!(began.elapsed() < Duration::from_secs(20), "{}", log());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let channel = Endpoint::from_shared(format!("http://127.0.0.1:{port}")).unwrap();
    let channel = channel.connect().await.unwrap();
    let context = CreateContextRequest {
        name: "books".to_owned(),
    };
    let mut contexts = ContextsServiceClient::new(channel.clone());
    contexts.create_context(with_token(secret, context)).await.unwrap();
    let text = Value {
        kind: Some(Kind::Text(secret.to_owned())),
    };
    let event = Event {
        identifier: secret.to_owned(),
        name: "Added".to_owned(),
        version: "1".to_owned(),
        payload: secret.into(),
        tags: vec![Tag {
            key: "isbn".into(),
            value: secret.into(),
        }],
        metadata: [("user".to_owned(), text)].into(),
        ..Event::default()
    };
    let append = AppendRequest {
        events: vec![event],
        ..AppendRequest::default()
    };
    let append = with_token(secret, append);
    EventsServiceClient::new(channel).append(append).await.unwrap();
    server.stop("TERM");
    let log = log();
    std::fs::remove_file(&path).unwrap();
    assert!(log.contains("TRACE"), "{log}");
    log
}

/// The libraries have lines of their own at the detailed levels.
#[cfg(unix)]
#[tokio::test]
async fn no_level_of_the_log_shows_contents_or_credentials() {
    const SECRET: &str = "hunter2";
    let (postgres, collector) = tokio::join!(Postgres::start(), Collector::start());
    create_schema(&postgres);
    let (address, url) = (format!("127.0.0.1:{}", postgres.port()), collector.url());
    let on_postgres = [
        ("LAMPORT_DATABASE_ADDRESS", address.as_str()),
        ("LAMPORT_DATABASE_PASSWORD", PASSWORD),
        ("LAMPORT_OTLP_TRACES", "true"),
        ("OTEL_EXPORTER_OTLP_ENDPOINT", &url),
        ("OTEL_EXPORTER_OTLP_HEADERS", "authorization=hunter2"),
    ];
    let logs = tokio::join!(traced(&[], &on_postgres, SECRET), traced(&["start-dev"], &[], SECRET));
    let bytes: Vec<_> = SECRET.bytes().map(|byte| byte.to_string()).collect();
    for secret in [SECRET, PASSWORD, &bytes.join(", ")] {
        for log in [&logs.0, &logs.1] {
            let shown: Vec<_> = log.lines().filter(|line| line.contains(secret)).collect();
            assert!(shown.is_empty(), "{shown:#?}");
        }
    }
}

/// Otherwise an operator sees that the server doesn't start, and not why.
#[test]
fn says_why_it_does_not_start_in_every_form_and_at_every_level() {
    let failure = |name: &str, value: &str| {
        let (output, errors) = output(lamport(&[]).env(name, value));
        assert_eq!(output.status.code(), Some(1));
        assert!(
            errors.contains("database.address or LAMPORT_DATABASE_ADDRESS is required"),
            "{errors}"
        );
        errors
    };
    failure("LAMPORT_LOG_LEVEL", "off");
    let line: serde_json::Value = serde_json::from_str(&failure("LAMPORT_LOG_FORMAT", "json")).unwrap();
    assert_eq!(line["level"], "ERROR");
}

#[test]
fn does_not_start_with_a_wrong_setting_for_the_collector() {
    for (name, value, expected) in [
        (
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            "hunter2",
            "telemetry.otlp.endpoint must be a URL",
        ),
        (
            "OTEL_EXPORTER_OTLP_HEADERS",
            "hunter2",
            "the headers for the OpenTelemetry collector",
        ),
    ] {
        let (output, errors) = output(
            lamport(&["start-dev"])
                .env("LAMPORT_OTLP_TRACES", "true")
                .env(name, value),
        );
        assert_eq!(output.status.code(), Some(1));
        assert!(errors.contains(expected), "{errors}");
        assert!(!errors.contains("hunter2"), "{errors}");
    }
}

/// Otherwise an operator learns only from the clients that TLS is off, or why it fails.
#[cfg(unix)]
#[test]
fn says_who_can_connect_and_why_a_client_could_not() {
    let (folder, authority) = (Folder::new(), Authority::new());
    let identity = authority.issue_until("localhost", 2035);
    let certificate = folder.write("server.pem", &identity.certificate);
    let key = folder.write("server.key", &identity.key);
    let clients = folder.write("clients.pem", authority.pem());
    let pair = [
        ("LAMPORT_GRPC_TLS_CERT_FILE", certificate.as_path()),
        ("LAMPORT_GRPC_TLS_KEY_FILE", &key),
    ];
    let all = [pair[0], pair[1], ("LAMPORT_GRPC_TLS_CLIENT_CA_FILE", &clients)];
    for (files, tls, access) in [
        (&[][..], "off", "every client that can reach the server can"),
        (&pair, "on", "every client that can reach the server can"),
        (
            &all,
            "on, with client certificates",
            "every client with a certificate can",
        ),
    ] {
        let port = free_port();
        let mut server = Process::start(
            lamport(&["start-dev"])
                .env("LAMPORT_GRPC_PORT", port.to_string())
                .env("LAMPORT_METRICS_PORT", free_port().to_string())
                .envs(files.iter().copied()),
        );
        let started = server.logs("the server accepts connections");
        assert!(started.contains(&format!("tls=\"{tls}\"")), "{started}");
        let warning = server.logs("access is open");
        assert!(warning.contains(access), "{warning}");
        if files.is_empty() {
            continue;
        }

        // The check of a load balancer, and then two clients without TLS.
        drop(std::net::TcpStream::connect(("127.0.0.1", port)).unwrap());
        for _ in 0..2 {
            let mut client = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
            client.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").unwrap();
            // The end can be a failure, because the server has not read everything.
            let _end = client.read_to_end(&mut Vec::new());
        }
        let log = server.stop("TERM");
        let failed: Vec<_> = log
            .lines()
            .filter(|line| line.contains("TLS handshake failed"))
            .collect();
        assert_eq!(failed.len(), 1, "one warning per minute: {log}");
        assert!(failed[0].contains("corrupt message"), "the check counts: {log}");
    }
}

/// A node that restarts must not stay away because of it: some clients don't check the time.
#[cfg(unix)]
#[test]
fn starts_with_an_expired_certificate_and_warns() {
    let (folder, identity) = (Folder::new(), Authority::new().issue_until("localhost", 2020));
    let mut server = Process::start(
        lamport(&["start-dev"])
            .env("LAMPORT_GRPC_PORT", free_port().to_string())
            .env(
                "LAMPORT_GRPC_TLS_CERT_FILE",
                folder.write("server.pem", &identity.certificate),
            )
            .env("LAMPORT_GRPC_TLS_KEY_FILE", folder.write("server.key", &identity.key)),
    );
    let warning = server.logs("a certificate has expired");
    assert!(warning.contains("WARN"), "{warning}");
    assert!(warning.contains("expired=2020-01-01T00:00:00Z"), "{warning}");
    server.logs("the server accepts connections");
}

#[test]
fn does_not_start_with_files_for_tls_that_it_cannot_use() {
    let folder = Folder::new();
    let identity = Authority::new().issue("localhost");
    let certificate = folder.write("server.pem", &identity.certificate);
    let missing = folder.path("missing.key");
    // The database can't be reached, and isn't needed for the error.
    let mut command = lamport(&[]);
    command
        .env("LAMPORT_DATABASE_ADDRESS", "localhost:1")
        .env("LAMPORT_METRICS_PORT", free_port().to_string())
        .env("LAMPORT_GRPC_TLS_CERT_FILE", &certificate);
    let (output, errors) = output(&mut command);
    assert_eq!(output.status.code(), Some(1));
    let expected = "listen.grpc_tls.cert_file and listen.grpc_tls.key_file require each other";
    assert!(errors.contains(expected), "{errors}");

    let (output, errors) = self::output(command.env("LAMPORT_GRPC_TLS_KEY_FILE", &missing));
    assert_eq!(output.status.code(), Some(1));
    let expected = format!(
        "cannot use {}, the file of listen.grpc_tls.key_file: No such file",
        missing.display()
    );
    assert!(errors.contains(&expected), "{errors}");
}

/// The variables of an identity provider whose keys are in `source`.
fn identity_provider(source: &str) -> [(&'static str, String); 3] {
    [
        ("LAMPORT_JWT_KEY_SOURCES", source.to_owned()),
        ("LAMPORT_JWT_ISSUER", "https://idp.example".to_owned()),
        ("LAMPORT_GRPC_PORT", free_port().to_string()),
    ]
}

#[test]
fn does_not_start_with_an_identity_provider_that_it_cannot_use() {
    let missing = Folder::new().path("missing.pem").display().to_string();
    let groups = "access.identity_provider.permissions_regex needs the groups";
    let provider = identity_provider("file:///keys.json");
    for (variable, value, expected, is_in_check) in [
        (
            "LAMPORT_JWT_PERMISSIONS_REGEX",
            "(",
            "is not a regular expression",
            true,
        ),
        ("LAMPORT_JWT_PERMISSIONS_REGEX", "(?<role>.+)", groups, true),
        // The file can be on another computer than the one that checks the settings.
        (
            "LAMPORT_JWT_CA_FILE",
            &missing,
            "cannot use access.identity_provider.ca_file: ",
            false,
        ),
    ] {
        let (started, errors) = output(lamport(&["start-dev"]).envs(provider.clone()).env(variable, value));
        assert_eq!(started.status.code(), Some(1), "{value}");
        assert!(errors.contains(expected), "{errors}");

        let empty = file("identity-provider", "");
        let check = &mut lamport(&["config", "check", &empty]);
        let (checked, errors) = output(check.envs(provider.clone()).env(variable, value));
        assert_eq!(checked.status.success(), !is_in_check, "{errors}");
        assert_eq!(errors.contains(expected), is_in_check, "{errors}");
    }
}

/// Otherwise nobody would know why every token is refused, or that somebody else can replace the keys.
#[test]
fn says_that_keys_are_unreadable_or_read_without_tls() {
    let source = format!("http://127.0.0.1:{}/keys", free_port());
    let mut server = Process::start(lamport(&["start-dev"]).envs(identity_provider(&source)));
    let unencrypted = server.logs("read without TLS");
    assert!(
        unencrypted.contains("WARN") && unencrypted.contains(&source),
        "{unencrypted}"
    );
    let unreadable = server.logs("the keys of the identity provider");
    assert!(
        unreadable.contains("ERROR") && unreadable.contains(&source),
        "{unreadable}"
    );
    let log = server.stop("TERM");
    assert!(!log.contains("access is open"), "{log}");
}

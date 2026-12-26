//! The server as a process: how it takes the signals and the limits of what runs it.
//!
//! Runs the `lamport` binary, which Cargo only hands to the tests of the crate that builds it.
//! Its data is in memory, or nowhere, so it needs no Docker.

#![cfg(unix)]

use std::fs::File;
use std::io::{BufRead as _, BufReader, Read as _, Write as _};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

/// How long anything here may take. Far longer than it does.
const PATIENCE: Duration = Duration::from_secs(20);

/// How often to look again.
const PAUSE: Duration = Duration::from_millis(50);

/// Ends the process with the test, however the test ends.
struct Server {
    process: Child,
    /// The lines it logs.
    log: Receiver<String>,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ignored = self.process.kill();
        let _ignored = self.process.wait();
    }
}

impl Server {
    /// Starts what `command` runs, which logs to its standard error.
    fn start(command: &mut Command) -> Self {
        let mut process = command.stderr(Stdio::piped()).spawn().expect("the server starts");
        let lines = BufReader::new(process.stderr.take().expect("its log is read"));
        let (sender, log) = channel();
        std::thread::spawn(move || {
            lines
                .lines()
                .map_while(Result::ok)
                .try_for_each(|line| sender.send(line))
        });
        Self { process, log }
    }

    /// Starts a development server with a soft and a hard limit of open files, and returns it
    /// with the addresses of its gRPC and its metrics endpoints.
    fn with_open_files(soft: u32, hard: u32) -> (Self, SocketAddr, SocketAddr) {
        let (grpc, http, metrics) = (free_port(), free_port(), free_port());
        let server = Self::start(
            Command::new("sh")
                .args(["-c", "ulimit -Sn \"$1\" && ulimit -Hn \"$2\" && exec \"$0\" start-dev"])
                .arg(env!("CARGO_BIN_EXE_lamport"))
                .args([soft.to_string(), hard.to_string()])
                .env("LAMPORT_GRPC_PORT", grpc.to_string())
                .env("LAMPORT_HTTP_PORT", http.to_string())
                .env("LAMPORT_METRICS_PORT", metrics.to_string()),
        );
        server.logs("serving gRPC on");
        let at = |port| SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        (server, at(grpc), at(metrics))
    }

    /// Waits until a line with `text` is logged.
    fn logs(&self, text: &str) {
        self.logs_both(text, "");
    }

    /// Waits until a line with `text` and `other` is logged.
    fn logs_both(&self, text: &str, other: &str) {
        let wanted = |line: &String| line.contains(text) && line.contains(other);
        let logged = self.logged_while(|line| !wanted(line));
        assert!(
            logged.last().is_some_and(wanted),
            "the server never logged {text:?} with {other:?}: {logged:#?}"
        );
    }

    /// Waits until a line with `text` is logged, and returns the lines up to it.
    fn logged_until(&self, text: &str) -> Vec<String> {
        let logged = self.logged_while(|line| !line.contains(text));
        assert!(
            logged.last().is_some_and(|line| line.contains(text)),
            "the server never logged {text:?}: {logged:#?}"
        );
        logged
    }

    /// Returns the lines logged up to the first for which `goes_on` does not hold, that one
    /// included, or up to where the log ends or the time is up.
    fn logged_while(&self, goes_on: impl Fn(&String) -> bool) -> Vec<String> {
        let until = Instant::now() + PATIENCE;
        let mut logged = Vec::new();
        while let Ok(line) = self.log.recv_timeout(until.saturating_duration_since(Instant::now())) {
            let last = !goes_on(&line);
            logged.push(line);
            if last {
                break;
            }
        }
        logged
    }

    fn terminate(&self) {
        let asked = Command::new("kill")
            .args(["-TERM", &self.process.id().to_string()])
            .status()
            .expect("the signal is sent");
        assert!(asked.success());
    }

    /// Waits until the process has ended by itself.
    fn ended(&mut self) -> ExitStatus {
        let until = Instant::now() + PATIENCE;
        while Instant::now() < until {
            if let Some(status) = self.process.try_wait().expect("the process can be asked for") {
                return status;
            }
            std::thread::sleep(PAUSE);
        }
        panic!("the server never stopped");
    }
}

// Asked for on every address, as the server listens: a port taken on one address alone
// could be one the container runtime maps for a container.
fn free_port() -> u16 {
    TcpListener::bind((Ipv4Addr::UNSPECIFIED, 0))
        .and_then(|listener| listener.local_addr())
        .expect("a port is free")
        .port()
}

/// Returns what the server at `address` answers when it is asked for its health.
fn answer(address: SocketAddr) -> std::io::Result<String> {
    let mut connection = TcpStream::connect(address)?;
    connection.set_read_timeout(Some(Duration::from_secs(2)))?;
    connection.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
    let mut answer = String::new();
    connection.read_to_string(&mut answer)?;
    Ok(answer)
}

/// Returns whether the server at `address` answers a request within a second or two.
fn answers(address: SocketAddr) -> bool {
    answer(address).is_ok_and(|answer| answer.starts_with("HTTP/1.1 200"))
}

/// Returns what `wait` returns, which must not take longer than [`PATIENCE`].
fn in_time<T: Send + 'static>(wait: impl FnOnce() -> T + Send + 'static) -> T {
    let (sender, done) = channel();
    std::thread::spawn(move || sender.send(wait()));
    done.recv_timeout(PATIENCE).expect("it does not take that long")
}

fn eventually(what: &str, holds: impl Fn() -> bool) {
    let until = Instant::now() + PATIENCE;
    while !holds() {
        assert!(Instant::now() < until, "{what}");
        std::thread::sleep(PAUSE);
    }
}

/// Connects to `address` more often than a server with 64 open files can take, and less often
/// than makes the kernel turn connections away that the server did not take yet.
fn connect(address: SocketAddr) -> Vec<TcpStream> {
    (0..100)
        .map(|_| TcpStream::connect(address).expect("the kernel takes the connection"))
        .collect()
}

/// Whoever runs it reads why it ended, not how the reason is written in its source.
#[test]
fn a_server_that_cannot_start_says_why() {
    for url in [None, Some("")] {
        let mut server = Server::start(
            Command::new(env!("CARGO_BIN_EXE_lamport"))
                .env_remove("LAMPORT_DATABASE_URL")
                .envs(url.map(|url| ("LAMPORT_DATABASE_URL", url))),
        );
        server.logs("Error: LAMPORT_DATABASE_URL is not set");
        assert_eq!(server.ended().code(), Some(1));
    }
}

#[test]
fn a_server_that_is_told_a_level_there_is_not_ends() {
    let mut server = Server::start(
        Command::new(env!("CARGO_BIN_EXE_lamport"))
            .arg("start-dev")
            .env("LAMPORT_LOG_LEVEL", "verbose")
            .env("LAMPORT_GRPC_PORT", free_port().to_string())
            .env("LAMPORT_HTTP_PORT", free_port().to_string())
            .env("LAMPORT_METRICS_PORT", free_port().to_string()),
    );
    server.logs("Error: LAMPORT_LOG_LEVEL is not ");
    assert_eq!(server.ended().code(), Some(1));
}

/// Every command would have ended before it was sent to its handler.
#[test]
fn a_server_that_gives_commands_no_time_ends() {
    let mut server = Server::start(
        Command::new(env!("CARGO_BIN_EXE_lamport"))
            .arg("start-dev")
            .env("LAMPORT_COMMAND_TIMEOUT_MS", "0")
            .env("LAMPORT_GRPC_PORT", free_port().to_string())
            .env("LAMPORT_HTTP_PORT", free_port().to_string())
            .env("LAMPORT_METRICS_PORT", free_port().to_string()),
    );
    server.logs("Error: LAMPORT_COMMAND_TIMEOUT_MS is not ");
    assert_eq!(server.ended().code(), Some(1));
}

/// Every query would have ended before its handler could answer.
#[test]
fn a_server_that_gives_queries_no_time_ends() {
    let mut server = Server::start(
        Command::new(env!("CARGO_BIN_EXE_lamport"))
            .arg("start-dev")
            .env("LAMPORT_QUERY_TIMEOUT_MS", "0")
            .env("LAMPORT_GRPC_PORT", free_port().to_string())
            .env("LAMPORT_HTTP_PORT", free_port().to_string())
            .env("LAMPORT_METRICS_PORT", free_port().to_string()),
    );
    server.logs("Error: LAMPORT_QUERY_TIMEOUT_MS is not ");
    assert_eq!(server.ended().code(), Some(1));
}

/// An empty value is what a variable gets that stands for another one that is not set.
/// A server that is meant to check who calls, and would not, does not start: each setting here
/// says so by half.
#[test]
fn a_server_whose_access_is_set_by_half_ends_and_names_what_is_missing() {
    for (set, missing) in [
        (("LAMPORT_AUTH_AUTHORIZER", "default"), "LAMPORT_AUTH_CLAIM_MAPPER"),
        (("LAMPORT_AUTH_CLAIM_MAPPER", "default"), "LAMPORT_AUTH_AUTHORIZER"),
        (("LAMPORT_ADMIN_TOKEN", "secret"), "LAMPORT_ACCESS_TOKEN"),
        (
            ("LAMPORT_JWT_KEY_SOURCE1", "file:///keys.json"),
            "LAMPORT_AUTH_AUTHORIZER",
        ),
        (
            ("LAMPORT_JWT_ISSUER", "https://idp.example"),
            "LAMPORT_AUTH_CLAIM_MAPPER",
        ),
    ] {
        let mut server = Server::start(
            Command::new(env!("CARGO_BIN_EXE_lamport"))
                .arg("start-dev")
                .env(set.0, set.1),
        );
        server.logs_both("Error: ", missing);
        assert_eq!(server.ended().code(), Some(1), "{}", set.0);
    }
}

#[test]
fn a_server_that_anyone_may_call_says_so_when_it_starts() {
    let (grpc, http, metrics) = (free_port(), free_port(), free_port());
    let server = Server::start(
        Command::new(env!("CARGO_BIN_EXE_lamport"))
            .arg("start-dev")
            .env("LAMPORT_GRPC_PORT", grpc.to_string())
            .env("LAMPORT_HTTP_PORT", http.to_string())
            .env("LAMPORT_METRICS_PORT", metrics.to_string()),
    );
    server.logs_both("WARN", "access is open");
}

#[test]
fn a_server_that_checks_who_calls_does_not_warn_of_open_access() {
    let (grpc, http, metrics) = (free_port(), free_port(), free_port());
    let server = Server::start(
        Command::new(env!("CARGO_BIN_EXE_lamport"))
            .arg("start-dev")
            .env("LAMPORT_ACCESS_TOKEN", "secret")
            .env("LAMPORT_GRPC_PORT", grpc.to_string())
            .env("LAMPORT_HTTP_PORT", http.to_string())
            .env("LAMPORT_METRICS_PORT", metrics.to_string()),
    );
    let before = server.logged_until("serving gRPC on");
    assert!(!before.iter().any(|line| line.contains("access is open")), "{before:?}");
}

#[test]
fn an_empty_setting_is_none() {
    let (grpc, http, metrics) = (free_port(), free_port(), free_port());
    let server = Server::start(
        Command::new(env!("CARGO_BIN_EXE_lamport"))
            .arg("start-dev")
            .env("LAMPORT_NODE_NAME", "")
            .env("LAMPORT_LOG_LEVEL", "")
            .env("LAMPORT_COMMAND_RETENTION_MS", "")
            .env("LAMPORT_RECLAIM_BATCH_ROWS", "")
            .env("LAMPORT_GRPC_PORT", grpc.to_string())
            .env("LAMPORT_HTTP_PORT", http.to_string())
            .env("LAMPORT_METRICS_PORT", metrics.to_string()),
    );
    server.logs("serving gRPC on");
    let health = answer(SocketAddr::from((Ipv4Addr::LOCALHOST, metrics))).expect("it answers");
    assert!(health.contains("\"lamport\""), "{health}");
}

/// The first process of a container gets no signal that it does not ask for, and is killed after
/// 10 to 30 seconds. Outside of one the signal ends it, which its status tells.
#[test]
fn a_server_that_waits_for_its_database_stops_when_it_is_asked_to() {
    let database = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("a port is free");
    let address = database.local_addr().expect("the port is known");
    let mut server = Server::start(
        Command::new(env!("CARGO_BIN_EXE_lamport"))
            .env("LAMPORT_DATABASE_URL", format!("postgres://lamport@{address}/lamport")),
    );
    let _silent = in_time(move || database.accept()).expect("the server connects to its database");

    server.terminate();
    let status = server.ended();
    assert!(status.success(), "it ends by itself, not by the signal: {status}");
}

/// Looking up the name of a database blocks a thread for as long as the resolver takes, and so
/// does the file this test uses in its place: a pipe that nothing is written to.
#[test]
fn a_server_whose_start_blocks_a_thread_stops_when_it_is_asked_to() {
    let keys = std::env::temp_dir().join(format!("lamport-keys-{}", std::process::id()));
    let made = Command::new("mkfifo").arg(&keys).status().expect("the pipe is made");
    assert!(made.success());
    let mut server = Server::start(
        Command::new(env!("CARGO_BIN_EXE_lamport"))
            .arg("start-dev")
            .env("LAMPORT_AUTH_AUTHORIZER", "default")
            .env("LAMPORT_AUTH_CLAIM_MAPPER", "default")
            .env("LAMPORT_JWT_KEY_SOURCE1", format!("file://{}", keys.display())),
    );
    let pipe = keys.clone();
    // Opening one end waits for the other.
    let _silent = in_time(move || {
        let opened = File::options().write(true).open(&pipe);
        std::fs::remove_file(pipe).and(opened)
    })
    .expect("the server reads its keys");

    server.terminate();
    let status = server.ended();
    assert!(status.success(), "it ends by itself, not by the signal: {status}");
}

/// Docker and systemd start a process with 1024, and let it have far more.
#[test]
fn a_server_takes_as_many_connections_as_it_may_have_open_files() {
    let (_server, grpc, _metrics) = Server::with_open_files(64, 512);
    let open = connect(grpc);
    // Connections are taken in the order they were made, and in HTTP/2 the server speaks first.
    let mut last = open.last().expect("there are connections");
    last.set_read_timeout(Some(Duration::from_secs(5)))
        .expect("the wait is limited");
    assert!(last.read_exact(&mut [0]).is_ok(), "the server takes every connection");
}

#[test]
fn a_server_without_a_file_left_to_open_says_so_and_goes_on() {
    let (server, grpc, metrics) = Server::with_open_files(64, 64);
    let open = connect(grpc);
    server.logs("Too many open files");
    drop(open);
    eventually("the server takes connections again", || answers(metrics));
}

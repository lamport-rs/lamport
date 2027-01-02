//! What `/metrics` shows of calls, of the database and of the server.

mod support;

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use lamport_frontend::proto::events::ReadRequest;
use lamport_testing::{Postgres, Relay};
use support::events::{Follower, append, appending, criterion, event, events, following, postgres_on, read, store};
use support::{Handler, Node, ask, channel, command, open, send, soon};
use tokio::sync::{Mutex, MutexGuard};
use tonic::Request;
use tonic::client::Grpc;
use tonic_prost::ProstCodec;

/// The number of events that a stream reads at once.
const PAGE: usize = 256;

/// The servers of a process share their metrics, so one test runs at a time.
async fn alone() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::const_new(());
    ONE.lock().await
}

async fn scrape(node: &Node) -> String {
    let (status, metrics) = ask(node.metrics_address, "GET /metrics").await;
    assert_eq!(status, 200);
    metrics
}

/// The sum of the series of `name` that have all of these `labels`, if there is one.
fn value(metrics: &str, name: &str, labels: &[&str]) -> Option<f64> {
    let values = metrics.lines().filter_map(|line| {
        let (series, value) = line.rsplit_once(' ')?;
        let (found, set) = series.split_once('{').unwrap_or((series, ""));
        let matches = found == name && labels.iter().all(|label| set.contains(label));
        matches.then(|| value.parse::<f64>().unwrap())
    });
    values.reduce(|sum, value| sum + value)
}

/// Waits until the metric has a value that is `expected`.
async fn becomes(node: &Node, name: &str, labels: &[&str], expected: impl Fn(f64) -> bool) {
    let mut metrics = String::new();
    let becomes = async {
        loop {
            metrics = scrape(node).await;
            if value(&metrics, name, labels).is_some_and(&expected) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    // Some values are read every 5 seconds.
    let in_time = tokio::time::timeout(Duration::from_secs(20), becomes).await;
    assert!(in_time.is_ok(), "{name} {labels:?}: {metrics}");
}

/// Whether a value is `expected`, a whole number.
fn is(expected: i32) -> impl Fn(f64) -> bool {
    move |value| (value - f64::from(expected)).abs() < 0.5
}

/// The service and the name of each RPC in the files of the contract.
fn rpcs() -> Vec<(String, String)> {
    fn files(folder: &Path, found: &mut Vec<String>) {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                files(&path, found);
            } else if path.extension().is_some_and(|extension| extension == "proto") {
                found.push(std::fs::read_to_string(path).unwrap());
            }
        }
    }
    let mut contract = Vec::new();
    files(&Path::new(env!("CARGO_MANIFEST_DIR")).join("../proto"), &mut contract);
    let mut rpcs = Vec::new();
    for file in &contract {
        let (mut package, mut service) = ("", String::new());
        for line in file.lines() {
            let mut words = line.trim().split([' ', ';', '(', '{']);
            match (words.next(), words.next()) {
                (Some("package"), Some(name)) => package = name,
                (Some("service"), Some(name)) => service = format!("{package}.{name}"),
                (Some("rpc"), Some(name)) => rpcs.push((service.clone(), name.to_owned())),
                _ => {}
            }
        }
    }
    rpcs
}

/// Calls an RPC with an empty message, and leaves if it doesn't end soon.
async fn call(node: &Node, path: &str) {
    let mut client = Grpc::new(support::in_default(channel(node.address).await));
    client.ready().await.unwrap();
    let message = Request::new(futures_util::stream::iter([()]));
    let call = async {
        let called = client
            .streaming(message, path.parse().unwrap(), ProstCodec::<(), ()>::default())
            .await;
        if let Ok(response) = called {
            let mut responses = response.into_inner();
            while let Ok(Some(())) = responses.message().await {}
        }
    };
    let _left = tokio::time::timeout(Duration::from_millis(200), call).await;
}

#[tokio::test]
async fn every_rpc_of_the_contract_is_counted_and_timed() {
    let _alone = alone().await;
    let node = Node::start().await;
    let rpcs = rpcs();
    assert!(rpcs.len() > 20, "{rpcs:?}");
    for (service, method) in rpcs {
        call(&node, &format!("/{service}/{method}")).await;
        let labels = [format!("service=\"{service}\""), format!("method=\"{method}\"")];
        let labels = labels.each_ref().map(String::as_str);
        becomes(&node, "lamport_calls_total", &labels, |calls| calls >= 1.0).await;
        becomes(&node, "lamport_call_duration_seconds_count", &labels, |calls| {
            calls >= 1.0
        })
        .await;
    }
}

#[tokio::test]
async fn a_call_is_counted_with_the_status_that_it_ends_with() {
    let _alone = alone().await;
    let node = Node::start().await;
    let ended = async |method: &str, status: &str| {
        let labels = [format!("method=\"{method}\""), format!("status=\"{status}\"")];
        let labels = labels.each_ref().map(String::as_str);
        becomes(&node, "lamport_calls_total", &labels, |calls| calls >= 1.0).await;
    };
    let mut events = events(&node).await;
    append(&mut events, appending(vec![event("placed", "1")], None))
        .await
        .unwrap();
    ended("Append", "OK").await;

    // Fails after the response has begun.
    let client = node.client().await;
    let mut handler = Handler::opened(&client, "one").await;
    handler.say(open("one")).await;
    handler.end().await.unwrap_err();
    ended("Handle", "INVALID_ARGUMENT").await;

    // The sender leaves before there is a response.
    let mut idle = Handler::connect(&client, "two", "name", 0).await;
    let sent = send(&client, command("c-1", "name"));
    idle.hears_nothing().await;
    sent.abort();
    ended("Invoke", "CANCELLED").await;

    // Clients can't add series with names of their own.
    call(&node, "/lamport.events.v1.EventsService/Invented").await;
    ended("unknown", "UNIMPLEMENTED").await;
    assert!(!scrape(&node).await.contains("Invented"));
}

#[tokio::test]
async fn a_call_is_counted_once_and_timed_until_the_end_of_its_response() {
    let _alone = alone().await;
    let node = Node::start().await;
    let follow = ["method=\"Follow\""];
    let now = async |name: &str| value(&scrape(&node).await, name, &follow).unwrap_or_default();
    let calls = now("lamport_calls_total").await;
    let seconds = now("lamport_call_duration_seconds_sum").await;

    let followed = Follower::start(&mut events(&node).await, following(0)).await;
    let open = Duration::from_millis(300);
    tokio::time::sleep(open).await;
    drop(followed);

    becomes(&node, "lamport_calls_total", &follow, |now| now > calls).await;
    assert!(is(1)(now("lamport_calls_total").await - calls));
    assert!(now("lamport_call_duration_seconds_sum").await - seconds >= open.as_secs_f64());
}

/// The first page of a stream always comes from the database.
#[tokio::test]
async fn the_first_page_of_a_stream_is_no_miss_of_the_cache() {
    let _alone = alone().await;
    let node = Node::start().await;
    let misses = async || {
        let labels = ["cache=\"new_events\"", "result=\"miss\""];
        value(&scrape(&node).await, "lamport_cache_reads_total", &labels).unwrap_or_default()
    };
    let before = misses().await;
    let mut events = events(&node).await;
    store(&mut events, vec![event("placed", "1")]).await;
    let mut followed = Follower::start(&mut events, following(0)).await;
    followed.next().await.unwrap();
    assert!(is(0)(misses().await - before));
}

#[tokio::test]
async fn postgres_a_lost_database_is_visible_until_it_is_back() {
    const REACHABLE: &str = "lamport_database_reachable";
    let _alone = alone().await;
    let postgres = Postgres::start().await;
    let mut relay = Relay::start(postgres.port()).await;
    let node = Node::with(|config| config.database = postgres_on(relay.port())).await;
    becomes(&node, REACHABLE, &[], is(1)).await;

    relay.refuse().await;
    relay.close();
    becomes(&node, REACHABLE, &[], is(0)).await;

    relay.admit().await;
    becomes(&node, REACHABLE, &[], is(1)).await;
}

/// Every metric is there after this, so the documentation is checked here.
#[tokio::test]
async fn postgres_the_database_and_the_server_are_measured() {
    let _alone = alone().await;
    let postgres = Postgres::start().await;
    let node = Node::with(|config| config.database = postgres_on(postgres.port())).await;
    becomes(&node, "lamport_client_connections", &[], is(0)).await;
    let mut events = events(&node).await;
    // Nobody follows yet, so the second page of these isn't in memory.
    store(&mut events, vec![event("placed", "0"); PAGE + 1]).await;
    let mut followed = Follower::start(&mut events, following(0)).await;
    for page in [PAGE, 1] {
        assert_eq!(followed.positions().await.0.len(), page);
    }
    for order in ["1", "2"] {
        append(&mut events, appending(vec![event("placed", order)], None))
            .await
            .unwrap();
        followed.next().await.unwrap();
    }
    for _ in 0..2 {
        let request = ReadRequest {
            criteria: vec![criterion(&[], Some("1"))],
            ..ReadRequest::default()
        };
        read(&mut events, request).await.unwrap();
    }

    let at_least_one = |value: f64| value >= 1.0;
    for operation in ["append", "read", "read_cached", "create_context"] {
        let label = format!("operation=\"{operation}\"");
        let name = "lamport_database_operation_duration_seconds_count";
        becomes(&node, name, &[&label], at_least_one).await;
    }
    for pool in ["pool=\"main\"", "pool=\"appends\""] {
        becomes(
            &node,
            "lamport_database_connection_wait_seconds_count",
            &[pool],
            at_least_one,
        )
        .await;
        becomes(&node, "lamport_database_connections_in_use", &[pool], |used| {
            used == 0.0
        })
        .await;
    }
    for cache in ["cache=\"new_events\"", "cache=\"reads\""] {
        becomes(&node, "lamport_cache_bytes", &[cache], at_least_one).await;
        for result in ["result=\"hit\"", "result=\"miss\""] {
            becomes(&node, "lamport_cache_reads_total", &[cache, result], at_least_one).await;
        }
    }
    becomes(&node, "lamport_client_connections", &[], is(1)).await;
    for process in ["resident_memory_bytes", "start_time_seconds", "open_fds", "max_fds"] {
        becomes(&node, &format!("lamport_process_{process}"), &[], at_least_one).await;
    }
    becomes(&node, "lamport_process_cpu_seconds_total", &[], |_| true).await;
    call(&node, "/lamport.events.v1.EventsService/Read").await;

    assert_eq!(ask(node.metrics_address, "HEAD /metrics").await, (200, String::new()));
    let metrics = scrape(&node).await;
    let named = |keyword: &str| -> BTreeSet<_> {
        let lines = metrics.lines().filter_map(|line| line.strip_prefix(keyword));
        lines.map(|line| line.split(' ').next().unwrap().to_owned()).collect()
    };
    let names = named("# TYPE ");
    assert_eq!(named("# HELP "), names);
    let page = Path::new(env!("CARGO_MANIFEST_DIR")).join("../docs/architecture/observability.md");
    let page = std::fs::read_to_string(page).unwrap();
    let words = page.split(|letter: char| !letter.is_ascii_lowercase() && letter != '_');
    let documented: BTreeSet<_> = words
        .filter(|word| word.strip_prefix("lamport_").is_some_and(|name| !name.is_empty()))
        .map(str::to_owned)
        .collect();
    assert_eq!(documented, names, "docs/architecture/observability.md is outdated");
}

#[tokio::test]
async fn a_server_without_prometheus_has_no_metrics() {
    let _alone = alone().await;
    let node = Node::with(|config| config.prometheus = false).await;
    for request in ["GET /metrics", "HEAD /metrics"] {
        assert_eq!(ask(node.metrics_address, request).await.0, 404, "{request}");
    }
    assert_eq!(soon(ask(node.metrics_address, "GET /health/ready")).await.0, 200);
}

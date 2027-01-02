//! What `/metrics` shows of calls, of each service, of the database and of the server.

mod support;

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use lamport_frontend::proto::commands::{Failed, Refused, answer as answered};
use lamport_frontend::proto::events::ReadRequest;
use lamport_frontend::proto::snapshots::StoreRequest;
use lamport_testing::{Authority, Postgres, Relay};
use support::contexts::Contexts;
use support::events::{
    Events, Follower, Storage, append, appending, criterion, event, events, following, on_both_databases, postgres_on,
    read, store, unchanged,
};
use support::queries::{self, Answerer, Asker, Watcher, found, question};
use support::snapshots::{self, KEY, Snapshots, state};
use support::subscriptions::{self, Consumer, Subscriptions, create, placed, remove, subscriptions};
use support::tls::Files;
use support::{
    Caller, Handler, InDefault, Node, answer, ask, channel, command, done, in_context, in_default, open, outcome,
    permits, reason, send, send_for, soon,
};
use tokio::sync::{Mutex, MutexGuard};
use tonic::Request;
use tonic::client::Grpc;
use tonic::service::interceptor::InterceptedService;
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

/// Waits until calls of `method` in `context` have ended with `status`, and their number is `expected`.
async fn called(node: &Node, context: &str, method: &str, status: &str, expected: impl Fn(f64) -> bool) {
    let labels = [("context", context), ("method", method), ("status", status)];
    let [context, method, status] = labels.map(|(label, value)| format!("{label}=\"{value}\""));
    becomes(node, "lamport_calls_total", &[&context, &method, &status], expected).await;
    let timed = "lamport_call_duration_seconds_count";
    becomes(node, timed, &[&context, &method], |timed| timed >= 1.0).await;
}

#[tokio::test]
async fn calls_are_measured_by_context() {
    let _alone = alone().await;
    let node = Node::start().await;
    let mut contexts = Contexts::of(&node).await;
    let mut client = events(&node).await;
    let invalid = |context| {
        let request = ReadRequest {
            limit: -1,
            ..ReadRequest::default()
        };
        in_context(context, Request::new(request))
    };
    for (context, appends) in [("books", 1), ("music", 2)] {
        contexts.create(context).await.unwrap();
        // No call has found the context yet, so its name could be any.
        client.read(invalid(context)).await.unwrap_err();
        called(&node, "unknown", "Read", "INVALID_ARGUMENT", |calls| calls >= 1.0).await;
        for _ in 0..appends {
            let request = Request::new(appending(vec![event("Placed", "1")], None));
            append(&mut client, in_context(context, request)).await.unwrap();
        }
        called(&node, context, "Append", "OK", is(appends)).await;
        client.read(invalid(context)).await.unwrap_err();
        called(&node, context, "Read", "INVALID_ARGUMENT", is(1)).await;
    }
    let mut client = snapshots::snapshots(&node).await;
    let request = in_context(
        "books",
        Request::new(StoreRequest {
            key: KEY.to_vec(),
            snapshot: Some(state(1, "one")),
        }),
    );
    client.store(request).await.unwrap();
    called(&node, "books", "Store", "OK", is(1)).await;
}

#[tokio::test]
async fn a_call_is_in_progress_until_it_ends() {
    const IN_PROGRESS: &str = "lamport_calls_in_progress";
    let _alone = alone().await;
    let node = Node::start().await;
    let follow = ["method=\"Follow\"", "context=\"default\""];
    // The first call finds the context, and counts under its name from then on.
    let followed = Follower::start(&mut events(&node).await, following(0)).await;
    becomes(&node, IN_PROGRESS, &follow, is(1)).await;
    becomes(&node, IN_PROGRESS, &follow[..1], is(1)).await;
    drop(followed);
    becomes(&node, IN_PROGRESS, &follow, is(0)).await;

    for method in ["Append", "Read"] {
        let mut client = Grpc::new(in_default(channel(node.address).await));
        client.ready().await.unwrap();
        let path = format!("/lamport.events.v1.EventsService/{method}");
        // The server waits for the request.
        let call = tokio::spawn(async move {
            let message = Request::new(futures_util::stream::pending());
            let codec = ProstCodec::<(), ()>::default();
            let _left = client.streaming(message, path.parse().unwrap(), codec).await;
        });
        let labels = [format!("method=\"{method}\""), "context=\"default\"".to_owned()];
        let labels = labels.each_ref().map(String::as_str);
        becomes(&node, IN_PROGRESS, &labels, is(1)).await;
        call.abort();
        becomes(&node, IN_PROGRESS, &labels, is(0)).await;
    }
}

/// A connection whose calls name a context that doesn't exist.
async fn invented(node: &Node) -> InDefault {
    let caller = Caller {
        context: "Invented",
        credentials: None,
    };
    InterceptedService::new(channel(node.address).await, caller)
}

/// A client can name any context, and each would add series.
#[tokio::test]
async fn a_context_that_does_not_exist_adds_no_series() {
    let _alone = alone().await;
    let node = Node::start().await;
    let mut client = Events::new(invented(&node).await);
    let stored = appending(vec![event("Placed", "1")], None);
    append(&mut client, stored).await.unwrap_err();
    read(&mut client, ReadRequest::default()).await.unwrap_err();
    client.follow(following(0)).await.unwrap_err();

    let mut client = Snapshots::new(invented(&node).await);
    snapshots::keep(&mut client, state(1, "one")).await.unwrap_err();
    snapshots::get(&mut client, KEY, "1").await.unwrap_err();
    snapshots::delete(&mut client, KEY).await.unwrap_err();

    let mut client = Subscriptions::new(invented(&node).await);
    create(&mut client, placed("any")).await.unwrap_err();
    subscriptions::list(&mut client).await.unwrap_err();
    Consumer::sending(&client, None).await.err().unwrap();
    subscriptions::reset(&mut client, "any", 0).await.unwrap_err();
    subscriptions::pause(&mut client, "any").await.unwrap_err();
    subscriptions::resume(&mut client, "any").await.unwrap_err();
    remove(&mut client, "any").await.unwrap_err();

    let client = queries::Queries::new(invented(&node).await);
    Answerer::try_silent(&client).await.err().unwrap();
    Asker::ask(&client, question("q-1", "Find")).await.outcome().await;
    drop(Watcher::watch(&client, question("q-2", "Find")).await);

    called(&node, "unknown", "Append", "NOT_FOUND", |calls| calls >= 1.0).await;
    called(&node, "unknown", "Ask", "OK", |calls| calls >= 1.0).await;
    // Calls about contexts belong to none.
    Contexts::of(&node).await.list().await.unwrap();
    called(&node, "", "ListContexts", "OK", |calls| calls >= 1.0).await;
    let metrics = scrape(&node).await;
    assert!(!metrics.contains("Invented"), "{metrics}");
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

/// The labels of a command or a query in the context `default`.
fn named(name: &str) -> [String; 2] {
    ["context=\"default\"".to_owned(), format!("name=\"{name}\"")]
}

/// Waits until `metric` has the value `expected` for the command or query `name`.
async fn counts(node: &Node, metric: &str, name: &str, expected: i32) {
    let labels = named(name);
    becomes(node, metric, &labels.each_ref().map(String::as_str), is(expected)).await;
}

/// Waits until `count` commands or queries `name` have ended with `outcome`.
async fn ended(node: &Node, metric: &str, name: &str, outcome: &str, count: i32) {
    let [context, name] = named(name);
    let outcome = format!("outcome=\"{outcome}\"");
    becomes(node, metric, &[&context, &name, &outcome], is(count)).await;
}

/// Returns the value of the histogram `metric` for the command or query `name`, which has one, of `least` or more.
async fn took(node: &Node, metric: &str, name: &str, least: Duration) -> f64 {
    counts(node, &format!("{metric}_count"), name, 1).await;
    let labels = named(name);
    let seconds = value(
        &scrape(node).await,
        &format!("{metric}_sum"),
        &labels.each_ref().map(String::as_str),
    );
    let seconds = seconds.unwrap();
    assert!((least.as_secs_f64()..10.0).contains(&seconds), "{metric}: {seconds}");
    seconds
}

/// Time that a message spends in the queue, and then with its handler.
const STAGE: Duration = Duration::from_millis(100);

#[tokio::test]
async fn a_command_is_measured_in_the_queue_and_with_its_handler() {
    const NAME: &str = "shop.Place \"Order\"";
    let _alone = alone().await;
    let node = Node::start().await;
    let client = node.client().await;
    let shown = NAME.replace('"', "\\\"");
    let count = async |metric: &str, expected| counts(&node, metric, &shown, expected).await;

    let mut handler = Handler::connect(&client, "one", NAME, 0).await;
    let second = Handler::connect(&client, "one", NAME, 0).await;
    count("lamport_command_handlers", 2).await;
    drop(second);
    count("lamport_command_handlers", 1).await;

    let sent = send(&client, command("c-1", NAME));
    count("lamport_commands_queued", 1).await;
    tokio::time::sleep(STAGE).await;
    handler.say(permits(1)).await;
    let (delivery, _) = handler.received().await;
    count("lamport_commands_queued", 0).await;
    count("lamport_commands_in_progress", 1).await;
    tokio::time::sleep(STAGE).await;
    handler.say(answer(delivery, answered::Outcome::Done(done("")))).await;
    outcome(sent).await.unwrap();

    count("lamport_commands_in_progress", 0).await;
    ended(&node, "lamport_commands_total", &shown, "done", 1).await;
    let queued = took(&node, "lamport_command_queue_duration_seconds", &shown, STAGE).await;
    let handled = took(&node, "lamport_command_handling_duration_seconds", &shown, STAGE).await;
    let total = took(&node, "lamport_command_duration_seconds", &shown, 2 * STAGE).await;
    // No time counts for both parts.
    assert!(queued + handled <= total, "{queued} + {handled} > {total}");

    handler.unsubscribe(NAME).await;
    count("lamport_command_handlers", 0).await;
}

#[tokio::test]
async fn commands_are_counted_by_outcome() {
    const NAME: &str = "ByOutcome";
    let _alone = alone().await;
    let node = Node::start().await;
    let client = node.client().await;
    let ended = async |outcome: &str| {
        ended(&node, "lamport_commands_total", NAME, outcome, 1).await;
        // Nothing stays behind, whichever way a command ends.
        counts(&node, "lamport_commands_queued", NAME, 0).await;
        counts(&node, "lamport_commands_in_progress", NAME, 0).await;
    };
    let mut handler = Handler::connect(&client, "one", NAME, 0).await;
    outcome(send_for(&client, command("c-1", NAME), Some(50)))
        .await
        .unwrap();
    ended("no_permit_in_time").await;

    let sent = send(&client, command("c-2", NAME));
    handler.hears_nothing().await;
    sent.abort();
    ended("cancelled").await;

    handler.say(permits(4)).await;
    let refused = answered::Outcome::Refused(Refused::default());
    let failed = answered::Outcome::Failed(Failed::default());
    for (id, label, said) in [("c-3", "refused", refused), ("c-4", "failed", failed)] {
        let sent = send(&client, command(id, NAME));
        let (delivery, _) = handler.received().await;
        handler.say(answer(delivery, said)).await;
        outcome(sent).await.unwrap();
        ended(label).await;
    }

    let late = send_for(&client, command("c-5", NAME), Some(50));
    let (delivery, _) = handler.received().await;
    outcome(late).await.unwrap();
    // The handler still has it, and its late answer is measured.
    counts(&node, "lamport_commands_in_progress", NAME, 1).await;
    handler.say(answer(delivery, answered::Outcome::Done(done("")))).await;
    ended("time_up").await;
    counts(&node, "lamport_command_handling_duration_seconds_count", NAME, 3).await;

    let sent = send(&client, command("c-6", NAME));
    handler.received().await;
    drop(handler);
    outcome(sent).await.unwrap();
    ended("handler_lost").await;
    counts(&node, "lamport_command_handling_duration_seconds_count", NAME, 3).await;
}

/// A sender can send any name to any context, and each would add series.
#[tokio::test]
async fn names_without_a_handler_add_no_series() {
    let _alone = alone().await;
    let node = Node::start().await;
    let client = node.client().await;
    let asking = queries::queries(&node).await;
    let others = ["context=\"unknown\"", "name=\"unknown\""];
    let all = async |metric: &str| value(&scrape(&node).await, metric, &others).unwrap_or_default();
    let (commands, asked) = (all("lamport_commands_total").await, all("lamport_queries_total").await);
    for context in ["default", "Invented"] {
        let request = lamport_frontend::proto::commands::InvokeRequest {
            command: Some(command("c-1", "Invented")),
            timeout_ms: None,
        };
        client
            .clone()
            .invoke(in_context(context, Request::new(request)))
            .await
            .unwrap();
        let request = || in_context(context, Request::new(question("q-1", "Invented")));
        Asker::ask(&asking, request()).await.outcome().await;
        Watcher::watch(&asking, request()).await.rest().await.1.unwrap();
    }
    becomes(&node, "lamport_commands_total", &others, |now| is(2)(now - commands)).await;
    becomes(&node, "lamport_queries_total", &others, |now| is(4)(now - asked)).await;

    // An identifier that is in use says nothing about the name.
    let handler = Handler::connect(&client, "one", "Known", 0).await;
    let _first = send(&client, command("c-2", "Known"));
    counts(&node, "lamport_commands_queued", "Known", 1).await;
    let taken = outcome(send(&client, command("c-2", "Invented"))).await;
    assert_eq!(reason(&taken.unwrap_err()).1, "COMMAND_ID_TAKEN");
    becomes(&node, "lamport_commands_total", &others, |now| is(3)(now - commands)).await;
    drop(handler);
    assert!(!scrape(&node).await.contains("Invented"));
}

#[tokio::test]
async fn a_query_is_measured_in_the_queue_and_with_its_handler() {
    const NAME: &str = "FindOrders";
    let _alone = alone().await;
    let node = Node::start().await;
    let client = queries::queries(&node).await;
    let count = async |metric: &str, expected| counts(&node, metric, NAME, expected).await;

    let mut handler = Answerer::connect(&client, "one", NAME, 0).await;
    let mut second = Answerer::connect(&client, "two", NAME, 0).await;
    count("lamport_query_handlers", 2).await;
    second.unsubscribe(&[NAME]).await;
    count("lamport_query_handlers", 1).await;

    let asked = Asker::ask(&client, question("q-1", NAME)).await;
    count("lamport_queries_queued", 1).await;
    tokio::time::sleep(STAGE).await;
    handler.say(queries::permits(1)).await;
    let (delivery, _) = handler.received().await;
    count("lamport_queries_queued", 0).await;
    count("lamport_queries_in_progress", 1).await;
    tokio::time::sleep(STAGE).await;
    handler.answer(delivery, &[found("order")]).await;
    handler.done(delivery).await;
    asked.rest().await.1.unwrap();

    count("lamport_queries_in_progress", 0).await;
    ended(&node, "lamport_queries_total", NAME, "done", 1).await;
    let queued = took(&node, "lamport_query_queue_duration_seconds", NAME, STAGE).await;
    let handled = took(&node, "lamport_query_handling_duration_seconds", NAME, STAGE).await;
    let total = took(&node, "lamport_query_duration_seconds", NAME, 2 * STAGE).await;
    assert!(queued + handled <= total, "{queued} + {handled} > {total}");

    // The sender leaves while the query is with its handler.
    handler.say(queries::permits(1)).await;
    let asked = Asker::ask(&client, question("q-2", NAME)).await;
    handler.received().await;
    drop(asked);
    ended(&node, "lamport_queries_total", NAME, "cancelled", 1).await;
    count("lamport_queries_in_progress", 0).await;
    count("lamport_query_handling_duration_seconds_count", 1).await;
    drop(handler);
    count("lamport_query_handlers", 0).await;
}

#[tokio::test]
async fn a_live_query_is_open_until_it_ends_and_timed_until_its_current_results() {
    const NAME: &str = "WatchOrders";
    let _alone = alone().await;
    let node = Node::start().await;
    let client = queries::queries(&node).await;
    let count = async |metric: &str, expected| counts(&node, metric, NAME, expected).await;
    let mut handler = Answerer::connect(&client, "one", NAME, 1).await;
    let mut watcher = Watcher::watch(&client, question("q-1", NAME)).await;
    let (live_query, _) = handler.watched().await;
    let (delivery, _) = handler.received().await;
    count("lamport_live_queries", 1).await;
    count("lamport_queries_in_progress", 1).await;
    handler.done(delivery).await;
    watcher.current().await;
    count("lamport_queries_in_progress", 0).await;
    count("lamport_live_queries", 1).await;
    count("lamport_query_duration_seconds_count", 1).await;
    count("lamport_query_handling_duration_seconds_count", 1).await;
    for _ in 0..2 {
        handler.update(live_query, "changed").await;
        watcher.update().await;
    }
    count("lamport_live_query_updates_total", 2).await;

    drop(watcher);
    ended(&node, "lamport_queries_total", NAME, "cancelled", 1).await;
    count("lamport_live_queries", 0).await;
    count("lamport_query_duration_seconds_count", 1).await;
}

on_both_databases!(events_are_counted, subscriptions_are_measured);

async fn events_are_counted(storage: Storage) {
    const APPENDED: &str = "lamport_events_appended_total";
    const REFUSED: &str = "lamport_append_conflicts_total";
    const DELIVERED: &str = "lamport_events_delivered_total";
    const QUEUED: &str = "lamport_append_queue_duration_seconds_count";
    let _alone = alone().await;
    let node = storage.node().await;
    let now = async |metric: &str, label: &str| {
        value(&scrape(&node).await, metric, &["context=\"default\"", label]).unwrap_or_default()
    };
    let (appended, refused) = (now(APPENDED, "").await, now(REFUSED, "").await);
    let queued = now(QUEUED, "").await;
    let mut client = events(&node).await;
    let mut request = appending(vec![event("Placed", "1"); 3], None);
    "once".clone_into(&mut request.write_id);
    for _ in 0..2 {
        append(&mut client, request.clone()).await.unwrap();
    }
    let condition = unchanged(0, vec![criterion(&["Placed"], None)]);
    append(&mut client, appending(vec![event("Placed", "1")], condition))
        .await
        .unwrap();
    // The second append repeated the first one, and the third one stored nothing.
    assert!(is(3)(now(APPENDED, "").await - appended));
    assert!(is(1)(now(REFUSED, "").await - refused));
    assert!(is(3)(now(QUEUED, "").await - queued));

    let [by_read, by_follow, by_consume] = ["Read", "Follow", "Consume"].map(|method| format!("method=\"{method}\""));
    let before = [
        now(DELIVERED, &by_read).await,
        now(DELIVERED, &by_follow).await,
        now(DELIVERED, &by_consume).await,
    ];
    let request = ReadRequest {
        limit: 2,
        ..ReadRequest::default()
    };
    read(&mut client, request).await.unwrap();
    assert!(is(2)(now(DELIVERED, &by_read).await - before[0]));
    let mut followed = Follower::start(&mut client, following(0)).await;
    followed.next().await.unwrap();
    assert!(is(3)(now(DELIVERED, &by_follow).await - before[1]));
    let (_consumer, _subscriptions) = consuming(&node, "counted").await;
    assert!(is(3)(now(DELIVERED, &by_consume).await - before[2]));
}

/// Creates the subscription `name`, and has a consumer receive the three events of one order, which it doesn't confirm.
async fn consuming(node: &Node, name: &str) -> (Consumer, Subscriptions) {
    let mut client = subscriptions(node).await;
    let (_, subscription) = create(&mut client, placed(name)).await.unwrap();
    let mut consumer = Consumer::open(&client, &subscription, "one", 10).await;
    let grants = [consumer.granted().await.grant, consumer.granted().await.grant];
    let mut received = 0;
    while received < 3 {
        use lamport_frontend::proto::subscriptions::consume_response::Kind;
        if let Kind::Delivery(delivery) = consumer.told().await {
            assert!(grants.contains(&delivery.grant));
            received += delivery.events.len();
        }
    }
    (consumer, client)
}

async fn subscriptions_are_measured(storage: Storage) {
    const BEHIND: &str = "lamport_subscription_events_behind";
    const CONSUMERS: &str = "lamport_subscription_consumers";
    let _alone = alone().await;
    let node = storage.node().await;
    let labels = ["context=\"default\"", "subscription=\"measured\""];
    let mut client: Events = events(&node).await;
    store(&mut client, vec![event("Placed", "1"); 3]).await;
    let (consumer, mut subscriptions) = consuming(&node, "measured").await;
    becomes(&node, CONSUMERS, &labels, is(1)).await;
    // Every event is for the same segment. The consumer moves the other one past them.
    becomes(&node, BEHIND, &labels, is(3)).await;
    let metrics = scrape(&node).await;
    let segments = ["segment=\"0\"", "segment=\"1\""].map(|segment| {
        let [context, subscription] = labels;
        value(&metrics, BEHIND, &[context, subscription, segment]).unwrap()
    });
    assert!(segments.iter().copied().any(is(0)), "{segments:?}");
    drop(consumer);
    becomes(&node, CONSUMERS, &labels, is(0)).await;

    // A deleted subscription has no value any more, and not its last one for ever.
    assert!(remove(&mut subscriptions, "measured").await.unwrap());
    vanishes(&node, BEHIND, &labels).await;
}

/// Waits until the metric has no value.
async fn vanishes(node: &Node, name: &str, labels: &[&str]) {
    let vanishes = async {
        while value(&scrape(node).await, name, labels).is_some() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let in_time = tokio::time::timeout(Duration::from_secs(30), vanishes).await;
    assert!(in_time.is_ok(), "{name} {labels:?}");
}

#[tokio::test]
async fn postgres_a_lost_database_is_visible_until_it_is_back() {
    const REACHABLE: &str = "lamport_database_reachable";
    const BEHIND: &str = "lamport_subscription_events_behind";
    let _alone = alone().await;
    let postgres = Postgres::start().await;
    let mut relay = Relay::start(postgres.port()).await;
    let node = Node::with(|config| config.database = postgres_on(relay.port())).await;
    becomes(&node, REACHABLE, &[], is(1)).await;
    create(&mut subscriptions(&node).await, placed("lost")).await.unwrap();
    let lost = ["subscription=\"lost\""];
    becomes(&node, BEHIND, &lost, is(0)).await;

    relay.refuse().await;
    relay.close();
    becomes(&node, REACHABLE, &[], is(0)).await;
    vanishes(&node, BEHIND, &lost).await;

    relay.admit().await;
    becomes(&node, REACHABLE, &[], is(1)).await;
    becomes(&node, BEHIND, &lost, is(0)).await;
}

/// Leaves a value in each metric of the services.
async fn use_every_service(node: &Node) {
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "Place", 1).await;
    let sent = send(&client, command("c-1", "Place"));
    let (delivery, _) = handler.received().await;
    handler.say(answer(delivery, answered::Outcome::Done(done("")))).await;
    outcome(sent).await.unwrap();

    let client = queries::queries(node).await;
    let mut handler = Answerer::connect(&client, "one", "Find", 1).await;
    let mut watcher = Watcher::watch(&client, question("q-1", "Find")).await;
    let (live_query, _) = handler.watched().await;
    let (delivery, _) = handler.received().await;
    handler.done(delivery).await;
    watcher.current().await;
    handler.update(live_query, "changed").await;
    watcher.update().await;
    drop(watcher);
    ended(node, "lamport_queries_total", "Find", "cancelled", 1).await;

    let mut client = events(node).await;
    store(&mut client, vec![event("Placed", "1"); 3]).await;
    let condition = unchanged(0, vec![criterion(&["Placed"], None)]);
    append(&mut client, appending(vec![event("Placed", "1")], condition))
        .await
        .unwrap();
    let _consumer = consuming(node, "used").await;
    becomes(node, "lamport_subscription_events_behind", &[], |behind| behind >= 3.0).await;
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
    use_every_service(&node).await;
    // Only a server with TLS has a metric for its certificates, and all servers of a process share their metrics.
    let files = Files::new(&Authority::new());
    let _secure = Node::without_contexts(|config| config.tls = Some(files.settings.clone())).await;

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

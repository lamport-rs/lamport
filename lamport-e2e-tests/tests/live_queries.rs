//! Live queries over gRPC: the current results, and the updates after them.

mod support;

use std::collections::HashMap;
use std::time::Duration;

use lamport_frontend::proto::common::{Value, value};
use lamport_frontend::proto::queries::completed::Outcome as Answered;
use lamport_frontend::proto::queries::ended::Outcome;
use lamport_frontend::proto::queries::handle_response::Kind as Told;
use lamport_frontend::proto::queries::updates_completed::Outcome as NoMore;
use lamport_frontend::proto::queries::watch_response::Kind as Seen;
use lamport_frontend::proto::queries::{
    AskRequest, Done, Failed, Query, QueryResult, Refused, Results, not_run, unanswered,
};
use support::queries::{
    Answerer, Asker, Queries, SETTLE, Watcher, completed, done, found, large, not_run, permits, queries, question,
    unanswered, updated, updates_completed, within,
};
use support::{Node, reason, slow_channel, soon};
use tokio::time::Instant;
use tonic::{Code, Request};

const DONE: Outcome = Outcome::Done(Done {});
const MIB: usize = 1024 * 1024;

fn failed(code: Code, reason: &str) -> (Code, String) {
    (code, reason.to_owned())
}

fn node_stopping() -> (Code, String) {
    failed(Code::Unavailable, "NODE_STOPPING")
}

/// Has `first`, which also receives the query, and `others` receive a live query, and makes it current
/// without results. Returns the number that each has for it.
async fn begun(watcher: &mut Watcher, first: &mut Answerer, others: &mut [&mut Answerer]) -> Vec<u64> {
    let mut numbers = vec![first.watched().await.0];
    for handler in others {
        numbers.push(handler.watched().await.0);
    }
    let (delivery, _) = first.received().await;
    first.done(delivery).await;
    assert_eq!(watcher.current().await, []);
    numbers
}

#[tokio::test]
async fn a_live_query_has_the_current_results_and_then_the_updates_of_every_handler() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let mut one = Answerer::connect(&client, "one", "shop.Find Orders", 5).await;
    let mut two = Answerer::connect(&client, "two", "shop.Find Orders", 5).await;
    let metadata = HashMap::from([(
        "key".to_owned(),
        Value {
            kind: Some(value::Kind::Integer(i64::MIN)),
        },
    )]);
    let query = Query {
        id: "q-1".to_owned(),
        name: "shop.Find Orders".to_owned(),
        version: "1.0".to_owned(),
        priority: -7,
        payload: vec![0, 0xfe],
        metadata: metadata.clone(),
    };
    let request = AskRequest {
        query: Some(query.clone()),
        timeout_ms: None,
    };
    let mut watcher = Watcher::watch(&client, request).await;
    // The live query is announced before the query is delivered.
    assert_eq!(one.watched().await, (1, query.clone()));
    assert_eq!(two.watched().await, (1, query.clone()));
    assert_eq!(one.received().await, (1, query));

    two.update(1, "early").await;
    tokio::time::sleep(SETTLE).await;
    one.answer(1, &[found("a"), found("b")]).await;
    one.done(1).await;
    assert_eq!(watcher.current().await, [found("a"), found("b")]);
    assert_eq!(watcher.update().await, found("early"));
    let full = QueryResult {
        r#type: "order".to_owned(),
        version: "3".to_owned(),
        payload: vec![0, 1, 0xff],
        metadata,
    };
    one.say(updated(1, full.clone())).await;
    assert_eq!(watcher.update().await, full);
    two.say(updated(1, QueryResult::default())).await;
    assert_eq!(watcher.update().await, QueryResult::default());
    watcher.hears_nothing().await;

    drop(watcher);
    for handler in [&mut one, &mut two] {
        assert_eq!(handler.unwatched().await, 1);
        handler.update(1, "late").await;
        handler.say(updates_completed(1, NoMore::Done(Done {}))).await;
        handler.hears_nothing().await;
    }
}

#[tokio::test]
async fn a_live_query_goes_on_while_handlers_come_and_leave() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let mut one = Answerer::connect(&client, "one", "find", 5).await;
    let mut two = Answerer::connect(&client, "two", "find", 5).await;
    // Updates follow long after the timeout for the current results.
    let mut watcher = Watcher::watch(&client, within("q-1", "find", 300)).await;
    begun(&mut watcher, &mut one, &mut [&mut two]).await;
    tokio::time::sleep(Duration::from_millis(400)).await;

    one.unsubscribe(&["find"]).await;
    one.update(1, "from one that unsubscribed").await;
    assert_eq!(watcher.update().await, found("from one that unsubscribed"));
    one.subscribe(&["find"]).await;
    one.hears_nothing().await;

    drop((one, two));
    watcher.hears_nothing().await;
    let mut later = Answerer::connect(&client, "three", "find", 0).await;
    let (number, query) = later.watched().await;
    assert_eq!((number, &*query.id), (1, "q-1"));
    later.update(1, "from a later one").await;
    assert_eq!(watcher.update().await, found("from a later one"));
}

#[tokio::test]
async fn one_handler_completes_the_updates_for_all() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let mut one = Answerer::connect(&client, "one", "find", 5).await;
    let mut two = Answerer::connect(&client, "two", "find", 5).await;
    let (message, detail) = ("no more \u{e9}".to_owned(), Some(found("detail")));
    let refused = Refused {
        message: message.clone(),
        detail: detail.clone(),
    };
    let failed = Failed { message, detail };
    for (number, end, expected) in [
        (1, NoMore::Done(Done {}), DONE),
        (2, NoMore::Refused(refused.clone()), Outcome::Refused(refused)),
        (3, NoMore::Failed(failed.clone()), Outcome::Failed(failed)),
    ] {
        let watcher = Watcher::watch(&client, question("q-1", "find")).await;
        assert_eq!(one.watched().await.0, number);
        assert_eq!(two.watched().await.0, number);
        // Handlers take turns.
        let (handler, delivery) = tokio::select! {
            (delivery, _) = one.received() => (&mut one, delivery),
            (delivery, _) = two.received() => (&mut two, delivery),
        };
        handler.done(delivery).await;
        two.update(number, "last").await;
        two.say(updates_completed(number, end)).await;
        two.update(number, "late").await;
        let (seen, ended) = watcher.rest().await;
        assert!(matches!(seen[..], [Seen::Current(_), Seen::Update(_)]), "{seen:?}");
        assert_eq!(ended.unwrap(), expected);
        assert_eq!(one.unwatched().await, number);
        two.hears_nothing().await;
    }
}

#[tokio::test]
async fn updates_that_end_before_the_results_are_complete_arrive_after_them() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let mut one = Answerer::connect(&client, "one", "find", 5).await;
    let mut two = Answerer::connect(&client, "two", "find", 5).await;
    let watcher = Watcher::watch(&client, question("q-1", "find")).await;
    one.watched().await;
    two.watched().await;
    let (delivery, _) = one.received().await;
    two.update(1, "a").await;
    two.update(1, "b").await;
    two.say(updates_completed(1, NoMore::Done(Done {}))).await;
    assert_eq!(one.unwatched().await, 1);
    one.done(delivery).await;
    let (seen, ended) = watcher.rest().await;
    assert!(matches!(seen[0], Seen::Current(_)), "{seen:?}");
    assert_eq!(seen[1..], [Seen::Update(found("a")), Seen::Update(found("b"))]);
    assert_eq!(ended.unwrap(), DONE);
    two.hears_nothing().await;
}

#[tokio::test]
async fn a_live_query_ends_as_the_query_for_its_results_does() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let (seen, ended) = Watcher::watch(&client, question("q-1", "find")).await.rest().await;
    assert_eq!(seen, []);
    let (reason, message) = not_run(ended.unwrap());
    assert_eq!(reason, not_run::Reason::NoHandler);
    assert!(message.contains("live query q-1 (find)"), "{message}");

    let mut handler = Answerer::connect(&client, "one", "find", 1).await;
    let watcher = Watcher::watch(&client, question("q-2", "find")).await;
    assert_eq!(handler.watched().await.0, 1);
    let (delivery, _) = handler.received().await;
    handler.update(1, "of no use").await;
    let refused = Refused {
        message: "not yours".to_owned(),
        detail: None,
    };
    handler
        .say(completed(delivery, Answered::Refused(refused.clone())))
        .await;
    let (seen, ended) = watcher.rest().await;
    assert_eq!((seen, ended.unwrap()), (vec![], Outcome::Refused(refused)));
    assert_eq!(handler.unwatched().await, 1);

    // The handler has no permit left.
    let watcher = Watcher::watch(&client, within("q-3", "find", 200)).await;
    assert_eq!(handler.watched().await.0, 2);
    let (reason, _) = not_run(watcher.rest().await.1.unwrap());
    assert_eq!(reason, not_run::Reason::NoPermitInTime);
    assert_eq!(handler.unwatched().await, 2);

    handler.say(permits(2)).await;
    let watcher = Watcher::watch(&client, within("q-4", "find", 200)).await;
    assert_eq!(handler.watched().await.0, 3);
    let (delivery, _) = handler.received().await;
    handler.answer(delivery, &[found("one")]).await;
    let (seen, ended) = watcher.rest().await;
    let results = vec![found("one")];
    assert_eq!(seen, [Seen::Results(Results { results })]);
    assert_eq!(unanswered(ended.unwrap()).0, unanswered::Reason::TimeUp);
    assert_eq!(handler.cancelled().await, delivery);
    assert_eq!(handler.unwatched().await, 3);

    let watcher = Watcher::watch(&client, question("q-5", "find")).await;
    handler.watched().await;
    handler.received().await;
    drop(handler);
    let (_, ended) = watcher.rest().await;
    assert_eq!(unanswered(ended.unwrap()).0, unanswered::Reason::HandlerLost);
}

#[tokio::test]
async fn queries_and_live_queries_of_a_context_share_their_identifiers() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "find", 5).await;
    let mut watcher = Watcher::watch(&client, question("q-1", "find")).await;
    begun(&mut watcher, &mut handler, &mut []).await;
    let taken = failed(Code::AlreadyExists, "QUERY_ID_TAKEN");
    let again = Watcher::try_watch(&client, question("q-1", "find")).await;
    assert_eq!(reason(&again.err().unwrap()), taken);
    let again = Asker::try_ask(&client, question("q-1", "find")).await;
    assert_eq!(reason(&again.err().unwrap()), taken);
    // Another context has its own identifiers, and its own handlers.
    let mut elsewhere = Request::new(question("q-1", "find"));
    elsewhere
        .metadata_mut()
        .insert("lamport-context", "elsewhere".parse().unwrap());
    let (_, ended) = Watcher::watch(&client, elsewhere).await.rest().await;
    assert_eq!(not_run(ended.unwrap()).0, not_run::Reason::NoHandler);

    drop(watcher);
    handler.unwatched().await;
    let mut watcher = Watcher::watch(&client, question("q-1", "find")).await;
    assert_eq!(begun(&mut watcher, &mut handler, &mut []).await, [2]);
}

#[tokio::test]
async fn an_invalid_live_query_is_rejected() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let invalid = failed(Code::InvalidArgument, "REQUEST_INVALID");
    let missing = AskRequest {
        query: None,
        timeout_ms: None,
    };
    for request in [
        missing,
        question("", "find"),
        question("q-1", ""),
        within("q-1", "find", 0),
    ] {
        let refused = Watcher::try_watch(&client, request).await.err().unwrap();
        assert_eq!(reason(&refused), invalid, "{refused}");
    }
}

#[tokio::test]
async fn a_live_query_ends_when_its_sender_leaves_too_much_unread() {
    let node = Node::with(|config| config.queries.unread_bytes = 300_000).await;
    let (client, slow) = (queries(&node).await, Queries::new(slow_channel(&node).await));
    let mut handler = Answerer::connect(&client, "one", "find", 1).await;
    let mut watcher = Watcher::watch(&slow, question("q-1", "find")).await;
    begun(&mut watcher, &mut handler, &mut []).await;
    handler.update(1, "read").await;
    assert_eq!(watcher.update().await, found("read"));
    for _ in 0..30 {
        handler.say(updated(1, large(100_000))).await;
    }
    assert_eq!(handler.unwatched().await, 1);
    let (seen, ended) = watcher.rest().await;
    assert!(seen.len() < 30, "{}", seen.len());
    assert_eq!(
        reason(&ended.unwrap_err()),
        failed(Code::ResourceExhausted, "LEFT_UNREAD")
    );
}

/// An update and the message that starts a live query can be as large as gRPC clients accept.
#[tokio::test]
async fn the_largest_update_and_the_largest_live_query_arrive() {
    const LARGEST: usize = 4 * MIB - 65 * 1024;
    let node = Node::start().await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "find", 1).await;
    let mut request = question("q-1", "find");
    request.query.as_mut().unwrap().payload = vec![7; LARGEST];
    let mut watcher = Watcher::watch(&client, request.clone()).await;
    assert_eq!(Some(handler.watched().await.1), request.query);
    let (delivery, query) = handler.received().await;
    assert_eq!(Some(query), request.query);
    handler.say(completed(delivery, done())).await;
    assert_eq!(watcher.current().await, []);
    handler.say(updated(1, large(LARGEST))).await;
    assert_eq!(watcher.update().await, large(LARGEST));
    handler.say(updated(1, large(4 * MIB - 1_000))).await;
    assert_eq!(
        handler.failure().await,
        failed(Code::ResourceExhausted, "REQUEST_TOO_LARGE")
    );
}

/// The other handler reads nothing, and has live queries and a query that it never answers.
#[tokio::test]
async fn a_handler_that_does_not_read_delays_no_live_query_of_others() {
    let node = Node::start().await;
    let (client, slow) = (queries(&node).await, Queries::new(slow_channel(&node).await));
    let _silent = Answerer::connect(&slow, "silent", "find", 0).await;
    let mut reads = Answerer::connect(&client, "reads", "find", 1_000).await;
    let mut kept = Vec::new();
    let mut number = 0;
    for round in 0..40 {
        // Together more than the connection of the other handler takes.
        let mut request = question(&format!("q-{round}"), "find");
        request.query.as_mut().unwrap().payload = vec![7; 100_000];
        let mut watcher = Watcher::watch(&client, request).await;
        number += 1;
        assert_eq!(reads.watched().await.0, number);
        // Handlers take turns, so every second query waits for the one that doesn't read.
        if round % 2 == 1 {
            let (delivery, _) = reads.received().await;
            reads.done(delivery).await;
            assert_eq!(watcher.current().await, []);
            reads.update(number, "update").await;
            assert_eq!(watcher.update().await, found("update"));
        }
        kept.push(watcher);
    }
}

#[tokio::test]
async fn a_server_that_stops_ends_live_queries_and_does_not_wait_for_them() {
    let node = Node::with(|config| config.drain = Duration::from_secs(10)).await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "find", 2).await;
    let mut current = Watcher::watch(&client, question("q-1", "find")).await;
    begun(&mut current, &mut handler, &mut []).await;
    let early = Watcher::watch(&client, question("q-2", "find")).await;
    handler.watched().await;
    handler.received().await;
    let start = Instant::now();
    let ended = node.stop();
    for watcher in [early, current] {
        let (seen, ended) = watcher.rest().await;
        assert_eq!(seen, []);
        assert_eq!(reason(&ended.unwrap_err()), node_stopping());
    }
    assert_eq!(handler.failure().await, node_stopping());
    soon(ended).await.unwrap().unwrap();
    assert!(start.elapsed() < Duration::from_secs(1), "{:?}", start.elapsed());
}

/// The handler still has a query to answer, and can send updates until then.
#[tokio::test]
async fn updates_arrive_while_a_server_that_stops_waits_for_a_query() {
    let node = Node::with(|config| config.drain = Duration::from_secs(10)).await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "find", 2).await;
    let mut watcher = Watcher::watch(&client, question("q-1", "find")).await;
    begun(&mut watcher, &mut handler, &mut []).await;
    let asker = Asker::ask(&client, question("q-2", "find")).await;
    let (delivery, _) = handler.received().await;
    let ended = node.stop();
    assert!(matches!(handler.told().await, Told::Closing(_)));
    handler.update(1, "during the stop").await;
    assert_eq!(watcher.update().await, found("during the stop"));
    watcher.hears_nothing().await;
    handler.done(delivery).await;
    assert_eq!(asker.outcome().await, DONE);
    assert_eq!(reason(&watcher.seen().await.unwrap_err()), node_stopping());
    soon(ended).await.unwrap().unwrap();
}

/// Also the one that is over already, and the one that ends only now.
#[tokio::test]
async fn a_server_that_stops_waits_for_the_sender_of_a_live_query_that_still_reads() {
    for completed in [true, false] {
        let node = Node::with(|config| config.drain = Duration::from_secs(5)).await;
        let (client, slow) = (queries(&node).await, Queries::new(slow_channel(&node).await));
        let mut handler = Answerer::connect(&client, "one", "find", 1).await;
        let mut watcher = Watcher::watch(&slow, question("q-1", "find")).await;
        begun(&mut watcher, &mut handler, &mut []).await;
        for _ in 0..16 {
            handler.say(updated(1, large(50_000))).await;
        }
        if completed {
            handler.say(updates_completed(1, NoMore::Done(Done {}))).await;
        }
        tokio::time::sleep(SETTLE).await;
        let ended = node.stop();
        // Longer than the server gives for the last responses, once nothing is running.
        for _ in 0..5 {
            tokio::time::sleep(Duration::from_millis(300)).await;
            watcher.update().await;
        }
        assert!(!ended.is_finished(), "the server doesn't wait for the sender");
        let (seen, outcome) = watcher.rest().await;
        assert_eq!(seen.len(), 11);
        if completed {
            assert_eq!(outcome.unwrap(), DONE);
        } else {
            assert_eq!(reason(&outcome.unwrap_err()), node_stopping());
        }
        soon(ended).await.unwrap().unwrap();
    }
}

#[tokio::test]
async fn a_server_that_stops_gives_up_on_the_sender_of_a_live_query_that_does_not_read() {
    let node = Node::with(|config| config.drain = Duration::from_millis(300)).await;
    let (client, slow) = (queries(&node).await, Queries::new(slow_channel(&node).await));
    let mut handler = Answerer::connect(&client, "one", "find", 1).await;
    let mut watcher = Watcher::watch(&slow, question("q-1", "find")).await;
    begun(&mut watcher, &mut handler, &mut []).await;
    for _ in 0..16 {
        handler.say(updated(1, large(50_000))).await;
    }
    tokio::time::sleep(SETTLE).await;
    soon(node.stop()).await.unwrap().unwrap();
}

#[tokio::test]
async fn a_message_about_a_live_query_that_makes_no_sense_ends_the_stream() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let invalid = failed(Code::InvalidArgument, "REQUEST_INVALID");
    for said in [
        updated(0, found("a")),
        updated(2, found("a")),
        updated(1, None),
        updates_completed(2, NoMore::Done(Done {})),
        updates_completed(1, None),
    ] {
        let mut handler = Answerer::connect(&client, "one", "find", 1).await;
        let mut watcher = Watcher::watch(&client, question("q-1", "find")).await;
        assert_eq!(begun(&mut watcher, &mut handler, &mut []).await, [1]);
        handler.say(said.clone()).await;
        assert_eq!(handler.failure().await, invalid, "{said:?}");
        watcher.hears_nothing().await;
    }
}

//! Sending and handling queries over gRPC.

mod support;

use std::collections::HashMap;
use std::time::Duration;

use lamport_frontend::proto::commands::{self, Command, invoke_response::Outcome as CommandOutcome};
use lamport_frontend::proto::common::{Value, value};
use lamport_frontend::proto::queries::completed::Outcome as Answered;
use lamport_frontend::proto::queries::ended::Outcome;
use lamport_frontend::proto::queries::handle_response::Kind as Told;
use lamport_frontend::proto::queries::{AskRequest, Done, Failed, Query, QueryResult, Refused, not_run, unanswered};
use support::queries::{
    Answerer, Asker, Queries, ROOM, SETTLE, completed, done, found, large, not_run, open, permits, queries, query,
    question, results, subscribe, unanswered, unsubscribe, within,
};
use support::{Handler, Node, command, in_default, outcome, reason, send, slow_channel, soon};
use tokio::time::Instant;
use tonic::{Code, Request};

const DONE: Outcome = Outcome::Done(Done {});
const MIB: usize = 1024 * 1024;

fn failed(code: Code, reason: &str) -> (Code, String) {
    (code, reason.to_owned())
}

fn left_unread() -> (Code, String) {
    failed(Code::ResourceExhausted, "LEFT_UNREAD")
}

fn node_stopping() -> (Code, String) {
    failed(Code::Unavailable, "NODE_STOPPING")
}

#[tokio::test]
async fn every_field_of_a_query_and_of_its_results_arrives_unchanged() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "shop.Find Orders", 4).await;
    let metadata = HashMap::from([(
        "key".to_owned(),
        Value {
            kind: Some(value::Kind::Integer(i64::MIN)),
        },
    )]);
    let full = QueryResult {
        r#type: "order".to_owned(),
        version: "3".to_owned(),
        payload: vec![0, 1, 0xff],
        metadata: metadata.clone(),
    };
    let detail = Some(full.clone());
    let message = "not allowed \u{e9}".to_owned();
    let ends = [
        done(),
        Answered::Refused(Refused {
            message: message.clone(),
            detail: detail.clone(),
        }),
        Answered::Failed(Failed { message, detail }),
    ];
    for (number, end) in (1..).zip(ends) {
        let query = Query {
            id: format!("q-{number}"),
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
        let asker = Asker::ask(&client, request).await;
        assert_eq!(handler.received().await, (number, query));
        handler.answer(number, &[full.clone(), found("b")]).await;
        handler.answer(number, &[QueryResult::default()]).await;
        handler.say(completed(number, end.clone())).await;
        let expected = match end {
            Answered::Done(done) => Outcome::Done(done),
            Answered::Refused(refused) => Outcome::Refused(refused),
            Answered::Failed(failed) => Outcome::Failed(failed),
        };
        let (read, ended) = asker.rest().await;
        assert_eq!(read, [full.clone(), found("b"), QueryResult::default()]);
        assert_eq!(ended.unwrap(), expected);
    }
}

#[tokio::test]
async fn a_query_without_a_handler_is_not_run() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let _other = Answerer::connect(&client, "one", "other", 1).await;
    let (reason, message) = not_run(Asker::ask(&client, question("q-1", "find")).await.outcome().await);
    assert_eq!(reason, not_run::Reason::NoHandler);
    assert!(message.contains("q-1") && message.contains("find"), "{message}");
}

#[tokio::test]
async fn a_query_whose_handler_hangs_up_is_unanswered_and_one_that_waited_for_it_is_not_run() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "find", 1).await;
    let mut delivered = Asker::ask(&client, question("q-1", "find")).await;
    let (number, _) = handler.received().await;
    let queued = Asker::ask(&client, question("q-2", "find")).await;
    handler.answer(number, &[found("a")]).await;
    assert_eq!(delivered.result().await, found("a"));
    // Neither goes to the handler that is left.
    let mut other = Answerer::connect(&client, "two", "find", 5).await;
    drop(handler);

    let (reason, message) = unanswered(delivered.outcome().await);
    assert_eq!(reason, unanswered::Reason::HandlerLost);
    assert!(message.contains("q-1") && message.contains("one"), "{message}");
    let (reason, message) = not_run(queued.outcome().await);
    assert_eq!(reason, not_run::Reason::HandlerLost);
    assert!(message.contains("q-2") && message.contains("one"), "{message}");
    other.hears_nothing().await;
}

#[tokio::test]
async fn a_query_that_gets_no_permit_in_time_is_not_run() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "find", 0).await;
    let start = Instant::now();
    let (reason, message) = not_run(Asker::ask(&client, within("q-1", "find", 200)).await.outcome().await);
    assert_eq!(reason, not_run::Reason::NoPermitInTime);
    assert!(message.contains("one"), "{message}");
    assert!(start.elapsed() >= Duration::from_millis(200));
    handler.say(permits(1)).await;
    handler.hears_nothing().await;
}

#[tokio::test]
async fn a_sender_waits_as_long_again_after_each_result() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "find", 1).await;
    let start = Instant::now();
    let asker = Asker::ask(&client, within("q-1", "find", 600)).await;
    let (number, _) = handler.received().await;
    for _ in 0..3 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        handler.answer(number, &[found("a")]).await;
    }
    let (read, ended) = asker.rest().await;
    assert_eq!(read.len(), 3);
    let (reason, message) = unanswered(ended.unwrap());
    assert_eq!(reason, unanswered::Reason::TimeUp);
    assert!(message.contains("q-1") && message.contains("one"), "{message}");
    assert!(start.elapsed() >= Duration::from_millis(1_500), "{:?}", start.elapsed());
    assert_eq!(handler.cancelled().await, number);
    // What crosses with the message is ignored.
    handler.answer(number, &[found("late")]).await;
    handler.done(number).await;
    handler.hears_nothing().await;
}

#[tokio::test]
async fn a_timeout_is_at_most_the_longest_one() {
    let node = Node::with(|config| config.queries.timeout = Duration::from_millis(300)).await;
    let client = queries(&node).await;
    let _handler = Answerer::connect(&client, "one", "find", 0).await;
    for request in [question("q-1", "find"), within("q-2", "find", 300)] {
        let start = Instant::now();
        let outcome = Asker::ask(&client, request).await.outcome().await;
        assert_eq!(not_run(outcome).0, not_run::Reason::NoPermitInTime);
        assert!(start.elapsed() >= Duration::from_millis(300));
    }
    for timeout in [0, 301] {
        let refused = Asker::try_ask(&client, within("q-3", "find", timeout))
            .await
            .err()
            .unwrap();
        assert_eq!(reason(&refused), failed(Code::InvalidArgument, "REQUEST_INVALID"));
    }
}

#[tokio::test]
async fn a_query_for_which_there_is_no_memory_is_not_run() {
    let node = Node::with(|config| config.limits.queued_bytes = 10_000).await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "find", 0).await;
    let sized = |id: &str| AskRequest {
        query: Some(Query {
            payload: vec![7; 6_000],
            ..query(id, "find")
        }),
        timeout_ms: None,
    };
    let fits = Asker::ask(&client, sized("q-1")).await;
    let (reason, message) = not_run(Asker::ask(&client, sized("q-2")).await.outcome().await);
    assert_eq!(reason, not_run::Reason::TooManyWaiting);
    assert!(message.contains("one"), "{message}");
    handler.say(permits(1)).await;
    let (number, _) = handler.received().await;
    handler.done(number).await;
    assert_eq!(fits.outcome().await, DONE);
}

/// A query for a handler that waits for one is delivered at once, so it may exceed the memory for what waits.
#[tokio::test]
async fn a_query_waits_if_the_stream_of_its_handler_is_full() {
    let node = Node::with(|config| config.limits.queued_bytes = 1_000_000).await;
    let (client, slow) = (
        queries(&node).await,
        Queries::new(in_default(slow_channel(&node).await)),
    );
    let sized = |id: &str, bytes| AskRequest {
        query: Some(Query {
            payload: vec![7; bytes],
            ..query(id, "find")
        }),
        timeout_ms: None,
    };
    let mut reads = Answerer::connect(&client, "one", "find", 10).await;
    tokio::time::sleep(SETTLE).await;
    let _delivered = Asker::ask(&client, sized("at-once", 3_000_000)).await;
    assert_eq!(reads.received_id().await, "at-once");
    drop(reads);

    let _full = Answerer::connect(&slow, "two", "find", 10).await;
    let mut open = Vec::new();
    // Only a part of the last one fits.
    for id in 0..5 {
        open.push(Asker::ask(&client, sized(&id.to_string(), 16_000)).await);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let outcome = Asker::ask(&client, sized("large", 3_000_000)).await.outcome().await;
    assert_eq!(not_run(outcome).0, not_run::Reason::TooManyWaiting);
}

#[tokio::test]
async fn commands_and_queries_share_the_memory_for_what_waits() {
    let node = Node::with(|config| config.limits.queued_bytes = 10_000).await;
    let (client, commands) = (queries(&node).await, node.client().await);
    let mut handler = Answerer::connect(&client, "one", "find", 0).await;
    let _shop = Handler::connect(&commands, "shop-1", "place", 0).await;
    let payload = vec![7; 6_000];
    let request = AskRequest {
        query: Some(Query {
            payload: payload.clone(),
            ..query("q-1", "find")
        }),
        timeout_ms: None,
    };
    let _waits = Asker::ask(&client, request).await;
    let command = |id: &str| Command {
        payload: payload.clone(),
        ..command(id, "place")
    };
    match outcome(send(&commands, command("c-1"))).await.unwrap() {
        CommandOutcome::NotRun(not_run) => assert_eq!(not_run.reason(), commands::not_run::Reason::TooManyWaiting),
        other => panic!("{other:?}"),
    }
    // The memory is free again once the query is delivered.
    handler.say(permits(1)).await;
    handler.received().await;
    let waits = send(&commands, command("c-2"));
    tokio::time::sleep(SETTLE).await;
    assert!(!waits.is_finished(), "the command doesn't wait");
}

#[tokio::test]
async fn a_handler_is_told_that_a_sender_left_and_never_receives_what_waited() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "find", 1).await;
    let delivered = Asker::ask(&client, question("q-1", "find")).await;
    let (number, _) = handler.received().await;
    let queued = Asker::ask(&client, question("q-2", "find")).await;
    drop((delivered, queued));
    assert_eq!(handler.cancelled().await, number);
    tokio::time::sleep(SETTLE).await;
    handler.say(permits(1)).await;
    handler.hears_nothing().await;
    // The handler goes on, and the identifiers are free.
    let next = Asker::ask(&client, question("q-1", "find")).await;
    let (number, _) = handler.received().await;
    handler.done(number).await;
    assert_eq!(next.outcome().await, DONE);
}

#[tokio::test]
async fn queries_wait_for_permits_by_priority() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "find", 0).await;
    let mut askers = Vec::new();
    for (id, priority) in [("low", -1), ("normal", 0), ("high", 5), ("normal-2", 0)] {
        let query = Query {
            priority,
            ..query(id, "find")
        };
        let request = AskRequest {
            query: Some(query),
            timeout_ms: None,
        };
        askers.push(Asker::ask(&client, request).await);
    }
    handler.say(permits(1)).await;
    assert_eq!(handler.received_id().await, "high");
    handler.hears_nothing().await;
    handler.say(permits(3)).await;
    for expected in ["normal", "normal-2", "low"] {
        assert_eq!(handler.received_id().await, expected);
    }
}

#[tokio::test]
async fn handlers_take_turns_for_each_name_also_those_with_one_name() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let mut first = Answerer::connect(&client, "one", "find", 100).await;
    let mut second = Answerer::connect(&client, "one", "find", 100).await;
    first.subscribe(&["list"]).await;
    second.subscribe(&["list"]).await;
    let mut askers = Vec::new();
    for number in 0..6 {
        for name in ["find", "list"] {
            askers.push(Asker::ask(&client, question(&format!("{name}-{number}"), name)).await);
        }
    }
    for (handler, turn) in [(&mut first, 0), (&mut second, 1)] {
        for number in 0..3 {
            for name in ["find", "list"] {
                assert_eq!(handler.received_id().await, format!("{name}-{}", 2 * number + turn));
            }
        }
        handler.hears_nothing().await;
    }
}

#[tokio::test]
async fn an_identifier_is_taken_while_the_query_is_open() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "find", 5).await;
    let first = Asker::ask(&client, question("q-1", "find")).await;
    let taken = Asker::try_ask(&client, question("q-1", "find")).await.err().unwrap();
    assert_eq!(reason(&taken), failed(Code::AlreadyExists, "QUERY_ID_TAKEN"));
    assert!(taken.message().contains("query"), "{}", taken.message());
    let mut elsewhere = Request::new(question("q-1", "find"));
    elsewhere
        .metadata_mut()
        .insert("lamport-context", "elsewhere".parse().unwrap());
    // Contexts are separate, for identifiers and for handlers.
    let outcome = Asker::ask(&client, elsewhere).await.outcome().await;
    assert_eq!(not_run(outcome).0, not_run::Reason::NoHandler);

    let (number, _) = handler.received().await;
    handler.done(number).await;
    assert_eq!(first.outcome().await, DONE);
    let _again = Asker::ask(&client, question("q-1", "find")).await;
    assert_eq!(handler.received_id().await, "q-1");
}

#[tokio::test]
async fn a_handler_that_stops_cleanly_loses_nothing() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "find", 1).await;
    let first = Asker::ask(&client, question("q-1", "find")).await;
    let (number, _) = handler.received().await;
    let queued = Asker::ask(&client, question("q-2", "find")).await;
    handler.unsubscribe(&["find"]).await;
    let outcome = Asker::ask(&client, question("q-3", "find")).await.outcome().await;
    assert_eq!(not_run(outcome).0, not_run::Reason::NoHandler);

    // What was queued before stays with the handler.
    handler.say(permits(5)).await;
    let (second, _) = handler.received().await;
    handler.answer(number, &[found("a")]).await;
    for number in [number, second] {
        handler.done(number).await;
    }
    handler.complete();
    handler.end().await.unwrap();
    assert_eq!(first.rest().await.0, [found("a")]);
    assert_eq!(queued.outcome().await, DONE);
}

#[tokio::test]
async fn a_slow_sender_receives_every_result_and_delays_nobody_else() {
    let node = Node::start().await;
    let (client, slow) = (
        queries(&node).await,
        Queries::new(in_default(slow_channel(&node).await)),
    );
    let mut handler = Answerer::connect(&client, "one", "find", 100).await;
    let mut asker = Asker::ask(&slow, question("slow", "find")).await;
    let (number, _) = handler.received().await;
    // The handler sends as many results as there is room for, until the sender has no more.
    let (mut room, mut sent) = (ROOM, 0);
    loop {
        for _ in 0..room {
            handler.answer(number, &[large(50_000)]).await;
            sent += 1;
        }
        room = match tokio::time::timeout(SETTLE, handler.told()).await {
            Ok(Told::Room(more)) => {
                assert_eq!(more.delivery_id, number);
                more.results
            }
            Ok(other) => panic!("{other:?}"),
            Err(_nothing) => break,
        };
    }
    assert!(sent < 2 * ROOM, "{sent} results, although the sender reads nothing");

    for id in 0..50 {
        let other = Asker::ask(&client, question(&id.to_string(), "find")).await;
        let (number, _) = handler.received().await;
        handler.answer(number, &[found("a")]).await;
        handler.done(number).await;
        assert_eq!(soon(other.rest()).await.1.unwrap(), DONE);
    }
    for _ in 0..sent {
        assert_eq!(asker.result().await.payload.len(), 50_000);
    }
    let Told::Room(more) = handler.told().await else {
        panic!("no new room");
    };
    assert!((1..=ROOM).contains(&more.results));
    handler.done(number).await;
    assert_eq!(asker.outcome().await, DONE);
}

/// Nobody asks for the next message of a call while its client reads nothing.
#[tokio::test]
async fn the_time_of_a_query_is_up_although_its_sender_does_not_read() {
    let node = Node::start().await;
    let (client, slow) = (
        queries(&node).await,
        Queries::new(in_default(slow_channel(&node).await)),
    );
    let mut handler = Answerer::connect(&client, "one", "find", 1).await;
    let asker = Asker::ask(&slow, within("q-1", "find", 500)).await;
    let (number, _) = handler.received().await;
    for _ in 0..8 {
        handler.answer(number, &[large(50_000)]).await;
    }
    assert_eq!(handler.cancelled().await, number);
    let (read, ended) = asker.rest().await;
    assert_eq!(read.len(), 8);
    assert_eq!(unanswered(ended.unwrap()).0, unanswered::Reason::TimeUp);
}

#[tokio::test]
async fn a_query_ends_when_its_sender_leaves_too_much_unread() {
    let node = Node::with(|config| config.queries.unread_bytes = 300_000).await;
    let (client, slow) = (
        queries(&node).await,
        Queries::new(in_default(slow_channel(&node).await)),
    );
    let mut handler = Answerer::connect(&client, "one", "find", 1).await;
    let asker = Asker::ask(&slow, question("q-1", "find")).await;
    let (number, _) = handler.received().await;
    for _ in 0..15 {
        handler.answer(number, &[large(50_000)]).await;
    }
    assert_eq!(handler.cancelled().await, number);
    let (read, ended) = asker.rest().await;
    assert!(read.len() < 15, "{}", read.len());
    assert_eq!(reason(&ended.unwrap_err()), left_unread());
}

#[tokio::test]
async fn above_the_total_the_query_that_was_read_last_the_longest_ago_ends() {
    let node = Node::with(|config| config.queries.unread_total_bytes = 1_000_000).await;
    let (client, slow) = (
        queries(&node).await,
        Queries::new(in_default(slow_channel(&node).await)),
    );
    let mut handler = Answerer::connect(&client, "one", "find", 2).await;
    let first = Asker::ask(&slow, question("first", "find")).await;
    let (first_number, _) = handler.received().await;
    let second = Asker::ask(&slow, question("second", "find")).await;
    let (second_number, _) = handler.received().await;
    for number in [first_number, second_number] {
        for _ in 0..16 {
            handler.answer(number, &[large(50_000)]).await;
        }
    }
    assert_eq!(handler.cancelled().await, first_number);
    handler.done(second_number).await;
    assert_eq!(first.failure().await, left_unread());
    let (read, ended) = second.rest().await;
    assert_eq!((read.len(), ended.unwrap()), (16, DONE));
}

#[tokio::test]
async fn the_largest_query_and_results_arrive_and_larger_ones_are_rejected() {
    const LARGEST: usize = 4 * MIB - 64 * 1024;
    let node = Node::start().await;
    let client = queries(&node).await.max_decoding_message_size(4 * MIB);
    let too_large = failed(Code::ResourceExhausted, "REQUEST_TOO_LARGE");
    let sized = |payload| AskRequest {
        query: Some(Query {
            payload: vec![7; payload],
            ..query("q", "find")
        }),
        timeout_ms: None,
    };
    let around = {
        use prost::Message as _;
        sized(LARGEST).query.unwrap().encoded_len() - LARGEST
    };
    let mut handler = Answerer::connect(&client, "one", "find", 10).await;
    let refused = Asker::try_ask(&client, sized(LARGEST - around + 1))
        .await
        .err()
        .unwrap();
    assert_eq!(reason(&refused), too_large);
    let asker = Asker::ask(&client, sized(LARGEST - around)).await;
    let (number, query) = handler.received().await;
    assert_eq!(query.payload.len(), LARGEST - around);
    // The number, the result and its payload have a tag and a length each.
    let most = LARGEST - 2 - 5 - 5;
    handler.answer(number, &[large(most)]).await;
    handler.done(number).await;
    assert_eq!(asker.rest().await.0[0].payload.len(), most);

    for refused in 0..2 {
        let _asker = Asker::ask(&client, question("q", "find")).await;
        let (number, _) = handler.received().await;
        let refusal = Answered::Refused(Refused {
            message: String::new(),
            detail: Some(large(LARGEST)),
        });
        let said = if refused == 0 {
            results(number, &[large(most + 1)])
        } else {
            completed(number, refusal)
        };
        handler.say(said).await;
        assert_eq!(handler.failure().await, too_large);
        handler = Answerer::connect(&client, "one", "find", 10).await;
    }
}

#[tokio::test]
async fn an_invalid_query_is_rejected() {
    let node = Node::start().await;
    let client = queries(&node).await;
    let none = AskRequest::default();
    let long = "n".repeat(2049);
    for request in [
        none,
        question("", "find"),
        question("q 1", "find"),
        question("q-1", ""),
        question("q-1", &long),
    ] {
        let refused = Asker::try_ask(&client, request).await.err().unwrap();
        assert_eq!(reason(&refused), failed(Code::InvalidArgument, "REQUEST_INVALID"));
    }
}

#[tokio::test]
async fn an_invalid_message_ends_the_stream_of_a_handler() {
    let node = Node::with(|config| config.queries.subscriptions = 2).await;
    let client = queries(&node).await;
    let invalid = failed(Code::InvalidArgument, "REQUEST_INVALID");
    let too_large = failed(Code::ResourceExhausted, "REQUEST_TOO_LARGE");
    for first in [None, Some(permits(1)), Some(open("")), Some(open("a\0"))] {
        let mut handler = Answerer::try_silent(&client).await.unwrap();
        let what = format!("{first:?}");
        handler.say(first).await;
        assert_eq!(handler.failure().await, invalid, "{what}");
    }
    for (said, expected) in [
        (None, &invalid),
        (Some(open("one")), &invalid),
        (Some(subscribe(&[])), &invalid),
        (Some(subscribe(&["list", ""])), &invalid),
        (Some(subscribe(&["list", "count"])), &too_large),
        (Some(unsubscribe(&[])), &invalid),
        (Some(unsubscribe(&[""])), &invalid),
        (Some(permits(0)), &invalid),
        (Some(permits(10_001)), &too_large),
        (Some(results(1, &[])), &invalid),
        (Some(results(0, &[found("a")])), &invalid),
        (Some(results(2, &[found("a")])), &invalid),
        (Some(completed(1, None)), &invalid),
        (Some(completed(2, done())), &invalid),
    ] {
        let what = format!("{said:?}");
        let mut handler = Answerer::connect(&client, "one", "find", 1).await;
        let asker = Asker::ask(&client, question("q-1", "find")).await;
        assert_eq!(handler.received().await.0, 1, "{what}");
        handler.say(said).await;
        assert_eq!(handler.failure().await, *expected, "{what}");
        assert_eq!(unanswered(asker.outcome().await).0, unanswered::Reason::HandlerLost);
    }
    // At the limits.
    let mut handler = Answerer::connect(&client, "one", "find", 10_000).await;
    handler.subscribe(&["find", "list"]).await;
    handler.hears_nothing().await;
}

#[tokio::test]
async fn a_server_that_stops_lets_handlers_finish_and_runs_no_further_query() {
    let node = Node::with(|config| config.drain = Duration::from_secs(4)).await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "find", 1).await;
    let mut delivered = Asker::ask(&client, question("q-1", "find")).await;
    let (number, _) = handler.received().await;
    let queued = Asker::ask(&client, question("q-2", "find")).await;
    let ended = node.stop();
    let Told::Closing(closing) = handler.told().await else {
        panic!("not closing");
    };
    assert!((1..=4_000).contains(&closing.left_ms), "{}", closing.left_ms);
    assert_eq!(queued.failure().await, node_stopping());
    let refused = Answerer::try_silent(&client).await.err().unwrap();
    assert_eq!(reason(&refused), node_stopping());
    let during = Asker::ask(&client, question("q-3", "find")).await;
    assert_eq!(during.failure().await, node_stopping());

    handler.say(permits(5)).await;
    handler.answer(number, &[found("a")]).await;
    assert_eq!(delivered.result().await, found("a"));
    assert!(matches!(handler.told().await, Told::Room(_)));
    assert!(!ended.is_finished(), "the server doesn't wait for the handler");
    handler.done(number).await;
    assert_eq!(delivered.outcome().await, DONE);
    assert_eq!(handler.failure().await, node_stopping());
    soon(ended).await.unwrap().unwrap();
}

#[tokio::test]
async fn a_server_that_stops_waits_for_a_sender_that_still_reads() {
    let node = Node::with(|config| config.drain = Duration::from_secs(4)).await;
    let (client, slow) = (
        queries(&node).await,
        Queries::new(in_default(slow_channel(&node).await)),
    );
    let mut handler = Answerer::connect(&client, "one", "find", 1).await;
    let mut asker = Asker::ask(&slow, question("q-1", "find")).await;
    let (number, _) = handler.received().await;
    for _ in 0..16 {
        handler.answer(number, &[large(50_000)]).await;
    }
    handler.done(number).await;
    tokio::time::sleep(SETTLE).await;
    let ended = node.stop();
    // Longer than the server gives for the last responses, once nothing is running.
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        asker.result().await;
    }
    assert!(!ended.is_finished(), "the server doesn't wait for the sender");
    let (read, outcome) = asker.rest().await;
    assert_eq!((read.len(), outcome.unwrap()), (11, DONE));
    soon(ended).await.unwrap().unwrap();
}

#[tokio::test]
async fn a_server_that_stops_waits_until_the_outcome_has_left() {
    let node = Node::with(|config| config.drain = Duration::from_secs(4)).await;
    let (client, slow) = (
        queries(&node).await,
        Queries::new(in_default(slow_channel(&node).await)),
    );
    let mut handler = Answerer::connect(&client, "one", "find", 1).await;
    let asker = Asker::ask(&slow, question("q-1", "find")).await;
    let (number, _) = handler.received().await;
    for _ in 0..4 {
        handler.answer(number, &[large(16_000)]).await;
    }
    // Only a part of it fits after the results, and the end of the call is known with it.
    let failed = Failed {
        message: "x".repeat(16_000),
        detail: None,
    };
    handler.say(completed(number, Answered::Failed(failed.clone()))).await;
    tokio::time::sleep(SETTLE).await;
    let ended = node.stop();
    tokio::time::sleep(Duration::from_millis(1_300)).await;
    assert!(!ended.is_finished(), "the server doesn't wait for the sender");
    let (read, outcome) = asker.rest().await;
    assert_eq!((read.len(), outcome.unwrap()), (4, Outcome::Failed(failed)));
    soon(ended).await.unwrap().unwrap();
}

/// The server must not wait longer than the drain for it.
#[tokio::test]
async fn a_server_that_stops_gives_up_on_a_sender_that_does_not_read() {
    let node = Node::with(|config| config.drain = Duration::from_millis(300)).await;
    let (client, slow) = (
        queries(&node).await,
        Queries::new(in_default(slow_channel(&node).await)),
    );
    let mut handler = Answerer::connect(&client, "one", "find", 1).await;
    let _asker = Asker::ask(&slow, question("q-1", "find")).await;
    let (number, _) = handler.received().await;
    for _ in 0..16 {
        handler.answer(number, &[large(50_000)]).await;
    }
    handler.done(number).await;
    soon(node.stop()).await.unwrap().unwrap();
}

#[tokio::test]
async fn a_server_that_stops_gives_up_on_a_handler_that_never_finishes() {
    let node = Node::with(|config| config.drain = Duration::from_millis(300)).await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "find", 1).await;
    let asker = Asker::ask(&client, question("q-1", "find")).await;
    let (number, _) = handler.received().await;
    handler.answer(number, &[found("a")]).await;
    let start = Instant::now();
    let ended = node.stop();
    let (read, outcome) = asker.rest().await;
    assert_eq!(read, [found("a")]);
    assert_eq!(unanswered(outcome.unwrap()).0, unanswered::Reason::HandlerLost);
    assert!(start.elapsed() >= Duration::from_millis(300), "{:?}", start.elapsed());
    assert_eq!(handler.failure().await, node_stopping());
    soon(ended).await.unwrap().unwrap();
}

//! Sending and handling commands over gRPC.

mod support;

use std::collections::HashMap;
use std::time::Duration;

use lamport_frontend::proto::commands::handle_request::Kind as Said;
use lamport_frontend::proto::commands::handle_response::Kind as Told;
use lamport_frontend::proto::commands::invoke_response::Outcome;
use lamport_frontend::proto::commands::{
    Command, CommandResult, Done, Failed, InvokeRequest, NotRun, Refused, Unknown, answer::Outcome as Answered,
    not_run, unknown,
};
use lamport_frontend::proto::common::{Binary, Value, value};
use support::{
    Client, Handler, Node, answer, command, done, in_default, outcome, permits, reason, result, send, send_for,
    slow_channel, soon,
};
use tonic::{Code, Request};

fn not_run(outcome: Outcome) -> (not_run::Reason, String) {
    match outcome {
        Outcome::NotRun(NotRun { reason, message }) => (reason.try_into().unwrap(), message),
        other => panic!("{other:?}"),
    }
}

fn unknown(outcome: Outcome) -> (unknown::Reason, String) {
    match outcome {
        Outcome::Unknown(Unknown { reason, message }) => (reason.try_into().unwrap(), message),
        other => panic!("{other:?}"),
    }
}

fn metadata() -> HashMap<String, Value> {
    let kinds = [
        ("text", value::Kind::Text("text".to_owned())),
        ("integer", value::Kind::Integer(i64::MIN)),
        ("boolean", value::Kind::Boolean(true)),
        ("real", value::Kind::Real(0.1)),
        (
            "binary",
            value::Kind::Binary(Binary {
                r#type: "type".to_owned(),
                version: "2".to_owned(),
                data: vec![0, 0xff],
            }),
        ),
    ];
    let entry = |(key, kind): (&str, _)| (key.to_owned(), Value { kind: Some(kind) });
    kinds.into_iter().map(entry).collect()
}

#[tokio::test]
async fn every_field_of_a_command_and_of_its_outcome_arrives_unchanged() {
    let node = Node::start().await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "shop.Place Order", 3).await;
    let full = CommandResult {
        r#type: "placed".to_owned(),
        version: "3".to_owned(),
        payload: vec![0, 1, 0xff],
        metadata: metadata(),
    };
    let detail = Some(full.clone());
    let message = "sold out \u{e9}".to_owned();
    let answers = [
        Answered::Done(Done { result: detail.clone() }),
        Answered::Refused(Refused {
            message: message.clone(),
            detail: detail.clone(),
        }),
        Answered::Failed(Failed { message, detail }),
        Answered::Done(Done { result: None }),
    ];
    handler.say(permits(1)).await;
    for (number, answered) in (1..).zip(answers) {
        let command = Command {
            id: format!("id-{number}"),
            name: "shop.Place Order".to_owned(),
            version: "1.0".to_owned(),
            routing_key: "key".to_owned(),
            priority: -7,
            payload: vec![0, 0xfe],
            metadata: metadata(),
        };
        let sent = send(&client, command.clone());
        assert_eq!(handler.received().await, (number, command));
        handler.say(answer(number, answered.clone())).await;
        let expected = match answered {
            Answered::Done(done) => Outcome::Done(done),
            Answered::Refused(refused) => Outcome::Refused(refused),
            Answered::Failed(failed) => Outcome::Failed(failed),
        };
        assert_eq!(outcome(sent).await.unwrap(), expected);
    }
}

#[tokio::test]
async fn a_command_without_a_handler_is_not_run() {
    let node = Node::start().await;
    let client = node.client().await;
    let _other = Handler::connect(&client, "one", "other", 1).await;
    let (reason, message) = not_run(outcome(send(&client, command("c-1", "name"))).await.unwrap());
    assert_eq!(reason, not_run::Reason::NoHandler);
    assert!(message.contains("c-1") && message.contains("name"), "{message}");
}

#[tokio::test]
async fn commands_wait_for_permits_by_priority() {
    let node = Node::start().await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    let first = send(&client, command("first", "name"));
    assert_eq!(handler.received_id().await, "first");
    let mut waiting = Vec::new();
    for (id, priority) in [("low", -1), ("normal", 0), ("high", 5), ("normal-2", 0)] {
        let command = Command {
            priority,
            ..command(id, "name")
        };
        waiting.push(send(&client, command));
        // Arrivals are in order.
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    handler.hears_nothing().await;
    // An answer grants nothing.
    handler.say(answer(1, Answered::Done(done("")))).await;
    outcome(first).await.unwrap();
    handler.hears_nothing().await;

    handler.say(permits(1)).await;
    assert_eq!(handler.received_id().await, "high");
    handler.hears_nothing().await;
    handler.say(permits(3)).await;
    for expected in ["normal", "normal-2", "low"] {
        assert_eq!(handler.received_id().await, expected);
    }
}

#[tokio::test]
async fn a_command_that_gets_no_permit_in_time_is_not_run() {
    let node = Node::start().await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "shop-1", "name", 0).await;
    let sent = send_for(&client, command("c-1", "name"), Some(50));
    let (reason, message) = not_run(outcome(sent).await.unwrap());
    assert_eq!(reason, not_run::Reason::NoPermitInTime);
    assert!(message.contains("c-1") && message.contains("shop-1"), "{message}");
    handler.say(permits(1)).await;
    handler.hears_nothing().await;
}

#[tokio::test]
async fn a_command_that_exceeds_the_queues_is_not_run() {
    let node = Node::with(|config| config.limits.queued_bytes = 10_000).await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "shop-1", "name", 0).await;
    let sized = |id: &str| Command {
        payload: vec![0; 6_000],
        ..command(id, "name")
    };
    let first = send(&client, sized("c-1"));
    tokio::time::sleep(Duration::from_millis(50)).await;
    let (reason, message) = not_run(outcome(send(&client, sized("c-2"))).await.unwrap());
    assert_eq!(reason, not_run::Reason::TooManyWaiting);
    assert!(message.contains("c-2") && message.contains("shop-1"), "{message}");
    handler.say(permits(1)).await;
    assert_eq!(handler.received_id().await, "c-1");
    first.abort();
}

/// A command for a handler that waits for one is delivered at once, so it may exceed the memory for what waits.
#[tokio::test]
async fn a_command_waits_if_the_stream_of_its_handler_is_full() {
    let node = Node::with(|config| config.limits.queued_bytes = 1_000_000).await;
    let (client, slow) = (node.client().await, Client::new(in_default(slow_channel(&node).await)));
    let sized = |id: &str, bytes| Command {
        payload: vec![7; bytes],
        ..command(id, "name")
    };
    let pause = || tokio::time::sleep(Duration::from_millis(50));
    let mut reads = Handler::connect(&client, "one", "name", 10).await;
    pause().await;
    let _delivered = send(&client, sized("at-once", 3_000_000));
    assert_eq!(reads.received_id().await, "at-once");
    drop(reads);
    pause().await;

    let _full = Handler::connect(&slow, "two", "name", 10).await;
    // Only a part of the last one fits.
    for id in 0..5 {
        let _open = send(&client, sized(&id.to_string(), 16_000));
        pause().await;
    }
    let (reason, _) = not_run(outcome(send(&client, sized("large", 3_000_000))).await.unwrap());
    assert_eq!(reason, not_run::Reason::TooManyWaiting);
}

#[tokio::test]
async fn a_late_answer_is_discarded_and_frees_the_identifier() {
    let node = Node::start().await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "shop-1", "name", 2).await;
    let sent = send_for(&client, command("c-1", "name"), Some(50));
    assert_eq!(handler.received_id().await, "c-1");
    let (reason_, message) = unknown(outcome(sent).await.unwrap());
    assert_eq!(reason_, unknown::Reason::TimeUp);
    assert!(message.contains("c-1") && message.contains("shop-1"), "{message}");

    let taken = outcome(send(&client, command("c-1", "name"))).await.unwrap_err();
    assert_eq!(reason(&taken), (Code::AlreadyExists, "COMMAND_ID_TAKEN".to_owned()));

    handler.say(answer(1, Answered::Done(done("late")))).await;
    // The stream confirms in order, so the answer has been processed.
    handler.subscribe(&[("other", 0)]).await;
    let again = send(&client, command("c-1", "name"));
    assert_eq!(handler.received_id().await, "c-1");
    // Another answer to the first delivery is ignored.
    handler.say(answer(1, Answered::Done(done("repeated")))).await;
    handler.say(answer(2, Answered::Done(done("in time")))).await;
    assert_eq!(outcome(again).await.unwrap(), Outcome::Done(done("in time")));
}

#[tokio::test]
async fn the_timeout_is_the_longest_one_if_that_is_shorter_than_the_default() {
    let node = Node::with(|config| config.limits.timeout = Duration::from_millis(100)).await;
    let client = node.client().await;
    let _handler = Handler::connect(&client, "one", "name", 0).await;
    let (reason_, _) = not_run(outcome(send(&client, command("c-1", "name"))).await.unwrap());
    assert_eq!(reason_, not_run::Reason::NoPermitInTime);
    let longer = outcome(send_for(&client, command("c-1", "name"), Some(101)))
        .await
        .unwrap_err();
    assert_eq!(reason(&longer), (Code::InvalidArgument, "REQUEST_INVALID".to_owned()));
}

#[tokio::test]
async fn a_sender_that_cancels_takes_a_queued_command_back_and_no_delivered_one() {
    let node = Node::start().await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    let delivered = send(&client, command("delivered", "name"));
    assert_eq!(handler.received_id().await, "delivered");
    let queued = send(&client, command("queued", "name"));
    tokio::time::sleep(Duration::from_millis(50)).await;
    delivered.abort();
    queued.abort();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let _next = send(&client, command("next", "name"));
    handler.say(permits(2)).await;
    assert_eq!(handler.received_id().await, "next");
    let taken = outcome(send(&client, command("delivered", "name"))).await.unwrap_err();
    assert_eq!(reason(&taken).1, "COMMAND_ID_TAKEN");
    handler.say(answer(1, Answered::Done(done("")))).await;
    handler.subscribe(&[("other", 0)]).await;
    let _again = send(&client, command("delivered", "name"));
    assert_eq!(handler.received_id().await, "delivered");
}

#[tokio::test]
async fn a_handler_that_disconnects_loses_what_it_received_and_not_what_was_queued() {
    let node = Node::start().await;
    let (client, lost_client) = (node.client().await, node.client().await);
    let mut lost = Handler::connect(&lost_client, "shop-1", "name", 1).await;
    let delivered = send(&client, command("delivered", "name"));
    assert_eq!(lost.received_id().await, "delivered");
    let queued = send(&client, command("queued", "name"));
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut other = Handler::connect(&client, "shop-2", "other", 1).await;
    other.subscribe(&[("name", 0)]).await;

    drop((lost, lost_client));
    let (reason, message) = unknown(outcome(delivered).await.unwrap());
    assert_eq!(reason, unknown::Reason::HandlerLost);
    assert!(message.contains("delivered") && message.contains("shop-1"), "{message}");
    let (number, received) = other.received().await;
    assert_eq!(received.id, "queued");
    other.say(answer(number, Answered::Done(done("moved")))).await;
    assert_eq!(outcome(queued).await.unwrap(), Outcome::Done(done("moved")));
}

#[tokio::test]
async fn commands_with_one_key_reach_one_handler_and_load_factors_share_the_keys() {
    let node = Node::start().await;
    let client = node.client().await;
    let mut handlers = Vec::new();
    for (name, load) in [("one", 100), ("two", 300)] {
        let mut handler = Handler::opened(&client, name).await;
        handler.subscribe(&[("name", load)]).await;
        handler.say(permits(10_000)).await;
        handlers.push(handler);
    }
    let sent: Vec<_> = (0..400)
        .map(|number| {
            let routing_key = format!("key-{}", number / 2);
            let command = Command {
                routing_key,
                ..command(&number.to_string(), "name")
            };
            send(&client, command)
        })
        .collect();
    let [one, two] = &mut *handlers else {
        unreachable!("there are two handlers")
    };
    let mut keys = [HashMap::<String, usize>::new(), HashMap::new()];
    for _ in 0..400 {
        let (index, (number, command)) = tokio::select! {
            received = one.received() => (0, received),
            received = two.received() => (1, received),
        };
        *keys[index].entry(command.routing_key).or_default() += 1;
        let handler = if index == 0 { &mut *one } else { &mut *two };
        handler.say(answer(number, Answered::Done(Done { result: None }))).await;
    }
    for sent in sent {
        outcome(sent).await.unwrap();
    }
    assert!(
        keys.iter().flat_map(HashMap::values).all(|count| *count == 2),
        "a key has two handlers"
    );
    let share = keys[0].len();
    assert_eq!(share + keys[1].len(), 200);
    assert!(
        (25..80).contains(&share),
        "{share} of 200 keys for a quarter of the load"
    );
}

#[tokio::test]
async fn contexts_are_separate() {
    let node = Node::start().await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    let invoke = async |context: &'static str, id: &str| {
        let mut request = Request::new(InvokeRequest {
            command: Some(command(id, "name")),
            timeout_ms: None,
        });
        request
            .metadata_mut()
            .insert("lamport-context", context.parse().unwrap());
        let response = client.clone().invoke(request).await?;
        Ok::<_, tonic::Status>(response.into_inner().outcome.unwrap())
    };
    assert_eq!(
        not_run(invoke("orders", "c-1").await.unwrap()).0,
        not_run::Reason::NoHandler
    );
    let refused = invoke("two words", "c-1").await.unwrap_err();
    assert_eq!(reason(&refused), (Code::InvalidArgument, "REQUEST_INVALID".to_owned()));

    let (sent, ()) = tokio::join!(invoke("default", "c-2"), async {
        assert_eq!(handler.received_id().await, "c-2");
        handler.say(answer(1, Answered::Done(done("yes")))).await;
    });
    assert_eq!(sent.unwrap(), Outcome::Done(done("yes")));
}

#[tokio::test]
async fn a_handler_that_stops_cleanly_loses_nothing() {
    let node = Node::start().await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 2).await;
    let sent = send(&client, command("c-1", "name"));
    let (number, _) = handler.received().await;
    handler.unsubscribe("name").await;
    let after = outcome(send(&client, command("c-2", "name"))).await.unwrap();
    assert_eq!(not_run(after).0, not_run::Reason::NoHandler);
    handler.say(answer(number, Answered::Done(done("last")))).await;
    handler.complete();
    handler.end().await.unwrap();
    assert_eq!(outcome(sent).await.unwrap(), Outcome::Done(done("last")));
}

#[tokio::test]
async fn a_handler_that_completes_its_side_early_counts_as_disconnected() {
    let node = Node::start().await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    let sent = send(&client, command("c-1", "name"));
    handler.received().await;
    handler.say(support::subscribe(&[("other", 0)])).await;
    handler.complete();
    // The confirmation comes before the end.
    assert!(matches!(handler.told().await, Told::Subscribed(_)));
    handler.end().await.unwrap();
    assert_eq!(unknown(outcome(sent).await.unwrap()).0, unknown::Reason::HandlerLost);

    let mut silent = Handler::silent(&client).await;
    silent.complete();
    silent.end().await.unwrap();
}

#[tokio::test]
async fn a_handler_that_reconnects_under_its_name_takes_over() {
    let node = Node::start().await;
    let client = node.client().await;
    let mut old = Handler::connect(&client, "one", "name", 1).await;
    let first = send(&client, command("c-1", "name"));
    let (number, _) = old.received().await;
    let second = send(&client, command("c-2", "name"));
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut new = Handler::connect(&client, "one", "name", 1).await;
    assert_eq!(new.received_id().await, "c-2");
    old.say(permits(1)).await;
    old.say(answer(number, Answered::Done(done("from the old stream"))))
        .await;
    assert_eq!(
        outcome(first).await.unwrap(),
        Outcome::Done(done("from the old stream"))
    );
    new.say(answer(1, Answered::Done(done("from the new stream")))).await;
    assert_eq!(
        outcome(second).await.unwrap(),
        Outcome::Done(done("from the new stream"))
    );
}

#[tokio::test]
async fn five_hundred_commands_run_at_once_on_one_connection() {
    let node = Node::start().await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 500).await;
    let sent: Vec<_> = (0..500)
        .map(|id| send(&client, command(&id.to_string(), "name")))
        .collect();
    let mut received = Vec::new();
    for _ in 0..500 {
        received.push(handler.received().await);
    }
    for (number, command) in received {
        let result = Some(result(&command.id));
        handler.say(answer(number, Answered::Done(Done { result }))).await;
    }
    for (id, sent) in sent.into_iter().enumerate() {
        assert_eq!(outcome(sent).await.unwrap(), Outcome::Done(done(&id.to_string())));
    }
}

/// A command for a handler that doesn't read stays in its queue, so it can still be not run.
#[tokio::test]
async fn a_command_is_delivered_only_when_the_stream_has_room() {
    let node = Node::start().await;
    let client = node.client().await;
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{}", node.address)).unwrap();
    // The smallest window that HTTP/2 starts with.
    let narrow = endpoint
        .initial_stream_window_size(65_535)
        .initial_connection_window_size(65_535);
    let narrow = support::Client::new(in_default(narrow.connect().await.unwrap()));
    let mut handler = Handler::connect(&narrow, "one", "name", 100).await;
    let sent: Vec<_> = (0..20)
        .map(|id| {
            let command = Command {
                payload: vec![0; 200_000],
                ..command(&id.to_string(), "name")
            };
            send_for(&client, command, Some(1_000))
        })
        .collect();
    let (mut waited, mut lost) = (0, 0);
    for sent in sent {
        match outcome(sent).await.unwrap() {
            Outcome::NotRun(_) => waited += 1,
            Outcome::Unknown(_) => lost += 1,
            other => panic!("{other:?}"),
        }
    }
    assert!(lost <= 3, "{lost} commands left their queue, {waited} did not");
    handler.received().await;
}

#[tokio::test]
async fn a_stream_is_accepted_before_its_first_message() {
    let node = Node::start().await;
    let client = node.client().await;
    // `silent` returns only after the headers of the response.
    let mut handler = Handler::silent(&client).await;
    handler
        .say(Said::Open(lamport_frontend::proto::commands::Open {
            handler: "one".to_owned(),
        }))
        .await;
    assert!(matches!(soon(handler.told()).await, Told::Opened(_)));
}

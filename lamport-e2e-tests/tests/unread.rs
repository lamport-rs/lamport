//! Large messages that a client doesn't read.

mod support;

use std::pin::Pin;
use std::time::Duration;

use axum::body::{Body, Bytes};
use lamport_frontend::proto::commands::InvokeRequest;
use lamport_frontend::proto::commands::answer::Outcome as Answered;
use lamport_frontend::proto::commands::invoke_response::Outcome;
use lamport_frontend::proto::commands::{not_run, unknown};
use lamport_frontend::proto::events::{Event, FollowRequest, ReadRequest};
use lamport_frontend::proto::queries::WatchRequest;
use lamport_frontend::proto::queries::handle_response::Kind as QueryTold;
use support::events::{Storage, events, identified, on_both_databases, rest, store};
use support::queries::{Answerer, Asker, completed, done as all, large, queries, question, updated};
use support::{Client, Handler, Node, answer, command, done, in_default, outcome, reason, send, slow_channel, soon};
use tokio::task::JoinHandle;
use tonic::codegen::{Body as _, Service as _, http};
use tonic::{Code, Status};

const MIB: usize = 1024 * 1024;

on_both_databases!(
    of_reads_that_nobody_reads_the_one_that_waits_longest_ends,
    a_follower_that_does_not_read_ends_for_others,
);

/// Calls `method` in the background. Returns the response without reading it, once it has started.
///
/// The client of the gRPC library hides the status of a message that isn't complete.
async fn post(node: &Node, method: &str, request: &impl prost::Message) -> JoinHandle<tonic::body::Body> {
    let length = u32::try_from(request.encoded_len()).unwrap();
    let sent = [&[0][..], &length.to_be_bytes(), &request.encode_to_vec()].concat();
    let request = http::Request::post(method)
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .header("lamport-context", "default")
        .body(tonic::body::Body::new(Body::from(sent)))
        .unwrap();
    let mut channel = slow_channel(node).await;
    std::future::poll_fn(|context| channel.poll_ready(context))
        .await
        .unwrap();
    let response = channel.call(request);
    tokio::spawn(async move { response.await.unwrap().into_body() })
}

/// Sends a command. Returns the response without reading it, once it has started.
async fn unread(node: &Node, handler: &mut Handler, id: &str, bytes: usize) -> tonic::body::Body {
    let request = InvokeRequest {
        command: Some(command(id, "name")),
        timeout_ms: None,
    };
    let response = post(node, "/lamport.commands.v1.CommandsService/Invoke", &request).await;
    let (delivery, _) = handler.received().await;
    handler
        .say(answer(delivery, Answered::Done(done(&"r".repeat(bytes)))))
        .await;
    soon(response).await.unwrap()
}

/// Reads a response to its end. Returns the number of its bytes and its status.
async fn read(mut body: tonic::body::Body) -> (usize, Status) {
    let mut bytes = 0;
    loop {
        let frame = std::future::poll_fn(|context| Pin::new(&mut body).poll_frame(context));
        match soon(frame).await.expect("no status").unwrap().into_data() {
            Ok(data) => bytes += Bytes::len(&data),
            Err(frame) => return (bytes, Status::from_header_map(frame.trailers_ref().unwrap()).unwrap()),
        }
    }
}

/// Sends a command and answers it with a payload of `bytes`, which the sender reads.
async fn answered(client: &Client, handler: &mut Handler, id: &str, bytes: usize) {
    let sent = send(client, command(id, "name"));
    let (delivery, _) = handler.received().await;
    handler
        .say(answer(delivery, Answered::Done(done(&"r".repeat(bytes)))))
        .await;
    let Ok(Outcome::Done(done)) = outcome(sent).await else {
        panic!("the command {id} has no answer");
    };
    assert_eq!(done.result.unwrap().payload.len(), bytes);
}

#[tokio::test]
async fn the_answer_that_waits_longest_for_its_sender_is_dropped() {
    let node = Node::with(|config| config.sending_bytes = 7 * MIB).await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 100).await;
    let first = unread(&node, &mut handler, "first", 3 * MIB).await;
    let second = unread(&node, &mut handler, "second", 3 * MIB).await;
    // Small answers are not counted.
    answered(&client, &mut handler, "small", 30_000).await;
    answered(&client, &mut handler, "large", 3 * MIB).await;

    let (bytes, status) = read(first).await;
    assert!(bytes < 200_000, "{bytes}");
    // Every other reason tells the sender that the command was not delivered.
    assert_eq!(reason(&status), (Code::Internal, "INTERNAL".to_owned()));
    let (bytes, status) = read(second).await;
    assert!(bytes > 3 * MIB, "{bytes}");
    assert_eq!(status.code(), Code::Ok);
}

#[tokio::test]
async fn a_handler_that_does_not_read_a_large_command_is_disconnected_for_others() {
    let node = Node::with(|config| config.sending_bytes = 4 * MIB).await;
    let client = node.client().await;
    let large = |id: &str, name: &str| {
        let mut command = command(id, name);
        command.payload = vec![7; 3 * MIB];
        command
    };
    let mut stalled = Handler::connect(&Client::new(in_default(slow_channel(&node).await)), "one", "name", 100).await;
    let lost = send(&client, large("lost", "name"));
    let mut reads = Handler::connect(&client, "two", "other", 100).await;
    // The first one can overtake the command above.
    let received = soon(async {
        for id in 0.. {
            let sent = send(&client, large(&id.to_string(), "other"));
            let (delivery, command) = reads.received().await;
            assert_eq!(command.payload.len(), 3 * MIB);
            reads.say(answer(delivery, Answered::Done(done("")))).await;
            assert!(matches!(outcome(sent).await, Ok(Outcome::Done(_))));
            if lost.is_finished() {
                break;
            }
        }
    });
    received.await;
    let Ok(Outcome::Unknown(unknown)) = outcome(lost).await else {
        panic!("the outcome must be unknown");
    };
    assert_eq!(unknown.reason(), unknown::Reason::HandlerLost);
    let Ok(Outcome::NotRun(not_run)) = outcome(send(&client, command("next", "name"))).await else {
        panic!("no handler is left");
    };
    assert_eq!(not_run.reason(), not_run::Reason::NoHandler);
    stalled.end().await.unwrap_err();
}

#[tokio::test]
async fn a_large_result_that_is_not_read_ends_its_query_for_others() {
    let node = Node::with(|config| config.sending_bytes = 4 * MIB).await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "find", 2).await;
    let ask = "/lamport.queries.v1.QueriesService/Ask";
    let stalled = post(&node, ask, &question("stalled", "find")).await;
    let (stalled_number, _) = handler.received().await;
    handler.answer(stalled_number, &[large(3 * MIB)]).await;
    let stalled = soon(stalled).await.unwrap();
    // The handler gets new room once the result is on its way.
    assert!(matches!(handler.told().await, QueryTold::Room(_)));

    let reads = Asker::ask(&client, question("reads", "find")).await;
    let (number, _) = handler.received().await;
    handler.answer(number, &[large(3 * MIB)]).await;
    handler.say(completed(number, all())).await;
    let (read, ended) = reads.rest().await;
    assert_eq!(read[0].payload.len(), 3 * MIB);
    ended.unwrap();
    assert_eq!(handler.cancelled().await, stalled_number);
    let (bytes, status) = self::read(stalled).await;
    assert!(bytes < 200_000, "{bytes}");
    assert_eq!(reason(&status), (Code::ResourceExhausted, "LEFT_UNREAD".to_owned()));
}

#[tokio::test]
async fn a_live_query_ends_when_a_large_update_is_dropped() {
    let node = Node::with(|config| config.sending_bytes = 4 * MIB).await;
    let client = queries(&node).await;
    let mut handler = Answerer::connect(&client, "one", "find", 1).await;
    let watch = "/lamport.queries.v1.QueriesService/Watch";
    let query = question("stalled", "find").query;
    let request = WatchRequest {
        query,
        timeout_ms: None,
    };
    let stalled = post(&node, watch, &request).await;
    handler.watched().await;
    let (number, _) = handler.received().await;
    handler.say(completed(number, all())).await;
    let mut stalled = soon(stalled).await.unwrap();
    handler.say(updated(1, large(3 * MIB))).await;
    // Once a whole piece arrives after the small messages, the update is on its way.
    let started = async {
        loop {
            let frame = std::future::poll_fn(|context| Pin::new(&mut stalled).poll_frame(context)).await;
            if frame.unwrap().unwrap().into_data().unwrap().len() > 1_000 {
                break;
            }
        }
    };
    soon(started).await;

    answered_for_others(&node).await;
    assert_eq!(handler.unwatched().await, 1);
    let (bytes, status) = read(stalled).await;
    assert!(bytes < 200_000, "{bytes}");
    assert_eq!(reason(&status), (Code::ResourceExhausted, "LEFT_UNREAD".to_owned()));
}

/// Sends a command with a large answer, which is read.
async fn answered_for_others(node: &Node) {
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    answered(&client, &mut handler, "reads", 3 * MIB).await;
}

#[tokio::test]
async fn a_server_that_stops_waits_for_a_sender_that_still_reads_its_answer() {
    let node = Node::with(|config| config.drain = Duration::from_secs(4)).await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    let body = unread(&node, &mut handler, "c-1", 3 * MIB).await;
    let ended = node.stop();
    // Longer than the server gives for the last responses, once nothing is running.
    tokio::time::sleep(Duration::from_millis(1_300)).await;
    assert!(!ended.is_finished(), "the server doesn't wait for the sender");
    let (bytes, status) = read(body).await;
    assert!(bytes > 3 * MIB, "{bytes}");
    assert_eq!(status.code(), Code::Ok);
    soon(ended).await.unwrap().unwrap();
}

/// Each response has less than the limit, and so do two. The pages that they belong to have more.
async fn of_reads_that_nobody_reads_the_one_that_waits_longest_ends(storage: Storage) {
    let node = storage.node_with(|config| config.sending_bytes = 5 * MIB).await;
    let mut client = events(&node).await;
    let large = Event {
        payload: vec![7; 32 * 1024],
        ..identified("large")
    };
    store(&mut client, vec![large; 120]).await;
    let unread = async || {
        let method = "/lamport.events.v1.EventsService/Read";
        soon(post(&node, method, &ReadRequest::default()).await).await.unwrap()
    };
    let (first, second) = (unread().await, unread().await);
    // The second response starts before its first large piece is counted.
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (bytes, status) = read(first).await;
    assert!(bytes < 200_000, "{bytes}");
    assert_eq!(reason(&status), (Code::ResourceExhausted, "LEFT_UNREAD".to_owned()));
    let (bytes, status) = read(second).await;
    assert!(bytes > 120 * 32 * 1024, "{bytes}");
    assert_eq!(status.code(), Code::Ok);
}

async fn a_follower_that_does_not_read_ends_for_others(storage: Storage) {
    let node = storage.node_with(|config| config.sending_bytes = 5 * MIB).await;
    let mut client = events(&node).await;
    let large = Event {
        payload: vec![7; 32 * 1024],
        ..identified("large")
    };
    store(&mut client, vec![large; 120]).await;
    let method = "/lamport.events.v1.EventsService/Follow";
    let stalled = soon(post(&node, method, &FollowRequest::default()).await)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let responses = rest(client.read(ReadRequest::default()).await.unwrap().into_inner()).await;
    assert_eq!(
        responses
            .unwrap()
            .iter()
            .map(|response| response.events.len())
            .sum::<usize>(),
        120
    );

    let (bytes, status) = read(stalled).await;
    assert!(bytes < 200_000, "{bytes}");
    assert_eq!(reason(&status), (Code::ResourceExhausted, "LEFT_UNREAD".to_owned()));
}

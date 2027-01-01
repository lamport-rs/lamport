//! Requests that a client starts and doesn't complete.

mod support;

use std::convert::Infallible;
use std::pin::Pin;
use std::time::Duration;

use axum::body::{Body, Bytes};
use futures_util::StreamExt as _;
use lamport_frontend::proto::commands::handle_response::Kind as Told;
use lamport_frontend::proto::commands::invoke_response::Outcome;
use lamport_frontend::proto::commands::{InvokeRequest, answer::Outcome as Answered};
use prost::Message as _;
use support::{Handler, Node, answer, channel, command, done, outcome, reason, send, soon};
use tokio::task::JoinHandle;
use tonic::codegen::{Body as _, Service as _, http};
use tonic::transport::Channel;
use tonic::{Code, Status};

const INVOKE: &str = "/lamport.commands.v1.CommandsService/Invoke";
const HANDLE: &str = "/lamport.commands.v1.CommandsService/Handle";
const APPEND: &str = "/lamport.events.v1.EventsService/Append";

/// An encoded `Invoke` request with a payload of `bytes`, as it is sent.
fn message(id: &str, bytes: usize) -> Vec<u8> {
    let mut command = command(id, "name");
    command.payload = vec![7; bytes];
    let request = InvokeRequest {
        command: Some(command),
        timeout_ms: None,
    };
    let length = u32::try_from(request.encoded_len()).unwrap();
    [&[0][..], &length.to_be_bytes(), &request.encode_to_vec()].concat()
}

/// Calls the method at `path` with `sent`, and leaves the call open. Returns the status that it fails with.
fn start(channel: &Channel, path: &'static str, sent: Vec<u8>) -> JoinHandle<Option<Status>> {
    let sent = futures_util::stream::iter([Ok::<_, Infallible>(Bytes::from(sent))]);
    let body = Body::from_stream(sent.chain(futures_util::stream::pending()));
    let request = http::Request::post(path)
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .header("lamport-context", "default")
        .body(tonic::body::Body::new(body))
        .unwrap();
    let mut channel = channel.clone();
    tokio::spawn(async move {
        std::future::poll_fn(|context| channel.poll_ready(context))
            .await
            .unwrap();
        let response = channel.call(request).await.unwrap();
        let status = Status::from_header_map(response.headers());
        if status.is_some() || path == INVOKE {
            return status;
        }
        // The status of a stream follows its messages.
        let mut body = response.into_body();
        while let Some(frame) = std::future::poll_fn(|context| Pin::new(&mut body).poll_frame(context)).await {
            if let Ok(trailers) = frame.unwrap().into_trailers() {
                return Status::from_header_map(&trailers);
            }
        }
        None
    })
}

#[tokio::test]
async fn unfinished_requests_of_all_clients_have_one_limit() {
    const MIB: usize = 1024 * 1024;
    let node = Node::with(|config| config.receive.bytes = 4 * MIB + MIB / 2).await;
    let part = || message("unfinished", 2 * MIB)[..MIB + 5].to_vec();
    let mut open = Vec::new();
    for path in [INVOKE, APPEND].repeat(3) {
        // Each has its own connection.
        open.push(start(&channel(node.address).await, path, part()));
    }
    // Four fit. More can be rejected, because all of them arrive at once.
    let rejected = async {
        loop {
            if open.iter().filter(|call| call.is_finished()).count() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    soon(rejected).await;
    for call in open.extract_if(.., |call| call.is_finished()) {
        let status = call.await.unwrap().unwrap();
        assert_eq!(reason(&status), (Code::ResourceExhausted, "NODE_BUSY".to_owned()));
    }

    // Small commands still run, and large ones do again once there is room.
    let client = node.client().await;
    let small = outcome(send(&client, command("small", "name"))).await.unwrap();
    assert!(matches!(small, Outcome::NotRun(_)), "{small:?}");
    for call in open {
        call.abort();
    }
    let mut large = command("large", "name");
    large.payload = vec![0; 3 * MIB];
    soon(async { while outcome(send(&client, large.clone())).await.is_err() {} }).await;
}

#[tokio::test]
async fn a_message_that_is_not_complete_in_time_is_rejected() {
    let node = Node::with(|config| config.receive.timeout = Duration::from_millis(200)).await;
    let channel = channel(node.address).await;
    let expected = (Code::DeadlineExceeded, "REQUEST_TOO_SLOW".to_owned());
    // Also with a part of the length only, and for a call without any message.
    for (path, part) in [
        (INVOKE, 0),
        (INVOKE, 3),
        (INVOKE, 50),
        (APPEND, 0),
        (APPEND, 50),
        (HANDLE, 3),
        (HANDLE, 50),
    ] {
        let sent = message("c-1", 100)[..part].to_vec();
        let status = soon(start(&channel, path, sent)).await.unwrap();
        assert_eq!(reason(&status.unwrap()), expected, "{part} bytes to {path}");
    }
    // A stream without a started message has no such limit.
    let client = node.client().await;
    let mut idle = Handler::connect(&client, "one", "name", 1).await;
    tokio::time::sleep(Duration::from_millis(600)).await;
    idle.subscribe(&[("other", 0)]).await;
}

#[tokio::test]
async fn a_command_runs_although_its_call_is_not_completed() {
    let node = Node::start().await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    let _open = start(&channel(node.address).await, INVOKE, message("c-1", 100_000));
    assert_eq!(handler.received_id().await, "c-1");
}

#[tokio::test]
async fn the_messages_of_a_stream_are_not_added_up() {
    let node = Node::with(|config| config.receive.bytes = 4 * 1024 * 1024).await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 10).await;
    let large = "r".repeat(1_500_000);
    for id in 0..5 {
        let sent = send(&client, command(&id.to_string(), "name"));
        let Told::Delivery(delivery) = handler.told().await else {
            panic!("no delivery");
        };
        handler.say(answer(delivery.id, Answered::Done(done(&large)))).await;
        assert!(matches!(outcome(sent).await, Ok(Outcome::Done(_))));
    }
}

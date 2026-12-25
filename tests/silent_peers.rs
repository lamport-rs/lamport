//! Clients that go silent without closing their connection, as a host that loses power, a
//! cable that is pulled, or a process that is frozen does.
//!
//! A relay that passes nothing on plays them. What such a client held is given up once its
//! connection has been silent for as long as the server lets it: its commands and queries
//! are answered, its segments go to others, and nothing it had begun to append is stored.

use lamport_tests as common;

use std::time::Duration;

use axum::body::Bytes;
use axum::http::{Request, Response};
use common::commands::{Handler, command, dispatch, events_stored, handler_of};
use common::{DEATH_NOTICED, EVENTUALLY, Fixture, Proxy, QUIET, Subscription, queries, subscribe};
use lamport_frontend::proto::grpc::command::command_service_client::CommandServiceClient;
use lamport_frontend::proto::grpc::event::dcb::{AppendEventsRequest, Event as TaggedBody, TaggedEvent};
use lamport_frontend::proto::grpc::streams::persistent_stream_service_client::PersistentStreamServiceClient;
use lamport_frontend::proto::grpc::streams::stream_request::Request as Action;
use lamport_frontend::proto::grpc::streams::stream_signal::Type as Signal;
use lamport_frontend::proto::grpc::streams::{
    InitializationProperties, Open, SequencingPolicy, StreamRequest, StreamSignal,
};
use prost::Message;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

const HANDLER_LOST: &str = "AXONIQ-4001";

/// Longer than a connection may be silent, so a client that is idle for as long is one that
/// the server asked for a sign of life.
const IDLE: Duration = Duration::from_secs(18);

/// Starts a server with a relay in front of it.
async fn server_behind_a_relay() -> (Fixture, Proxy) {
    let fixture = Fixture::start().await;
    fixture.context("default").await;
    let relay = Proxy::start(&fixture.grpc(0)).await;
    (fixture, relay)
}

#[tokio::test]
async fn the_commands_of_a_handler_that_goes_silent_are_answered_and_go_to_another() {
    let (fixture, relay) = server_behind_a_relay().await;
    let name = "commands.silent";
    let mut silent = handler_of(&fixture.channel_through(&relay.url(), "default").await, name).await;
    let sending = fixture.channel("default").await;
    let mut sender = CommandServiceClient::new(sending.clone());
    let pending = tokio::spawn(async move { sender.dispatch(command("c-1", name)).await });
    silent.command().await;

    relay.stall();

    let answer = tokio::time::timeout(DEATH_NOTICED, pending).await;
    assert!(answer.is_ok(), "the command of a silent handler is never answered");
    let answer = answer.unwrap().unwrap().unwrap().into_inner();
    assert_eq!(answer.error_code, HANDLER_LOST, "{answer:?}");

    // It has no share of the commands left, whatever their keys.
    let mut other = Handler::connect(sending.clone(), "handler-2");
    other.permit(10).await;
    other.subscribe(name).await;
    for number in 0..8 {
        let sent = command(&format!("later-{number}"), name);
        let (answer, ()) = tokio::join!(dispatch(&sending, sent), async {
            let received = other.command().await;
            other.answer(&received).await;
        });
        assert_eq!(answer.error_code, "", "{answer:?}");
    }
}

#[tokio::test]
async fn the_queries_of_a_handler_that_goes_silent_are_answered() {
    let (fixture, relay) = server_behind_a_relay().await;
    let name = "queries.silent";
    let handling = fixture.channel_through(&relay.url(), "default").await;
    let mut silent = queries::Handler::of(&handling, "handler-1", "app", name).await;
    let mut responses = queries::ask(&fixture.channel("default").await, queries::query("q-1", name));
    silent.query().await;

    relay.stall();

    let answer = responses.next_within(DEATH_NOTICED).await;
    assert_eq!(answer.map(|answer| answer.error_code), Some(HANDLER_LOST.to_owned()));
}

/// Opens the persistent stream `shared` of four segments as the client `client`, and makes
/// it if there is none.
fn open_stream(
    channel: common::ContextChannel,
    client: &str,
) -> (Subscription<StreamSignal>, mpsc::Sender<StreamRequest>) {
    let (requests, inbound) = mpsc::channel(8);
    let open = Open {
        stream_id: "shared".to_owned(),
        client_id: client.to_owned(),
        initialization_properties: Some(InitializationProperties {
            segments: 4,
            initial_position: 0,
            sequencing_policy: Some(SequencingPolicy {
                policy_name: "SequentialPolicy".to_owned(),
                parameter: Vec::new(),
            }),
            filter: String::new(),
            stream_name: "shared".to_owned(),
        }),
    };
    let request = StreamRequest {
        request: Some(Action::Open(open)),
    };
    requests.try_send(request).expect("room for the first request");
    let signals = subscribe(async move {
        PersistentStreamServiceClient::new(channel)
            .open_stream(ReceiverStream::new(inbound))
            .await
    });
    (signals, requests)
}

/// Reads signals until `count` segments were opened, each within `wait` of the one before.
async fn segments_opened(signals: &mut Subscription<StreamSignal>, count: usize, wait: Duration) -> Vec<i32> {
    let mut opened = Vec::new();
    while opened.len() < count {
        match signals.next_within(wait).await {
            Some(signal) if matches!(signal.r#type, Some(Signal::Open(_))) => opened.push(signal.segment),
            Some(_) => {}
            None => break,
        }
    }
    opened
}

#[tokio::test]
async fn the_segments_of_a_client_that_goes_silent_are_handed_over() {
    let (fixture, relay) = server_behind_a_relay().await;
    let (mut silent, _silent_requests) = open_stream(fixture.channel_through(&relay.url(), "default").await, "silent");
    assert_eq!(segments_opened(&mut silent, 4, EVENTUALLY).await.len(), 4);
    let (mut other, _other_requests) = open_stream(fixture.channel("default").await, "other");
    assert_eq!(segments_opened(&mut other, 2, EVENTUALLY).await.len(), 2);

    relay.stall();

    let handed_over = segments_opened(&mut other, 2, DEATH_NOTICED).await;
    assert_eq!(handed_over.len(), 2, "the silent client keeps its segments");
}

/// What a client that was not silent sees: nothing. Its connection answers for it.
#[tokio::test]
async fn a_handler_that_is_only_idle_stays() {
    let (fixture, relay) = server_behind_a_relay().await;
    let name = "commands.idle";
    let mut idle = handler_of(&fixture.channel_through(&relay.url(), "default").await, name).await;

    tokio::time::sleep(IDLE).await;

    let sending = fixture.channel("default").await;
    let (answer, ()) = tokio::join!(dispatch(&sending, command("c-1", name)), async {
        let received = idle.command().await;
        idle.answer(&received).await;
    });
    assert_eq!(answer.error_code, "", "{answer:?}");
}

/// A call as it goes over HTTP/2, which no client library lets a test break off this way.
fn append_call(address: &str) -> Request<()> {
    Request::post(format!(
        "http://{address}/io.axoniq.axonserver.grpc.event.dcb.DcbEventStore/Append"
    ))
    .header("content-type", "application/grpc")
    .header("te", "trailers")
    .header("axoniq-context", "default")
    .body(())
    .expect("a request")
}

/// One message of a call, as gRPC frames it: not compressed, its length, its bytes.
fn framed(message: &impl Message) -> Bytes {
    let body = message.encode_to_vec();
    let length = u32::try_from(body.len()).expect("a short message");
    [&[0], length.to_be_bytes().as_slice(), &body].concat().into()
}

fn part(name: &str) -> Bytes {
    framed(&AppendEventsRequest {
        condition: None,
        event: vec![TaggedEvent {
            event: Some(TaggedBody {
                identifier: name.to_owned(),
                name: name.to_owned(),
                ..TaggedBody::default()
            }),
            tag: Vec::new(),
        }],
    })
}

/// A server that gives a silent connection up ends its calls with the code for no error,
/// after which the parts received look like all there are. A client can end a call so too,
/// which shows without a wait what becomes of the append.
#[tokio::test]
async fn an_append_broken_off_without_an_error_stores_nothing() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("default").await;
    let address = fixture.grpc(0).trim_start_matches("http://").to_owned();
    let socket = tokio::net::TcpStream::connect(&address).await.unwrap();
    let (mut client, connection) = h2::client::handshake(socket).await.unwrap();
    tokio::spawn(connection);

    // A whole append first: it goes through, and has the node know who leads the context.
    let (stored, mut parts) = client.send_request(append_call(&address), false).unwrap();
    parts.send_data(part("whole"), true).unwrap();
    let stored: Response<h2::RecvStream> = stored.await.unwrap();
    assert_eq!(stored.status(), 200);
    tokio::time::timeout(EVENTUALLY, async {
        while events_stored(&channel).await < 1 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the whole append is stored");

    let (_answer, mut parts) = client.send_request(append_call(&address), false).unwrap();
    parts.send_data(part("half"), false).unwrap();
    // The server has the part by the time it is asked to forget the rest.
    tokio::time::sleep(QUIET).await;
    parts.send_reset(h2::Reason::NO_ERROR);

    tokio::time::sleep(QUIET).await;
    assert_eq!(events_stored(&channel).await, 1, "half an append is stored");
}

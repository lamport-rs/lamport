//! Requests that the server rejects, and the largest ones that it accepts.

mod support;

use std::marker::PhantomData;

use lamport_frontend::proto::commands::handle_request::Kind as Said;
use lamport_frontend::proto::commands::handle_response::Kind as Told;
use lamport_frontend::proto::commands::invoke_response::Outcome;
use lamport_frontend::proto::commands::{
    Command, Done, HandleRequest, InvokeRequest, Subscribe, Subscription, answer::Outcome as Answered, not_run::Reason,
};
use lamport_frontend::proto::events::AppendRequest;
use lamport_server::EventLimits;
use prost::Message as _;
use prost::bytes::{Buf as _, BufMut as _};
use support::{Handler, Node, answer, channel, command, done, open, outcome, permits, reason, send, soon};
use tonic::client::Grpc;
use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tonic::transport::Channel;
use tonic::{Code, Request, Status};

/// Size of a command or an answer.
const MAX_CONTENT_BYTES: usize = 4 * 1024 * 1024 - 64 * 1024;

/// Sends and receives messages as bytes, as a client with another contract does.
#[derive(Default)]
struct Raw(PhantomData<()>);

impl Codec for Raw {
    type Encode = Vec<u8>;
    type Decode = Vec<u8>;
    type Encoder = Self;
    type Decoder = Self;

    fn encoder(&mut self) -> Self {
        Self::default()
    }

    fn decoder(&mut self) -> Self {
        Self::default()
    }
}

impl Encoder for Raw {
    type Item = Vec<u8>;
    type Error = Status;

    fn encode(&mut self, item: Vec<u8>, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        dst.put_slice(&item);
        Ok(())
    }
}

impl Decoder for Raw {
    type Item = Vec<u8>;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Vec<u8>>, Status> {
        Ok(Some(src.copy_to_bytes(src.remaining()).to_vec()))
    }
}

/// Calls `method` with `messages`, and returns how the call fails.
async fn failure(channel: &Channel, method: &'static str, messages: Request<Vec<Vec<u8>>>) -> (Code, String) {
    let mut client = Grpc::new(support::in_default(channel.clone()));
    client.ready().await.unwrap();
    let call = async {
        let messages = messages.map(futures_util::stream::iter);
        let mut responses = client
            .streaming(messages, method.parse().unwrap(), Raw::default())
            .await?
            .into_inner();
        while responses.message().await?.is_some() {}
        Ok::<_, Status>(())
    };
    reason(&soon(call).await.unwrap_err())
}

const INVOKE: &str = "/lamport.commands.v1.CommandsService/Invoke";
const HANDLE: &str = "/lamport.commands.v1.CommandsService/Handle";
const APPEND: &str = "/lamport.events.v1.EventsService/Append";
const READ: &str = "/lamport.events.v1.EventsService/Read";

fn expected(code: Code, reason: &str) -> (Code, String) {
    (code, reason.to_owned())
}

fn invalid() -> (Code, String) {
    expected(Code::InvalidArgument, "REQUEST_INVALID")
}

fn too_large() -> (Code, String) {
    expected(Code::ResourceExhausted, "REQUEST_TOO_LARGE")
}

fn unknown_field() -> (Code, String) {
    expected(Code::Unimplemented, "FIELD_UNKNOWN")
}

/// `message` with a field that no message of the contract has.
fn with_unknown_field(mut message: Vec<u8>) -> Vec<u8> {
    message.extend_from_slice(&[15 << 3, 1]);
    message
}

#[tokio::test]
async fn failures_of_the_grpc_library_have_a_reason() {
    const MIB: usize = 1024 * 1024;
    let limits = EventLimits {
        append_bytes: MIB,
        ..EventLimits::default()
    };
    let node = Node::with(|config| config.events = limits).await;
    let channel = channel(node.address).await;
    let invoke = InvokeRequest {
        command: Some(command("c-1", "name")),
        timeout_ms: None,
    };
    let invoke = invoke.encode_to_vec();
    let opened = HandleRequest {
        kind: Some(open("one")),
    }
    .encode_to_vec();
    let one = |message: &[u8]| Request::new(vec![message.to_vec()]);

    let unknown_method = expected(Code::Unimplemented, "METHOD_UNKNOWN");
    for method in [
        "/lamport.commands.v1.CommandsService/Other",
        "/lamport.other.v1.OtherService/Invoke",
        "/",
    ] {
        assert_eq!(
            failure(&channel, method, one(&invoke)).await,
            unknown_method,
            "{method}"
        );
    }
    let append = AppendRequest {
        write_id: "w-1".to_owned(),
        ..AppendRequest::default()
    }
    .encode_to_vec();
    for (method, message, largest) in [
        (INVOKE, &invoke, 4 * MIB),
        (HANDLE, &opened, 4 * MIB),
        (APPEND, &append, limits.largest_append()),
        (READ, &Vec::new(), 4 * MIB),
    ] {
        let mut compressed = one(message);
        compressed
            .metadata_mut()
            .insert("grpc-encoding", "gzip".parse().unwrap());
        assert_eq!(
            failure(&channel, method, compressed).await,
            expected(Code::Unimplemented, "COMPRESSION_UNKNOWN"),
            "{method}"
        );
        assert_eq!(failure(&channel, method, one(&[0xff])).await, invalid(), "{method}");
        assert_eq!(
            failure(&channel, method, one(&vec![0; largest + 1])).await,
            too_large(),
            "{method}"
        );
        assert_eq!(
            failure(&channel, method, one(&with_unknown_field(message.clone()))).await,
            unknown_field(),
            "{method}"
        );
    }
    // A field of a later message, and a call without its message.
    let later = Request::new(vec![opened.clone(), with_unknown_field(Vec::new())]);
    assert_eq!(failure(&channel, HANDLE, later).await, unknown_field());
    for method in [INVOKE, APPEND, READ] {
        assert_eq!(
            failure(&channel, method, Request::new(Vec::new())).await,
            invalid(),
            "{method}"
        );
    }
}

/// The only status of the server without a reason, as the contract says.
#[tokio::test]
async fn a_call_whose_deadline_has_passed_is_cancelled_without_a_reason() {
    let node = Node::start().await;
    let mut client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    let mut request = Request::new(InvokeRequest {
        command: Some(command("c-1", "name")),
        timeout_ms: None,
    });
    // `Request::set_timeout` would end the call in the client as well.
    request.metadata_mut().insert("grpc-timeout", "300m".parse().unwrap());
    let (status, received) = tokio::join!(soon(client.invoke(request)), handler.received_id());
    let status = status.unwrap_err();
    assert_eq!(received, "c-1");
    assert_eq!(
        (status.code(), status.details()),
        (Code::Cancelled, &[][..]),
        "{status:?}"
    );
}

#[tokio::test]
async fn a_message_has_a_largest_number_of_fields() {
    let node = Node::start().await;
    let client = node.client().await;
    // The field with the message counts too, and a subscription without a load factor has one field.
    let subscribe = |fields: usize| {
        let subscription = Subscription {
            name: "name".to_owned(),
            load_factor: 0,
        };
        Said::Subscribe(Subscribe {
            subscriptions: vec![subscription; (fields - 2) / 2],
        })
    };
    let mut handler = Handler::opened(&client, "one").await;
    handler.say(subscribe(65_536)).await;
    assert!(matches!(handler.told().await, Told::Subscribed(_)));
    handler.say(subscribe(65_538)).await;
    assert_eq!(handler.failure().await, too_large());
}

#[tokio::test]
async fn the_largest_command_and_answer_arrive_and_larger_ones_are_rejected() {
    let node = Node::start().await;
    // A client with the default limit of 4 MiB for a message.
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 2).await;
    let sized = |bytes: usize| {
        let mut command = command("c-1", "name");
        // A payload has a tag and a length of four bytes.
        command.payload = vec![7; bytes - command.encoded_len() - 5];
        assert_eq!(command.encoded_len(), bytes);
        command
    };
    let rejected = outcome(send(&client, sized(MAX_CONTENT_BYTES + 1))).await.unwrap_err();
    assert_eq!(reason(&rejected), too_large());
    let sent = send(&client, sized(MAX_CONTENT_BYTES));
    let (number, received) = handler.received().await;
    assert_eq!(received, sized(MAX_CONTENT_BYTES));

    let answered = |bytes: usize| {
        let outcome = |payload| Answered::Done(done(&"r".repeat(payload)));
        let Said::Answer(largest) = answer(number, outcome(bytes)) else {
            unreachable!("an answer is an answer")
        };
        let around = largest.encoded_len() - bytes;
        outcome(bytes - around)
    };
    handler.say(answer(number, answered(MAX_CONTENT_BYTES))).await;
    let Outcome::Done(Done { result: Some(result) }) = outcome(sent).await.unwrap() else {
        panic!("the command is not done");
    };
    assert!(result.payload.len() > MAX_CONTENT_BYTES - 100);
    handler.say(answer(number, answered(MAX_CONTENT_BYTES + 1))).await;
    assert_eq!(handler.failure().await, too_large());
}

#[tokio::test]
async fn a_command_with_an_invalid_value_is_rejected() {
    let node = Node::start().await;
    let mut client = node.client().await;
    let request = |command: Option<Command>, timeout_ms| InvokeRequest { command, timeout_ms };
    for wrong in [
        request(None, None),
        request(Some(command("", "name")), None),
        request(Some(command("two words", "name")), None),
        request(Some(command("c-1", "")), None),
        request(Some(command("c-1", &"n".repeat(2049))), None),
        request(Some(command("c-1", "name")), Some(0)),
        request(Some(command("c-1", "name")), Some(300_001)),
    ] {
        let status = soon(client.invoke(wrong.clone())).await.unwrap_err();
        assert_eq!(reason(&status), invalid(), "{wrong:?}");
    }
    let most = request(Some(command(&"i".repeat(128), &"n".repeat(2048))), Some(300_000));
    let response = soon(client.invoke(most)).await.unwrap().into_inner();
    assert!(matches!(response.outcome, Some(Outcome::NotRun(_))));
}

#[tokio::test]
async fn an_invalid_message_ends_the_stream_of_a_handler() {
    let node = Node::with(|config| config.limits.subscriptions = 2).await;
    let client = node.client().await;
    for first in [permits(1), open(""), open(&"h".repeat(256))] {
        let mut handler = Handler::silent(&client).await;
        handler.say(first.clone()).await;
        assert_eq!(handler.failure().await, invalid(), "{first:?}");
    }
    for (wrong, expected) in [
        (open("one"), invalid()),
        (permits(0), invalid()),
        (support::subscribe(&[]), invalid()),
        (support::subscribe(&[("", 0)]), invalid()),
        (support::subscribe(&[("name", 10_001)]), invalid()),
        (support::unsubscribe(""), invalid()),
        (answer(1, None), invalid()),
        (answer(0, Answered::Done(done(""))), invalid()),
        (answer(1, Answered::Done(done(""))), invalid()),
        (permits(10_001), too_large()),
        (support::subscribe(&[("a", 0), ("b", 0), ("c", 0)]), too_large()),
    ] {
        let mut handler = Handler::opened(&client, "one").await;
        handler.say(wrong.clone()).await;
        assert_eq!(handler.failure().await, expected, "{wrong:?}");
    }
    let empty = HandleRequest { kind: None }.encode_to_vec();
    let channel = channel(node.address).await;
    assert_eq!(failure(&channel, HANDLE, Request::new(vec![empty])).await, invalid());

    // The largest values.
    let mut handler = Handler::opened(&client, &"h".repeat(255)).await;
    handler.subscribe(&[("a", 10_000), (&"n".repeat(2048), 0)]).await;
    handler.say(permits(10_000)).await;
    handler.subscribe(&[("a", 1)]).await;
    handler.say(permits(1)).await;
    assert_eq!(handler.failure().await, too_large());
}

#[tokio::test]
async fn a_handler_that_leaves_confirmations_unread_loses_its_stream() {
    let node = Node::start().await;
    let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{}", node.address)).unwrap();
    // The smallest window that HTTP/2 starts with, so that few confirmations fit into it.
    let narrow = endpoint.initial_stream_window_size(65_535);
    let client = support::Client::new(support::in_default(narrow.connect().await.unwrap()));
    let mut handler = Handler::opened(&client, "one").await;
    // About 9,400 confirmations of 7 bytes fit into the window, and 100 more can wait. Far more messages
    // after the end would make the HTTP/2 library close the connection.
    for _ in 0..12_000 {
        handler.say(support::subscribe(&[("name", 0)])).await;
    }
    // The server has processed the messages once it no longer has the handler.
    let other = node.client().await;
    soon(async {
        loop {
            match outcome(support::send_for(&other, command("c-1", "name"), Some(10)))
                .await
                .unwrap()
            {
                Outcome::NotRun(not_run) if not_run.reason() == Reason::NoHandler => break,
                Outcome::NotRun(_) => {}
                other => panic!("{other:?}"),
            }
        }
    })
    .await;
    assert_eq!(
        handler.failure().await,
        expected(Code::ResourceExhausted, "LEFT_UNREAD")
    );
}

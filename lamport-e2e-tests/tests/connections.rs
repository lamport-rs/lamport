//! The limit on the number of connections.

mod support;

use std::net::SocketAddr;
use std::time::Duration;

use lamport_frontend::proto::commands::answer::Outcome as Answered;
use lamport_frontend::proto::commands::invoke_response::Outcome;
use lamport_server::GrpcTls;
use lamport_testing::Authority;
use support::contexts::Contexts;
use support::tls::{self, Files, reached};
use support::{Client, Handler, Node, answer, channel, command, done, in_default, outcome, send, soon};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tonic::transport::Endpoint;

/// A client that creates `default`, because a connection for that would count towards the limit.
async fn first_client(node: &Node) -> Client {
    let channel = channel(node.address).await;
    Contexts::on(channel.clone()).create("default").await.unwrap();
    Client::new(in_default(channel))
}

/// Opens a connection. Returns it if the server keeps it.
async fn connect(node: &Node) -> Option<TcpStream> {
    let mut connection = soon(TcpStream::connect(node.address)).await.unwrap();
    // The server sends its settings first on a connection that it serves.
    let read = soon(connection.read_u8()).await;
    read.is_ok().then_some(connection)
}

/// Waits until the server keeps a further connection.
async fn place(node: &Node) {
    while connect(node).await.is_none() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn a_connection_above_the_limit_is_closed_until_another_one_ends() {
    let node = Node::without_contexts(|config| config.connections = 3).await;
    let client = first_client(&node).await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    let first = connect(&node).await.expect("the second connection fits");
    let _second = connect(&node).await.expect("the third connection fits");
    for _ in 0..3 {
        assert!(connect(&node).await.is_none(), "a fourth connection stays open");
    }

    // The others are still served.
    let sent = send(&client, command("c-1", "name"));
    let (delivery, _) = handler.received().await;
    handler.say(answer(delivery, Answered::Done(done("")))).await;
    assert!(matches!(outcome(sent).await, Ok(Outcome::Done(_))));

    drop(first);
    soon(place(&node)).await;
}

/// Otherwise clients that never send a request could use up the limit.
#[tokio::test]
async fn a_connection_that_does_not_start_http_in_time_is_closed() {
    let node = Node::with(|config| config.keepalive.timeout = Duration::from_millis(300)).await;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    // The first bytes of HTTP/2, all but the last one.
    let start = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
    for sent in [&start[..0], &start[..1], &start[..23]] {
        let mut connection = TcpStream::connect(node.address).await.unwrap();
        connection.write_all(sent).await.unwrap();
        let mut received = Vec::new();
        // The end can be a failure, because the server has not read everything.
        let _end = soon(connection.read_to_end(&mut received)).await;
    }
    // A connection that has started stays open without a request.
    handler.subscribe(&[("other", 0)]).await;
}

/// The server can't send such a client the end of the connection either, because nothing fits into the
/// buffers of the system any more.
#[tokio::test]
async fn a_client_that_freezes_while_it_receives_gives_its_connection_back() {
    freeze(None, |address| {
        Endpoint::from_shared(format!("http://{address}")).unwrap()
    })
    .await;
}

#[tokio::test]
async fn a_client_with_tls_that_freezes_while_it_receives_gives_its_connection_back() {
    let authority = Authority::new();
    let files = Files::new(&authority);
    freeze(Some(files.settings.clone()), |address| {
        tls::endpoint(address, &authority, None)
    })
    .await;
}

async fn freeze(tls: Option<GrpcTls>, endpoint: impl FnOnce(SocketAddr) -> Endpoint) {
    let node = Node::without_contexts(|config| {
        config.tls = tls;
        config.connections = 2;
        config.keepalive.interval = Duration::from_millis(300);
        config.keepalive.timeout = Duration::from_secs(1);
    })
    .await;
    let endpoint = endpoint(node.address);
    let channel = soon(endpoint.connect()).await.unwrap();
    Contexts::on(channel.clone()).create("default").await.unwrap();
    let sender = Client::new(in_default(channel));
    let frozen = endpoint.clone();
    // Nothing runs on this runtime after the block, as in a process that is stopped.
    let frozen = tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let handler = runtime.block_on(async {
            // Large windows, so that the system's buffers are the limit and not HTTP/2.
            let endpoint = frozen
                .initial_stream_window_size(1 << 30)
                .initial_connection_window_size(1 << 30);
            let client = Client::new(in_default(endpoint.connect().await.unwrap()));
            let mut handler = Handler::connect(&client, "one", "name", 1_000).await;
            // The answer shows that the server has the permits.
            handler.subscribe(&[("other", 0)]).await;
            handler
        });
        (runtime, handler)
    });
    let (runtime, _handler) = frozen.await.unwrap();

    let sent: Vec<_> = (0..500)
        .map(|number| {
            let mut command = command(&number.to_string(), "name");
            command.payload = vec![0; 30_000];
            send(&sender, command)
        })
        .collect();
    for sent in sent {
        assert!(
            !matches!(outcome(sent).await, Ok(Outcome::Done(_))),
            "the frozen handler answered"
        );
    }
    // Longer than `soon`, because the last free bytes of the buffers can each take another timeout.
    let place = tokio::time::timeout(Duration::from_secs(20), reached(&endpoint));
    place.await.expect("the frozen client keeps its connection");
    runtime.shutdown_background();
}

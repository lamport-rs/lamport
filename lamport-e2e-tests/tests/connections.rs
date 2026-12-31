//! The limit on the number of connections.

mod support;

use std::time::Duration;

use lamport_frontend::proto::commands::answer::Outcome as Answered;
use lamport_frontend::proto::commands::invoke_response::Outcome;
use support::{Handler, Node, answer, command, done, outcome, send, soon};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

/// Opens a connection. Returns it if the server keeps it.
async fn connect(node: &Node) -> Option<TcpStream> {
    let mut connection = soon(TcpStream::connect(node.address)).await.unwrap();
    // The server sends its settings first on a connection that it serves.
    let read = soon(connection.read_u8()).await;
    read.is_ok().then_some(connection)
}

#[tokio::test]
async fn a_connection_above_the_limit_is_closed_until_another_one_ends() {
    let node = Node::with(|config| config.connections = 3).await;
    let client = node.client().await;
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
    let again = async {
        while connect(&node).await.is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    soon(again).await;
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

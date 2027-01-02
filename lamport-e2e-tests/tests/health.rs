//! What the health checks return while a server starts, runs and stops.

mod support;

use std::net::SocketAddr;
use std::time::Duration;

use lamport_server::{Config, Server};
use lamport_testing::{Postgres, Relay, free_port};
use support::contexts::Contexts;
use support::events::postgres_on;
use support::{Handler, Node, command, reason, send, soon};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

/// Returns the status of the response to `request`, such as `GET /health/live`, and its body.
async fn ask(address: SocketAddr, request: &str) -> (u16, String) {
    let mut connection = soon(TcpStream::connect(address)).await.unwrap();
    let request = format!("{request} HTTP/1.1\r\nhost: {address}\r\n\r\n");
    connection.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    // Until the server closes the connection.
    soon(connection.read_to_string(&mut response)).await.unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, body.to_owned())
}

/// The statuses of the checks for liveness and for readiness.
async fn health(address: SocketAddr) -> (u16, u16) {
    let (live, _) = ask(address, "GET /health/live").await;
    let (ready, _) = ask(address, "GET /health/ready").await;
    (live, ready)
}

#[tokio::test]
async fn a_running_server_is_alive_and_ready() {
    let node = Node::start().await;
    let ask = async |request| ask(node.metrics_address, request).await;
    assert_eq!(ask("GET /health/live").await, (200, "alive\n".to_owned()));
    assert_eq!(ask("GET /health/ready").await, (200, "ready\n".to_owned()));
    assert_eq!(ask("HEAD /health/ready").await, (200, String::new()));
    assert_eq!(ask("GET /health").await.0, 404);
    assert_eq!(ask("POST /health/live").await.0, 404);
}

/// An orchestrator would restart it otherwise, for example during a long change of the tables.
#[tokio::test]
async fn a_server_that_waits_for_its_database_is_alive_and_not_ready() {
    // Accepts connections, and never answers.
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let metrics_address = ([127, 0, 0, 1], free_port()).into();
    let config = Config {
        database: postgres_on(silent.local_addr().unwrap().port()),
        metrics_address,
        ..Config::default()
    };
    let starting = tokio::spawn(Server::bind(config));
    let _connection = soon(silent.accept()).await.unwrap();
    assert_eq!(health(metrics_address).await, (200, 503));
    starting.abort();
    assert!(starting.await.unwrap_err().is_cancelled());
    soon(async { while TcpStream::connect(metrics_address).await.is_ok() {} }).await;
}

#[tokio::test]
async fn postgres_a_server_without_its_database_is_alive_and_ready() {
    let postgres = Postgres::start().await;
    let mut relay = Relay::start(postgres.port()).await;
    let node = Node::with(|config| config.database = postgres_on(relay.port())).await;
    assert_eq!(health(node.metrics_address).await, (200, 200));

    relay.refuse().await;
    relay.close();
    let error = Contexts::of(&node).await.list().await.unwrap_err();
    assert_eq!(reason(&error).1, "DATABASE_AWAY");
    assert_eq!(health(node.metrics_address).await, (200, 200));
}

#[tokio::test]
async fn a_server_that_shuts_down_is_alive_and_not_ready() {
    let node = Node::with(|config| config.drain = Duration::from_secs(2)).await;
    let address = node.metrics_address;
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    let _sent = send(&client, command("c-1", "name"));
    handler.received().await;
    assert_eq!(health(address).await, (200, 200));

    let ended = node.stop();
    handler.told().await;
    assert_eq!(health(address).await, (200, 503));
    assert!(!ended.is_finished(), "the server waits for the answer");
    soon(ended).await.unwrap().unwrap();
    soon(async { while TcpStream::connect(address).await.is_ok() {} }).await;
}

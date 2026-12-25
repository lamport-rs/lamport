//! Spreading the clients of an application over the nodes: a client that asks where to
//! connect is sent to the node that holds fewest of its application, and a node that holds
//! too many asks one to connect again.

use std::time::Duration;

use lamport_tests as common;

use common::{EVENTUALLY, Fixture, QUIET, next};
use lamport_frontend::proto::grpc::control::platform_inbound_instruction::Request as Inbound;
use lamport_frontend::proto::grpc::control::platform_outbound_instruction::Request as Outbound;
use lamport_frontend::proto::grpc::control::platform_service_client::PlatformServiceClient;
use lamport_frontend::proto::grpc::control::{
    ClientIdentification, PlatformInboundInstruction, PlatformInfo, PlatformOutboundInstruction,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Streaming;

/// A rate at which no server of a test asks a client to connect again before the test ends.
const NEVER: Duration = Duration::from_secs(3600);

fn identification(client_id: &str, component: &str) -> ClientIdentification {
    ClientIdentification {
        client_id: client_id.to_owned(),
        component_name: component.to_owned(),
        version: "5.0.0".to_owned(),
        ..ClientIdentification::default()
    }
}

/// An application's platform connection. The client leaves when it is dropped.
struct Client {
    instructions: Streaming<PlatformOutboundInstruction>,
    _requests: mpsc::Sender<PlatformInboundInstruction>,
}

/// Connects the instance `client_id` of the application `component` to a server.
async fn connect(fixture: &Fixture, server: usize, client_id: &str, component: &str) -> Client {
    let (requests, inbound) = mpsc::channel(8);
    requests
        .send(PlatformInboundInstruction {
            request: Some(Inbound::Register(identification(client_id, component))),
            instruction_id: "register".to_owned(),
        })
        .await
        .unwrap();
    let mut instructions = PlatformServiceClient::new(fixture.channel_to(server, "orders").await)
        .open_stream(ReceiverStream::new(inbound))
        .await
        .expect("the call opens")
        .into_inner();
    let acknowledged = next(&mut instructions).await;
    assert!(
        matches!(acknowledged.request, Some(Outbound::Ack(_))),
        "{acknowledged:?}"
    );
    Client {
        instructions,
        _requests: requests,
    }
}

/// Asks a server where the instance `client_id` of the application `component` is to connect.
async fn ask(fixture: &Fixture, server: usize, client_id: &str, component: &str) -> PlatformInfo {
    PlatformServiceClient::new(fixture.channel_to(server, "orders").await)
        .get_platform_server(identification(client_id, component))
        .await
        .unwrap()
        .into_inner()
}

/// Asks a server where a client of `component` is to connect until it names `node`.
async fn sent_to(fixture: &Fixture, server: usize, component: &str, node: &str) -> PlatformInfo {
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    loop {
        let info = ask(fixture, server, "newcomer", component).await;
        if info.primary.as_ref().is_some_and(|primary| primary.node_name == node) {
            return info;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "a client of {component} is sent to {info:?}, not to {node}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Waits for a client to be asked to connect again. Returns whether it was, within `wait`.
async fn asked_to_reconnect(client: &mut Client, wait: Duration) -> bool {
    let asked = async {
        loop {
            match client.instructions.message().await {
                Ok(Some(instruction)) if matches!(instruction.request, Some(Outbound::RequestReconnect(_))) => {
                    return true;
                }
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => return false,
            }
        }
    };
    tokio::time::timeout(wait, asked).await.unwrap_or(false)
}

async fn two_servers(rate: Duration) -> Fixture {
    let mut fixture = Fixture::without_servers("node", lamport_server::Access::open()).await;
    fixture.balance_clients(rate);
    fixture.add_server().await;
    fixture.add_server().await;
    fixture
}

#[tokio::test]
async fn a_client_is_sent_to_the_node_that_holds_fewest_of_its_application() {
    let fixture = two_servers(NEVER).await;
    let _first = connect(&fixture, 0, "shop-1", "shop").await;

    let info = sent_to(&fixture, 0, "shop", "node-1").await;
    assert!(!info.same_connection);
    let primary = info.primary.unwrap();
    assert_eq!(primary.host_name, "localhost");
    assert_eq!(fixture.grpc(1), format!("http://127.0.0.1:{}", primary.grpc_port));

    // The node that holds fewest keeps who asks it.
    let info = ask(&fixture, 1, "newcomer", "shop").await;
    assert!(info.same_connection);
    assert_eq!(info.primary.unwrap().node_name, "node-1");

    // Another application is spread on its own, and a client that does not say who it is
    // stays where it asked.
    assert!(ask(&fixture, 0, "newcomer", "billing").await.same_connection);
    assert!(ask(&fixture, 0, "", "shop").await.same_connection);
}

#[tokio::test]
async fn a_node_that_holds_too_many_clients_asks_one_to_connect_again() {
    // Long enough for the client that is asked to be back before the node counts again: until it
    // is, the node holds two more than the other and asks the next one.
    let rate = Duration::from_secs(2);
    let fixture = two_servers(rate).await;
    let mut clients = Vec::new();
    for client in 0..3 {
        clients.push(connect(&fixture, 0, &format!("shop-{client}"), "shop").await);
    }

    // One of the three is asked, and does what a client does: it asks where to connect and
    // connects there.
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    let moved = loop {
        let mut asked = None;
        for (index, client) in clients.iter_mut().enumerate() {
            if asked_to_reconnect(client, Duration::from_millis(50)).await {
                asked = Some(index);
                break;
            }
        }
        if let Some(index) = asked {
            break clients.remove(index);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no client was asked to connect again"
        );
    };
    let info = sent_to(&fixture, 0, "shop", "node-1").await;
    assert!(!info.same_connection);
    drop(moved);
    let _moved = connect(&fixture, 1, "shop-moved", "shop").await;

    // Two here and one there is as even as three clients get: the others are left alone.
    for client in &mut clients {
        assert!(!asked_to_reconnect(client, rate).await);
    }
}

#[tokio::test]
async fn clients_stay_where_they_connect_when_they_are_not_spread() {
    let mut fixture = Fixture::start().await;
    fixture.add_server().await;
    let _first = connect(&fixture, 0, "shop-1", "shop").await;
    let _second = connect(&fixture, 0, "shop-2", "shop").await;

    tokio::time::sleep(QUIET).await;
    let info = ask(&fixture, 0, "newcomer", "shop").await;
    assert!(info.same_connection);
    assert_eq!(info.primary.unwrap().node_name, "node-0");
}

/// A node that dies says nothing, and its registration stays until it is old. A client that is
/// sent there leaves a connection that works for one that cannot be made.
#[tokio::test]
async fn no_client_is_sent_to_a_node_that_stopped_refreshing_its_registration() {
    let rate = Duration::from_secs(1);
    let mut fixture = two_servers(rate).await;
    let mut first = connect(&fixture, 0, "shop-1", "shop").await;
    sent_to(&fixture, 0, "shop", "node-1").await;

    fixture.crash(1);
    fixture
        .in_database("UPDATE nodes SET seen_at = now() - interval '6 seconds' WHERE name = 'node-1'")
        .await;
    let old = fixture
        .in_database("SELECT count(*) FROM nodes WHERE name = 'node-1' AND seen_at < now() - interval '5 seconds'")
        .await;
    assert_eq!(old.trim(), "1", "the node is still registered, and gone");

    let info = ask(&fixture, 0, "newcomer", "shop").await;
    assert!(info.same_connection, "sent to {info:?}");

    // Nor is one that is connected asked to go there: this node has two more than the other.
    let mut second = connect(&fixture, 0, "shop-2", "shop").await;
    assert!(!asked_to_reconnect(&mut first, rate * 2).await);
    assert!(!asked_to_reconnect(&mut second, rate).await);
}

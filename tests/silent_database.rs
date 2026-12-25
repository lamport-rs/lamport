//! What a node hears of the other nodes while its database cannot be reached, and after.
//!
//! The node's event store runs here by itself, on a database behind a relay.

use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use lamport_tests as common;

use common::{EVENTUALLY, Fixture, Proxy};
use lamport_eventstore::{EventStore, Node};
use lamport_persistence::Store;
use lamport_server::Access;

/// Longer than a node lets pass between two refreshes of its registration, three times over.
const THREE_HEARTBEATS: Duration = Duration::from_secs(6);

/// The event store of a node that reaches its database through a relay.
struct Behind {
    events: Arc<EventStore>,
    relay: Proxy,
    _fixture: Fixture,
}

impl Behind {
    /// Starts it, and returns once it hears of changes.
    async fn start() -> Self {
        let fixture = Fixture::without_servers("node", Access::open()).await;
        let url = fixture.database_url();
        let (_, address) = url.rsplit_once('@').expect("the URL names a user");
        let (address, database) = address.split_once('/').expect("the URL names a database");
        let relay = Proxy::start(address).await;
        let relayed = format!("postgres://postgres:postgres@127.0.0.1:{}/{database}", relay.port());
        let events = Arc::new(EventStore::new(Store::connect(&relayed).await.unwrap()));
        let running = Arc::clone(&events);
        tokio::spawn(async move {
            let node = Node {
                name: "behind".to_owned(),
                host_name: "localhost".to_owned(),
                grpc_port: 1,
                http_port: 1,
            };
            running.run(&node, pending()).await;
        });
        let behind = Self {
            events,
            relay,
            _fixture: fixture,
        };
        behind.listens().await;
        behind
    }

    async fn listens(&self) {
        tokio::time::timeout(EVENTUALLY, async {
            while !self.events.listening() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the node hears of changes");
    }
}

#[tokio::test]
async fn a_lost_subscription_is_made_again_without_haste() {
    let node = Behind::start().await;
    let mut changed = node.events.watch("orders");
    changed.mark_unchanged();

    // Every connection is accepted and closed at once.
    node.relay.disable();
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(node.events.subscription_interruptions(), 1, "one subscription was lost");
    assert!(!node.events.listening());
    assert!(
        !changed.has_changed().unwrap(),
        "nobody is sent to read a database that is away"
    );

    node.relay.enable();
    tokio::time::timeout(EVENTUALLY, changed.changed())
        .await
        .expect("streams look for what they missed once the database is back")
        .unwrap();
    node.listens().await;
}

#[tokio::test]
async fn streams_look_again_however_long_the_subscription_was_away() {
    let node = Behind::start().await;
    node.relay.disable();
    tokio::time::sleep(Duration::from_millis(50)).await;
    // New connections are taken, and never answered.
    node.relay.stall();
    tokio::time::sleep(THREE_HEARTBEATS).await;
    let mut changed = node.events.watch("orders");
    changed.mark_unchanged();

    node.relay.enable();
    tokio::time::timeout(EVENTUALLY, changed.changed())
        .await
        .expect("streams look for what they missed")
        .unwrap();
}

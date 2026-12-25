//! What a node hears of the other nodes while its database cannot be reached, and after.
//!
//! The node's event store runs here by itself, on a database behind a relay.

use std::future::pending;
use std::sync::Arc;
use std::time::Duration;

use lamport_tests as common;

use common::{EVENTUALLY, Fixture, Proxy};
use lamport_eventstore::{EventStore, Node};
use lamport_persistence::{Change, Database, Store};
use lamport_server::Access;

/// Longer than a node lets pass between two refreshes of its registration, three times over.
const THREE_HEARTBEATS: Duration = Duration::from_secs(6);

/// The event store of a node that reaches its database through a relay.
struct Behind {
    events: Arc<EventStore>,
    relay: Proxy,
    _fixture: Fixture,
}

/// Starts a relay to the fixture's database, and returns the URL of the database behind it.
async fn relay_to(fixture: &Fixture) -> (Proxy, String) {
    let url = fixture.database_url();
    let (_, address) = url.rsplit_once('@').expect("the URL names a user");
    let (address, database) = address.split_once('/').expect("the URL names a database");
    let relay = Proxy::start(address).await;
    let relayed = format!("postgres://postgres:postgres@127.0.0.1:{}/{database}", relay.port());
    (relay, relayed)
}

impl Behind {
    /// Starts it, and returns once it hears of changes.
    async fn start() -> Self {
        let fixture = Fixture::without_servers("node", Access::open()).await;
        let (relay, relayed) = relay_to(&fixture).await;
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

/// The host of the database vanishes: nothing is closed, and nothing is answered any more.
#[tokio::test]
async fn a_feed_whose_database_went_silent_says_so() {
    let fixture = Fixture::without_servers("node", Access::open()).await;
    let (relay, relayed) = relay_to(&fixture).await;
    let store = Store::connect(&relayed).await.unwrap();
    let mut changes = store.changes().await.unwrap();

    relay.stall();
    let heard = tokio::time::timeout(Duration::from_secs(15), changes.next())
        .await
        .expect("the feed says that it hears nothing");
    assert_eq!(heard, Change::Interrupted);

    // A subscription to a database that takes connections and answers none fails as well.
    let subscribed = tokio::time::timeout(Duration::from_secs(10), store.changes())
        .await
        .expect("subscribing is given up");
    subscribed.map(|_feed| ()).unwrap_err();
}

/// A feed on which nothing happens is no feed whose database is away.
#[tokio::test]
async fn a_feed_goes_on_after_a_long_silence() {
    let fixture = Fixture::without_servers("node", Access::open()).await;
    let store = Store::connect(fixture.database_url()).await.unwrap();
    let mut changes = store.changes().await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(12), changes.next())
            .await
            .is_err(),
        "nothing happened"
    );
    assert!(store.create_context("orders").await.unwrap());
    let heard = tokio::time::timeout(EVENTUALLY, changes.next()).await.unwrap();
    assert_eq!(heard, Change::Created("orders".to_owned()));
}

/// Another host took over from the one that vanished, and the node still holds a connection
/// to that one.
#[tokio::test]
async fn an_idle_connection_that_went_silent_holds_nothing_up() {
    let fixture = Fixture::without_servers("node", Access::open()).await;
    let (relay, relayed) = relay_to(&fixture).await;
    let store = Store::open(&Database::Postgres {
        url: relayed,
        replica_url: None,
        session_url: None,
        connections: Some(1),
        event_cache: None,
    })
    .await
    .unwrap();
    store.contexts().await.unwrap();
    // Longer than a connection may be idle and still be used without being asked.
    tokio::time::sleep(Duration::from_millis(1500)).await;

    relay.strand();
    tokio::time::timeout(Duration::from_secs(5), store.contexts())
        .await
        .expect("another connection is made")
        .unwrap();
}

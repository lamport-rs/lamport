//! What a node hears of the other nodes while its database cannot be reached, and after.
//!
//! The node's event store runs here by itself, on a database behind a relay.

use std::future::pending;
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use lamport_tests as common;

use common::commands::{command, dispatch, handler_of};
use common::log::Log;
use common::queries::{Handler as QueryHandler, ask, query};
use common::{EVENTUALLY, Fixture, Proxy, QUIET, native};
use lamport_eventstore::{EventStore, Node, Watch};
use lamport_frontend_native::proto::AppendRequest;
use lamport_persistence::{Change, Database, NewDcbEvent, Store};
use lamport_server::Access;
use sqlx::Connection as _;

/// Longer than a node lets pass between two refreshes of its registration, three times over.
const THREE_HEARTBEATS: Duration = Duration::from_secs(6);

/// The event store of a node that reaches its database through a relay.
struct Behind {
    events: Arc<EventStore>,
    store: Store,
    relay: Proxy,
    fixture: Fixture,
}

/// Longer than a node takes to notice that its database went silent: 10 seconds.
const NOTICED: Duration = Duration::from_secs(15);

/// A transaction that keeps everybody else from some tables.
struct Lock(sqlx::PgConnection);

impl Lock {
    async fn on(fixture: &Fixture, tables: &str) -> Self {
        let mut holder = sqlx::PgConnection::connect(fixture.database_url()).await.unwrap();
        let lock = format!("BEGIN; LOCK TABLE {tables} IN ACCESS EXCLUSIVE MODE");
        sqlx::raw_sql(&lock).execute(&mut holder).await.unwrap();
        Self(holder)
    }

    /// Returns once `statements` wait for the tables.
    async fn holds_up(&mut self, statements: i64) {
        tokio::time::timeout(EVENTUALLY, async {
            let waiting = "SELECT count(*) FROM pg_locks WHERE NOT granted";
            while sqlx::query_scalar::<_, i64>(waiting)
                .fetch_one(&mut self.0)
                .await
                .unwrap()
                < statements
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the statements wait");
    }

    async fn release(mut self) {
        sqlx::raw_sql("ROLLBACK").execute(&mut self.0).await.unwrap();
    }
}

/// Appends an event to `orders` under the identifier `receipt`.
async fn append(store: &Store, receipt: &str) -> Result<(), lamport_persistence::Error> {
    let event = NewDcbEvent {
        timestamp: 1_000,
        name: "OrderPlaced".to_owned(),
        tags: Vec::new(),
        body: Vec::new(),
    };
    store
        .append_dcb_events("orders", None, Some(receipt), None, vec![event])
        .await
        .map(|_appended| ())
}

/// Returns the address and the name of the fixture's database.
fn address_of(fixture: &Fixture) -> (String, String) {
    let (_, address) = fixture.database_url().rsplit_once('@').expect("the URL names a user");
    let (address, database) = address.split_once('/').expect("the URL names a database");
    (address.to_owned(), database.to_owned())
}

/// Starts a relay to the fixture's database, and returns the URL of the database behind it.
async fn relay_to(fixture: &Fixture) -> (Proxy, String) {
    let (address, database) = address_of(fixture);
    let relay = Proxy::start(&address).await;
    let relayed = format!("postgres://postgres:postgres@127.0.0.1:{}/{database}", relay.port());
    (relay, relayed)
}

impl Behind {
    /// Starts it, and returns once it hears of changes.
    async fn start() -> Self {
        let fixture = Fixture::without_servers("node", Access::open()).await;
        let (relay, relayed) = relay_to(&fixture).await;
        let store = Store::connect(&relayed).await.unwrap();
        Self::on(store, relay, fixture).await
    }

    /// Starts it on `store`, and returns once it hears of changes.
    async fn on(store: Store, relay: Proxy, fixture: Fixture) -> Self {
        let events = Arc::new(EventStore::new(store.clone()));
        let running = Arc::clone(&events);
        tokio::spawn(async move {
            let node = Node {
                name: "behind".to_owned(),
                host_name: "localhost".to_owned(),
                grpc_port: 1,
                http_port: 1,
            };
            running.run(&node, pending(), Duration::ZERO).await;
        });
        let behind = Self {
            events,
            store,
            relay,
            fixture,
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

/// Has `lose` take the database's host from a node while an append and every connection the node
/// may have wait for an answer, and another host take over. The node must be itself again.
async fn goes_on_with_the_next(lose: impl FnOnce(&Proxy)) {
    let node = Behind::start().await;
    node.store.create_context("orders").await.unwrap();
    let mut lock = Lock::on(&node.fixture, "append_receipts, persistent_streams").await;
    let appending = node.store.clone();
    let appending = tokio::spawn(async move { append(&appending, "first").await });
    let connections = Database::DEFAULT_CONNECTIONS;
    let waiting: Vec<_> = (0..connections)
        .map(|_| {
            let reading = node.store.clone();
            tokio::spawn(async move { reading.streams("orders").await })
        })
        .collect();
    lock.holds_up(1 + i64::from(connections)).await;

    // The answers come when nobody is there any more to pass them on.
    lose(&node.relay);
    lock.release().await;

    tokio::time::timeout(NOTICED, async {
        for waits in waiting {
            waits.await.unwrap().expect_err("the answer was lost");
        }
    })
    .await
    .expect("nothing waits for a host that is gone");
    // It was not sent to commit, so the node writes it again itself, once the database freed the
    // context: when the transaction before stood still for 5 seconds.
    tokio::time::timeout(EVENTUALLY, appending)
        .await
        .expect("the append does not wait for a host that is gone")
        .unwrap()
        .expect("it is stored through the next one");
    tokio::time::timeout(Duration::from_secs(5), node.store.contexts())
        .await
        .expect("connections are free")
        .unwrap();
    append(&node.store, "second").await.unwrap();
    assert_eq!(node.store.next_position("orders").await.unwrap(), 2);
    node.listens().await;
}

#[tokio::test]
async fn a_node_whose_database_went_silent_goes_on_with_the_next() {
    goes_on_with_the_next(Proxy::strand).await;
}

/// A host that is back within seconds knows nothing of the connections. It says so to the one
/// that is used, and not to those on which the node waits for an answer.
#[tokio::test]
async fn a_node_whose_database_came_back_at_once_does_not_wait_for_an_old_answer() {
    goes_on_with_the_next(Proxy::forget).await;
}

/// The host may vanish while the node has no subscription that could go silent.
#[tokio::test]
async fn a_statement_ends_when_the_node_cannot_subscribe() {
    let fixture = Fixture::without_servers("node", Access::open()).await;
    let (relay, relayed) = relay_to(&fixture).await;
    let store = Store::connect(&relayed).await.unwrap();
    store.create_context("orders").await.unwrap();
    let _heard = store.changes().await.unwrap();
    store.share("orders");
    let mut lock = Lock::on(&fixture, "persistent_streams, dcb_events").await;
    let (reading, following) = (store.clone(), store.clone());
    let waiting = tokio::spawn(async move { reading.streams("orders").await });
    let for_all = tokio::spawn(async move { following.fill("orders", || {}).await });
    lock.holds_up(2).await;

    relay.stall();
    store.changes().await.map(|_feed| ()).unwrap_err();
    let ended = tokio::time::timeout(Duration::from_secs(1), waiting).await;
    let ended = ended.expect("the statement is given up with the subscription");
    ended.unwrap().unwrap_err();
    let ended = tokio::time::timeout(Duration::from_secs(1), for_all).await;
    ended.expect("the read for all streams is, too").unwrap();
}

/// The database closes a connection by itself only where it still runs.
#[tokio::test]
async fn a_subscription_that_was_closed_ends_no_statement() {
    let fixture = Fixture::without_servers("node", Access::open()).await;
    let store = Store::connect(fixture.database_url()).await.unwrap();
    let mut changes = store.changes().await.unwrap();
    let mut lock = Lock::on(&fixture, "persistent_streams").await;
    let reading = store.clone();
    let waiting = tokio::spawn(async move { reading.streams("orders").await });
    lock.holds_up(1).await;

    let closed =
        fixture.in_database("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'LISTEN%'");
    assert_eq!(closed.await, "t");
    let heard = tokio::time::timeout(EVENTUALLY, changes.next()).await.unwrap();
    assert_eq!(heard, Change::Interrupted);
    store.changes().await.unwrap();
    lock.release().await;
    let streams = waiting.await.unwrap().expect("the statement is answered");
    assert_eq!(streams.len(), 0);
}

/// A database that starts, or has no connection left, is still the one that was asked.
#[tokio::test]
async fn a_database_that_takes_no_connection_ends_no_statement() {
    let fixture = Fixture::without_servers("node", Access::open()).await;
    let (mut relay, relayed) = relay_to(&fixture).await;
    let store = Store::connect(&relayed).await.unwrap();
    let mut lock = Lock::on(&fixture, "contexts").await;
    let reading = store.clone();
    let waiting = tokio::spawn(async move { reading.contexts().await });
    lock.holds_up(1).await;

    relay.refuse().await;
    store.changes().await.map(|_feed| ()).unwrap_err();
    lock.release().await;
    let contexts = waiting.await.unwrap().expect("the statement is answered");
    assert_eq!(contexts.len(), 0);
}

/// Relays `connections` to the database of `fixture`, and takes every other without a word, as
/// a database does whose connections the others were faster to take. Returns the store's URL.
async fn relay_only(fixture: &Fixture, connections: Arc<AtomicUsize>) -> String {
    let (address, database) = address_of(fixture);
    let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut unheard = Vec::new();
        while let Ok((mut client, _)) = listener.accept().await {
            let left = connections.try_update(Ordering::Relaxed, Ordering::Relaxed, |left| left.checked_sub(1));
            if left.is_err() {
                unheard.push(client);
                continue;
            }
            let mut server = tokio::net::TcpStream::connect(&address).await.unwrap();
            tokio::spawn(async move { tokio::io::copy_bidirectional(&mut client, &mut server).await });
        }
    });
    format!("postgres://postgres:postgres@127.0.0.1:{port}/{database}")
}

/// That it took a connection a moment ago says that it is there.
#[tokio::test]
async fn a_database_whose_next_connection_goes_to_another_ends_no_statement() {
    let fixture = Fixture::without_servers("node", Access::open()).await;
    let connections = Arc::new(AtomicUsize::new(100));
    let store = Store::connect(&relay_only(&fixture, Arc::clone(&connections)).await)
        .await
        .unwrap();
    let mut lock = Lock::on(&fixture, "contexts").await;
    let reading = store.clone();
    let waiting = tokio::spawn(async move { reading.contexts().await });
    lock.holds_up(1).await;

    connections.store(1, Ordering::Relaxed);
    store.changes().await.map(|_feed| ()).unwrap_err();
    assert_eq!(connections.load(Ordering::Relaxed), 0);
    lock.release().await;
    let contexts = waiting.await.unwrap().expect("the statement is answered");
    assert_eq!(contexts.len(), 0);
}

/// A database that restarts takes no connection for some seconds, and then is there again.
#[tokio::test]
async fn a_database_that_takes_connections_again_ends_no_statement() {
    let fixture = Fixture::without_servers("node", Access::open()).await;
    let (mut relay, relayed) = relay_to(&fixture).await;
    let store = Store::connect(&relayed).await.unwrap();
    let mut lock = Lock::on(&fixture, "contexts").await;
    let reading = store.clone();
    let waiting = tokio::spawn(async move { reading.contexts().await });
    lock.holds_up(1).await;

    relay.refuse().await;
    let subscribing = tokio::spawn(async move {
        while store.changes().await.is_err() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    tokio::time::sleep(Duration::from_millis(3_500)).await;
    relay.admit();
    tokio::time::timeout(NOTICED, subscribing)
        .await
        .expect("the node subscribes again")
        .unwrap();
    lock.release().await;
    waiting.await.unwrap().expect("the statement is answered");
}

/// Others take the handlers of a node whose registration is old for gone, and run the commands
/// it accepted.
#[tokio::test]
async fn a_node_whose_reads_hold_every_connection_still_serves() {
    let fixture = Fixture::start().await;
    let mut lock = Lock::on(&fixture, "dcb_snapshots").await;
    let connections = Database::DEFAULT_CONNECTIONS;
    let contexts = format!("{}/api/v1/contexts", fixture.http(0));
    let waiting: Vec<_> = (0..=connections)
        .map(|_| tokio::spawn(reqwest::get(contexts.clone())))
        .collect();
    lock.holds_up(i64::from(connections)).await;

    let health = reqwest::get(format!("{}/health", fixture.http(0))).await.unwrap();
    let (status, report) = (health.status(), health.text().await.unwrap());
    assert_eq!(status, 200, "{report}");
    let registered = fixture.in_database("SELECT seen_at FROM nodes").await;
    let refreshed = tokio::time::timeout(THREE_HEARTBEATS, async {
        while fixture.in_database("SELECT seen_at FROM nodes").await == registered {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    assert!(
        refreshed.await.is_ok(),
        "the registration of {registered} was not refreshed"
    );

    lock.release().await;
    for answer in waiting {
        assert_eq!(answer.await.unwrap().unwrap().status(), 200);
    }
}

/// Its registration says that it is there, so the others must be told what it handles, and it what
/// they do. Whatever clients read meanwhile, queries need nothing of the database themselves.
#[tokio::test]
async fn a_node_whose_reads_hold_every_connection_shares_its_handlers_with_the_others() {
    let Some(fixture) = common::commands::nodes("held", 2).await else {
        return;
    };
    let (held, free) = (
        fixture.channel_to(0, "default").await,
        fixture.channel_to(1, "default").await,
    );
    let mut lock = Lock::on(&fixture, "dcb_snapshots").await;
    let connections = Database::DEFAULT_CONNECTIONS;
    let contexts = format!("{}/api/v1/contexts", fixture.http(0));
    let waiting: Vec<_> = (0..=connections)
        .map(|_| tokio::spawn(reqwest::get(contexts.clone())))
        .collect();
    lock.holds_up(i64::from(connections)).await;

    // They connect once no connection is to be had.
    for (channel, client, name) in [
        (&held, "handler-1", "orders.here"),
        (&free, "handler-2", "orders.there"),
    ] {
        let mut handler = QueryHandler::of(channel, client, "app", name).await;
        handler.permit(10_000).await;
        tokio::spawn(async move {
            loop {
                if let Some(query) = handler.query_soon().await {
                    handler.answer(&query).await;
                }
            }
        });
    }
    let codes = async || {
        let here = ask(&free, query("q-1", "orders.here")).next().await;
        let there = ask(&held, query("q-2", "orders.there")).next().await;
        [here.error_code, there.error_code]
    };
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    let mut answered = codes().await;
    while answered != ["", ""] && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(QUIET).await;
        answered = codes().await;
    }
    assert_eq!(
        answered,
        ["", ""],
        "asked through the other node, of each node's handler"
    );

    lock.release().await;
    for answer in waiting {
        assert_eq!(answer.await.unwrap().unwrap().status(), 200);
    }
}

/// Far more than one transaction takes, so that they would be given up one after another.
#[tokio::test]
async fn appends_are_answered_together_when_no_host_takes_the_place_of_the_one_that_vanished() {
    let node = Behind::start().await;
    node.store.create_context("orders").await.unwrap();
    let mut lock = Lock::on(&node.fixture, "append_receipts").await;
    let appending = |number: usize| {
        let store = node.store.clone();
        tokio::spawn(async move { append(&store, &number.to_string()).await })
    };
    let mut appends = vec![appending(0)];
    lock.holds_up(1).await;
    appends.extend((1..=1_100).map(appending));
    tokio::task::yield_now().await;

    node.relay.stall();
    tokio::time::timeout(Duration::from_secs(35), async {
        for append in appends {
            append.await.unwrap().expect_err("there is no database");
        }
    })
    .await
    .expect("everything that waits is answered");
}

/// The replica has a host of its own, on which nobody listens.
#[tokio::test]
async fn a_node_whose_replica_went_silent_goes_on_with_the_next() {
    let fixture = Fixture::without_servers("node", Access::open()).await;
    // The database itself, by another way.
    let (relay, relayed) = relay_to(&fixture).await;
    let store = Store::open(&Database::Postgres {
        url: fixture.database_url().to_owned(),
        replica_url: Some(relayed),
        connections: Some(2),
        event_cache: None,
    })
    .await
    .unwrap();
    store.create_context("orders").await.unwrap();
    let mut lock = Lock::on(&fixture, "contexts").await;
    let waiting = [(); 2].map(|()| {
        let replica = store.reader();
        tokio::spawn(async move { replica.next_position("orders").await })
    });
    lock.holds_up(2).await;

    relay.strand();
    lock.release().await;
    tokio::time::timeout(NOTICED, async {
        for waits in waiting {
            waits.await.unwrap().expect_err("the answer was lost");
        }
    })
    .await
    .expect("nothing waits for a replica that is gone");
    let replica = store.reader();
    let position = tokio::time::timeout(Duration::from_secs(5), replica.next_position("orders"));
    assert_eq!(position.await.expect("the next replica answers").unwrap(), 0);
}

/// What a client sees of it, from a node that leads.
#[tokio::test]
async fn a_client_is_answered_when_the_database_of_its_node_vanishes() {
    let mut fixture = Fixture::without_servers("node", Access::open()).await;
    let relay = Proxy::start(&fixture.database_address()).await;
    fixture.reach_database_through(Some(&relay));
    fixture.add_server().await;
    fixture.context("orders").await;
    let mut client = native::client(&fixture, 0, "orders").await;
    let request = |order: &str| AppendRequest {
        write_id: order.to_owned(),
        events: vec![native::order_event("OrderPlaced", order)],
        ..AppendRequest::default()
    };
    client.append(request("1")).await.unwrap();

    let mut lock = Lock::on(&fixture, "append_receipts").await;
    let mut waiting = client.clone();
    let second = request("2");
    let waiting = tokio::spawn(async move { waiting.append(second).await });
    lock.holds_up(1).await;
    relay.strand();
    lock.release().await;
    let answered = tokio::time::timeout(NOTICED + EVENTUALLY, waiting)
        .await
        .expect("the client is answered")
        .unwrap();
    // Made again on the next host by the node, or for the client to send again.
    if answered.is_err() {
        tokio::time::timeout(NOTICED, async {
            while client.append(request("2")).await.is_err() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("the node leads again");
    }
    client.append(request("3")).await.unwrap();
    assert_eq!(
        fixture
            .in_database("SELECT next_token FROM contexts WHERE name = 'orders'")
            .await,
        "3",
        "each append is stored once"
    );
}

/// A node with the context `orders` that reads events from a replica, which is the database
/// itself by way of a relay, and what wakes a stream of them, once it was woken first.
async fn with_replica_behind_a_relay() -> (Behind, Watch) {
    let fixture = Fixture::without_servers("node", Access::open()).await;
    // The database itself, by another way.
    let (relay, relayed) = relay_to(&fixture).await;
    let store = Store::open(&Database::Postgres {
        url: fixture.database_url().to_owned(),
        replica_url: Some(relayed),
        connections: None,
        event_cache: None,
    })
    .await
    .unwrap();
    store.create_context("orders").await.unwrap();
    let node = Behind::on(store, relay, fixture).await;
    let mut reads = node.events.watch_reads("orders", false);
    tokio::time::timeout(EVENTUALLY, reads.changed())
        .await
        .expect("the replica is found to show the context")
        .unwrap();
    (node, reads)
}

/// Ends the subscription of `node`, which makes another.
async fn end_subscription(node: &Behind) {
    node.fixture
        .in_database("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'LISTEN%'")
        .await;
}

/// Deletes the context a stream watches with `appended` while nobody hears of it, and waits
/// until the stream is told.
async fn ends_with_its_context(node: &Behind, mut appended: Watch) {
    node.fixture
        .in_database(
            "UPDATE contexts SET former_name = name, name = NULL, replication_group = NULL, deleted_at = now()",
        )
        .await;
    end_subscription(node).await;
    tokio::time::timeout(EVENTUALLY, async { while appended.changed().await.is_ok() {} })
        .await
        .expect("the stream ends");
}

/// A context can be deleted while a node has no subscription to hear it on.
#[tokio::test]
async fn a_stream_from_the_replica_ends_when_its_context_is_found_gone() {
    let (node, reads) = with_replica_behind_a_relay().await;
    ends_with_its_context(&node, reads).await;
}

#[tokio::test]
async fn a_stream_from_the_database_ends_when_its_context_is_found_gone() {
    let node = Behind::start().await;
    node.store.create_context("orders").await.unwrap();
    let appended = node.events.watch("orders");
    ends_with_its_context(&node, appended).await;
}

/// The database lost what the replica was still to show, and other events come to its place.
#[tokio::test]
async fn a_stream_from_the_replica_does_not_wait_for_what_the_database_lost() {
    let (node, mut reads) = with_replica_behind_a_relay().await;
    // The replica cannot be read, so what is appended stays awaited.
    node.relay.disable();
    append(&node.store, "lost").await.unwrap();
    tokio::time::sleep(QUIET).await;
    node.fixture
        .in_database("DELETE FROM dcb_events; UPDATE contexts SET next_token = 0")
        .await;
    end_subscription(&node).await;
    if reads.has_changed().unwrap() {
        reads.changed().await.unwrap();
    }
    node.relay.enable();
    tokio::time::timeout(EVENTUALLY, reads.changed())
        .await
        .expect("the replica shows all there is")
        .unwrap();
}

/// What waits for a connection to a database that is away asks for one less and less often. Once the
/// node hears of changes again, the database is back, and nothing is to wait for its next turn.
#[tokio::test]
async fn what_waited_for_the_database_goes_on_as_soon_as_it_is_back() {
    let mut node = Behind::start().await;
    node.store.create_context("orders").await.unwrap();
    // As a database that is not there: nothing takes a connection, and those there are end.
    node.relay.refuse().await;
    node.relay.disable();
    tokio::time::sleep(QUIET).await;
    let mut waiting = tokio::task::JoinSet::new();
    let store = node.store.clone();
    waiting.spawn(async move { store.contexts().await.map(|_| "rows") });
    let store = node.store.clone();
    waiting.spawn(async move { store.next_position("orders").await.map(|_| "a row") });
    let store = node.store.clone();
    waiting.spawn(async move { store.create_context("invoices").await.map(|_| "a transaction") });
    // They ask after 5.1 seconds, and then not before 10.2.
    tokio::time::sleep(Duration::from_millis(5500)).await;
    assert!(waiting.try_join_next().is_none(), "all of them wait");

    node.relay.enable();
    node.relay.admit();
    // The node asks for a subscription once a second.
    let answered = tokio::time::timeout(Duration::from_secs(3), async {
        let mut answered = Vec::new();
        while let Some(answer) = waiting.join_next().await {
            answered.push(answer.unwrap().unwrap());
        }
        answered.sort_unstable();
        answered
    });
    assert_eq!(answered.await.ok(), Some(vec!["a row", "a transaction", "rows"]));
}

/// A PostgreSQL that is stopped ends its connections, and is not there until it was started
/// again. Nothing of that may stay with a connection that statements are given later.
#[tokio::test]
async fn every_read_is_answered_after_the_database_was_away() {
    let node = Behind::start().await;
    node.store.create_context("orders").await.unwrap();
    append(&node.store, "before").await.unwrap();
    node.relay.disable();
    tokio::time::sleep(Duration::from_secs(10)).await;
    node.relay.enable();
    // As soon as statements get through, whether the node hears of changes by then or not.
    tokio::time::timeout(EVENTUALLY, async {
        while node.store.next_position("orders").await.is_err() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the database is back");
    let mut reads = tokio::task::JoinSet::new();
    for number in 0..100 {
        // Has every connection that would hear of it hear of it.
        if number % 10 == 0 {
            append(&node.store, &format!("after {number}")).await.unwrap();
        }
        let store = node.store.clone();
        reads.spawn(async move { store.next_position("orders").await });
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    while let Some(read) = reads.join_next().await {
        assert!(read.unwrap().unwrap() >= 1);
    }
    node.listens().await;
}

/// PostgreSQL empties the tables it does not log when it crashes, and the replica that takes
/// over has nothing in them either. Each node writes its handlers there again, up to 5 seconds
/// later. Until then the others must not say that nobody handles what their clients send.
#[tokio::test]
async fn the_handlers_of_other_nodes_stay_known_until_a_database_that_crashed_has_them_again() {
    let Some(fixture) = common::commands::nodes("emptied", 2).await else {
        return;
    };
    let (sending, handling) = (
        fixture.channel_to(0, "default").await,
        fixture.channel_to(1, "default").await,
    );
    let mut commands = handler_of(&handling, "orders.place").await;
    commands.permit(10_000).await;
    let mut queries = QueryHandler::of(&handling, "handler-2", "app", "orders.find").await;
    queries.permit(10_000).await;
    tokio::spawn(async move {
        loop {
            let command = commands.command_or_wait().await;
            commands.answer(&command).await;
        }
    });
    tokio::spawn(async move {
        loop {
            if let Some(query) = queries.query_soon().await {
                queries.answer(&query).await;
            }
        }
    });
    let answers = async |number: u32| {
        let ordered = dispatch(&sending, command(&format!("c-{number}"), "orders.place")).await;
        let found = ask(&sending, query(&format!("q-{number}"), "orders.find")).next().await;
        (ordered.error_code, found.error_code)
    };
    let handled = (String::new(), String::new());
    tokio::time::timeout(EVENTUALLY, async {
        while answers(0).await != handled {
            tokio::time::sleep(QUIET).await;
        }
    })
    .await
    .expect("the node hears of the handlers");

    // What a crash leaves of the handlers, and of the connections nodes hear of changes on. In
    // one transaction: no node reads the empty table while it still hears of changes.
    fixture
        .in_database(
            "TRUNCATE request_handlers; \
             SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'LISTEN%'",
        )
        .await;

    let crashed = tokio::time::Instant::now();
    let mut number = 1;
    while crashed.elapsed() < Duration::from_secs(7) {
        assert_eq!(
            answers(number).await,
            handled,
            "{:?} after the crash",
            crashed.elapsed()
        );
        number += 1;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let written = fixture.in_database("SELECT count(*) FROM request_handlers").await;
    assert_eq!(written, "2", "the node of the handlers has written them again");
}

/// While the database stays away there is nothing left to let go of, and a line about it every few
/// seconds hides the others.
#[tokio::test]
async fn a_node_says_once_that_it_lets_go_of_a_database_that_went_silent() {
    let log = Log::collect();
    let node = Behind::start().await;
    node.relay.stall();
    let given_up = || log.named("store.database.given_up").len();
    tokio::time::timeout(NOTICED, async {
        while given_up() == 0 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the node notices");
    let said = given_up();

    // Long enough for two more tries, each of which is given up.
    tokio::time::sleep(Duration::from_secs(13)).await;
    assert_eq!(given_up(), said);

    node.relay.enable();
    node.listens().await;
    node.store.contexts().await.unwrap();
    node.relay.stall();
    tokio::time::timeout(NOTICED, async {
        while given_up() == said {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the node says so the next time");
}

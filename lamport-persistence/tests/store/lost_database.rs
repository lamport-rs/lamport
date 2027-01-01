//! A PostgreSQL that restarts, vanishes, or refuses connections.

use std::time::Duration;

use lamport_persistence::{AppendSettings, Change, Database, PostgresServer, Store};
use lamport_testing::Relay;
use sqlx::Executor as _;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{sleep, timeout};

use crate::subject::{Lock, Subject, event, next_change, plain, server_on};

/// Longer than a node takes to detect that its database is silent, which is 10 seconds.
const DETECTED: Duration = Duration::from_secs(15);

/// Longer than a connection can be idle and still be used without a check that it is alive.
const CHECKED: Duration = Duration::from_millis(1500);

/// Opens a store that reaches the database of `subject` through a relay.
async fn relayed(subject: &Subject) -> (Relay, Store) {
    let relay = Relay::start(subject.server().port()).await;
    let store = Store::open(&Database::Postgres(server_on(relay.port())), AppendSettings::default())
        .await
        .expect("the store opens");
    (relay, store)
}

/// Lists the contexts in a task of its own.
fn listing(store: &Store) -> JoinHandle<lamport_persistence::Result<Vec<String>>> {
    let store = store.clone();
    tokio::spawn(async move { store.contexts().await })
}

#[tokio::test]
async fn postgres_a_store_reconnects_after_its_database_was_restarted() {
    let subject = Subject::postgres().await;
    let (mut relay, store) = relayed(&subject).await;
    let mut changes = store.changes().await.unwrap();
    store.create_context("orders").await.unwrap();

    subject.server().stop().await;
    relay.refuse().await;
    assert_eq!(next_change(&mut changes, DETECTED).await, Change::Interrupted);
    assert!(store.changes().await.unwrap_err().is_database_away());

    sleep(CHECKED).await;
    subject.server().start_again().await;
    relay.admit().await;
    let mut changes = timeout(DETECTED, async {
        loop {
            match store.changes().await {
                Ok(changes) => return changes,
                Err(error) => assert!(error.is_database_away(), "{error}"),
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the store subscribes again");
    assert_eq!(store.contexts().await.unwrap(), ["orders"]);
    store.delete_context("orders").await.unwrap();
    assert_eq!(
        next_change(&mut changes, DETECTED).await,
        Change::Deleted("orders".to_owned())
    );
}

#[tokio::test]
async fn postgres_a_subscription_ends_when_the_database_is_silent() {
    let subject = Subject::postgres().await;
    let (relay, store) = relayed(&subject).await;
    let mut changes = store.changes().await.unwrap();

    relay.vanish();
    assert_eq!(next_change(&mut changes, DETECTED).await, Change::Interrupted);
    let refused = timeout(Duration::from_secs(10), store.changes())
        .await
        .expect("the subscription is given up");
    assert!(refused.unwrap_err().is_database_away());
}

#[tokio::test]
async fn postgres_a_subscription_without_changes_stays_open() {
    let subject = Subject::postgres().await;
    let store = subject.open().await;
    store.create_context("orders").await.unwrap();
    let mut changes = store.changes().await.unwrap();
    // Longer than two pings of a quiet subscription.
    timeout(Duration::from_secs(12), changes.next()).await.unwrap_err();
    store.delete_context("orders").await.unwrap();
    assert_eq!(
        next_change(&mut changes, Duration::from_secs(5)).await,
        Change::Deleted("orders".to_owned())
    );
}

#[tokio::test]
async fn postgres_an_idle_connection_to_a_vanished_host_is_replaced() {
    let subject = Subject::postgres().await;
    let mut relay = Relay::start(subject.server().port()).await;
    let database = Database::Postgres(PostgresServer {
        connections: 1,
        ..server_on(relay.port())
    });
    let store = Store::open(&database, AppendSettings::default()).await.unwrap();
    sleep(CHECKED).await;

    relay.replace_host().await;
    timeout(Duration::from_secs(5), store.contexts())
        .await
        .expect("a new connection is used")
        .unwrap();
}

/// The host vanishes while every connection of the pool waits for an answer.
#[tokio::test]
async fn postgres_statements_on_a_vanished_host_fail_and_later_ones_use_the_next_host() {
    let subject = Subject::postgres().await;
    let (mut relay, store) = relayed(&subject).await;
    let mut changes = store.changes().await.unwrap();
    store.create_context("orders").await.unwrap();
    let mut lock = Lock::on(&subject).await;
    let connections = server_on(relay.port()).connections;
    let waiting: Vec<_> = (0..connections).map(|_| listing(&store)).collect();
    lock.holds_up(i64::from(connections)).await;

    relay.replace_host().await;
    lock.release().await;
    assert_eq!(next_change(&mut changes, DETECTED).await, Change::Interrupted);
    for statement in waiting {
        let ended = timeout(Duration::from_secs(1), statement).await;
        let error = ended.expect("the statement ends").unwrap().unwrap_err();
        assert!(error.is_database_away(), "{error}");
    }
    timeout(Duration::from_secs(5), store.contexts())
        .await
        .expect("connections are free")
        .unwrap();
    store.changes().await.unwrap();
}

/// A host that restarts within seconds doesn't know the connections. It says so only on one that is used, and not
/// on those that wait for an answer.
#[tokio::test]
async fn postgres_statements_fail_when_the_host_resets_the_subscription() {
    let subject = Subject::postgres().await;
    let (relay, store) = relayed(&subject).await;
    let mut lock = Lock::on(&subject).await;
    let waiting = listing(&store);
    lock.holds_up(1).await;
    // Its connection is the latest.
    let mut changes = store.changes().await.unwrap();

    relay.forget();
    let interrupted = next_change(&mut changes, Duration::from_secs(1)).await;
    assert_eq!(interrupted, Change::Interrupted);
    let ended = timeout(Duration::from_secs(1), waiting).await;
    ended.expect("the statement ends").unwrap().unwrap_err();
}

/// PostgreSQL ends the transaction after 5 seconds, and the session with the lock on the database after 15 seconds.
#[tokio::test]
async fn postgres_a_node_that_vanished_in_a_transaction_does_not_block_the_next_one() {
    let subject = Subject::postgres().await;
    let (relay, store) = relayed(&subject).await;
    // The connection knows the statement from now on, and sends it in one message. Otherwise the node would vanish
    // while PostgreSQL prepares the statement, before it locks the row.
    store.create_context("orders").await.unwrap();
    store.delete_context("orders").await.unwrap();
    store.create_context("orders").await.unwrap();
    let mut lock = Lock::on(&subject).await;
    let _never_answered = tokio::spawn(async move { store.delete_context("orders").await });
    lock.holds_up(1).await;

    relay.vanish();
    lock.release().await;
    let next = subject.open().await;
    let deleted = timeout(Duration::from_secs(1), next.delete_context("orders")).await;
    assert!(
        deleted.expect("the row is released").unwrap(),
        "the other deletion was rolled back"
    );
}

/// The host can vanish while the node has no subscription that would detect it.
#[tokio::test]
async fn postgres_statements_fail_when_a_vanished_host_accepts_no_subscription() {
    let subject = Subject::postgres().await;
    let (relay, store) = relayed(&subject).await;
    store.create_context("orders").await.unwrap();
    let mut lock = Lock::on(&subject).await;
    let waiting = listing(&store);
    lock.holds_up(1).await;

    relay.vanish();
    store.changes().await.unwrap_err();
    let ended = timeout(Duration::from_secs(1), waiting).await;
    ended.expect("the statement ends").unwrap().unwrap_err();
}

/// PostgreSQL continues with the statement, so a second attempt would store the event twice.
#[tokio::test]
async fn postgres_an_append_whose_connection_breaks_is_not_repeated() {
    let subject = Subject::postgres().await;
    let (mut relay, store) = relayed(&subject).await;
    store.create_context("c").await.unwrap();
    let mut other = subject.connection().await;
    let lock = "BEGIN; SELECT FROM contexts WHERE name = 'c' FOR UPDATE";
    other.execute(lock).await.unwrap();
    let appending = store.clone();
    let appending = tokio::spawn(async move { appending.append("c", plain(vec![event("a", &[])])).await });
    subject.waits_for_a_lock().await;

    relay.refuse().await;
    relay.close();
    relay.admit().await;
    // Time for a second attempt to wait for the lock as well.
    sleep(Duration::from_millis(500)).await;
    other.execute("ROLLBACK").await.unwrap();

    let lost = appending.await.unwrap().unwrap_err();
    assert!(lost.is_database_away(), "{lost}");
    let head = async {
        loop {
            let head = sqlx::query_scalar::<_, i64>("SELECT next_position FROM contexts");
            match head.fetch_one(&mut other).await.unwrap() {
                0 => sleep(Duration::from_millis(20)).await,
                head => return head,
            }
        }
    };
    let head = timeout(DETECTED, head).await;
    assert_eq!(head.expect("PostgreSQL stores the event"), 1);
}

/// Only a database that runs closes a single connection.
#[tokio::test]
async fn postgres_a_closed_subscription_ends_no_statement() {
    let subject = Subject::postgres().await;
    let store = subject.open().await;
    let mut changes = store.changes().await.unwrap();
    store.create_context("orders").await.unwrap();
    let mut lock = Lock::on(&subject).await;
    let waiting = listing(&store);
    lock.holds_up(1).await;

    let end = "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'LISTEN%'";
    subject.connection().await.execute(end).await.unwrap();
    assert_eq!(
        next_change(&mut changes, Duration::from_secs(5)).await,
        Change::Interrupted
    );
    store.changes().await.unwrap();
    lock.release().await;
    assert_eq!(waiting.await.unwrap().unwrap(), ["orders"]);
}

/// A database that starts, or has no connection left, still works on the statements that it has.
#[tokio::test]
async fn postgres_a_refused_subscription_ends_no_statement() {
    let subject = Subject::postgres().await;
    let (mut relay, store) = relayed(&subject).await;
    store.create_context("orders").await.unwrap();
    let mut lock = Lock::on(&subject).await;
    let waiting = listing(&store);
    lock.holds_up(1).await;

    relay.refuse().await;
    store.changes().await.unwrap_err();
    lock.release().await;
    assert_eq!(waiting.await.unwrap().unwrap(), ["orders"]);
}

/// A host that accepted a connection just now still runs, even if the next connection gets no answer.
#[tokio::test]
async fn postgres_a_subscription_without_an_answer_ends_no_statement_if_the_host_accepted_a_connection() {
    let subject = Subject::postgres().await;
    let (relay, store) = relayed(&subject).await;
    store.create_context("orders").await.unwrap();
    let mut lock = Lock::on(&subject).await;
    let waiting = listing(&store);
    lock.holds_up(1).await;

    relay.admit_only(1);
    store.changes().await.unwrap_err();
    assert_eq!(relay.admits(), 0);
    lock.release().await;
    assert_eq!(waiting.await.unwrap().unwrap(), ["orders"]);
}

/// The pool alone would retry only seconds after the database is back.
#[tokio::test]
async fn postgres_statements_that_wait_for_the_database_continue_as_soon_as_it_is_back() {
    let subject = Subject::postgres().await;
    let (mut relay, store) = relayed(&subject).await;
    store.create_context("orders").await.unwrap();
    relay.refuse().await;
    relay.close();
    sleep(CHECKED).await;
    let mut waiting = JoinSet::new();
    let listing = store.clone();
    waiting.spawn(async move { listing.contexts().await.map(|_| ()) });
    let deleting = store.clone();
    waiting.spawn(async move { deleting.delete_context("orders").await.map(|_| ()) });
    // The pool retries after 5.1 seconds, and then only after 10.2.
    sleep(Duration::from_millis(5500)).await;
    assert!(waiting.try_join_next().is_none(), "both wait");

    relay.admit().await;
    store.changes().await.unwrap();
    timeout(Duration::from_secs(3), async {
        while let Some(ended) = waiting.join_next().await {
            ended.unwrap().unwrap();
        }
    })
    .await
    .expect("both continue");
}

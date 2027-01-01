//! The lock that only one server at a time has on a PostgreSQL database.

use std::time::Duration;

use lamport_persistence::{AppendSettings, Error};
use sqlx::{Executor as _, PgConnection};
use tokio::time::{sleep, timeout};

use crate::subject::Subject;

/// Longer than a store waits for the lock on its database, which is 20 seconds.
const WAITED: Duration = Duration::from_secs(25);

const SOON: Duration = Duration::from_secs(5);

/// Counts the sessions that have the lock.
async fn owners(database: &mut PgConnection) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted")
        .fetch_one(database)
        .await
        .unwrap()
}

/// Waits until a session has the lock.
async fn locked(database: &mut PgConnection) {
    let locked = async {
        while owners(database).await == 0 {
            sleep(Duration::from_millis(20)).await;
        }
    };
    timeout(Duration::from_secs(10), locked).await.expect("it is locked");
}

/// Takes 20 seconds, because the second store waits that long, also if an operator limits statements to less.
#[tokio::test]
async fn postgres_a_second_server_is_refused() {
    let subject = Subject::postgres().await;
    let limits = "ALTER ROLE lamport SET statement_timeout = '2s'; ALTER ROLE lamport SET transaction_timeout = '2s'";
    subject.connection().await.execute(limits).await.unwrap();
    let store = subject.store().await;
    let refused = timeout(WAITED, subject.try_open(AppendSettings::default())).await;
    let refused = refused.expect("it stops waiting").expect_err("the database is taken");
    assert!(matches!(refused, Error::DatabaseTaken), "{refused}");
    assert!(!refused.is_database_away());
    assert_eq!(store.contexts().await.unwrap(), ["c"]);
}

#[tokio::test]
async fn postgres_a_second_server_starts_as_soon_as_the_first_one_has_ended() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    let ended = async {
        subject.waits_for_a_lock().await;
        drop(store);
    };
    let (next, ()) = timeout(SOON, async { tokio::join!(subject.open(), ended) })
        .await
        .expect("it starts");
    assert_eq!(next.contexts().await.unwrap(), ["c"]);
}

#[tokio::test]
async fn postgres_a_server_takes_its_lost_lock_again() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    for _ in 0..2 {
        subject.end_lock_session().await;
        locked(&mut subject.connection().await).await;
    }
    timeout(Duration::from_millis(100), store.replaced()).await.unwrap_err();
}

/// After a failover, the old primary can come back as a standby before its address leads to the new one. A standby has
/// locks of its own, which say nothing about the new primary.
#[tokio::test]
async fn postgres_a_server_does_not_take_the_lock_of_a_standby() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    let mut standby = subject.restart_as_standby().await;
    // Longer than the server takes to detect that it lost the lock, and to try again.
    sleep(Duration::from_secs(8)).await;
    assert_eq!(owners(&mut standby).await, 0);
    let refused = subject.try_open(AppendSettings::default()).await.unwrap_err();
    assert!(refused.to_string().contains("standby"), "{refused}");

    standby.execute("SELECT pg_promote()").await.unwrap();
    locked(&mut standby).await;
    timeout(Duration::from_millis(100), store.replaced()).await.unwrap_err();
}

/// Takes 20 seconds, because the first store tries that long to take its lock again.
#[tokio::test]
async fn postgres_a_server_learns_that_another_one_took_its_database() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    let next = subject.take_over().await;
    timeout(Duration::from_secs(35), store.replaced())
        .await
        .expect("it learns of the other one");
    timeout(Duration::from_millis(100), next.replaced()).await.unwrap_err();
}

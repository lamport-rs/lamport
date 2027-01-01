//! The lock that only one server at a time has on a PostgreSQL database.

use std::time::Duration;

use lamport_persistence::{AppendSettings, Error};
use tokio::time::{sleep, timeout};

use crate::subject::Subject;

/// Longer than a store waits for the lock on its database, which is 20 seconds.
const WAITED: Duration = Duration::from_secs(25);

const SOON: Duration = Duration::from_secs(5);

/// Takes 20 seconds, because the second store waits that long.
#[tokio::test]
async fn postgres_a_second_server_is_refused() {
    let subject = Subject::postgres().await;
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
        let locks = "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted";
        let mut database = subject.connection().await;
        let locked = async {
            while sqlx::query_scalar::<_, i64>(locks)
                .fetch_one(&mut database)
                .await
                .unwrap()
                == 0
            {
                sleep(Duration::from_millis(20)).await;
            }
        };
        timeout(Duration::from_secs(10), locked)
            .await
            .expect("it is locked again");
    }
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

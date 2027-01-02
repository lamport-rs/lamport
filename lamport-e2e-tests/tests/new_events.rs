//! New events, which event streams and consumers that keep up receive without a read from the database.

mod support;

use sqlx::Executor as _;
use support::events::{Follower, Storage, connection, event, events, following, on_both_databases, store};
use support::subscriptions::{Consumer, create, everything, placed, subscriptions};

on_both_databases!(readers_that_return_after_appends_that_nobody_followed_miss_none,);

/// How many event streams there are, and how many consumers.
const READERS: usize = 20;

/// Number of appends, far more than each reader makes reads before the first one.
const APPENDS: i64 = 300;

/// A subscription to every event from the first one on.
fn to_everything(name: &str) -> lamport_frontend::proto::subscriptions::CreateRequest {
    lamport_frontend::proto::subscriptions::CreateRequest {
        criteria: None,
        order: Some(everything()),
        segments: 1,
        ..placed(name)
    }
}

async fn readers_that_return_after_appends_that_nobody_followed_miss_none(storage: Storage) {
    let node = storage.node().await;
    let (mut client, mut management) = (events(&node).await, subscriptions(&node).await);
    let mails = create(&mut management, to_everything("mails")).await.unwrap().1;
    let mut follower = Follower::start(&mut client, following(0)).await;
    let mut consumer = Consumer::open(&management, &mails, "one", 100).await;
    consumer.granted().await;
    assert_eq!(follower.positions().await, (vec![], 0));
    store(&mut client, vec![event("Placed", "1"); 2]).await;
    assert_eq!(follower.positions().await, (vec![0, 1], 2));
    assert_eq!(consumer.positions(1, 2).await, [0, 1]);
    assert_eq!(consumer.confirmed(1, 2).await, 2);
    drop((follower, consumer));
    // Some of these are stored before the node has ended both streams, and some after.
    for _ in 0..50 {
        store(&mut client, vec![event("Placed", "1")]).await;
    }

    let mut follower = Follower::start(&mut client, following(2)).await;
    let mut consumer = Consumer::open(&management, &mails, "two", 100).await;
    consumer.granted().await;
    store(&mut client, vec![event("Placed", "1")]).await;
    let mut followed = Vec::new();
    while followed.len() < 51 {
        followed.extend(follower.positions().await.0);
    }
    let expected: Vec<_> = (2..53).collect();
    assert_eq!(followed, expected);
    assert_eq!(consumer.positions(1, 51).await, expected);
}

#[tokio::test]
async fn postgres_readers_that_keep_up_cause_no_reads() {
    let storage = Storage::postgres().await;
    let node = storage.node().await;
    let (mut client, mut management) = (events(&node).await, subscriptions(&node).await);
    let (mut followers, mut consumers) = (Vec::new(), Vec::new());
    for number in 0..READERS {
        let mut follower = Follower::start(&mut client, following(0)).await;
        assert_eq!(follower.positions().await, (vec![], 0));
        followers.push(follower);
        let subscription = create(&mut management, to_everything(&format!("mails-{number}"))).await;
        let mut consumer = Consumer::open(&management, &subscription.unwrap().1, "one", 1_000).await;
        consumer.granted().await;
        consumers.push(consumer);
    }

    for position in 0..APPENDS {
        store(&mut client, vec![event("Placed", "1")]).await;
        // Each reader waits for the next append again.
        for follower in &mut followers {
            assert_eq!(follower.positions().await, (vec![position], position + 1));
        }
        for consumer in &mut consumers {
            assert_eq!(consumer.positions(1, 1).await, [position]);
        }
    }

    let mut database = connection(storage.port().unwrap()).await;
    // A session reports its reads at the latest when it ends.
    let end = "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity \
               WHERE datname = current_database() AND pid <> pg_backend_pid()";
    database.execute(end).await.unwrap();
    let reads = "SELECT (seq_scan + idx_scan)::bigint FROM pg_stat_user_tables WHERE relname = 'events'";
    let reads: i64 = sqlx::query_scalar(reads).fetch_one(&mut database).await.unwrap();
    assert!(reads < APPENDS, "{reads} reads for {APPENDS} appends");
}

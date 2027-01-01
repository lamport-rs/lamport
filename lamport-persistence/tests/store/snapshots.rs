//! Snapshots: which one of a key is kept, and which one a reader finds.

use std::time::Duration;

use lamport_persistence::{AppendSettings, Error, Snapshot, Store};
use sqlx::Executor as _;
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::subject::{Lock, Subject, append, event, on_every_engine, plain};

const KEY: &[u8] = b"order-1";

on_every_engine!(
    the_newest_snapshot_of_a_key_is_kept,
    a_snapshot_is_found_by_its_version_and_up_to_a_position,
    a_deleted_snapshot_is_gone_and_an_older_one_can_be_stored,
    the_longest_key_is_stored,
    of_snapshots_stored_at_once_the_newest_is_kept,
    a_snapshot_of_a_deleted_context_is_not_in_a_new_one,
    a_snapshot_needs_its_context,
);

/// A store with the context `c`, which has 5 events.
async fn store(subject: &Subject) -> Store {
    let store = subject.store().await;
    append(&store, vec![event("a", &[]); 5]).await;
    store
}

fn at(position: i64, body: &str) -> Snapshot {
    Snapshot {
        position,
        version: "1".to_owned(),
        body: body.as_bytes().to_vec(),
    }
}

/// The snapshot of `key` in the version `1`.
async fn kept(store: &Store, key: &[u8]) -> Option<Snapshot> {
    store.snapshot("c", key, "1", i64::MAX).await.unwrap().snapshot
}

async fn the_newest_snapshot_of_a_key_is_kept(subject: Subject) {
    let store = store(&subject).await;
    store.create_context("other").await.unwrap();
    assert_eq!(kept(&store, KEY).await, None);

    for (snapshot, stored) in [
        (at(3, "three"), true),
        (at(3, "three again"), true),
        (at(2, "two"), false),
        (at(4, "four"), true),
        (at(5, "the head"), true),
        (at(4, "late"), false),
    ] {
        let position = snapshot.position;
        let outcome = store.store_snapshot("c", KEY, snapshot.clone()).await.unwrap();
        assert_eq!(outcome, stored, "{snapshot:?}");
        assert_eq!(kept(&store, KEY).await.unwrap() == snapshot, stored, "{position}");
    }

    let refused = store.store_snapshot("c", KEY, at(6, "six")).await.unwrap_err();
    assert!(
        matches!(refused, Error::SnapshotBeyondHead { position: 6, head: 5 }),
        "{refused:?}"
    );
    assert_eq!(kept(&store, KEY).await, Some(at(5, "the head")));

    assert!(store.store_snapshot("c", b"order-2", at(1, "two")).await.unwrap());
    assert_eq!(kept(&store, KEY).await, Some(at(5, "the head")));
    assert_eq!(kept(&store, b"order-2").await, Some(at(1, "two")));
    let elsewhere = store.snapshot("other", KEY, "1", i64::MAX).await.unwrap();
    assert_eq!(elsewhere.snapshot, None);
}

async fn a_snapshot_is_found_by_its_version_and_up_to_a_position(subject: Subject) {
    let store = store(&subject).await;
    store.store_snapshot("c", KEY, at(3, "three")).await.unwrap();
    let context_id = store.read("c", crate::subject::page(&[])).await.unwrap().context_id;
    for (version, last, found) in [("1", 3, true), ("1", 2, false), ("1", i64::MAX, true), ("2", 3, false)] {
        let result = store.snapshot("c", KEY, version, last).await.unwrap();
        assert_eq!(result.context_id, context_id);
        let expected = found.then(|| at(3, "three"));
        assert_eq!(result.snapshot, expected, "version {version} up to {last}");
    }

    // The version is replaced with the rest.
    let other = Snapshot {
        version: "2".to_owned(),
        ..at(3, "another version")
    };
    assert!(store.store_snapshot("c", KEY, other.clone()).await.unwrap());
    assert_eq!(kept(&store, KEY).await, None);
    let found = store.snapshot("c", KEY, "2", i64::MAX).await.unwrap();
    assert_eq!(found.snapshot, Some(other));
}

async fn a_deleted_snapshot_is_gone_and_an_older_one_can_be_stored(subject: Subject) {
    let store = store(&subject).await;
    store.store_snapshot("c", KEY, at(4, "four")).await.unwrap();
    store.store_snapshot("c", b"order-2", at(2, "other")).await.unwrap();
    for _ in 0..2 {
        store.delete_snapshot("c", KEY).await.unwrap();
        assert_eq!(kept(&store, KEY).await, None);
    }
    assert_eq!(kept(&store, b"order-2").await, Some(at(2, "other")));
    assert!(store.store_snapshot("c", KEY, at(1, "one")).await.unwrap());
    assert_eq!(kept(&store, KEY).await, Some(at(1, "one")));
}

/// PostgreSQL compresses a long key in its index, so this one has nothing to compress.
async fn the_longest_key_is_stored(subject: Subject) {
    let store = store(&subject).await;
    let mut state = 1_u32;
    let key: Vec<u8> = std::iter::repeat_with(|| {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        state.to_be_bytes()[0]
    })
    .take(2048)
    .collect();
    assert!(store.store_snapshot("c", &key, at(1, "one")).await.unwrap());
    assert_eq!(kept(&store, &key).await, Some(at(1, "one")));
}

async fn of_snapshots_stored_at_once_the_newest_is_kept(subject: Subject) {
    let store = store(&subject).await;
    append(&store, vec![event("a", &[]); 35]).await;
    for round in 0..5 {
        let mut calls = JoinSet::new();
        for index in 0..40 {
            let store = store.clone();
            // Every position once, in a mixed order.
            let position = index * 7 % 40 + 1;
            calls.spawn(async move { store.store_snapshot("c", KEY, at(position, "state")).await.unwrap() });
        }
        let stored = calls.join_all().await;
        assert!(stored.contains(&true));
        assert_eq!(kept(&store, KEY).await, Some(at(40, "state")), "round {round}");
        store.delete_snapshot("c", KEY).await.unwrap();
    }
}

async fn a_snapshot_of_a_deleted_context_is_not_in_a_new_one(subject: Subject) {
    let store = store(&subject).await;
    store.store_snapshot("c", KEY, at(5, "five")).await.unwrap();
    let before = store.snapshot("c", KEY, "1", i64::MAX).await.unwrap().context_id;
    store.delete_context("c").await.unwrap();
    store.create_context("c").await.unwrap();
    append(&store, vec![event("a", &[]); 5]).await;
    let after = store.snapshot("c", KEY, "1", i64::MAX).await.unwrap();
    assert_ne!(after.context_id, before);
    assert_eq!(after.snapshot, None);
}

async fn a_snapshot_needs_its_context(subject: Subject) {
    let store = store(&subject).await;
    let failures = [
        store.store_snapshot("missing", KEY, at(1, "one")).await.err(),
        store.delete_snapshot("missing", KEY).await.err(),
        store.snapshot("missing", KEY, "1", 1).await.err(),
    ];
    for failure in failures {
        assert!(matches!(failure, Some(Error::ContextMissing(_))), "{failure:?}");
    }
}

/// Another session deletes the context, and commits while the snapshot waits for it.
#[tokio::test]
async fn postgres_a_snapshot_is_not_stored_in_a_context_that_is_being_deleted() {
    let subject = Subject::postgres().await;
    let store = store(&subject).await;
    let mut deleting = subject.connection().await;
    deleting
        .execute("BEGIN; UPDATE contexts SET former_name = name, name = NULL, deleted_at = now()")
        .await
        .unwrap();
    let commit = async {
        subject.waits_for_a_lock().await;
        deleting.execute("COMMIT").await.unwrap();
    };
    let (stored, ()) = tokio::join!(store.store_snapshot("c", KEY, at(5, "five")), commit);
    assert!(matches!(stored, Err(Error::ContextMissing(_))), "{stored:?}");
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM snapshots")
        .fetch_one(&mut deleting)
        .await
        .unwrap();
    assert_eq!(rows, 0);
}

/// An append under way has locked the context.
#[tokio::test]
async fn postgres_a_snapshot_does_not_wait_for_an_append() {
    let subject = Subject::postgres().await;
    let store = store(&subject).await;
    let mut appending = subject.connection().await;
    appending
        .execute("BEGIN; UPDATE contexts SET next_position = next_position + 1")
        .await
        .unwrap();
    let stored = timeout(Duration::from_secs(5), store.store_snapshot("c", KEY, at(5, "five")));
    assert!(stored.await.expect("it doesn't wait").unwrap());
}

#[tokio::test]
async fn postgres_snapshots_and_appends_that_wait_share_a_limit() {
    let subject = Subject::postgres().await;
    let store = subject
        .open_with(AppendSettings {
            waiting_bytes: 3000,
            ..AppendSettings::default()
        })
        .await;
    store.create_context("c").await.unwrap();
    append(&store, vec![event("a", &[])]).await;
    let large = || at(1, &"x".repeat(1000));

    let mut lock = Lock::on(&subject).await;
    let mut waiting = JoinSet::new();
    for _ in 0..2 {
        let (store, snapshot) = (store.clone(), large());
        waiting.spawn(async move { store.store_snapshot("c", KEY, snapshot).await.unwrap() });
    }
    lock.holds_up(2).await;
    let mut event = event("a", &[]);
    event.body = vec![7; 1000];
    let refused = [
        store.store_snapshot("c", KEY, large()).await.err(),
        store.append("c", plain(vec![event])).await.err(),
    ];
    for refused in refused {
        assert!(matches!(refused, Some(Error::TooManyWaiting)), "{refused:?}");
    }
    lock.release().await;
    assert_eq!(waiting.join_all().await, [true, true]);
    assert!(
        store.store_snapshot("c", KEY, large()).await.unwrap(),
        "the memory is free"
    );
}

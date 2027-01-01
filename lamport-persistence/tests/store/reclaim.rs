//! What a deleted context leaves, and its removal.

use lamport_persistence::{Error, NewSubscription, Reclaimed, Snapshot, Store};

use sqlx::Executor as _;

use crate::subject::{Subject, append, criterion, event, on_every_engine, page, rows_read, tag};

on_every_engine!(a_new_context_with_the_name_of_a_deleted_one_starts_empty);

/// Reclaims until nothing is left, and returns the steps.
async fn reclaim_all(store: &Store, rows: i64) -> Vec<Reclaimed> {
    let mut steps = Vec::new();
    loop {
        match store.reclaim(rows).await.unwrap() {
            Reclaimed::Nothing => return steps,
            step => steps.push(step),
        }
        assert!(steps.len() < 100, "it doesn't end");
    }
}

async fn a_new_context_with_the_name_of_a_deleted_one_starts_empty(subject: Subject) {
    let store = subject.store().await;
    let by_tag = [criterion(&[], &[tag("k", "v")])];
    append(&store, vec![event("a", &[tag("k", "v")]); 7]).await;
    let before = store.read("c", page(&by_tag)).await.unwrap();

    assert!(store.delete_context("c").await.unwrap());
    assert!(matches!(store.head("c").await, Err(Error::ContextMissing(_))));
    assert!(matches!(
        store.read("c", page(&[])).await,
        Err(Error::ContextMissing(_))
    ));
    assert!(store.create_context("c").await.unwrap());
    let empty = store.read("c", page(&by_tag)).await.unwrap();
    assert_eq!((empty.head, empty.events.len()), (0, 0));
    assert_ne!(empty.context_id, before.context_id);

    append(&store, vec![event("b", &[tag("k", "v")])]).await;
    reclaim_all(&store, 3).await;
    let after = store.read("c", page(&by_tag)).await.unwrap();
    assert_eq!((after.head, after.events.len()), (1, 1));
    assert_eq!(after.events[0].body, b"b");
}

#[tokio::test]
async fn postgres_what_a_deleted_context_stored_is_removed_in_batches() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    append(&store, vec![event("a", &[tag("k", "v")]); 7]).await;
    for key in 0..4 {
        let snapshot = Snapshot {
            position: 7,
            version: "1".to_owned(),
            body: Vec::new(),
        };
        store.store_snapshot("c", &[key], snapshot).await.unwrap();
    }
    for name in ["a", "b"] {
        let subscription = NewSubscription {
            name,
            selection: b"",
            segments: 2,
            position: 0,
        };
        store.create_subscription("c", subscription).await.unwrap();
    }
    let mut database = subject.connection().await;
    let mut rows = async || -> (i64, i64, i64, i64, i64, i64) {
        let count = "SELECT (SELECT count(*) FROM events), (SELECT count(*) FROM event_tags), \
                     (SELECT count(*) FROM snapshots), (SELECT count(*) FROM subscription_segments), \
                     (SELECT count(*) FROM subscriptions), (SELECT count(*) FROM contexts)";
        sqlx::query_as(count).fetch_one(&mut database).await.unwrap()
    };
    assert!(store.delete_context("c").await.unwrap());
    assert_eq!(rows().await, (7, 7, 4, 4, 2, 1));

    let batches = [3, 3, 1, 3, 3, 1, 3, 1, 3, 1, 2].map(Reclaimed::Rows);
    let steps = reclaim_all(&store, 3).await;
    assert_eq!(steps, [&batches[..], &[Reclaimed::Context]].concat());
    assert_eq!(rows().await, (0, 0, 0, 0, 0, 0));
}

/// The rows of other contexts come first in the tables.
#[tokio::test]
async fn postgres_the_removal_does_not_read_the_rows_of_other_contexts() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    store.create_context("deleted").await.unwrap();
    store.delete_context("deleted").await.unwrap();
    let mut database = subject.connection().await;
    database
        .execute(
            "INSERT INTO events (context_id, position, timestamp, name, body, tag_keys, tag_values) \
             SELECT c, g, g, 'a', '', '{}', '{}' FROM generate_series(1, 2) c, generate_series(1, 20000) g; \
             INSERT INTO event_tags (context_id, position, key, value) \
             SELECT c, g, 'k', 'v' FROM generate_series(1, 2) c, generate_series(1, 20000) g; \
             INSERT INTO snapshots (context_id, key, position, version, body) \
             SELECT c, int4send(g), g, '1', '' FROM generate_series(1, 2) c, generate_series(1, 20000) g; \
             INSERT INTO subscription_segments (context_id, subscription_id, segment, next_position) \
             SELECT c, g, 0, g FROM generate_series(1, 2) c, generate_series(1, 20000) g; \
             INSERT INTO subscriptions (context_id, name, selection) \
             SELECT c, g, '' FROM generate_series(1, 2) c, generate_series(1, 20000) g",
        )
        .await
        .unwrap();
    database.execute("ANALYZE").await.unwrap();
    for table in [
        "event_tags",
        "events",
        "snapshots",
        "subscription_segments",
        "subscriptions",
    ] {
        for _ in 0..8 {
            assert_eq!(store.reclaim(100).await.unwrap(), Reclaimed::Rows(100), "{table}");
        }
        let truncate = format!("TRUNCATE {table}");
        database.execute(sqlx::raw_sql(&truncate)).await.unwrap();
    }
    let read = rows_read(&mut database).await;
    assert!(read <= 5 * 8 * 100, "{read} rows read to remove 4000");
}

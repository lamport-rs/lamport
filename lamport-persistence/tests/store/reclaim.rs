//! What a deleted context leaves, and its removal.

use lamport_persistence::{Error, Reclaimed, Store};

use crate::subject::{Subject, append, criterion, event, on_every_engine, page, tag};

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
    let mut database = subject.connection().await;
    let mut rows = async || -> (i64, i64, i64) {
        let count = "SELECT (SELECT count(*) FROM events), (SELECT count(*) FROM event_tags), \
                     (SELECT count(*) FROM contexts)";
        sqlx::query_as(count).fetch_one(&mut database).await.unwrap()
    };
    assert!(store.delete_context("c").await.unwrap());
    assert_eq!(rows().await, (7, 7, 1));

    let batches = [3, 3, 1, 3, 3, 1].map(Reclaimed::Rows);
    let steps = reclaim_all(&store, 3).await;
    assert_eq!(steps, [&batches[..], &[Reclaimed::Context]].concat());
    assert_eq!(rows().await, (0, 0, 0));
}

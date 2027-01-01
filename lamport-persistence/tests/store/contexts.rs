//! Creating, listing and deleting contexts, and the notifications of deletions.

use std::time::Duration;

use lamport_persistence::Change;

use crate::subject::{Subject, next_change, on_every_engine};

on_every_engine!(
    a_new_database_has_no_context,
    a_context_is_created_once,
    contexts_are_listed_in_the_order_of_their_bytes,
    a_deleted_context_is_gone_and_its_name_is_free,
    a_deletion_is_announced_once,
    each_subscription_receives_every_deletion,
    of_two_deletions_at_once_one_finds_the_context,
);

const SOON: Duration = Duration::from_secs(5);

async fn a_new_database_has_no_context(subject: Subject) {
    assert_eq!(subject.open().await.contexts().await.unwrap(), [""; 0]);
}

async fn a_context_is_created_once(subject: Subject) {
    let store = subject.open().await;
    assert!(store.create_context("orders").await.unwrap());
    assert!(!store.create_context("orders").await.unwrap());
    assert_eq!(store.contexts().await.unwrap(), ["orders"]);
    assert!(store.has_context("orders").await.unwrap());
    assert!(!store.has_context("Orders").await.unwrap());
}

async fn contexts_are_listed_in_the_order_of_their_bytes(subject: Subject) {
    let store = subject.open().await;
    for name in ["b", "a-b", "B", "ab", "a"] {
        assert!(store.create_context(name).await.unwrap());
    }
    assert_eq!(store.contexts().await.unwrap(), ["B", "a", "a-b", "ab", "b"]);
}

async fn a_deleted_context_is_gone_and_its_name_is_free(subject: Subject) {
    let store = subject.open().await;
    assert!(store.create_context("orders").await.unwrap());
    assert!(store.delete_context("orders").await.unwrap());
    assert!(!store.has_context("orders").await.unwrap());
    assert_eq!(store.contexts().await.unwrap(), [""; 0]);
    assert!(!store.delete_context("orders").await.unwrap());
    assert!(store.create_context("orders").await.unwrap());
}

async fn a_deletion_is_announced_once(subject: Subject) {
    let store = subject.open().await;
    let mut changes = store.changes().await.unwrap();
    for name in ["orders", "invoices"] {
        store.create_context(name).await.unwrap();
    }
    // Nothing is deleted, so nothing is announced.
    assert!(!store.delete_context("payments").await.unwrap());
    for name in ["orders", "invoices"] {
        store.delete_context(name).await.unwrap();
    }
    for name in ["orders", "invoices"] {
        assert_eq!(next_change(&mut changes, SOON).await, Change::Deleted(name.to_owned()));
    }
}

async fn each_subscription_receives_every_deletion(subject: Subject) {
    let store = subject.open().await;
    store.create_context("orders").await.unwrap();
    let (mut first, mut second) = (store.changes().await.unwrap(), store.changes().await.unwrap());
    store.clone().delete_context("orders").await.unwrap();
    for changes in [&mut first, &mut second] {
        assert_eq!(next_change(changes, SOON).await, Change::Deleted("orders".to_owned()));
    }
}

async fn of_two_deletions_at_once_one_finds_the_context(subject: Subject) {
    let store = subject.open().await;
    store.create_context("orders").await.unwrap();
    let (first, second) = tokio::join!(store.delete_context("orders"), store.delete_context("orders"));
    assert_ne!(first.unwrap(), second.unwrap());
}

/// The contexts are in the database: a second node sees them, and receives the deletions of the first.
#[tokio::test]
async fn postgres_nodes_share_their_contexts() {
    let subject = Subject::postgres().await;
    let (first, second) = (subject.open().await, subject.open().await);
    let mut changes = second.changes().await.unwrap();
    for name in ["invoices", "orders"] {
        first.create_context(name).await.unwrap();
    }
    assert_eq!(second.contexts().await.unwrap(), ["invoices", "orders"]);
    first.delete_context("invoices").await.unwrap();
    assert_eq!(
        next_change(&mut changes, SOON).await,
        Change::Deleted("invoices".to_owned())
    );
    // A store that opens later keeps what is there.
    assert_eq!(subject.open().await.contexts().await.unwrap(), ["orders"]);
}

/// Two nodes can be the first on an empty database.
#[tokio::test]
async fn postgres_nodes_set_up_an_empty_database_together() {
    let subject = Subject::postgres().await;
    let (first, second) = tokio::join!(subject.open(), subject.open());
    assert!(first.create_context("orders").await.unwrap());
    assert_eq!(second.contexts().await.unwrap(), ["orders"]);
}

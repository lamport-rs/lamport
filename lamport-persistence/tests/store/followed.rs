//! New events that a follower reads from memory.

use std::slice::from_ref;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use lamport_persistence::{
    AppendListener, Change, Changes, Error, NewEvent, NewSubscription, PageQuery, Store, StoreSettings,
};
use sqlx::Executor as _;

use crate::subject::{Subject, append, criterion, event, next_change, on_every_engine, page, plain, positions, tag};

on_every_engine!(
    a_follower_reads_the_same_events_as_any_other_reader,
    a_follower_does_not_continue_in_a_new_context_of_the_same_name,
);

/// Follows every context, until it stops.
#[derive(Debug)]
struct Follower(AtomicBool);

impl AppendListener for Follower {
    fn appended(&self, _context: &str) {}

    fn is_followed(&self, _context: &str) -> bool {
        self.0.load(Ordering::Relaxed)
    }
}

/// Follows the contexts of `store`, whose new events stay in memory.
async fn follow(store: &Store) -> (Arc<Follower>, Changes) {
    let follower = Arc::new(Follower(AtomicBool::new(true)));
    store.listen(Arc::<Follower>::clone(&follower));
    (follower, store.changes().await.unwrap())
}

/// A page from `from` on that continues another one.
fn after(context_id: i64, from: i64) -> PageQuery<'static> {
    PageQuery {
        context_id: Some(context_id),
        from,
        ..page(&[])
    }
}

/// The context `c` and a follower of it, who has read up to its head.
struct Followed {
    store: Store,
    context_id: i64,
    follower: Arc<Follower>,
    changes: Changes,
}

impl Followed {
    /// The first two events are older than the follower.
    async fn start(subject: &Subject) -> Self {
        let store = subject.store().await;
        append(&store, vec![event("a", &[]), event("b", &[])]).await;
        let (follower, changes) = follow(&store).await;
        let context_id = store.read("c", page(&[])).await.unwrap().context_id;
        Self {
            store,
            context_id,
            follower,
            changes,
        }
    }

    /// The names of the events from `from` on, and the head.
    async fn names(&self, from: i64) -> (Vec<String>, i64) {
        let page = self.store.read_next("c", after(self.context_id, from)).await.unwrap();
        let name = |event: &lamport_persistence::StoredEvent| String::from_utf8(event.body.clone()).unwrap();
        (page.events.iter().map(name).collect(), page.head)
    }
}

fn found(names: &[&str], head: i64) -> (Vec<String>, i64) {
    (names.iter().map(|name| (*name).to_owned()).collect(), head)
}

async fn a_follower_reads_the_same_events_as_any_other_reader(subject: Subject) {
    let Followed {
        store,
        context_id,
        changes: _changes,
        ..
    } = Followed::start(&subject).await;
    let (one, two) = (tag("k", "1"), tag("k", "2"));
    let untouched = NewEvent {
        body: Vec::new(),
        ..event("a", &[])
    };
    append(
        &store,
        vec![
            event("a", &[one.clone(), two.clone(), one.clone()]),
            event("b", from_ref(&two)),
        ],
    )
    .await;
    append(
        &store,
        vec![untouched, event("c", from_ref(&one)), event("a", from_ref(&two))],
    )
    .await;
    let criteria = [
        vec![],
        vec![criterion(&["a"], &[])],
        vec![criterion(&["a", "b"], from_ref(&two))],
        vec![criterion(&[], &[one.clone(), two])],
        vec![criterion(&["c"], &[]), criterion(&["a"], &[one])],
        vec![criterion(&["x"], &[])],
    ];
    for criteria in &criteria {
        for from in 0..=7 {
            for limit in [1, 2, 100] {
                let query = PageQuery {
                    limit,
                    criteria,
                    ..after(context_id, from)
                };
                let next = store.read_next("c", query).await.unwrap();
                let read = store.read("c", query).await.unwrap();
                assert_eq!(format!("{next:?}"), format!("{read:?}"), "{query:?}");
            }
        }
    }
}

async fn a_follower_does_not_continue_in_a_new_context_of_the_same_name(subject: Subject) {
    // Nobody looks at the changes, so they don't tell of the deletion.
    let Followed {
        store,
        context_id,
        changes: _changes,
        ..
    } = Followed::start(&subject).await;
    append(&store, vec![event("old", &[])]).await;
    assert!(store.delete_context("c").await.unwrap());
    let ended = store.read_next("c", after(context_id, 2)).await.unwrap_err();
    assert!(matches!(ended, Error::ContextMissing(_)), "{ended}");

    assert!(store.create_context("c").await.unwrap());
    append(&store, vec![event("new", &[]); 5]).await;
    let ended = store.read_next("c", after(context_id, 2)).await.unwrap_err();
    assert!(matches!(ended, Error::ContextMissing(_)), "{ended}");
    let new = store.read_next("c", page(&[])).await.unwrap();
    assert_eq!(positions(&new), [0, 1, 2, 3, 4]);
}

/// Removes the events in the database, whose head stays. So a page with events is from memory.
const HIDE: &str = "DELETE FROM events; DELETE FROM event_tags";

#[tokio::test]
async fn postgres_new_events_are_read_from_memory_until_an_append_that_nobody_follows() {
    let subject = Subject::postgres().await;
    let followed = Followed::start(&subject).await;
    let store = &followed.store;
    append(store, vec![event("c", &[])]).await;
    append(store, vec![event("d", &[])]).await;
    subject.connection().await.execute(HIDE).await.unwrap();
    assert_eq!(followed.names(2).await, found(&["c", "d"], 4));
    assert_eq!(followed.names(1).await, found(&[], 4), "older than what is in memory");
    // A position that a client chose says nothing about the database.
    let chosen = PageQuery { from: 9, ..page(&[]) };
    assert_eq!(store.read_next("c", chosen).await.unwrap().head, 4);
    assert_eq!(followed.names(2).await, found(&["c", "d"], 4));

    followed.follower.0.store(false, Ordering::Relaxed);
    append(store, vec![event("e", &[])]).await;
    followed.follower.0.store(true, Ordering::Relaxed);
    assert_eq!(followed.names(2).await, found(&["e"], 5));
    append(store, vec![event("f", &[])]).await;
    assert_eq!(followed.names(4).await, found(&["e", "f"], 6));
}

#[tokio::test]
async fn postgres_without_memory_every_page_is_read_from_the_database() {
    let subject = Subject::postgres().await;
    let store = subject
        .open_with(StoreSettings {
            new_events_cache_bytes: 0,
            ..StoreSettings::default()
        })
        .await;
    assert!(store.create_context("c").await.unwrap());
    let _following = follow(&store).await;
    append(&store, vec![event("a", &[])]).await;
    let context_id = store.read("c", page(&[])).await.unwrap().context_id;
    let first = store.read_next("c", after(context_id, 0)).await.unwrap();
    assert_eq!(positions(&first), [0]);
    subject.connection().await.execute(HIDE).await.unwrap();
    let first = store.read_next("c", after(context_id, 0)).await.unwrap();
    assert_eq!(positions(&first), [] as [i64; 0]);
}

/// Each way in which a server learns that the database has lost the events from position 2 on.
#[tokio::test]
async fn postgres_lost_events_leave_the_memory_once_the_loss_is_known() {
    const LOSE: &str = "DELETE FROM events WHERE position >= 2; UPDATE contexts SET next_position = 2";

    for known_by in [
        "an append",
        "a position beyond the head",
        "a confirmation",
        "an interruption",
    ] {
        let subject = Subject::postgres().await;
        let mut followed = Followed::start(&subject).await;
        let store = followed.store.clone();
        append(&store, vec![event("lost", &[]), event("lost", &[])]).await;
        let mut database = subject.connection().await;
        database.execute(LOSE).await.unwrap();
        assert_eq!(followed.names(2).await, found(&["lost", "lost"], 4), "unknown yet");

        let mut expected = found(&[], 2);
        match known_by {
            "an append" => {
                append(&store, vec![event("new", &[])]).await;
                expected = found(&["new"], 3);
            }
            "a position beyond the head" => {
                assert_eq!(followed.names(5).await, found(&[], 2));
            }
            "a confirmation" => {
                let new = NewSubscription {
                    name: "s",
                    selection: b"s",
                    segments: 1,
                    position: 0,
                };
                store.create_subscription("c", new).await.unwrap();
                let progress = store.progress("c", "s").await.unwrap().unwrap();
                let stored = store.confirm("c", "s", progress.generation, 4, &[(0, 4)]).await;
                assert!(!stored.unwrap());
            }
            _ => {
                let end = "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'LISTEN%'";
                database.execute(end).await.unwrap();
                let change = next_change(&mut followed.changes, Duration::from_secs(5)).await;
                assert_eq!(change, Change::Interrupted);
            }
        }
        assert_eq!(followed.names(2).await, expected, "{known_by}");
    }
}

/// As if the call that deletes the context ended before the database had answered.
#[tokio::test]
async fn postgres_a_deletion_that_only_the_changes_tell_of_empties_the_memory() {
    let subject = Subject::postgres().await;
    let mut followed = Followed::start(&subject).await;
    append(&followed.store, vec![event("old", &[])]).await;
    let delete = "UPDATE contexts SET former_name = name, name = NULL, deleted_at = now(); \
                  SELECT pg_notify('lamport_deleted', 'c')";
    subject.connection().await.execute(delete).await.unwrap();
    let change = next_change(&mut followed.changes, Duration::from_secs(5)).await;
    assert_eq!(change, Change::Deleted("c".to_owned()));
    let ended = followed.store.read_next("c", after(followed.context_id, 2)).await;
    assert!(matches!(ended, Err(Error::ContextMissing(_))), "{ended:?}");
}

/// A repeated append stores nothing, and its positions are not those of new events.
#[tokio::test]
async fn postgres_a_repeated_append_leaves_the_memory() {
    let subject = Subject::postgres().await;
    let followed = Followed::start(&subject).await;
    let once = || lamport_persistence::Append {
        write_id: Some("once".to_owned()),
        ..plain(vec![event("c", &[])])
    };
    let first = followed.store.append("c", once()).await.unwrap();
    append(&followed.store, vec![event("d", &[])]).await;
    assert_eq!(followed.store.append("c", once()).await.unwrap(), first);
    subject.connection().await.execute(HIDE).await.unwrap();
    assert_eq!(followed.names(2).await, found(&["c", "d"], 4));
}

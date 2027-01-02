//! Subscriptions: creating, changing, resetting, pausing and deleting them.

use std::time::Duration;

use lamport_persistence::{
    Error, Generation, NewSubscription, Progress, Result, Segment, Store, Subscription, SubscriptionChange,
};
use sqlx::Executor as _;
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::subject::{Subject, append, event, on_every_engine};

on_every_engine!(
    a_subscription_is_created_once,
    a_subscription_starts_at_the_head_at_most,
    a_subscription_is_changed_from_the_expected_selection_only,
    a_change_of_the_number_of_segments_keeps_the_position,
    a_paused_subscription_stays_paused_until_it_is_resumed,
    a_deleted_subscription_is_gone,
    subscriptions_are_listed_by_the_bytes_of_their_names,
    the_largest_subscription_is_stored,
    each_segment_says_how_far_it_is_behind,
    of_subscriptions_created_at_once_one_is_created,
    of_changes_from_the_same_selection_one_is_made,
    calls_at_once_leave_a_complete_subscription,
    a_new_context_has_no_subscription_of_a_deleted_one,
    a_subscription_needs_its_context,
    a_confirmation_moves_positions_up_and_removes_their_failures,
    a_confirmation_from_before_a_change_is_not_stored,
    a_position_beyond_the_head_is_not_confirmed,
    a_confirmation_is_not_stored_if_more_was_read_than_there_is,
    a_reset_wins_over_a_confirmation_at_the_same_time,
    confirmations_and_changes_at_once_all_succeed,
);

/// A store with the context `c`, which has 5 events.
async fn store(subject: &Subject) -> Store {
    let store = subject.store().await;
    append(&store, vec![event("a", &[]); 5]).await;
    store
}

/// The subscription `s` with the selection `one` and two segments.
fn new(position: i64) -> NewSubscription<'static> {
    NewSubscription {
        name: "s",
        selection: b"one",
        segments: 2,
        position,
    }
}

/// A subscription whose segments are at `positions`.
fn with(selection: &[u8], positions: &[i64]) -> Subscription {
    let segment = |position: &i64| Segment {
        position: *position,
        failure: String::new(),
    };
    Subscription {
        selection: selection.to_vec(),
        paused: false,
        segments: positions.iter().map(segment).collect(),
    }
}

fn change<'a>(expected: &'a [u8], selection: &'a [u8], segments: Option<i32>) -> SubscriptionChange<'a> {
    SubscriptionChange {
        expected,
        selection,
        segments,
    }
}

async fn stored(store: &Store) -> Option<Subscription> {
    store.subscription("c", "s").await.unwrap()
}

async fn a_subscription_is_created_once(subject: Subject) {
    let store = store(&subject).await;
    store.create_context("other").await.unwrap();
    assert_eq!(stored(&store).await, None);
    let first = with(b"one", &[3, 3]);
    let created = store.create_subscription("c", new(3)).await.unwrap();
    assert_eq!(created, (true, first.clone()));

    // Nothing else of the request counts, also not a position beyond the head.
    let again = NewSubscription {
        selection: b"two",
        segments: 7,
        ..new(99)
    };
    for again in [new(3), again] {
        let found = store.create_subscription("c", again).await.unwrap();
        assert_eq!(found, (false, first.clone()));
    }
    assert_eq!(stored(&store).await, Some(first.clone()));

    let second = NewSubscription { name: "S", ..new(0) };
    let created = store.create_subscription("c", second).await.unwrap();
    assert_eq!(created, (true, with(b"one", &[0, 0])));
    assert_eq!(stored(&store).await, Some(first));
    assert_eq!(store.subscription("other", "s").await.unwrap(), None);
}

async fn a_subscription_starts_at_the_head_at_most(subject: Subject) {
    let store = store(&subject).await;
    let beyond = |failure: Error| {
        assert!(
            matches!(failure, Error::PositionBeyondHead { position: 6, head: 5 }),
            "{failure:?}"
        );
    };
    beyond(store.create_subscription("c", new(6)).await.unwrap_err());
    assert_eq!(stored(&store).await, None);
    assert!(!store.reset_subscription("c", "s", 0).await.unwrap());

    store.create_subscription("c", new(5)).await.unwrap();
    assert!(store.reset_subscription("c", "s", 0).await.unwrap());
    assert_eq!(stored(&store).await, Some(with(b"one", &[0, 0])));
    beyond(store.reset_subscription("c", "s", 6).await.unwrap_err());
    assert_eq!(stored(&store).await, Some(with(b"one", &[0, 0])));
    assert!(store.reset_subscription("c", "s", 5).await.unwrap());
    assert_eq!(stored(&store).await, Some(with(b"one", &[5, 5])));
}

async fn a_subscription_is_changed_from_the_expected_selection_only(subject: Subject) {
    let store = store(&subject).await;
    let changing = async |change| store.change_subscription("c", "s", change).await.unwrap();
    assert_eq!(changing(change(b"one", b"two", None)).await, None);
    store.create_subscription("c", new(3)).await.unwrap();

    let second = with(b"two", &[3, 3]);
    let changed = changing(change(b"one", b"two", None)).await;
    assert_eq!(changed, Some((true, second.clone())));
    let late = changing(change(b"one", b"three", Some(7))).await;
    assert_eq!(late, Some((false, second.clone())));
    assert_eq!(stored(&store).await, Some(second));
}

async fn a_change_of_the_number_of_segments_keeps_the_position(subject: Subject) {
    let store = store(&subject).await;
    store.create_subscription("c", new(3)).await.unwrap();
    for (segments, positions) in [(2, vec![3; 2]), (5, vec![3; 5]), (1, vec![3])] {
        let change = change(b"one", b"one", Some(segments));
        let changed = store.change_subscription("c", "s", change).await.unwrap();
        assert_eq!(changed, Some((true, with(b"one", &positions))));
    }
    assert_eq!(stored(&store).await, Some(with(b"one", &[3])));
}

async fn a_paused_subscription_stays_paused_until_it_is_resumed(subject: Subject) {
    let store = store(&subject).await;
    for paused in [true, false] {
        assert!(!store.pause_subscription("c", "s", paused).await.unwrap());
    }
    store.create_subscription("c", new(3)).await.unwrap();
    for paused in [false, true, true] {
        assert!(store.pause_subscription("c", "s", paused).await.unwrap());
        assert_eq!(stored(&store).await.unwrap().paused, paused);
    }

    store.reset_subscription("c", "s", 2).await.unwrap();
    let change = change(b"one", b"two", Some(3));
    store.change_subscription("c", "s", change).await.unwrap();
    let paused = Subscription {
        paused: true,
        ..with(b"two", &[2, 2, 2])
    };
    assert_eq!(
        store.create_subscription("c", new(3)).await.unwrap(),
        (false, paused.clone())
    );
    assert_eq!(stored(&store).await, Some(paused));
    assert!(store.pause_subscription("c", "s", false).await.unwrap());
    assert_eq!(stored(&store).await, Some(with(b"two", &[2, 2, 2])));
}

async fn a_deleted_subscription_is_gone(subject: Subject) {
    let store = store(&subject).await;
    assert!(!store.delete_subscription("c", "s").await.unwrap());
    store.create_subscription("c", new(3)).await.unwrap();
    let other = NewSubscription {
        name: "other",
        ..new(4)
    };
    store.create_subscription("c", other).await.unwrap();
    store.pause_subscription("c", "s", true).await.unwrap();

    assert!(store.delete_subscription("c", "s").await.unwrap());
    assert!(!store.delete_subscription("c", "s").await.unwrap());
    assert_eq!(stored(&store).await, None);
    assert_eq!(store.subscriptions("c").await.unwrap(), ["other"]);
    let kept = store.subscription("c", "other").await.unwrap();
    assert_eq!(kept, Some(with(b"one", &[4, 4])));

    let created = store.create_subscription("c", new(1)).await.unwrap();
    assert_eq!(created, (true, with(b"one", &[1, 1])));
}

async fn subscriptions_are_listed_by_the_bytes_of_their_names(subject: Subject) {
    let store = store(&subject).await;
    store.create_context("other").await.unwrap();
    assert_eq!(store.subscriptions("c").await.unwrap(), Vec::<String>::new());
    for name in ["é", "b", "a-b", "B", "ab", "a"] {
        store
            .create_subscription("c", NewSubscription { name, ..new(0) })
            .await
            .unwrap();
    }
    let names = store.subscriptions("c").await.unwrap();
    assert_eq!(names, ["B", "a", "a-b", "ab", "b", "é"]);
    assert_eq!(store.subscriptions("other").await.unwrap(), Vec::<String>::new());
}

async fn the_largest_subscription_is_stored(subject: Subject) {
    let store = store(&subject).await;
    let (name, selection) = ("n".repeat(255), vec![7; 2560 * 1024]);
    let large = NewSubscription {
        name: &name,
        selection: &selection,
        segments: 1024,
        position: 2,
    };
    let expected = with(&selection, &[2; 1024]);
    let (created, subscription) = store.create_subscription("c", large).await.unwrap();
    assert!(created && subscription == expected);
    let stored = store.subscription("c", &name).await.unwrap();
    assert!(stored.is_some_and(|stored| stored == expected));
}

async fn each_segment_says_how_far_it_is_behind(subject: Subject) {
    let store = store(&subject).await;
    let behind = async || {
        let behind = store.subscriptions_behind().await.unwrap().into_iter();
        let mut behind: Vec<_> = behind
            .map(|one| (one.context, one.subscription, one.segment, one.events))
            .collect();
        behind.sort();
        behind
    };
    let of = |context: &str, segment, events| (context.to_owned(), "s".to_owned(), segment, events);
    assert_eq!(behind().await, []);

    store.create_subscription("c", new(1)).await.unwrap();
    store.create_context("other").await.unwrap();
    store.create_subscription("other", new(0)).await.unwrap();
    let others = [of("other", 0, 0), of("other", 1, 0)];
    let mut expected = vec![of("c", 0, 4), of("c", 1, 4)];
    expected.extend(others.clone());
    assert_eq!(behind().await, expected);

    let generation = store.progress("c", "s").await.unwrap().unwrap().generation;
    assert!(store.confirm("c", "s", generation, 5, &[(0, 5), (1, 3)]).await.unwrap());
    expected[..2].clone_from_slice(&[of("c", 0, 0), of("c", 1, 2)]);
    assert_eq!(behind().await, expected);

    store.delete_context("other").await.unwrap();
    assert!(store.delete_subscription("c", "s").await.unwrap());
    assert_eq!(behind().await, []);
}

async fn of_subscriptions_created_at_once_one_is_created(subject: Subject) {
    let store = store(&subject).await;
    for _ in 0..5 {
        let mut calls = JoinSet::new();
        for position in 0..5 {
            let store = store.clone();
            calls.spawn(async move { store.create_subscription("c", new(position)).await.unwrap() });
        }
        let results = calls.join_all().await;
        let created = results.iter().filter(|(created, _)| *created).count();
        assert_eq!(created, 1, "{results:?}");
        let stored = stored(&store).await.unwrap();
        assert!(results.iter().all(|(_, found)| *found == stored), "{results:?}");
        assert!(store.delete_subscription("c", "s").await.unwrap());
    }
}

async fn of_changes_from_the_same_selection_one_is_made(subject: Subject) {
    let store = store(&subject).await;
    store.create_subscription("c", new(3)).await.unwrap();
    let mut calls = JoinSet::new();
    for index in 1..=8_u8 {
        let store = store.clone();
        calls.spawn(async move {
            let selection = [index];
            let change = change(b"one", &selection, Some(index.into()));
            store.change_subscription("c", "s", change).await.unwrap().unwrap()
        });
    }
    let results = calls.join_all().await;
    assert_eq!(results.iter().filter(|(changed, _)| *changed).count(), 1);
    let stored = stored(&store).await.unwrap();
    assert!(results.iter().all(|(_, found)| *found == stored), "{results:?}");
    assert_eq!(stored.segments.len(), usize::from(stored.selection[0]));
}

/// Each selection comes with its own number of segments, so a mixed state is recognized.
async fn calls_at_once_leave_a_complete_subscription(subject: Subject) {
    async fn call(store: &Store, index: usize) -> Result<Option<Subscription>> {
        let (one, two) = (b"one".as_slice(), b"two".as_slice());
        match index % 6 {
            0 => store.create_subscription("c", new(3)).await.map(|found| Some(found.1)),
            1 => {
                let change = change(one, two, Some(7));
                let changed = store.change_subscription("c", "s", change).await?;
                Ok(changed.map(|changed| changed.1))
            }
            2 => {
                let change = change(two, one, Some(2));
                let changed = store.change_subscription("c", "s", change).await?;
                Ok(changed.map(|changed| changed.1))
            }
            3 => store.reset_subscription("c", "s", 3).await.map(|_| None),
            4 => store.delete_subscription("c", "s").await.map(|_| None),
            _ => store.subscription("c", "s").await,
        }
    }

    let store = store(&subject).await;
    let mut calls = JoinSet::new();
    for index in 0..240 {
        let store = store.clone();
        calls.spawn(async move { call(&store, index).await });
    }
    for found in calls.join_all().await {
        if let Some(found) = found.unwrap() {
            let complete = [with(b"one", &[3; 2]), with(b"two", &[3; 7])];
            assert!(complete.contains(&found), "{found:?}");
        }
    }
    store.delete_subscription("c", "s").await.unwrap();
    if subject.is_postgres() {
        let segments: i64 = sqlx::query_scalar("SELECT count(*) FROM subscription_segments")
            .fetch_one(&mut subject.connection().await)
            .await
            .unwrap();
        assert_eq!(segments, 0);
    }
}

async fn a_new_context_has_no_subscription_of_a_deleted_one(subject: Subject) {
    let store = store(&subject).await;
    store.create_subscription("c", new(5)).await.unwrap();
    store.delete_context("c").await.unwrap();
    store.create_context("c").await.unwrap();
    assert_eq!(stored(&store).await, None);
    let (created, _) = store.create_subscription("c", new(0)).await.unwrap();
    assert!(created);
}

async fn a_subscription_needs_its_context(subject: Subject) {
    let store = store(&subject).await;
    store.create_subscription("c", new(0)).await.unwrap();
    let failures = [
        store.create_subscription("missing", new(0)).await.err(),
        store.subscriptions("missing").await.err(),
        store.subscription("missing", "s").await.err(),
        store
            .change_subscription("missing", "s", change(b"one", b"two", None))
            .await
            .err(),
        store.reset_subscription("missing", "s", 0).await.err(),
        store.pause_subscription("missing", "s", true).await.err(),
        store.delete_subscription("missing", "s").await.err(),
        store.progress("missing", "s").await.err(),
    ];
    for failure in failures {
        assert!(matches!(failure, Some(Error::ContextMissing(_))), "{failure:?}");
    }
}

/// Another session deletes the context, and commits while the subscription waits for it.
#[tokio::test]
async fn postgres_a_subscription_is_not_created_in_a_context_that_is_being_deleted() {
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
    let (created, ()) = tokio::join!(store.create_subscription("c", new(5)), commit);
    assert!(matches!(created, Err(Error::ContextMissing(_))), "{created:?}");
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM subscriptions")
        .fetch_one(&mut deleting)
        .await
        .unwrap();
    assert_eq!(rows, 0);
}

/// An append under way has locked the context.
#[tokio::test]
async fn postgres_a_subscription_does_not_wait_for_an_append() {
    let subject = Subject::postgres().await;
    let store = store(&subject).await;
    let mut appending = subject.connection().await;
    appending
        .execute("BEGIN; UPDATE contexts SET next_position = next_position + 1")
        .await
        .unwrap();
    let calls = async {
        store.create_subscription("c", new(5)).await.unwrap();
        store.reset_subscription("c", "s", 4).await.unwrap();
        store.pause_subscription("c", "s", true).await.unwrap();
    };
    timeout(Duration::from_secs(5), calls).await.expect("they don't wait");
}

/// Consumers have confirmed events of some segments, and failed at others.
#[tokio::test]
async fn postgres_another_number_of_segments_starts_at_the_lowest_position() {
    let subject = Subject::postgres().await;
    let store = store(&subject).await;
    let three = NewSubscription { segments: 3, ..new(1) };
    store.create_subscription("c", three).await.unwrap();
    let progress = "UPDATE subscription_segments SET next_position = 4 - segment, \
                    failure = CASE segment WHEN 1 THEN 'no such order' ELSE '' END";
    subject.connection().await.execute(progress).await.unwrap();
    let mut expected = with(b"one", &[4, 3, 2]);
    expected.segments[1].failure = "no such order".to_owned();
    assert_eq!(stored(&store).await, Some(expected.clone()));

    // The criteria, and the same number again, leave the segments as they are.
    let criteria = change(b"one", b"two", Some(3));
    let changed = store.change_subscription("c", "s", criteria).await.unwrap();
    expected.selection = b"two".to_vec();
    assert_eq!(changed, Some((true, expected)));

    let fewer = change(b"two", b"two", Some(2));
    let changed = store.change_subscription("c", "s", fewer).await.unwrap();
    assert_eq!(changed, Some((true, with(b"two", &[2, 2]))));
}

/// The failure is about the event at the old position.
#[tokio::test]
async fn postgres_a_reset_removes_the_failures() {
    let subject = Subject::postgres().await;
    let store = store(&subject).await;
    store.create_subscription("c", new(1)).await.unwrap();
    let fail = "UPDATE subscription_segments SET failure = 'no such order'";
    subject.connection().await.execute(fail).await.unwrap();
    assert!(store.reset_subscription("c", "s", 2).await.unwrap());
    assert_eq!(stored(&store).await, Some(with(b"one", &[2, 2])));
}

/// Otherwise the change could write a row that the removal of the context has already passed.
#[tokio::test]
async fn postgres_a_subscription_is_not_changed_in_a_context_that_is_being_deleted() {
    let subject = Subject::postgres().await;
    let store = store(&subject).await;
    store.create_subscription("c", new(5)).await.unwrap();
    let mut deleting = subject.connection().await;
    deleting
        .execute("BEGIN; UPDATE contexts SET former_name = name, name = NULL, deleted_at = now()")
        .await
        .unwrap();
    let commit = async {
        subject.waits_for_a_lock().await;
        deleting.execute("COMMIT").await.unwrap();
    };
    let (paused, ()) = tokio::join!(store.pause_subscription("c", "s", true), commit);
    assert!(matches!(paused, Err(Error::ContextMissing(_))), "{paused:?}");
}

async fn progress(store: &Store) -> Progress {
    store
        .progress("c", "s")
        .await
        .unwrap()
        .expect("the subscription exists")
}

async fn confirm(store: &Store, generation: Generation, positions: &[(i32, i64)]) -> bool {
    let read = positions.iter().map(|(_, position)| *position).max().unwrap();
    store.confirm("c", "s", generation, read, positions).await.unwrap()
}

async fn a_confirmation_moves_positions_up_and_removes_their_failures(subject: Subject) {
    let store = store(&subject).await;
    assert_eq!(store.progress("c", "s").await.unwrap(), None);
    store.create_subscription("c", new(1)).await.unwrap();
    let first = progress(&store).await;
    assert_eq!((first.head, first.resets, first.paused), (5, 0, false));
    assert_eq!(
        (first.selection.as_slice(), first.positions.as_slice()),
        (b"one".as_slice(), [1, 1].as_slice())
    );

    for segment in 0..2 {
        let reported = store.report_failure("c", "s", first.generation, segment, "no such order");
        assert!(reported.await.unwrap());
    }
    assert!(confirm(&store, first.generation, &[(0, 1), (1, 4)]).await);
    let segments = stored(&store).await.unwrap().segments;
    let shown: Vec<_> = segments
        .iter()
        .map(|one| (one.position, one.failure.as_str()))
        .collect();
    assert_eq!(shown, [(1, "no such order"), (4, "")], "the first one is as before");

    // The order of the segments doesn't count, and a late confirmation moves nothing back.
    assert!(confirm(&store, first.generation, &[(1, 2), (0, 5)]).await);
    let expected = Progress {
        positions: vec![5, 4],
        ..first
    };
    assert_eq!(progress(&store).await, expected);
}

async fn a_confirmation_from_before_a_change_is_not_stored(subject: Subject) {
    let store = store(&subject).await;
    store.create_subscription("c", new(1)).await.unwrap();
    let mut before = progress(&store).await;

    // These leave the positions as they are, and what is done is done.
    for paused in [true, false] {
        store.pause_subscription("c", "s", paused).await.unwrap();
        let change = change(b"one", b"one", Some(2));
        store.change_subscription("c", "s", change).await.unwrap();
        assert_eq!(
            progress(&store).await,
            Progress {
                paused,
                ..before.clone()
            }
        );
    }

    for step in 0..5 {
        match step {
            0 => assert!(store.reset_subscription("c", "s", 1).await.unwrap()),
            1 | 2 => {
                let change = [change(b"one", b"two", None), change(b"two", b"two", Some(3))][step - 1];
                assert!(store.change_subscription("c", "s", change).await.unwrap().unwrap().0);
            }
            _ => {
                if step == 3 {
                    store.delete_subscription("c", "s").await.unwrap();
                } else {
                    store.delete_context("c").await.unwrap();
                    store.create_context("c").await.unwrap();
                    append(&store, vec![event("a", &[]); 5]).await;
                }
                assert!(!confirm(&store, before.generation, &[(0, 2)]).await, "nothing is there");
                store.create_subscription("c", new(1)).await.unwrap();
            }
        }
        let after = progress(&store).await;
        assert_ne!(after.generation, before.generation, "step {step}");
        assert!(!confirm(&store, before.generation, &[(0, 2)]).await, "step {step}");
        assert!(
            !store
                .report_failure("c", "s", before.generation, 0, "late")
                .await
                .unwrap()
        );
        assert_eq!(progress(&store).await, after, "step {step}");
        assert_eq!(stored(&store).await.unwrap().segments[0].failure, "");
        assert_eq!(after.resets, i64::from(step < 3), "only a reset counts, step {step}");
        before = after;
    }
}

async fn a_position_beyond_the_head_is_not_confirmed(subject: Subject) {
    let store = store(&subject).await;
    store.create_subscription("c", new(1)).await.unwrap();
    let before = progress(&store).await;
    assert!(!confirm(&store, before.generation, &[(0, 2), (1, 6)]).await);
    assert_eq!(progress(&store).await, before, "neither of both is stored");
}

/// The events that the consumer has are gone then, and others can have their positions.
async fn a_confirmation_is_not_stored_if_more_was_read_than_there_is(subject: Subject) {
    let store = store(&subject).await;
    store.create_subscription("c", new(1)).await.unwrap();
    let before = progress(&store).await;
    for (read, expected) in [(6, false), (5, true)] {
        let stored = store.confirm("c", "s", before.generation, read, &[(0, 2)]).await;
        assert_eq!(stored.unwrap(), expected);
        assert_eq!(progress(&store).await.positions[0], if expected { 2 } else { 1 });
    }
}

async fn a_reset_wins_over_a_confirmation_at_the_same_time(subject: Subject) {
    let store = store(&subject).await;
    store.create_subscription("c", new(1)).await.unwrap();
    for _ in 0..50 {
        let before = progress(&store).await.generation;
        let (_, reset) = tokio::join!(
            confirm(&store, before, &[(0, 5), (1, 5)]),
            store.reset_subscription("c", "s", 2)
        );
        assert!(reset.unwrap());
        assert_eq!(progress(&store).await.positions, [2, 2]);
    }
}

async fn confirmations_and_changes_at_once_all_succeed(subject: Subject) {
    let store = store(&subject).await;
    store.create_subscription("c", new(1)).await.unwrap();
    let mut calls = JoinSet::new();
    for index in 0..240 {
        let store = store.clone();
        calls.spawn(async move {
            match index % 4 {
                0 => store.reset_subscription("c", "s", 1).await.map(|_| ()),
                1 => {
                    let segments = if index % 8 == 1 { 4 } else { 2 };
                    let change = change(b"one", b"one", Some(segments));
                    store.change_subscription("c", "s", change).await.map(|_| ())
                }
                _ => {
                    let generation = store.progress("c", "s").await?.unwrap().generation;
                    // Two consumers never confirm the same segment.
                    let segment = index % 2;
                    let positions = [(segment, 3), (segment + 2, 4)];
                    store.confirm("c", "s", generation, 4, &positions).await.map(|_| ())
                }
            }
        });
    }
    for done in calls.join_all().await {
        done.unwrap();
    }
}

/// Otherwise a consumer could start from what was stored before a change whose caller is gone.
#[tokio::test]
async fn postgres_progress_and_confirmations_wait_for_a_change_under_way() {
    let subject = Subject::postgres().await;
    let store = store(&subject).await;
    store.create_subscription("c", new(1)).await.unwrap();
    let before = progress(&store).await;
    let mut changing = subject.connection().await;
    for resets in [1, 2] {
        let reset = "BEGIN; \
             UPDATE subscriptions SET epoch = epoch + 1, resets = resets + 1; \
             UPDATE subscription_segments SET next_position = 3";
        changing.execute(reset).await.unwrap();
        let commit = async {
            subject.waits_for_a_lock().await;
            changing.execute("COMMIT").await.unwrap();
        };
        if resets == 1 {
            let (after, ()) = tokio::join!(progress(&store), commit);
            assert_eq!((after.resets, after.positions.as_slice()), (1, [3, 3].as_slice()));
            assert_eq!(after.generation.epoch, before.generation.epoch + 1);
        } else {
            let late = Generation {
                epoch: before.generation.epoch + 1,
                ..before.generation
            };
            let (stored, ()) = tokio::join!(confirm(&store, late, &[(0, 5)]), commit);
            assert!(!stored);
            assert_eq!(progress(&store).await.positions, [3, 3]);
        }
    }
}

/// Otherwise the confirmation could write a row that the removal of the context has already passed.
#[tokio::test]
async fn postgres_nothing_is_confirmed_in_a_context_that_is_being_deleted() {
    let subject = Subject::postgres().await;
    let store = store(&subject).await;
    store.create_subscription("c", new(1)).await.unwrap();
    let generation = progress(&store).await.generation;
    let mut deleting = subject.connection().await;
    deleting
        .execute("BEGIN; UPDATE contexts SET former_name = name, name = NULL, deleted_at = now()")
        .await
        .unwrap();
    let commit = async {
        subject.waits_for_a_lock().await;
        deleting.execute("COMMIT").await.unwrap();
    };
    let (stored, ()) = tokio::join!(confirm(&store, generation, &[(0, 2)]), commit);
    assert!(!stored);
}

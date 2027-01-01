//! Appends: positions, conditions and receipts.

use std::time::Duration;

use lamport_persistence::{
    Append, AppendSettings, Appended, Database, Durability, Error, PageQuery, PostgresServer, Store,
};
use sqlx::Executor as _;
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::subject::{
    Subject, append, criterion, event, on_every_engine, page, plain, positions, server_on, tag, unless,
};

on_every_engine!(
    appends_receive_positions_without_gaps_and_keep_their_conditions,
    a_condition_without_criteria_allows_no_event,
    concurrent_appends_never_share_a_position,
    of_concurrent_appends_under_one_condition_one_is_stored,
    an_append_without_events_checks_its_condition,
    a_condition_is_checked_by_names_and_tags,
    a_repeated_append_receives_the_first_result,
    a_repeated_append_passes_although_its_own_events_violate_its_condition,
    a_receipt_of_a_deleted_context_has_no_effect_in_a_new_one,
    a_removed_receipt_has_no_effect,
    an_append_with_invalid_text_fails_alone,
    an_append_of_many_events_is_stored_whole,
    a_store_with_deferred_durability_stores_and_reads,
);

fn named(write_id: &str, append: Append) -> Append {
    Append {
        write_id: Some(write_id.to_owned()),
        ..append
    }
}

async fn appends_receive_positions_without_gaps_and_keep_their_conditions(subject: Subject) {
    let store = subject.store().await;
    let first = append(&store, vec![event("a", &[tag("k", "1")]), event("b", &[])]).await;
    assert_eq!(first, Appended { first: 0, next: 2 });

    let by_tag = [criterion(&[], &[tag("k", "1")])];
    let refused = store.append("c", unless(0, &by_tag, vec![event("c", &[])])).await;
    assert!(matches!(refused, Err(Error::ConditionNotMet)), "{refused:?}");
    let accepted = store.append("c", unless(1, &by_tag, vec![event("c", &[])])).await;
    assert_eq!(accepted.unwrap(), Appended { first: 2, next: 3 });
    let beyond = store.append("c", unless(9, &by_tag, vec![event("d", &[])])).await;
    assert!(
        matches!(beyond, Err(Error::ConditionBeyondHead { position: 9, head: 3 })),
        "{beyond:?}"
    );
    let missing = store.append("x", plain(vec![event("a", &[])])).await;
    assert!(matches!(missing, Err(Error::ContextMissing(name)) if name == "x"));
    assert_eq!(store.head("c").await.unwrap(), 3);
    assert!(matches!(store.head("x").await, Err(Error::ContextMissing(_))));
}

async fn a_condition_without_criteria_allows_no_event(subject: Subject) {
    let store = subject.store().await;
    append(&store, vec![event("a", &[])]).await;
    let refused = store.append("c", unless(0, &[], vec![event("b", &[])])).await;
    assert!(matches!(refused, Err(Error::ConditionNotMet)), "{refused:?}");
    store.append("c", unless(1, &[], vec![event("b", &[])])).await.unwrap();
}

async fn concurrent_appends_never_share_a_position(subject: Subject) {
    let store = subject.store().await;
    let mut appends = JoinSet::new();
    for _ in 0..32 {
        let store = store.clone();
        appends.spawn(async move { append(&store, vec![event("a", &[]); 3]).await.first });
    }
    let mut firsts = appends.join_all().await;
    firsts.sort_unstable();
    assert_eq!(firsts, (0..32).map(|index| index * 3).collect::<Vec<_>>());
    assert_eq!(store.head("c").await.unwrap(), 96);
}

/// Appends that each require that their tag is unused, 16 for each of four tags, spread over `stores`.
async fn one_per_tag_is_stored(stores: &[Store]) {
    let store = &stores[0];
    for round in 0..6 {
        let head = store.head("c").await.unwrap();
        let mut appends = JoinSet::new();
        for index in 0..64 {
            let store = stores[index % stores.len()].clone();
            let entity = tag("entity", &format!("{round}-{}", index / 16));
            let condition = [criterion(&[], std::slice::from_ref(&entity))];
            appends.spawn(async move {
                store
                    .append("c", unless(head, &condition, vec![event("e", &[entity])]))
                    .await
            });
        }
        let mut stored = Vec::new();
        for outcome in appends.join_all().await {
            match outcome {
                Ok(appended) => stored.push(appended.first),
                Err(Error::ConditionNotMet) => {}
                Err(other) => panic!("unexpected {other}"),
            }
        }
        stored.sort_unstable();
        assert_eq!(stored, (head..head + 4).collect::<Vec<_>>(), "round {round}");
        for index in 0..4 {
            let by_tag = [criterion(&[], &[tag("entity", &format!("{round}-{index}"))])];
            let found = store.read("c", page(&by_tag)).await.unwrap();
            assert_eq!(found.events.len(), 1, "round {round}, tag {index}");
        }
    }
}

async fn of_concurrent_appends_under_one_condition_one_is_stored(subject: Subject) {
    one_per_tag_is_stored(&[subject.store().await]).await;
}

/// A server that lost its lock on the database can still append, until it learns of the other server.
#[tokio::test]
async fn postgres_of_concurrent_appends_on_two_nodes_under_one_condition_one_is_stored() {
    let subject = Subject::postgres().await;
    let replaced = subject.store().await;
    one_per_tag_is_stored(&[replaced, subject.take_over().await]).await;
}

async fn an_append_without_events_checks_its_condition(subject: Subject) {
    let store = subject.store().await;
    append(&store, vec![event("a", &[tag("k", "1")])]).await;
    let criteria = [criterion(&["a"], &[tag("k", "1")])];
    let refused = store.append("c", unless(0, &criteria, Vec::new())).await;
    assert!(matches!(refused, Err(Error::ConditionNotMet)), "{refused:?}");
    let met = store.append("c", unless(1, &criteria, Vec::new())).await.unwrap();
    assert_eq!(met, Appended { first: 1, next: 1 });
    assert_eq!(store.head("c").await.unwrap(), 1);
}

async fn a_condition_is_checked_by_names_and_tags(subject: Subject) {
    let store = subject.store().await;
    let events = vec![
        event("a", &[tag("k", "1")]),
        event("b", &[tag("k", "2")]),
        event("c", &[tag("k", "3")]),
    ];
    append(&store, events).await;
    let by_name = criterion(&["b"], &[]);
    let missing = criterion(&["b"], &[tag("k", "3")]);
    for (position, criteria, met) in [
        (1, vec![by_name.clone()], false),
        (2, vec![by_name.clone()], true),
        (1, vec![criterion(&["b"], &[tag("k", "2")])], false),
        (1, vec![missing.clone()], true),
        // Two events have one of the tags each, and none has both.
        (0, vec![criterion(&[], &[tag("k", "1"), tag("k", "2")])], true),
        (1, vec![missing, by_name], false),
    ] {
        let outcome = store.append("c", unless(position, &criteria, Vec::new())).await;
        assert_eq!(outcome.is_ok(), met, "{criteria:?} from {position}: {outcome:?}");
    }
}

async fn a_repeated_append_receives_the_first_result(subject: Subject) {
    let store = subject.store().await;
    let two = || named("id", plain(vec![event("a", &[]), event("b", &[])]));
    let first = store.append("c", two()).await.unwrap();
    append(&store, vec![event("c", &[])]).await;
    assert_eq!(store.append("c", two()).await.unwrap(), first);
    // Both can also wait for the same transaction.
    let one = || named("other", plain(vec![event("a", &[])]));
    let (one, again) = tokio::join!(store.append("c", one()), store.append("c", one()));
    assert_eq!(one.unwrap(), again.unwrap());
    assert_eq!(store.head("c").await.unwrap(), 4);
}

async fn a_repeated_append_passes_although_its_own_events_violate_its_condition(subject: Subject) {
    let store = subject.store().await;
    let seat = [tag("show", "1"), tag("seat", "7")];
    for (id, criterion) in [
        ("one tag", criterion(&[], &seat[..1])),
        ("two tags", criterion(&[], &seat)),
        ("a name", criterion(&["booked"], &[])),
    ] {
        let from = store.head("c").await.unwrap();
        let booking = unless(from, &[criterion], vec![event("booked", &seat)]);
        let book = || store.append("c", named(id, booking.clone()));
        let first = book().await.unwrap();
        assert_eq!(book().await.unwrap(), first, "{id}");
        let (again, other) = tokio::join!(book(), store.append("c", plain(vec![event("other", &[])])));
        assert_eq!(again.unwrap(), first, "{id}");
        other.unwrap();
        // With another identifier, it is another append.
        let another = store.append("c", named("another", booking.clone())).await;
        assert!(matches!(another, Err(Error::ConditionNotMet)), "{id}: {another:?}");
        assert_eq!(store.head("c").await.unwrap(), from + 2, "{id}");
    }
}

async fn a_receipt_of_a_deleted_context_has_no_effect_in_a_new_one(subject: Subject) {
    let store = subject.store().await;
    let with_events = |number| named("id", plain(vec![event("a", &[]); number]));
    let before = store.append("c", with_events(3)).await.unwrap();
    assert_eq!(before, Appended { first: 0, next: 3 });
    assert!(store.delete_context("c").await.unwrap());
    assert!(store.create_context("c").await.unwrap());

    let first = store.append("c", with_events(1)).await.unwrap();
    assert_eq!(first, Appended { first: 0, next: 1 });
    assert_eq!(store.append("c", with_events(1)).await.unwrap(), first);
}

async fn a_removed_receipt_has_no_effect(subject: Subject) {
    let store = subject.store().await;
    let one = || store.append("c", named("id", plain(vec![event("a", &[])])));
    let first = one().await.unwrap();
    assert_eq!(store.remove_receipts(Duration::from_secs(600)).await.unwrap(), 0);
    assert_eq!(one().await.unwrap(), first);
    assert_eq!(store.remove_receipts(Duration::ZERO).await.unwrap(), 1);
    assert_eq!(one().await.unwrap(), Appended { first: 1, next: 2 });
}

/// Appends that arrive together share a transaction. PostgreSQL rejects text with a null character, and Turso accepts
/// it.
async fn an_append_with_invalid_text_fails_alone(subject: Subject) {
    let store = subject.store().await;
    for _ in 0..3 {
        let one = |name: &str| store.append("c", plain(vec![event(name, &[])]));
        let (first, invalid, second, third) = tokio::join!(one("a"), one("b\0"), one("c"), one("d"));
        let stored = i64::from(invalid.is_ok());
        for valid in [first, second, third] {
            valid.unwrap();
        }
        let head = append(&store, Vec::new()).await.next;
        assert_eq!(head % (3 + stored), 0);
    }
}

async fn an_append_of_many_events_is_stored_whole(subject: Subject) {
    let store = subject.store().await;
    let tags = |index: i64| [tag("index", &index.to_string()), tag("all", "1")];
    let events = (0..2500).map(|index| event(&format!("e{index}"), &tags(index)));
    let appended = store.append("c", named("id", plain(events.collect()))).await.unwrap();
    assert_eq!(appended, Appended { first: 0, next: 2500 });
    assert_eq!(
        store.append("c", named("id", Append::default())).await.unwrap(),
        appended
    );
    let all = PageQuery {
        limit: 2500,
        ..page(&[])
    };
    let found = store.read("c", all).await.unwrap();
    assert_eq!(found.events.len(), 2500);
    for (index, event) in (0..).zip(&found.events) {
        assert_eq!(
            (event.position, event.body.as_slice()),
            (index, format!("e{index}").as_bytes())
        );
        assert_eq!(event.tags, tags(index));
    }
}

/// Reads and other statements can wait for each other on all connections of the node.
#[tokio::test]
async fn postgres_an_append_does_not_wait_for_other_statements() {
    let subject = Subject::postgres().await;
    let server = PostgresServer {
        connections: 1,
        ..server_on(subject.server().port())
    };
    let store = Store::open(&Database::Postgres(server), AppendSettings::default())
        .await
        .unwrap();
    for context in ["c", "locked"] {
        store.create_context(context).await.unwrap();
    }
    let mut other = subject.connection().await;
    other
        .execute("BEGIN; SELECT FROM contexts WHERE name = 'locked' FOR UPDATE")
        .await
        .unwrap();
    let waiting = store.clone();
    let waiting = tokio::spawn(async move { waiting.delete_context("locked").await });
    subject.waits_for_a_lock().await;

    let appended = timeout(Duration::from_secs(5), append(&store, vec![event("a", &[])])).await;
    assert_eq!(appended.expect("the append doesn't wait").first, 0);
    other.execute("ROLLBACK").await.unwrap();
    assert!(waiting.await.unwrap().unwrap());
}

/// The node removes repeated tags while it holds the lock on the context, and PostgreSQL ends a transaction in which
/// the node computes for too long.
#[tokio::test]
async fn postgres_an_event_with_many_tags_is_stored_in_time() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    let mut many = event("a", &[]);
    many.tags = (0..50_000).map(|number| tag("k", &number.to_string())).collect();
    let once = many.tags.clone();
    many.tags.extend_from_slice(&once[..10]);
    let appended = timeout(Duration::from_secs(20), store.append("c", plain(vec![many]))).await;
    assert_eq!(
        appended.expect("it takes too long").unwrap(),
        Appended { first: 0, next: 1 }
    );
    let stored = store.read("c", page(&[])).await.unwrap();
    assert!(stored.events[0].tags == once, "the tags differ");
}

async fn a_store_with_deferred_durability_stores_and_reads(subject: Subject) {
    let settings = AppendSettings {
        durability: Durability::Deferred,
        ..AppendSettings::default()
    };
    let store = subject.open_with(settings).await;
    store.create_context("c").await.unwrap();
    for first in 0..3 {
        assert_eq!(append(&store, vec![event("a", &[])]).await.first, first);
    }
    assert_eq!(positions(&store.read("c", page(&[])).await.unwrap()), [0, 1, 2]);
}

/// Another node can store an append after this node has received its repetition. The repetition waits for the lock, and
/// finds the receipt.
#[tokio::test]
async fn postgres_an_append_that_another_node_is_storing_is_stored_once() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    append(&store, vec![event("a", &[])]).await;
    let mut other = subject.connection().await;
    other
        .execute(
            "BEGIN; UPDATE contexts SET next_position = 2 WHERE name = 'c'; \
             INSERT INTO events (context_id, position, timestamp, name, body, tag_keys, tag_values) \
             SELECT id, 1, 0, 'a', 'a', '{}', '{}' FROM contexts WHERE name = 'c'; \
             INSERT INTO append_receipts (context_id, write_id, first_position, next_position) \
             SELECT id, 'id', 1, 2 FROM contexts WHERE name = 'c'",
        )
        .await
        .unwrap();
    let repeating = store.clone();
    let repeated = tokio::spawn(async move { repeating.append("c", named("id", plain(vec![event("a", &[])]))).await });
    subject.waits_for_a_lock().await;
    other.execute("COMMIT").await.unwrap();
    assert_eq!(repeated.await.unwrap().unwrap(), Appended { first: 1, next: 2 });
    assert_eq!(store.head("c").await.unwrap(), 2);
}

/// The condition is checked before the other node's event is visible, and the append then waits for its transaction.
#[tokio::test]
async fn postgres_a_condition_sees_an_event_that_another_node_is_storing() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    append(&store, vec![event("a", &[])]).await;
    let mut other = subject.connection().await;
    other
        .execute(
            "BEGIN; UPDATE contexts SET next_position = 2 WHERE name = 'c'; \
             INSERT INTO events (context_id, position, timestamp, name, body, tag_keys, tag_values) \
             SELECT id, 1, 0, 'b', 'b', '{}', '{}' FROM contexts WHERE name = 'c'",
        )
        .await
        .unwrap();
    let appending = store.clone();
    let refused = tokio::spawn(async move {
        let condition = [criterion(&["b"], &[])];
        appending
            .append("c", unless(0, &condition, vec![event("x", &[])]))
            .await
    });
    subject.waits_for_a_lock().await;
    other.execute("COMMIT").await.unwrap();
    let refused = refused.await.unwrap();
    assert!(matches!(refused, Err(Error::ConditionNotMet)), "{refused:?}");
    assert_eq!(store.head("c").await.unwrap(), 2);
}

/// As after a failover to a standby that had not received the last append.
#[tokio::test]
async fn postgres_an_append_after_lost_commits_takes_their_positions() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    append(&store, vec![event("a", &[])]).await;
    let lost = store
        .append("c", named("lost", plain(vec![event("b", &[tag("k", "1")])])))
        .await;
    assert_eq!(lost.unwrap(), Appended { first: 1, next: 2 });
    subject
        .connection()
        .await
        .execute(
            "UPDATE contexts SET next_position = 1; DELETE FROM events WHERE position = 1; DELETE FROM event_tags; \
             DELETE FROM append_receipts",
        )
        .await
        .unwrap();

    let by_tag = [criterion(&[], &[tag("k", "1")])];
    let beyond = store.append("c", unless(2, &by_tag, vec![event("c", &[])])).await;
    assert!(
        matches!(beyond, Err(Error::ConditionBeyondHead { position: 2, head: 1 })),
        "{beyond:?}"
    );
    let repeated = named("lost", unless(0, &by_tag, vec![event("b", &[tag("k", "1")])]));
    assert_eq!(
        store.append("c", repeated).await.unwrap(),
        Appended { first: 1, next: 2 }
    );
    let found = store.read("c", page(&by_tag)).await.unwrap();
    assert_eq!((positions(&found), found.head), (vec![1], 2));
}

/// The setting applies to the transaction of the append, so the database records it when the append commits.
#[tokio::test]
async fn postgres_each_append_commits_with_its_durability() {
    let subject = Subject::postgres().await;
    drop(subject.store().await);
    let mut database = subject.connection().await;
    database
        .execute(
            "CREATE TABLE commits (number serial, setting text); \
             CREATE FUNCTION record() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN INSERT INTO commits (setting) VALUES (current_setting('synchronous_commit')); RETURN NULL; END $$; \
             CREATE CONSTRAINT TRIGGER record AFTER INSERT ON events DEFERRABLE INITIALLY DEFERRED \
             FOR EACH ROW EXECUTE FUNCTION record()",
        )
        .await
        .unwrap();
    for durability in [Durability::Deferred, Durability::Flushed] {
        let settings = AppendSettings {
            durability,
            ..AppendSettings::default()
        };
        append(&subject.open_with(settings).await, vec![event("a", &[])]).await;
    }
    let recorded: Vec<String> = sqlx::query_scalar("SELECT setting FROM commits ORDER BY number")
        .fetch_all(&mut database)
        .await
        .unwrap();
    assert_eq!(recorded, ["off", "on"]);
}

/// A full disk fails the appends, and a later one is stored.
#[tokio::test]
async fn postgres_without_space_refuses_appends_until_it_has_space_again() {
    let subject = Subject::postgres().await;
    let store = subject.store().await;
    let mut database = subject.connection().await;
    database
        .execute(
            "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN RAISE EXCEPTION 'no space left on device' USING ERRCODE = '53100'; END $$; \
             CREATE TRIGGER refuse BEFORE INSERT ON events FOR EACH ROW EXECUTE FUNCTION refuse()",
        )
        .await
        .unwrap();
    let refused = store.append("c", plain(vec![event("a", &[])])).await.unwrap_err();
    assert!(refused.to_string().contains("no space left"), "{refused}");
    assert!(!refused.is_database_away());
    database.execute("DROP TRIGGER refuse ON events").await.unwrap();
    assert_eq!(append(&store, vec![event("a", &[])]).await.first, 0);
}

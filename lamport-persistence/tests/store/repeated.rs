//! Repeated reads, which get known events from memory.

use std::slice::from_ref;
use std::time::Duration;

use lamport_persistence::{Change, Changes, Error, EventPage, NewEvent, PageQuery, Store, StoreSettings, Tag};
use sqlx::Executor as _;

use crate::subject::{Lock, Subject, append, criterion, event, next_change, page, positions, tag};

/// A store with the context `c`, and the subscription that it needs to keep events.
async fn start(subject: &Subject) -> (Store, Changes) {
    let store = subject.store().await;
    let changes = store.changes().await.unwrap();
    (store, changes)
}

fn entity() -> Tag {
    tag("entity", "1")
}

/// Events of the entity with these names.
fn named(names: &[&str]) -> Vec<NewEvent> {
    names.iter().map(|name| event(name, &[entity()])).collect()
}

/// The names of the events of `page`, which are their bodies.
fn names(page: &EventPage) -> String {
    let names = page
        .events
        .iter()
        .map(|event| String::from_utf8(event.body.clone()).unwrap());
    names.collect::<Vec<_>>().join(" ")
}

/// Reads the events of the entity again.
async fn read(store: &Store) -> String {
    let criteria = [criterion(&[], &[entity()])];
    names(&store.read_cached("c", page(&criteria)).await.unwrap())
}

/// Changes the bodies of all events but the last one of the database. So a page shows which events are from memory.
const MARK: &str = "UPDATE events SET body = 'x' WHERE position < (SELECT max(position) FROM events)";

#[tokio::test]
async fn postgres_a_repeated_read_gets_only_later_events_from_the_database() {
    let subject = Subject::postgres().await;
    let (store, _changes) = start(&subject).await;
    append(&store, named(&["a", "b", "c", "d"])).await;
    let mut database = subject.connection().await;
    let criteria = [criterion(&[], &[entity()])];
    let from = |from| PageQuery {
        from,
        ..page(&criteria)
    };
    // The first read starts at 1, and only its events are kept.
    assert_eq!(names(&store.read_cached("c", from(1)).await.unwrap()), "b c d");
    database.execute(MARK).await.unwrap();
    append(&store, named(&["e", "f"])).await;
    for (query, expected) in [
        (from(1), "b c d e f"),
        (from(3), "d e f"),
        (PageQuery { limit: 2, ..from(1) }, "b c"),
        (
            PageQuery {
                before: Some(3),
                ..from(1)
            },
            "b c",
        ),
        (from(6), ""),
        (from(7), ""),
        // These read everything from the database.
        (
            PageQuery {
                newest_first: true,
                ..from(1)
            },
            "f e d x x",
        ),
        (
            PageQuery {
                criteria: &[],
                ..from(1)
            },
            "x x d e f",
        ),
        (from(0), "x x x d e f"),
        // The one that started earlier replaced what was known.
        (from(1), "x x d e f"),
    ] {
        let found = store.read_cached("c", query).await.unwrap();
        assert_eq!(names(&found), expected, "{query:?}");
        assert_eq!(found.head, 6, "{query:?}");
    }
    // Conditions, followers and consumers use this one, which keeps nothing and uses nothing.
    database
        .execute("UPDATE events SET body = 'y' WHERE position < 5")
        .await
        .unwrap();
    assert_eq!(names(&store.read("c", from(0)).await.unwrap()), "y y y y y f");
    assert_eq!(names(&store.read_cached("c", from(0)).await.unwrap()), "x x x d e f");
}

#[tokio::test]
async fn postgres_each_criterion_has_its_own_known_events() {
    let subject = Subject::postgres().await;
    let (store, _changes) = start(&subject).await;
    let other = tag("other", "1");
    let both = [entity(), other.clone()];
    append(
        &store,
        vec![
            event("a", &[entity()]),
            event("b", &both),
            event("c", from_ref(&other)),
            event("d", &both),
        ],
    )
    .await;
    let of_entity = criterion(&[], &[entity()]);
    let of_other = criterion(&["b", "c", "d", "e"], from_ref(&other));
    assert_eq!(read(&store).await, "a b d");
    subject.connection().await.execute(MARK).await.unwrap();
    append(&store, vec![event("e", from_ref(&other))]).await;
    for expected in ["a b x d e", "a b x d e"] {
        let criteria = [of_entity.clone(), of_other.clone()];
        let found = store.read_cached("c", page(&criteria)).await.unwrap();
        assert_eq!(
            (positions(&found), names(&found).as_str()),
            (vec![0, 1, 2, 3, 4], expected)
        );
    }
    let found = store.read_cached("c", page(from_ref(&of_other))).await.unwrap();
    // The second criterion keeps what the first one knew at the time.
    assert_eq!(names(&found), "b x d e");
}

#[tokio::test]
async fn postgres_without_memory_a_repeated_read_gets_everything_from_the_database() {
    let subject = Subject::postgres().await;
    let without = StoreSettings {
        read_cache_bytes: 0,
        ..StoreSettings::default()
    };
    let store = subject.open_with(without).await;
    assert!(store.create_context("c").await.unwrap());
    let _changes = store.changes().await.unwrap();
    append(&store, named(&["a", "b"])).await;
    assert_eq!(read(&store).await, "a b");
    subject.connection().await.execute(MARK).await.unwrap();
    assert_eq!(read(&store).await, "x b");
}

/// Each way in which the last events can be gone.
#[tokio::test]
async fn postgres_a_repeated_read_returns_no_lost_event() {
    const LOSE: &str = "DELETE FROM events WHERE position >= 1; DELETE FROM event_tags WHERE position >= 1; \
                        UPDATE contexts SET next_position = 1";

    for (new, expected) in [
        (vec![], "a"),
        // At the position of the last known event, and past it.
        (named(&["d", "e"]), "a d e"),
        (named(&["d", "e", "f"]), "a d e f"),
        // The last known event is there again, with another tag.
        (
            vec![event("b", &[entity()]), event("c", &[entity(), tag("k", "1")])],
            "a b c",
        ),
        (vec![event("other", &[]), event("other", &[])], "a"),
    ] {
        let subject = Subject::postgres().await;
        let (store, _changes) = start(&subject).await;
        append(&store, named(&["a", "b", "c"])).await;
        assert_eq!(read(&store).await, "a b c");
        subject.connection().await.execute(LOSE).await.unwrap();
        if !new.is_empty() {
            append(&store, new).await;
        }
        assert_eq!(read(&store).await, expected);
        let criteria = [criterion(&[], &[entity()])];
        let (cached, plain) = tokio::join!(
            store.read_cached("c", page(&criteria)),
            store.read("c", page(&criteria))
        );
        assert_eq!(cached.unwrap(), plain.unwrap());
    }
}

/// Ends the subscription to changes, as a failover does, and waits until the store has learned of it.
async fn interrupt(subject: &Subject, changes: &mut Changes) {
    let end = "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'LISTEN%'";
    subject.connection().await.execute(end).await.unwrap();
    let change = next_change(changes, Duration::from_secs(5)).await;
    assert_eq!(change, Change::Interrupted);
}

/// The last event is the same at the same position, so the checksum doesn't show that the one before it is another one.
const REPLACE_FIRST: &str = "UPDATE events SET body = 'new' WHERE position = 0";

#[tokio::test]
async fn postgres_nothing_is_known_after_the_subscription_to_changes_ended() {
    let subject = Subject::postgres().await;
    let (store, mut changes) = start(&subject).await;
    append(&store, named(&["a", "b"])).await;
    assert_eq!(read(&store).await, "a b");
    subject.connection().await.execute(REPLACE_FIRST).await.unwrap();
    assert_eq!(read(&store).await, "a b", "the loss is not known yet");
    interrupt(&subject, &mut changes).await;
    assert_eq!(read(&store).await, "new b");
    // Without a subscription, nothing is kept.
    subject.connection().await.execute(MARK).await.unwrap();
    assert_eq!(read(&store).await, "x b");
    let _changes = store.changes().await.unwrap();
    assert_eq!(read(&store).await, "x b");
    subject.connection().await.execute(REPLACE_FIRST).await.unwrap();
    assert_eq!(read(&store).await, "x b", "kept again");
}

#[tokio::test]
async fn postgres_a_read_that_waits_during_a_failover_returns_no_lost_event() {
    let subject = Subject::postgres().await;
    let (store, mut changes) = start(&subject).await;
    append(&store, named(&["a", "b"])).await;
    assert_eq!(read(&store).await, "a b");
    let mut lock = Lock::on(&subject).await;
    let failover = async {
        lock.holds_up(1).await;
        subject.connection().await.execute(REPLACE_FIRST).await.unwrap();
        interrupt(&subject, &mut changes).await;
        lock.release().await;
    };
    assert_eq!(tokio::join!(read(&store), failover).0, "new b");
}

#[tokio::test]
async fn postgres_a_new_context_of_the_same_name_has_no_known_events() {
    let subject = Subject::postgres().await;
    // Another server can have deleted the context, whose notification is late.
    let (store, _changes) = start(&subject).await;
    let criteria = [criterion(&[], &[entity()])];
    append(&store, named(&["a", "b"])).await;
    let first = store.read_cached("c", page(&criteria)).await.unwrap();
    let recreate = "UPDATE contexts SET former_name = name, name = NULL, deleted_at = now(); \
                    INSERT INTO contexts (name) VALUES ('c')";
    subject.connection().await.execute(recreate).await.unwrap();
    append(&store, named(&["new", "b"])).await;
    assert_eq!(read(&store).await, "new b");
    let next = PageQuery {
        context_id: Some(first.context_id),
        from: 1,
        ..page(&criteria)
    };
    let ended = store.read_cached("c", next).await;
    assert!(matches!(ended, Err(Error::ContextMissing(_))), "{ended:?}");

    assert!(store.delete_context("c").await.unwrap());
    let ended = store.read_cached("c", page(&criteria)).await;
    assert!(matches!(ended, Err(Error::ContextMissing(_))), "{ended:?}");
}

/// A criterion is a query within a query, and PostgreSQL limits how deep they can be.
#[tokio::test]
async fn postgres_a_read_can_have_as_many_criteria_as_the_setting_allows() {
    let subject = Subject::postgres().await;
    let (store, _changes) = start(&subject).await;
    append(&store, named(&["a"])).await;
    let mut criteria: Vec<_> = (0..4_095)
        .map(|index| criterion(&[], &[tag("k", &index.to_string())]))
        .collect();
    criteria.push(criterion(&[], &[entity()]));
    for _ in 0..2 {
        let found = store.read_cached("c", page(&criteria)).await.unwrap();
        assert_eq!(names(&found), "a");
    }
}

/// Numbers that look random, the same ones in each run.
struct Numbers(u64);

impl Numbers {
    /// A number below `end`.
    fn below(&mut self, end: u64) -> u64 {
        // xorshift64.
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % end
    }

    fn event(&mut self) -> NewEvent {
        let names = ["a", "b", "c"];
        let mut tags = Vec::new();
        for key in ["k", "l", "m"] {
            match self.below(3) {
                0 => {}
                value => tags.push(tag(key, &value.to_string())),
            }
        }
        // Most are small. The others are left out of the first statement, or fill a page together.
        let size = match self.below(40) {
            0 => 1 << 20,
            1..=3 => 20_000,
            size => size,
        };
        let byte = u8::try_from(self.below(256)).unwrap();
        NewEvent {
            body: vec![byte; usize::try_from(size).unwrap()],
            ..event(names[usize::try_from(self.below(3)).unwrap()], &tags)
        }
    }

    fn criterion(&mut self) -> lamport_persistence::Criterion {
        let mut tags = vec![tag(["k", "l", "m"][usize::try_from(self.below(3)).unwrap()], "1")];
        if self.below(3) == 0 {
            tags.push(tag("k", "2"));
        }
        let names: &[&str] = [&[][..], &["a"], &["a", "b"]][usize::try_from(self.below(3)).unwrap()];
        criterion(names, &tags)
    }
}

/// Appends and reads of random criteria, ranges and page sizes, with appends between the pages of a read.
#[tokio::test]
async fn postgres_a_repeated_read_returns_the_same_pages_as_any_other() {
    let subject = Subject::postgres().await;
    // Little, so that events are also dropped.
    let settings = StoreSettings {
        read_cache_bytes: 24 << 20,
        ..StoreSettings::default()
    };
    let store = subject.open_with(settings).await;
    assert!(store.create_context("c").await.unwrap());
    let _changes = store.changes().await.unwrap();
    let mut numbers = Numbers(0x5eed);
    let first: Vec<_> = (0..300).map(|_| numbers.event()).collect();
    append(&store, first).await;
    for round in 0..250 {
        let criteria: Vec<_> = (0..=numbers.below(3)).map(|_| numbers.criterion()).collect();
        let head = store.head("c").await.unwrap();
        let position = |numbers: &mut Numbers| i64::try_from(numbers.below(u64::try_from(head).unwrap() + 3)).unwrap();
        let mut query = PageQuery {
            from: if numbers.below(3) > 0 {
                0
            } else {
                position(&mut numbers)
            },
            before: (numbers.below(4) == 0).then(|| position(&mut numbers)),
            limit: [1, 7, 100, 256][usize::try_from(numbers.below(4)).unwrap()],
            ..page(&criteria)
        };
        for _ in 0..5 {
            let cached = store.read_cached("c", query).await.unwrap();
            let plain = store.read("c", query).await.unwrap();
            assert!(
                cached == plain,
                "round {round}: {query:?}: {:?}, not {:?}",
                positions(&cached),
                positions(&plain)
            );
            if numbers.below(3) == 0 {
                let events = (0..=numbers.below(3)).map(|_| numbers.event()).collect();
                append(&store, events).await;
            }
            let Some(last) = cached.events.last().filter(|_| cached.more) else {
                break;
            };
            query.context_id = Some(cached.context_id);
            query.from = last.position + 1;
        }
    }
}

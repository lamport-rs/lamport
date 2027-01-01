//! Reads: criteria, pages in both directions, and the position at a time.

use std::time::Duration;

use lamport_persistence::{
    AppendSettings, Criterion, Database, Error, EventPage, NewEvent, PageQuery, PostgresServer, Store,
};
use sqlx::Executor as _;
use tokio::time::sleep;

use crate::subject::{Subject, append, criterion, event, on_every_engine, page, positions, server_on, tag};

on_every_engine!(
    events_are_found_by_names_and_tags,
    events_are_read_newest_first,
    pages_end_by_their_size,
    pages_of_two_criteria_have_each_event_once,
    an_event_has_each_tag_once_in_the_order_of_the_append,
    a_read_does_not_continue_in_a_new_context_of_the_same_name,
    the_position_at_a_time_is_the_last_event_not_after_it,
);

async fn events_are_found_by_names_and_tags(subject: Subject) {
    let store = subject.store().await;
    let events = vec![
        event("a", &[tag("k", "1"), tag("l", "1")]),
        event("b", &[tag("k", "1")]),
        event("a", &[tag("k", "2")]),
        event("c", &[]),
    ];
    append(&store, events).await;
    for (criteria, expected) in [
        (vec![], vec![0, 1, 2, 3]),
        (vec![criterion(&[], &[tag("k", "1")])], vec![0, 1]),
        (
            vec![criterion(&[], &[tag("k", "1"), tag("l", "1")]), criterion(&["c"], &[])],
            vec![0, 3],
        ),
        (vec![criterion(&["a", "b"], &[])], vec![0, 1, 2]),
        (vec![criterion(&["a"], &[tag("k", "2")])], vec![2]),
        (vec![criterion(&["a"], &[]), Criterion::default()], vec![0, 1, 2, 3]),
        (vec![criterion(&["x"], &[])], vec![]),
    ] {
        let found = store.read("c", page(&criteria)).await.unwrap();
        assert_eq!(positions(&found), expected, "{criteria:?}");
        assert_eq!((found.head, found.more), (4, false), "{criteria:?}");
    }

    let first = PageQuery {
        from: 1,
        before: Some(3),
        limit: 1,
        ..page(&[])
    };
    let found = store.read("c", first).await.unwrap();
    assert_eq!((positions(&found), found.head, found.more), (vec![1], 4, true));
    assert_eq!(found.events[0].body, b"b");
    assert_eq!(found.events[0].tags, [tag("k", "1")]);
    let rest = store
        .read(
            "c",
            PageQuery {
                from: 2,
                limit: 9,
                ..first
            },
        )
        .await
        .unwrap();
    assert_eq!((positions(&rest), rest.more), (vec![2], false));
}

async fn events_are_read_newest_first(subject: Subject) {
    let store = subject.store().await;
    let events = vec![
        event("a", &[tag("k", "1")]),
        event("b", &[tag("k", "2")]),
        event("a", &[tag("k", "1")]),
        event("c", &[tag("k", "1")]),
        event("a", &[]),
    ];
    append(&store, events).await;
    let by_tag = [criterion(&[], &[tag("k", "1")])];
    let either = [criterion(&["a"], &[]), criterion(&[], &[tag("k", "2")])];
    for (criteria, before, limit, expected) in [
        (&by_tag[..], None, 10, vec![3, 2, 0]),
        (&by_tag, Some(3), 1, vec![2]),
        (&either, None, 3, vec![4, 2, 1]),
        (&[], Some(4), 2, vec![3, 2]),
    ] {
        let query = PageQuery {
            before,
            limit,
            newest_first: true,
            ..page(criteria)
        };
        let found = store.read("c", query).await.unwrap();
        assert_eq!(positions(&found), expected, "{criteria:?} below {before:?}");
        assert_eq!(found.head, 5);
    }
}

/// The sizes of the events for [`pages_end_by_their_size`]: more large ones than fit into a page, and one that is
/// larger than a page.
fn sizes() -> Vec<usize> {
    const MIB: usize = 1 << 20;
    let mut sizes = vec![10; 3];
    sizes.extend([MIB; 9]);
    sizes.extend([10, 5 * MIB, 10]);
    sizes.extend([20_000; 5]);
    // None, the largest that the first statement returns, and the smallest that it doesn't.
    sizes.extend([0, 16 << 10, (16 << 10) + 1]);
    sizes
}

/// Checks the bodies and the size of `page`.
fn check(page: &EventPage, sizes: &[usize]) {
    let bytes: usize = page.events.iter().map(|event| event.body.len()).sum();
    assert!(
        bytes <= 4 << 20 || page.events.len() == 1,
        "{} events of {bytes} bytes in one page",
        page.events.len()
    );
    for event in &page.events {
        let index = usize::try_from(event.position).unwrap();
        assert_eq!(event.body.len(), sizes[index], "the event at {index}");
        let byte = u8::try_from(index).unwrap();
        assert!(event.body.iter().all(|found| *found == byte), "the event at {index}");
        assert_eq!(event.tags, [tag("k", "1")], "the event at {index}");
    }
}

/// Reads page after page from `query` on, each in the context of the first one, and returns the positions.
async fn paged(store: &Store, mut query: PageQuery<'_>, sizes: &[usize]) -> Vec<i64> {
    let mut found = Vec::new();
    loop {
        let page = store.read("c", query).await.unwrap();
        check(&page, sizes);
        found.extend(positions(&page));
        let Some(last) = page.events.last().filter(|_| page.more) else {
            return found;
        };
        query.context_id = Some(page.context_id);
        if query.newest_first {
            query.before = Some(last.position);
        } else {
            query.from = last.position + 1;
        }
    }
}

async fn pages_end_by_their_size(subject: Subject) {
    let store = subject.store().await;
    let sizes = sizes();
    let events = (0..).zip(&sizes).map(|(index, size)| NewEvent {
        body: vec![index; *size],
        ..event("a", &[tag("k", "1")])
    });
    append(&store, events.collect()).await;
    let forward: Vec<i64> = (0..i64::try_from(sizes.len()).unwrap()).collect();
    let backward: Vec<i64> = forward.iter().rev().copied().collect();
    let by_tag = [criterion(&[], &[tag("k", "1")])];
    for (criteria, limit) in [(&[][..], 256), (&by_tag, 256), (&by_tag, 2)] {
        let query = PageQuery {
            limit,
            ..page(criteria)
        };
        assert_eq!(paged(&store, query, &sizes).await, forward, "{criteria:?}, {limit}");
        let query = PageQuery {
            newest_first: true,
            ..query
        };
        assert_eq!(paged(&store, query, &sizes).await, backward, "{criteria:?}, {limit}");
    }
}

async fn pages_of_two_criteria_have_each_event_once(subject: Subject) {
    let store = subject.store().await;
    let tags = [[tag("a", "1"), tag("b", "1")], [tag("c", "1"), tag("d", "1")]];
    append(&store, (0..200).map(|index| event("e", &tags[index % 2])).collect()).await;
    // Every second event matches two criteria.
    let criteria = [
        criterion(&[], &tags[0]),
        criterion(&[], &tags[1]),
        criterion(&[], &tags[1][..1]),
    ];
    let mut query = PageQuery {
        limit: 32,
        ..page(&criteria)
    };
    let mut read = Vec::new();
    loop {
        let found = store.read("c", query).await.unwrap();
        read.extend(positions(&found));
        if !found.more {
            break;
        }
        query.from = read.last().unwrap() + 1;
    }
    assert_eq!(read, (0..200).collect::<Vec<_>>());
}

async fn an_event_has_each_tag_once_in_the_order_of_the_append(subject: Subject) {
    let store = subject.store().await;
    let tags = [tag("z", "1"), tag("l", "1"), tag("z", "1")];
    append(&store, vec![event("a", &tags), event("b", &[]), event("c", &tags[1..])]).await;
    let found = store.read("c", page(&[])).await.unwrap();
    let read: Vec<_> = found.events.into_iter().map(|event| event.tags).collect();
    assert_eq!(read, [&tags[..2], &[], &tags[1..]]);
}

async fn a_read_does_not_continue_in_a_new_context_of_the_same_name(subject: Subject) {
    let store = subject.store().await;
    append(&store, vec![event("a", &[]); 2]).await;
    let first = store.read("c", page(&[])).await.unwrap();
    let next = PageQuery {
        context_id: Some(first.context_id),
        from: 1,
        ..page(&[])
    };
    assert_eq!(positions(&store.read("c", next).await.unwrap()), [1]);

    store.delete_context("c").await.unwrap();
    assert!(matches!(store.read("c", next).await, Err(Error::ContextMissing(_))));
    store.create_context("c").await.unwrap();
    append(&store, vec![event("a", &[]); 2]).await;
    assert!(matches!(store.read("c", next).await, Err(Error::ContextMissing(_))));
}

async fn the_position_at_a_time_is_the_last_event_not_after_it(subject: Subject) {
    let store = subject.store().await;
    assert_eq!(store.position_at("c", 5).await.unwrap(), 0);
    let at = |timestamp| NewEvent {
        timestamp,
        ..event("a", &[])
    };
    append(&store, [10, 20, 20, 30].map(at).to_vec()).await;
    for (timestamp, position) in [(5, 0), (10, 0), (25, 2), (30, 4), (40, 4)] {
        let found = store.position_at("c", timestamp).await.unwrap();
        assert_eq!(found, position, "at {timestamp}");
    }
    assert!(matches!(store.position_at("x", 5).await, Err(Error::ContextMissing(_))));
}

/// Number of events in the context of [`rows_read_under_a_plan_for_empty_tables`], and how many match.
const MANY: i64 = 20_000;
const MATCHES: i64 = 20;

/// Counts the rows that PostgreSQL reads for `query`, which selects [`MATCHES`] of [`MANY`] events, with the plan that
/// it made while the tables were empty. The bodies have `size` bytes.
async fn rows_read_under_a_plan_for_empty_tables(
    subject: &Subject,
    name: &str,
    query: PageQuery<'_>,
    size: i64,
) -> i64 {
    let mut admin = subject.connection().await;
    admin.execute(format!("CREATE DATABASE {name}").as_str()).await.unwrap();
    let server = PostgresServer {
        name: name.to_owned(),
        // One, so that each read finds the plans of those before it.
        connections: 1,
        ..server_on(subject.server().port())
    };
    let store = Store::open(&Database::Postgres(server), AppendSettings::default())
        .await
        .unwrap();
    store.create_context("c").await.unwrap();
    let mut database = subject.connection_to(name).await;
    // New statistics would make PostgreSQL plan the statement again.
    database
        .execute(
            "ALTER TABLE events SET (autovacuum_enabled = off); ALTER TABLE event_tags SET (autovacuum_enabled = off)",
        )
        .await
        .unwrap();
    // The statement for large bodies is sent only for an event that has one.
    let one = NewEvent {
        body: vec![0; usize::try_from(size).unwrap()],
        ..event("wanted", &[tag("entity", "7"), tag("kind", "all")])
    };
    append(&store, vec![one]).await;
    // PostgreSQL plans a statement five times for the values at hand before it can keep one plan.
    for _ in 0..8 {
        assert_eq!(store.read("c", query).await.unwrap().events.len(), 1);
    }
    let every = MANY / MATCHES;
    let fill = format!(
        "DELETE FROM events; DELETE FROM event_tags; \
         INSERT INTO events (context_id, position, timestamp, name, body, tag_keys, tag_values) \
         SELECT 1, g, g, CASE g % {every} WHEN 7 THEN 'wanted' ELSE 'other' END, \
                convert_to(repeat('x', {size}), 'UTF8'), '{{}}', '{{}}' FROM generate_series(0, {MANY} - 1) g; \
         INSERT INTO event_tags (context_id, position, key, value) \
         SELECT 1, g, 'entity', convert_to((g % {every})::text, 'UTF8') FROM generate_series(0, {MANY} - 1) g; \
         INSERT INTO event_tags (context_id, position, key, value) \
         SELECT 1, g, 'kind', 'all' FROM generate_series(0, {MANY} - 1) g; \
         UPDATE contexts SET next_position = {MANY}"
    );
    database.execute(fill.as_str()).await.unwrap();
    let found = store.read("c", query).await.unwrap();
    assert_eq!(i64::try_from(found.events.len()).unwrap(), MATCHES);
    drop(store);

    // A session reports what it read when it ends.
    let others = "FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()";
    let end = format!("SELECT pg_terminate_backend(pid) {others}");
    database.execute(end.as_str()).await.unwrap();
    while sqlx::query_scalar::<_, i64>(&format!("SELECT count(*) {others}"))
        .fetch_one(&mut database)
        .await
        .unwrap()
        > 0
    {
        sleep(Duration::from_millis(10)).await;
    }
    let read = "SELECT (sum(seq_tup_read) + sum(idx_tup_fetch))::bigint FROM pg_stat_user_tables \
                WHERE relname IN ('events', 'event_tags')";
    sqlx::query_scalar(read).fetch_one(&mut database).await.unwrap()
}

/// PostgreSQL can keep the plan that it made while a table was empty, when reading all of it looked as cheap as a
/// lookup.
#[tokio::test]
async fn postgres_reads_by_criteria_look_events_up_by_key_however_empty_the_tables_were() {
    let subject = Subject::postgres().await;
    let (entity, kind) = (tag("entity", "7"), tag("kind", "all"));
    let by_tag = [criterion(&[], std::slice::from_ref(&entity))];
    let by_tags = [criterion(&[], &[entity.clone(), kind])];
    let by_both = [criterion(&["wanted"], &[entity])];
    let by_name = [criterion(&["wanted"], &[])];
    let by_either = [by_tag[0].clone(), by_name[0].clone()];
    let newest_first = PageQuery {
        newest_first: true,
        ..page(&by_tag)
    };
    let mut scans = Vec::new();
    for (name, query, size) in [
        ("one_tag", page(&by_tag), 4),
        ("newest_first", newest_first, 4),
        ("two_tags", page(&by_tags), 4),
        ("tag_and_name", page(&by_both), 4),
        ("one_name", page(&by_name), 4),
        ("two_criteria", page(&by_either), 4),
        ("large", page(&by_tag), 17_000),
    ] {
        let rows = rows_read_under_a_plan_for_empty_tables(&subject, name, query, size).await;
        // Each match is looked up in the tags, by name, and as an event. The matches of a name alone can be found by
        // one scan of the context.
        let scanned = if query.criteria.iter().any(|one| one.tags.is_empty()) {
            MANY
        } else {
            0
        };
        // The preparation reads and deletes two rows at most.
        if rows > scanned + MATCHES * 5 + 100 {
            scans.push((name, rows));
        }
    }
    assert!(
        scans.is_empty(),
        "far more rows than the {MATCHES} that match: {scans:?}"
    );
}

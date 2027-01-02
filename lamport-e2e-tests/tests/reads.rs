//! Reading events, and finding a position.

mod support;

use std::time::Duration;

use lamport_frontend::proto::events::append_response::Outcome;
use lamport_frontend::proto::events::find_request::Of;
use lamport_frontend::proto::events::{Criterion, Event, FindRequest, Head, ReadRequest};
use lamport_server::EventLimits;
use prost::Message as _;
use sqlx::Executor as _;
use support::contexts::Contexts;
use support::events::{
    Events, Storage, append, appending, connection, criterion, event, events, find, identified, on_both_databases,
    positions, read, rest, store, tag, unchanged,
};
use support::{Node, in_context, in_default, reason, slow_channel, soon};
use tonic::{Code, Request};

const MIB: usize = 1024 * 1024;

/// Number of events that [`store_large`] stores.
const LARGE: i64 = 600;

on_both_databases!(
    a_read_returns_what_matches_and_the_next_position,
    a_backward_read_returns_the_newest_events_first,
    a_long_read_returns_every_event_in_order,
    a_read_returns_nothing_that_is_stored_after_its_start,
    a_read_ends_when_its_context_is_deleted,
    an_append_can_be_based_on_the_newest_event,
    a_read_with_an_invalid_value_is_rejected,
    a_position_is_found_at_the_head_and_by_time,
    clients_that_do_not_read_leave_the_database_to_others,
);

fn refused(code: Code, reason: &str) -> (Code, String) {
    (code, reason.to_owned())
}

fn backward() -> ReadRequest {
    ReadRequest {
        backward: true,
        ..ReadRequest::default()
    }
}

/// Stores [`LARGE`] events, which are several pages, and more than is on its way to a client that doesn't read.
async fn store_large(client: &mut Events) {
    let large = Event {
        payload: vec![7; 32 * 1024],
        ..identified("large")
    };
    for _ in 0..LARGE / 100 {
        store(client, vec![large.clone(); 100]).await;
    }
}

/// Six events of two orders.
async fn store_orders(client: &mut Events) {
    let stored = [
        ("Placed", "1"),
        ("Placed", "2"),
        ("Paid", "1"),
        ("Shipped", "1"),
        ("Paid", "2"),
        ("Shipped", "2"),
    ];
    store(client, stored.map(|(name, order)| event(name, order)).to_vec()).await;
}

async fn a_read_returns_what_matches_and_the_next_position(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    assert_eq!(positions(&mut client, ReadRequest::default()).await, (vec![], 0));
    store_orders(&mut client).await;
    let one = || vec![criterion(&[], Some("1"))];
    let two = vec![criterion(&["Paid"], None), criterion(&["Shipped"], Some("2"))];

    for (what, criteria, (from, before, limit), expected) in [
        ("everything", vec![], (0, None, 0), (vec![0, 1, 2, 3, 4, 5], 6)),
        ("a tag", one(), (0, None, 0), (vec![0, 2, 3], 6)),
        ("one of two criteria", two, (0, None, 0), (vec![2, 4, 5], 6)),
        ("a tag from a position on", one(), (1, None, 0), (vec![2, 3], 6)),
        ("the first two of a tag", one(), (0, None, 2), (vec![0, 2], 3)),
        ("as many as there are", one(), (0, None, 3), (vec![0, 2, 3], 4)),
        ("more than there are", one(), (0, None, 4), (vec![0, 2, 3], 6)),
        ("below a position", one(), (0, Some(3), 0), (vec![0, 2], 3)),
        ("below beyond the head", vec![], (4, Some(99), 0), (vec![4, 5], 6)),
        (
            "nothing that matches",
            vec![criterion(&["Lost"], None)],
            (0, None, 0),
            (vec![], 6),
        ),
        ("from beyond the head", vec![], (9, None, 0), (vec![], 6)),
        ("an empty range", vec![], (4, Some(2), 0), (vec![], 2)),
    ] {
        let request = ReadRequest {
            criteria,
            from,
            before,
            limit,
            ..ReadRequest::default()
        };
        assert_eq!(positions(&mut client, request).await, expected, "{what}");
    }

    for tags in [false, true] {
        let request = ReadRequest {
            tags,
            limit: 1,
            ..ReadRequest::default()
        };
        let responses = read(&mut client, request).await.unwrap();
        let first = responses[0].events[0].event.as_ref().unwrap();
        let expected = if tags { vec![tag("order", "1")] } else { Vec::new() };
        assert_eq!(first.tags, expected);
    }
}

async fn a_backward_read_returns_the_newest_events_first(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    assert_eq!(positions(&mut client, backward()).await, (vec![], 0));
    store_orders(&mut client).await;
    let one = || vec![criterion(&[], Some("1"))];
    let two = vec![criterion(&["Paid"], None), criterion(&["Shipped"], Some("2"))];

    for (what, criteria, (from, before, limit), expected) in [
        ("everything", vec![], (0, None, 0), (vec![5, 4, 3, 2, 1, 0], 6)),
        ("a tag", one(), (0, None, 0), (vec![3, 2, 0], 6)),
        ("one of two criteria", two, (0, None, 0), (vec![5, 4, 2], 6)),
        ("the newest of a tag", one(), (0, None, 1), (vec![3], 6)),
        ("the next one below it", one(), (0, Some(3), 1), (vec![2], 3)),
        ("more than there are", one(), (0, None, 4), (vec![3, 2, 0], 6)),
        ("down to a position", vec![], (4, None, 0), (vec![5, 4], 6)),
        ("a tag down to a position", one(), (3, None, 3), (vec![3], 6)),
        ("a tag in a range", one(), (1, Some(3), 0), (vec![2], 3)),
        ("below beyond the head", vec![], (4, Some(99), 0), (vec![5, 4], 6)),
        (
            "nothing that matches",
            vec![criterion(&["Lost"], None)],
            (0, None, 0),
            (vec![], 6),
        ),
        ("down to beyond the head", vec![], (9, None, 0), (vec![], 6)),
        ("below 0", vec![], (0, Some(0), 0), (vec![], 0)),
        ("an empty range", vec![], (4, Some(2), 0), (vec![], 2)),
    ] {
        let request = ReadRequest {
            criteria,
            from,
            before,
            limit,
            ..backward()
        };
        assert_eq!(positions(&mut client, request).await, expected, "{what}");
    }
}

async fn a_long_read_returns_every_event_in_order(storage: Storage) {
    const EVENTS: i64 = 1_100;
    let node = storage.node().await;
    let mut client = events(&node).await;
    let order = |position: i64| (position % 2).to_string();
    store(
        &mut client,
        (0..EVENTS).map(|position| event("Placed", &order(position))).collect(),
    )
    .await;

    for backward in [false, true] {
        let mut every: Vec<i64> = (0..EVENTS).collect();
        if backward {
            every.reverse();
        }
        let even: Vec<i64> = every.iter().copied().filter(|position| position % 2 == 0).collect();
        let all = || ReadRequest {
            backward,
            ..ReadRequest::default()
        };
        let of_one = || ReadRequest {
            criteria: vec![criterion(&[], Some("0"))],
            ..all()
        };
        assert_eq!(positions(&mut client, all()).await, (every.clone(), EVENTS));
        assert_eq!(positions(&mut client, of_one()).await, (even.clone(), EVENTS));
        let limited = ReadRequest { limit: 300, ..of_one() };
        let next = if backward { EVENTS } else { even[299] + 1 };
        assert_eq!(positions(&mut client, limited).await, (even[..300].to_vec(), next));
        // Ends with a full page.
        let bounded = ReadRequest {
            from: 100,
            before: Some(612),
            ..all()
        };
        let within = every.iter().copied().filter(|position| (100..612).contains(position));
        assert_eq!(positions(&mut client, bounded).await, (within.collect(), 612));
    }

    // Each read continues below the last event of the one before.
    let (mut paged, mut before) = (Vec::new(), None);
    loop {
        let page = ReadRequest {
            limit: 100,
            before,
            ..backward()
        };
        let (found, _) = positions(&mut client, page).await;
        let Some(last) = found.last() else { break };
        before = Some(*last);
        paged.extend(found);
    }
    assert_eq!(paged, (0..EVENTS).rev().collect::<Vec<_>>());
}

async fn a_read_returns_nothing_that_is_stored_after_its_start(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    store_large(&mut client).await;
    for (backward, head) in [(false, LARGE), (true, LARGE + 1)] {
        let request = ReadRequest {
            backward,
            ..ReadRequest::default()
        };
        let mut responses = client.read(request).await.unwrap().into_inner();
        let mut all = vec![soon(responses.message()).await.unwrap().unwrap()];
        store(&mut client, vec![event("Paid", "1")]).await;
        all.extend(rest(responses).await.unwrap());

        for response in &all {
            assert!(response.encoded_len() <= MIB, "{} bytes", response.encoded_len());
        }
        let next = if backward {
            all[0].next
        } else {
            all.last().unwrap().next
        };
        assert_eq!(next, Some(head));
        let found: Vec<i64> = all
            .iter()
            .flat_map(|response| &response.events)
            .map(|event| event.position)
            .collect();
        let mut expected: Vec<i64> = (0..head).collect();
        if backward {
            expected.reverse();
        }
        assert_eq!(found, expected);
    }
}

/// Also if a new context has the same name and as many events.
async fn a_read_ends_when_its_context_is_deleted(storage: Storage) {
    let node = storage.node().await;
    let (mut client, mut contexts) = (events(&node).await, Contexts::of(&node).await);
    for (backward, created_again) in [(false, false), (true, false), (false, true), (true, true)] {
        let request = ReadRequest {
            backward,
            ..ReadRequest::default()
        };
        store_large(&mut client).await;
        let mut slow = Events::new(in_default(slow_channel(&node).await));
        let mut responses = slow.read(request).await.unwrap().into_inner();
        soon(responses.message()).await.unwrap().unwrap();
        contexts.delete("default").await.unwrap();
        if created_again {
            contexts.create("default").await.unwrap();
            store_large(&mut client).await;
        }
        let status = rest(responses).await.unwrap_err();
        let case = format!("backward: {backward}, created again: {created_again}");
        assert_eq!(reason(&status), refused(Code::NotFound, "CONTEXT_MISSING"), "{case}");
        contexts.delete("default").await.unwrap();
        contexts.create("default").await.unwrap();
    }
}

async fn an_append_can_be_based_on_the_newest_event(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    store(
        &mut client,
        ["1", "1", "2"].map(|order| event("Placed", order)).to_vec(),
    )
    .await;
    let of_one = || vec![criterion(&[], Some("1"))];
    let newest = ReadRequest {
        criteria: of_one(),
        limit: 1,
        ..backward()
    };
    let (found, next) = positions(&mut client, newest).await;
    assert_eq!((found, next), (vec![1], 3));

    let paid = || appending(vec![event("Paid", "1")], unchanged(next, of_one()));
    assert!(matches!(
        append(&mut client, paid()).await.unwrap(),
        Outcome::Appended(_)
    ));
    assert!(matches!(
        append(&mut client, paid()).await.unwrap(),
        Outcome::Conflict(_)
    ));
}

async fn a_read_with_an_invalid_value_is_rejected(storage: Storage) {
    let limits = EventLimits {
        criteria_terms: 3,
        ..EventLimits::default()
    };
    let node = storage.node_with(|config| config.events = limits).await;
    let mut client = events(&node).await;
    let by = |criteria| ReadRequest {
        criteria,
        ..ReadRequest::default()
    };
    let invalid = refused(Code::InvalidArgument, "REQUEST_INVALID");
    for request in [
        ReadRequest {
            from: -1,
            ..ReadRequest::default()
        },
        ReadRequest {
            before: Some(-1),
            ..ReadRequest::default()
        },
        ReadRequest {
            limit: -1,
            ..ReadRequest::default()
        },
        by(vec![criterion(&["a\0b"], None)]),
        by(vec![criterion(&[&"n".repeat(2_049)], None)]),
    ] {
        let status = client.read(request.clone()).await.unwrap_err();
        assert_eq!(reason(&status), invalid, "{request:?}");
    }

    let terms = || vec![criterion(&["a"], Some("1")), Criterion::default()];
    positions(&mut client, by(terms())).await;
    let more = [terms(), vec![Criterion::default()]].concat();
    let status = client.read(by(more)).await.unwrap_err();
    assert_eq!(reason(&status), refused(Code::ResourceExhausted, "REQUEST_TOO_LARGE"));
}

async fn a_position_is_found_at_the_head_and_by_time(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    let head = || Of::Head(Head {});
    assert_eq!(find(&mut client, head()).await.unwrap(), 0);
    assert_eq!(find(&mut client, Of::TimeMs(1_000)).await.unwrap(), 0);

    // An event can have an earlier time than one that is stored already.
    let at = |time_ms| Event {
        time_ms,
        ..event("Placed", "1")
    };
    store(&mut client, [1_000, 3_000, 2_000, 5_000].map(at).to_vec()).await;
    assert_eq!(find(&mut client, head()).await.unwrap(), 4);
    for (time, expected) in [
        (-1, 0),
        (999, 0),
        (1_000, 0),
        (2_500, 2),
        (3_000, 1),
        (4_999, 1),
        (5_000, 4),
        (i64::MAX, 4),
    ] {
        assert_eq!(find(&mut client, Of::TimeMs(time)).await.unwrap(), expected, "{time}");
    }

    let status = client.find(FindRequest::default()).await.unwrap_err();
    assert_eq!(reason(&status), refused(Code::InvalidArgument, "REQUEST_INVALID"));
    for of in [head(), Of::TimeMs(0)] {
        let request = in_context("nowhere", Request::new(FindRequest { of: Some(of) }));
        let status = client.find(request).await.unwrap_err();
        assert_eq!(reason(&status), refused(Code::NotFound, "CONTEXT_MISSING"));
    }
}

/// More of them than the node has connections to its database.
async fn clients_that_do_not_read_leave_the_database_to_others(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    // Each page is smaller than what is sent at once, and all pages together are larger than what a client receives
    // without reading.
    store(&mut client, vec![event("Placed", "1"); 10_000]).await;
    let mut stalled = Vec::new();
    for _ in 0..30 {
        let mut slow = Events::new(in_default(slow_channel(&node).await));
        stalled.push(slow.read(ReadRequest::default()).await.unwrap().into_inner());
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    store(&mut client, vec![event("Paid", "1")]).await;
    assert_eq!(soon(find(&mut client, Of::Head(Head {}))).await.unwrap(), 10_001);

    let found = rest(stalled.pop().unwrap()).await.unwrap();
    assert_eq!(
        found.iter().map(|response| response.events.len()).sum::<usize>(),
        10_000
    );
}

#[tokio::test]
async fn a_backward_read_misses_no_event_while_others_are_stored() {
    let node = Node::start().await;
    let (mut writer, mut reader) = (events(&node).await, events(&node).await);
    store(&mut writer, vec![event("Placed", "1")]).await;
    let storing = async {
        for _ in 0..200 {
            store(&mut writer, vec![event("Placed", "1")]).await;
        }
    };
    let reading = async {
        let mut head = 0;
        while head < 201 {
            let newest = ReadRequest { limit: 1, ..backward() };
            let (found, next) = positions(&mut reader, newest).await;
            head = next;
            assert_eq!(found, [head - 1]);
        }
    };
    let both = async { tokio::join!(storing, reading) };
    tokio::time::timeout(Duration::from_secs(30), both).await.unwrap();
}

/// Without its rows in the database, an event can only come from memory.
#[tokio::test]
async fn postgres_a_repeated_read_returns_known_events_from_memory() {
    const HIDE: &str = "DELETE FROM event_tags WHERE position = 0; DELETE FROM events WHERE position = 0";

    for (cache, expected) in [(1 << 20, vec![0, 1, 2]), (0, vec![1, 2])] {
        let storage = Storage::postgres().await;
        let node = storage.node_with(|config| config.store.read_cache_bytes = cache).await;
        let client = &mut events(&node).await;
        let of_order = ReadRequest {
            criteria: vec![criterion(&[], Some("1"))],
            ..ReadRequest::default()
        };
        store(client, vec![event("Placed", "1"), event("Paid", "1")]).await;
        assert_eq!(positions(client, of_order.clone()).await, (vec![0, 1], 2));
        connection(storage.port().unwrap()).await.execute(HIDE).await.unwrap();
        store(client, vec![event("Shipped", "1")]).await;
        assert_eq!(positions(client, of_order).await, (expected, 3));
    }
}

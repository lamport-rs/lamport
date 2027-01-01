//! Appending events.

mod support;

use std::collections::HashMap;
use std::time::Duration;

use futures_util::future::join_all;
use lamport_frontend::proto::common::{Binary, Value, value::Kind};
use lamport_frontend::proto::events::append_response::Outcome;
use lamport_frontend::proto::events::events_service_client::EventsServiceClient;
use lamport_frontend::proto::events::find_request::Of;
use lamport_frontend::proto::events::{
    AppendRequest, Conflict, ConflictingEvent, Criterion, Event, FindRequest, Head, ReadRequest, Tag,
};
use lamport_server::EventLimits;
use lamport_testing::Postgres;
use support::contexts::Contexts;
use support::events::{
    Events, Storage, append, appending, at, criterion, event, events, find, identified, identifiers, on_both_databases,
    positions, postgres_on, read, store, stored, tag, unchanged,
};
use support::{Node, channel, in_context, reason};
use tonic::{Code, Request};

const MIB: usize = 1024 * 1024;

on_both_databases!(
    an_event_is_stored_as_it_was_given,
    an_append_is_stored_if_its_condition_holds,
    an_append_that_is_repeated_under_its_identifier_is_stored_once,
    an_append_with_an_invalid_value_stores_nothing,
    the_longest_names_and_tags_are_stored,
    an_append_above_a_limit_stores_nothing,
    an_append_of_the_default_size_is_stored,
    of_appends_that_are_based_on_the_same_read_one_is_stored,
    appends_are_rejected_while_too_many_wait,
);

fn refused(code: Code, reason: &str) -> (Code, String) {
    (code, reason.to_owned())
}

fn value(kind: Kind) -> Value {
    Value { kind: Some(kind) }
}

async fn an_event_is_stored_as_it_was_given(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    let binary = Binary {
        r#type: "Trace".to_owned(),
        version: "3".to_owned(),
        data: vec![9],
    };
    let first = Event {
        identifier: "e-1".to_owned(),
        time_ms: 1_700_000_000_123,
        name: "OrderPlaced".to_owned(),
        version: "2".to_owned(),
        payload: vec![0, 1, 255],
        metadata: HashMap::from([
            ("text".to_owned(), value(Kind::Text("t".to_owned()))),
            ("integer".to_owned(), value(Kind::Integer(-7))),
            ("boolean".to_owned(), value(Kind::Boolean(true))),
            ("real".to_owned(), value(Kind::Real(1.5))),
            ("binary".to_owned(), value(Kind::Binary(binary))),
        ]),
        tags: vec![
            tag("order", "1"),
            Tag {
                key: vec![0, 159],
                value: vec![255],
            },
        ],
    };
    let twice = Event {
        tags: vec![tag("order", "1"), tag("order", "1")],
        ..identified("e-2")
    };

    let outcome = append(&mut client, appending(vec![first.clone(), twice], None)).await;
    assert_eq!(outcome.unwrap(), at(0, 2));
    let stored = stored(&mut client).await;
    assert_eq!(stored.iter().map(|stored| stored.position).collect::<Vec<_>>(), [0, 1]);
    let events: Vec<_> = stored.into_iter().map(|stored| stored.event.unwrap()).collect();
    assert_eq!(events, [first, identified("e-2")], "a repeated tag is stored once");
    assert_eq!(
        append(&mut client, appending(Vec::new(), None)).await.unwrap(),
        at(2, 2)
    );
}

async fn an_append_is_stored_if_its_condition_holds(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    store(
        &mut client,
        vec![event("Placed", "1"), event("Placed", "2"), event("Paid", "2")],
    )
    .await;
    let shipped = || vec![event("Shipped", "3")];
    let conflict = |position, name: &str| {
        let event = ConflictingEvent {
            position,
            name: name.to_owned(),
            tags: vec![tag("order", "2")],
        };
        Outcome::Conflict(Conflict {
            event: Some(event),
            head: 3,
        })
    };

    for (what, condition, expected) in [
        (
            "a tag",
            unchanged(0, vec![criterion(&[], Some("2"))]),
            conflict(1, "Placed"),
        ),
        (
            "a tag after its first event",
            unchanged(2, vec![criterion(&[], Some("2"))]),
            conflict(2, "Paid"),
        ),
        (
            "a tag and a name",
            unchanged(0, vec![criterion(&["Paid"], Some("2"))]),
            conflict(2, "Paid"),
        ),
        (
            "one of two criteria",
            unchanged(0, vec![criterion(&["Lost"], None), criterion(&["Paid"], None)]),
            conflict(2, "Paid"),
        ),
        ("any event", unchanged(1, Vec::new()), conflict(1, "Placed")),
        (
            "a position beyond the head",
            unchanged(4, vec![criterion(&["Lost"], None)]),
            Outcome::Conflict(Conflict { event: None, head: 3 }),
        ),
    ] {
        for events in [shipped(), Vec::new()] {
            let outcome = append(&mut client, appending(events, condition.clone())).await;
            assert_eq!(outcome.unwrap(), expected, "{what}");
        }
    }

    let nothing_new = appending(shipped(), unchanged(3, Vec::new()));
    assert_eq!(append(&mut client, nothing_new).await.unwrap(), at(3, 4));
    let not_this = unchanged(1, vec![criterion(&["Placed"], Some("1"))]);
    assert_eq!(
        append(&mut client, appending(Vec::new(), not_this.clone()))
            .await
            .unwrap(),
        at(4, 4)
    );
    assert_eq!(
        append(&mut client, appending(shipped(), not_this)).await.unwrap(),
        at(4, 5)
    );
}

async fn an_append_that_is_repeated_under_its_identifier_is_stored_once(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    let once = |write_id: &str| AppendRequest {
        write_id: write_id.to_owned(),
        // Its own event violates the condition the second time.
        ..appending(vec![identified("e-1")], unchanged(0, Vec::new()))
    };

    assert_eq!(append(&mut client, once("w-1")).await.unwrap(), at(0, 1));
    store(&mut client, vec![identified("e-2")]).await;
    assert_eq!(append(&mut client, once("w-1")).await.unwrap(), at(0, 1));
    assert_eq!(identifiers(&mut client).await, ["e-1", "e-2"]);
    let another = append(&mut client, once("w-2")).await.unwrap();
    assert!(matches!(another, Outcome::Conflict(_)), "{another:?}");
}

async fn an_append_with_an_invalid_value_stores_nothing(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    let one = || appending(vec![identified("e-1")], None);
    let of = |event| appending(vec![identified("e-0"), event], None);
    let under = |write_id: &str| AppendRequest {
        write_id: write_id.to_owned(),
        ..one()
    };
    let named = |name: &str| Event {
        name: name.to_owned(),
        ..identified("e-1")
    };
    let long = || Tag {
        key: vec![1; 1_024],
        value: vec![2; 1_025],
    };
    let by = |criterion| appending(Vec::new(), unchanged(0, vec![criterion]));

    for (what, request) in [
        ("a condition below 0", appending(Vec::new(), unchanged(-1, Vec::new()))),
        ("a space in the identifier", under("w 1")),
        ("an identifier that is not ASCII", under("w-\u{e9}")),
        ("a long identifier", under(&"w".repeat(129))),
        ("no name", of(named(""))),
        (
            "no version",
            of(Event {
                version: String::new(),
                ..identified("e-1")
            }),
        ),
        ("a null character in the name", of(named("a\0b"))),
        ("a long name", of(named(&"n".repeat(2_049)))),
        (
            "a long tag",
            of(Event {
                tags: vec![long()],
                ..identified("e-1")
            }),
        ),
        (
            "metadata without a value",
            of(Event {
                metadata: HashMap::from([("k".to_owned(), Value { kind: None })]),
                ..identified("e-1")
            }),
        ),
        ("a null character in a criterion", by(criterion(&["a\0b"], None))),
        (
            "a long tag in a criterion",
            by(Criterion {
                tags: vec![long()],
                names: Vec::new(),
            }),
        ),
    ] {
        let status = append(&mut client, request).await.expect_err(what);
        assert_eq!(
            reason(&status),
            refused(Code::InvalidArgument, "REQUEST_INVALID"),
            "{what}"
        );
    }
    assert_eq!(stored(&mut client).await, []);

    let missing = refused(Code::NotFound, "CONTEXT_MISSING");
    let status = append(&mut client, in_context("nowhere", Request::new(one())))
        .await
        .unwrap_err();
    assert_eq!(reason(&status), missing);
    let read = in_context("nowhere", Request::new(ReadRequest::default()));
    assert_eq!(reason(&client.read(read).await.unwrap_err()), missing);
}

async fn the_longest_names_and_tags_are_stored(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    // An index compresses what repeats.
    let noise = |seed: u32| {
        let mut state = seed;
        std::iter::repeat_with(move || {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            state.to_be_bytes()[0]
        })
    };
    let longest = Event {
        name: noise(1).take(2_048).map(|byte| char::from(b'!' + byte % 94)).collect(),
        tags: vec![Tag {
            key: noise(2).take(1_024).collect(),
            value: noise(3).take(1_024).collect(),
        }],
        ..identified("e-1")
    };
    let request = AppendRequest {
        write_id: "w".repeat(128),
        ..appending(vec![longest.clone()], None)
    };
    append(&mut client, request).await.unwrap();

    let criterion = Criterion {
        names: vec![longest.name.clone()],
        tags: longest.tags.clone(),
    };
    assert_eq!(stored(&mut client).await[0].event.as_ref(), Some(&longest));
    let read = ReadRequest {
        criteria: vec![criterion],
        ..ReadRequest::default()
    };
    assert_eq!(positions(&mut client, read).await, (vec![0], 1));
}

async fn an_append_above_a_limit_stores_nothing(storage: Storage) {
    let node = storage
        .node_with(|config| {
            config.events = EventLimits {
                append_events: 3,
                append_bytes: 10_000,
                criteria_terms: 2,
            };
        })
        .await;
    let mut client = events(&node).await;
    let bare = || Event {
        tags: Vec::new(),
        ..identified("e")
    };
    let of = |bytes| {
        let event = Event {
            payload: vec![1; bytes],
            ..bare()
        };
        appending(vec![event], None)
    };
    let labelled = |tags, entries: usize| {
        let entry = |entry: usize| (entry.to_string(), value(Kind::Boolean(true)));
        let event = Event {
            tags: (0..tags).map(|number: usize| tag("k", &number.to_string())).collect(),
            metadata: (0..entries).map(entry).collect(),
            ..bare()
        };
        appending(vec![event], None)
    };
    let terms = |count| appending(Vec::new(), unchanged(5, vec![Criterion::default(); count]));
    let too_large = refused(Code::ResourceExhausted, "REQUEST_TOO_LARGE");

    for (what, accepted, rejected) in [
        (
            "events",
            appending(vec![bare(); 3], None),
            appending(vec![bare(); 4], None),
        ),
        ("bytes", of(9_900), of(10_001)),
        // Few bytes on the wire, but each one takes memory.
        ("tags", labelled(70, 0), labelled(80, 0)),
        ("entries of the metadata", labelled(0, 70), labelled(0, 80)),
        ("criteria", terms(2), terms(3)),
        // Rejected by its length, before it has arrived.
        ("length", of(1), of(20 * MIB)),
    ] {
        append(&mut client, accepted).await.expect(what);
        let status = append(&mut client, rejected).await.expect_err(what);
        assert_eq!(reason(&status), too_large, "{what}");
    }
    assert_eq!(stored(&mut client).await.len(), 7);
}

/// Larger than any other message can be, and with more fields.
async fn an_append_of_the_default_size_is_stored(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    let many = Event {
        payload: vec![7; 600],
        tags: (0..4).map(|number| tag("k", &number.to_string())).collect(),
        ..identified("e")
    };
    let outcome = append(&mut client, appending(vec![many.clone(); 10_000], None)).await;
    assert_eq!(outcome.unwrap(), at(0, 10_000));
    let status = append(&mut client, appending(vec![many; 10_001], None))
        .await
        .unwrap_err();
    assert_eq!(reason(&status), refused(Code::ResourceExhausted, "REQUEST_TOO_LARGE"));

    let large = Event {
        payload: vec![7; 20 * MIB],
        ..identified("large")
    };
    let outcome = append(&mut client, appending(vec![large.clone()], None)).await;
    assert_eq!(outcome.unwrap(), at(10_000, 10_001));
    let from = ReadRequest {
        from: 10_000,
        tags: true,
        ..ReadRequest::default()
    };
    let responses = read(&mut client, from).await.unwrap();
    assert!(
        responses[0].events[0].event.as_ref() == Some(&large),
        "the event differs"
    );
}

/// Adds one event for each number of stored events, and starts again if another writer was faster.
async fn count_up(mut client: Events, appends: usize) {
    for _ in 0..appends {
        loop {
            let next = find(&mut client, Of::Head(Head {})).await.unwrap();
            let request = appending(vec![identified(&next.to_string())], unchanged(next, Vec::new()));
            match append(&mut client, request).await.unwrap() {
                Outcome::Appended(appended) => {
                    assert_eq!(appended.first, next);
                    break;
                }
                Outcome::Conflict(conflict) => {
                    assert!(conflict.head > next, "{conflict:?}");
                    assert_eq!(conflict.event.unwrap().position, next);
                }
            }
        }
    }
}

async fn of_appends_that_are_based_on_the_same_read_one_is_stored(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    join_all((0..6).map(|_| count_up(client.clone(), 10))).await;
    let expected: Vec<String> = (0..60).map(|count| count.to_string()).collect();
    assert_eq!(identifiers(&mut client).await, expected);
}

async fn appends_are_rejected_while_too_many_wait(storage: Storage) {
    let node = storage.node_with(|config| config.appends.waiting_bytes = 1).await;
    let mut client = events(&node).await;
    // One append is accepted at any size while no other waits.
    let appends = (0..50).map(|_| {
        let mut client = client.clone();
        let event = Event {
            payload: vec![7; 100_000],
            ..identified("e")
        };
        async move { append(&mut client, appending(vec![event], None)).await }
    });
    let outcomes = join_all(appends).await;
    let (appended, rejected): (Vec<_>, Vec<_>) = outcomes.into_iter().partition(Result::is_ok);
    assert!(
        !appended.is_empty() && !rejected.is_empty(),
        "{} stored",
        appended.len()
    );
    for status in rejected {
        let busy = refused(Code::ResourceExhausted, "NODE_BUSY");
        assert_eq!(reason(&status.unwrap_err()), busy);
    }
    assert_eq!(stored(&mut client).await.len(), appended.len());
}

#[tokio::test]
async fn an_append_a_read_and_a_search_have_to_name_their_context() {
    let node = Node::start().await;
    let mut client = EventsServiceClient::new(channel(node.address).await);
    for status in [
        client.append(AppendRequest::default()).await.unwrap_err(),
        client.read(ReadRequest::default()).await.unwrap_err(),
        client.find(FindRequest::default()).await.unwrap_err(),
    ] {
        assert_eq!(reason(&status), refused(Code::InvalidArgument, "REQUEST_INVALID"));
        assert!(status.message().contains("lamport-context"), "{}", status.message());
    }
}

#[tokio::test]
async fn postgres_nodes_store_the_events_of_a_context_in_one_order() {
    let postgres = Postgres::start().await;
    let on = |config: &mut lamport_server::Config| config.database = postgres_on(postgres.port());
    let first = Node::with(on).await;
    let second = Node::without_contexts(on).await;
    let (mut here, there) = (events(&first).await, events(&second).await);
    let writers = (0..6).map(|writer| if writer % 2 == 0 { here.clone() } else { there.clone() });
    join_all(writers.map(|client| count_up(client, 10))).await;
    let expected: Vec<String> = (0..60).map(|count| count.to_string()).collect();
    assert_eq!(identifiers(&mut here).await, expected);

    let once = |identifier| AppendRequest {
        write_id: "w-1".to_owned(),
        ..appending(vec![identified(identifier)], None)
    };
    let mut there = there;
    assert_eq!(append(&mut here, once("e-1")).await.unwrap(), at(60, 61));
    assert_eq!(append(&mut there, once("e-2")).await.unwrap(), at(60, 61));
}

/// Takes 30 seconds, because a node waits that long for its database.
#[tokio::test]
async fn postgres_that_stops_fails_appends_reads_and_searches() {
    let postgres = Postgres::start().await;
    let node = Node::with(|config| config.database = postgres_on(postgres.port())).await;
    let mut client = events(&node).await;
    store(&mut client, vec![identified("e-1")]).await;
    postgres.stop().await;
    // From here on, a connection is checked before it is used.
    tokio::time::sleep(Duration::from_millis(1_500)).await;

    let (mut reading, mut searching) = (client.clone(), client.clone());
    let calls = async {
        tokio::join!(
            async {
                append(&mut client, appending(vec![identified("e-2")], None))
                    .await
                    .unwrap_err()
            },
            async { reading.read(ReadRequest::default()).await.unwrap_err() },
            async { find(&mut searching, Of::Head(Head {})).await.unwrap_err() },
        )
    };
    let failed = tokio::time::timeout(Duration::from_secs(40), calls).await;
    let (appended, read, found) = failed.expect("the calls fail after 30 seconds");
    for status in [appended, read, found] {
        assert_eq!(
            reason(&status),
            refused(Code::Unavailable, "DATABASE_AWAY"),
            "{status:?}"
        );
    }
}

#[tokio::test]
async fn an_event_of_a_deleted_context_is_not_in_a_new_one() {
    let node = Node::start().await;
    let (mut client, mut contexts) = (events(&node).await, Contexts::of(&node).await);
    store(&mut client, vec![identified("e-1"), identified("e-2")]).await;
    contexts.delete("default").await.unwrap();
    contexts.create("default").await.unwrap();
    let based_on_the_old_one = appending(vec![identified("e-3")], unchanged(2, Vec::new()));
    let expected = Outcome::Conflict(Conflict { event: None, head: 0 });
    assert_eq!(append(&mut client, based_on_the_old_one).await.unwrap(), expected);
}

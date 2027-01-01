//! Managing subscriptions: creating, changing, resetting, pausing, deleting and listing them.

mod support;

use lamport_frontend::proto::events::Criterion;
use lamport_frontend::proto::subscriptions::change_response::Outcome as Change;
use lamport_frontend::proto::subscriptions::create_response::Outcome as Create;
use lamport_frontend::proto::subscriptions::{ChangeRequest, CreateRequest, ListResponse, Order, Segment};
use lamport_server::{Database, EventLimits};
use lamport_testing::Postgres;
use prost::Message as _;
use sqlx::Executor as _;
use support::contexts::Contexts;
use support::events::{Storage, connection, criterion, event, events, on_both_databases, postgres_on, store};
use support::subscriptions::{
    Consumer, Subscriptions, any, by_tag, change, create, everything, list, nexts, pause, placed, remove, reset,
    resume, subscriptions,
};
use support::{Node, channel, in_context, reason};
use tonic::{Code, Request, Status};

/// Size of the criteria of a subscription, encoded.
const MAX_CRITERIA_BYTES: usize = 5 * 512 * 1024;

on_both_databases!(
    a_subscription_is_created_once_and_never_changed_by_creating_it_again,
    of_instances_that_start_at_once_one_creates_the_subscription,
    a_subscription_is_changed_in_the_version_that_the_change_is_based_on_only,
    of_changes_based_on_the_same_version_one_is_made,
    a_response_says_whether_the_subscription_exists,
    subscriptions_are_listed_by_name,
    an_invalid_subscription_is_rejected,
    an_invalid_change_is_rejected,
    an_invalid_name_or_position_is_rejected,
    the_largest_criteria_are_stored,
    a_subscription_needs_its_context,
    a_new_context_has_no_subscription_of_a_deleted_one,
);

const INVALID: (Code, &str) = (Code::InvalidArgument, "REQUEST_INVALID");
const TOO_LARGE: (Code, &str) = (Code::ResourceExhausted, "REQUEST_TOO_LARGE");
const BEYOND_HEAD: (Code, &str) = (Code::OutOfRange, "POSITION_BEYOND_HEAD");
const MISSING: (Code, &str) = (Code::NotFound, "CONTEXT_MISSING");

/// Checks that a call was rejected, for `expected`.
#[track_caller]
fn rejected<T: std::fmt::Debug>(result: Result<T, Status>, expected: (Code, &str), what: &str) {
    let (code, text) = reason(&result.expect_err(what));
    assert_eq!((code, text.as_str()), expected, "{what}");
}

/// A server with `count` events, and its client for subscriptions.
async fn started(storage: &Storage, count: usize) -> (Node, Subscriptions) {
    let node = storage.node().await;
    let client = with_events(&node, count).await;
    (node, client)
}

async fn with_events(node: &Node, count: usize) -> Subscriptions {
    store(&mut events(node).await, vec![event("Placed", "1"); count]).await;
    subscriptions(node).await
}

async fn a_subscription_is_created_once_and_never_changed_by_creating_it_again(storage: Storage) {
    let (_node, mut client) = started(&storage, 3).await;
    let request = CreateRequest {
        criteria: Some(any(&[
            criterion(&["Placed", "Shipped"], None),
            criterion(&["Cancelled"], Some("7")),
        ])),
        next: Some(2),
        ..placed("mails")
    };
    let (outcome, created) = create(&mut client, request.clone()).await.unwrap();
    assert_eq!(outcome, Create::Created);
    assert_eq!(created.name, "mails");
    assert_eq!(created.order, request.order);
    assert_ne!(created.version, "");
    assert!(!created.paused);
    let segment = |segment| Segment {
        segment,
        next: 2,
        failure: String::new(),
        consumer: String::new(),
    };
    assert_eq!(created.segments, [segment(0), segment(1)]);
    let mut criteria = created.criteria.clone().unwrap().any;
    criteria.sort_by_key(|criterion| criterion.names.len());
    assert_eq!(
        criteria,
        [
            criterion(&["Cancelled"], Some("7")),
            criterion(&["Placed", "Shipped"], None)
        ]
    );

    // The same criteria in another form. The number of segments and the position don't count.
    let again = CreateRequest {
        criteria: Some(any(&[
            criterion(&["Cancelled"], Some("7")),
            criterion(&["Shipped", "Placed", "Shipped"], None),
            criterion(&["Cancelled"], Some("7")),
        ])),
        segments: 5,
        next: Some(0),
        ..request.clone()
    };
    for again in [request.clone(), again] {
        let (outcome, stored) = create(&mut client, again).await.unwrap();
        assert_eq!((outcome, &stored), (Create::Same, &created));
    }

    for other in [
        CreateRequest {
            criteria: Some(any(&[criterion(&["Placed"], None)])),
            ..request.clone()
        },
        CreateRequest {
            criteria: None,
            ..request.clone()
        },
        CreateRequest {
            order: Some(by_tag(b"customer")),
            ..request.clone()
        },
        CreateRequest {
            order: Some(everything()),
            segments: 1,
            ..request.clone()
        },
    ] {
        let (outcome, stored) = create(&mut client, other.clone()).await.unwrap();
        assert_eq!((outcome, &stored), (Create::Different, &created), "{other:?}");
    }
    assert_eq!(list(&mut client).await.unwrap(), [created]);
}

async fn of_instances_that_start_at_once_one_creates_the_subscription(storage: Storage) {
    let (node, mut one) = started(&storage, 1).await;
    let mut other = subscriptions(&node).await;
    for round in 0..10 {
        let request = placed(&format!("mails-{round}"));
        let (first, second) = tokio::join!(create(&mut one, request.clone()), create(&mut other, request));
        let (first, second) = (first.unwrap(), second.unwrap());
        let mut outcomes = [first.0, second.0];
        outcomes.sort();
        assert_eq!(outcomes, [Create::Created, Create::Same]);
        assert_eq!(first.1, second.1);
    }
}

async fn a_subscription_is_changed_in_the_version_that_the_change_is_based_on_only(storage: Storage) {
    let (_node, mut client) = started(&storage, 4).await;
    let request = CreateRequest {
        next: Some(3),
        ..placed("mails")
    };
    let (_, created) = create(&mut client, request).await.unwrap();

    let criteria = ChangeRequest {
        name: "mails".to_owned(),
        version: created.version.clone(),
        criteria: Some(any(&[criterion(&["Placed"], None), criterion(&["Shipped"], None)])),
        segments: None,
    };
    let (outcome, changed) = change(&mut client, criteria.clone()).await.unwrap();
    let changed = changed.unwrap();
    assert_eq!(outcome, Change::Changed);
    assert_ne!(changed.version, created.version);
    assert_eq!(changed.criteria.as_ref().unwrap().any.len(), 2);
    assert_eq!(changed.order, created.order);
    assert_eq!(nexts(&changed), [3, 3]);

    let late = ChangeRequest {
        criteria: Some(any(&[])),
        segments: Some(7),
        ..criteria.clone()
    };
    let different = (Change::Different, Some(changed.clone()));
    assert_eq!(change(&mut client, late).await.unwrap(), different);
    assert_eq!(list(&mut client).await.unwrap(), std::slice::from_ref(&changed));

    // The number of segments is no part of the version.
    let segments = ChangeRequest {
        version: changed.version.clone(),
        criteria: None,
        segments: Some(3),
        ..criteria.clone()
    };
    let (outcome, divided) = change(&mut client, segments).await.unwrap();
    let divided = divided.unwrap();
    assert_eq!(outcome, Change::Changed);
    assert_eq!(
        (&divided.version, &divided.criteria),
        (&changed.version, &changed.criteria)
    );
    assert_eq!(nexts(&divided), [3, 3, 3]);

    // Empty criteria select every event. Absent ones change nothing.
    let every = ChangeRequest {
        version: changed.version,
        criteria: Some(any(&[])),
        ..criteria.clone()
    };
    let (outcome, stored) = change(&mut client, every).await.unwrap();
    assert_eq!(outcome, Change::Changed);
    assert_eq!(stored.unwrap().criteria, Some(any(&[])));

    let missing = ChangeRequest {
        name: "nobody".to_owned(),
        ..criteria
    };
    assert_eq!(change(&mut client, missing).await.unwrap(), (Change::Missing, None));
}

async fn of_changes_based_on_the_same_version_one_is_made(storage: Storage) {
    let (node, mut one) = started(&storage, 1).await;
    let mut other = subscriptions(&node).await;
    let (_, created) = create(&mut one, placed("mails")).await.unwrap();
    let with = |name| ChangeRequest {
        name: "mails".to_owned(),
        version: created.version.clone(),
        criteria: Some(any(&[criterion(&["Placed"], None), criterion(&[name], None)])),
        segments: None,
    };
    let (first, second) = tokio::join!(change(&mut one, with("Shipped")), change(&mut other, with("Cancelled")));
    let (first, second) = (first.unwrap(), second.unwrap());
    let mut outcomes = [first.0, second.0];
    outcomes.sort();
    assert_eq!(outcomes, [Change::Changed, Change::Different]);
    assert_eq!(first.1, second.1);
    assert_eq!(list(&mut one).await.unwrap(), [first.1.unwrap()]);
}

async fn a_response_says_whether_the_subscription_exists(storage: Storage) {
    let (_node, mut client) = started(&storage, 5).await;
    assert!(!reset(&mut client, "mails", 0).await.unwrap());
    assert!(!pause(&mut client, "mails").await.unwrap());
    assert!(!resume(&mut client, "mails").await.unwrap());
    assert!(!remove(&mut client, "mails").await.unwrap());
    let (_, created) = create(&mut client, placed("mails")).await.unwrap();

    for next in [5, 0, 4] {
        assert!(reset(&mut client, "mails", next).await.unwrap());
        let listed = list(&mut client).await.unwrap().remove(0);
        assert_eq!(nexts(&listed), [next, next]);
        assert_eq!(listed.version, created.version);
    }

    assert!(resume(&mut client, "mails").await.unwrap(), "it isn't paused");
    for _ in 0..2 {
        assert!(pause(&mut client, "mails").await.unwrap());
        let (outcome, stored) = create(&mut client, placed("mails")).await.unwrap();
        assert_eq!((outcome, stored.paused), (Create::Same, true));
    }
    assert!(resume(&mut client, "mails").await.unwrap());
    assert!(!list(&mut client).await.unwrap()[0].paused);

    pause(&mut client, "mails").await.unwrap();
    assert!(remove(&mut client, "mails").await.unwrap());
    assert!(!remove(&mut client, "mails").await.unwrap());
    assert_eq!(list(&mut client).await.unwrap(), []);
    let anew = CreateRequest {
        next: Some(1),
        ..placed("mails")
    };
    let (outcome, stored) = create(&mut client, anew).await.unwrap();
    assert_eq!(outcome, Create::Created);
    assert_eq!((nexts(&stored), stored.paused), (vec![1, 1], false));
}

async fn subscriptions_are_listed_by_name(storage: Storage) {
    let (_node, mut client) = started(&storage, 1).await;
    let mut created = Vec::new();
    for name in ["b", "é", "B", "a-b", "ab"] {
        created.push(create(&mut client, placed(name)).await.unwrap().1);
    }
    created.sort_by(|one, other| one.name.cmp(&other.name));
    assert_eq!(list(&mut client).await.unwrap(), created);
}

/// A server with low limits and two events, and the subscriptions `within`, in the sequence of a tag, and `every`, in
/// the one of all events.
async fn limited(storage: &Storage) -> (Node, Subscriptions) {
    let limits = EventLimits {
        segments: 3,
        criteria_terms: 4,
        ..EventLimits::default()
    };
    let node = storage.node_with(|config| config.events = limits).await;
    let mut client = with_events(&node, 2).await;
    for request in [
        CreateRequest {
            criteria: Some(any(&[criterion(&["a", "b", "c"], Some("1"))])),
            order: Some(by_tag(&[0; 2_048])),
            segments: 3,
            next: Some(2),
            ..placed("within")
        },
        CreateRequest {
            order: Some(everything()),
            segments: 1,
            ..placed("every")
        },
    ] {
        assert_eq!(create(&mut client, request).await.unwrap().0, Create::Created);
    }
    (node, client)
}

/// Criteria that the limits of [`limited`] exclude, or that no event can match.
fn refused_criteria() -> [((Code, &'static str), Criterion); 3] {
    [
        (INVALID, criterion(&["a\0"], None)),
        (INVALID, criterion(&["Placed"], Some(&"x".repeat(2_048)))),
        (TOO_LARGE, criterion(&["a", "b", "c", "d"], Some("1"))),
    ]
}

async fn an_invalid_subscription_is_rejected(storage: Storage) {
    let (_node, mut client) = limited(&storage).await;
    let before = list(&mut client).await.unwrap();
    let ordered = |order| CreateRequest { order, ..placed("n") };
    let divided = |segments| CreateRequest {
        segments,
        ..placed("n")
    };
    let from = |next| CreateRequest { next, ..placed("n") };
    let mut requests = vec![
        (INVALID, ordered(None)),
        (INVALID, ordered(Some(Order { by: None }))),
        (INVALID, ordered(Some(by_tag(b"")))),
        (INVALID, ordered(Some(by_tag(&[1; 2_049])))),
        (INVALID, ordered(Some(everything()))),
        (INVALID, divided(0)),
        (INVALID, divided(-1)),
        (TOO_LARGE, divided(4)),
        (INVALID, from(None)),
        (INVALID, from(Some(-1))),
        (BEYOND_HEAD, from(Some(3))),
    ];
    requests.extend(refused_criteria().map(|(expected, criterion)| {
        let criteria = Some(any(&[criterion]));
        (
            expected,
            CreateRequest {
                criteria,
                ..placed("n")
            },
        )
    }));
    for (expected, request) in requests {
        let what = format!("{request:?}");
        rejected(create(&mut client, request).await, expected, &what);
    }
    assert_eq!(list(&mut client).await.unwrap(), before);
}

async fn an_invalid_change_is_rejected(storage: Storage) {
    let (_node, mut client) = limited(&storage).await;
    let before = list(&mut client).await.unwrap();
    let version = |name: &str| {
        let found = before.iter().find(|subscription| subscription.name == name);
        found.unwrap().version.clone()
    };
    let changing = |name: &str, segments: Option<i32>| ChangeRequest {
        name: name.to_owned(),
        version: version(name),
        criteria: None,
        segments,
    };
    let unversioned = ChangeRequest {
        version: String::new(),
        ..changing("within", Some(2))
    };
    let mut requests = vec![
        (INVALID, unversioned),
        (INVALID, changing("within", None)),
        (INVALID, changing("within", Some(0))),
        (TOO_LARGE, changing("within", Some(4))),
        (INVALID, changing("every", Some(2))),
    ];
    requests.extend(refused_criteria().map(|(expected, criterion)| {
        let criteria = Some(any(&[criterion]));
        let request = ChangeRequest {
            criteria,
            ..changing("within", None)
        };
        (expected, request)
    }));
    for (expected, request) in requests {
        let what = format!("{request:?}");
        rejected(change(&mut client, request).await, expected, &what);
    }
    assert_eq!(list(&mut client).await.unwrap(), before);
}

async fn an_invalid_name_or_position_is_rejected(storage: Storage) {
    let (_node, mut client) = started(&storage, 2).await;
    let longest = "n".repeat(255);
    create(&mut client, placed(&longest)).await.unwrap();
    for (expected, next) in [
        (INVALID, None),
        (INVALID, Some(-1)),
        (BEYOND_HEAD, Some(3)),
        (BEYOND_HEAD, Some(i64::MAX)),
    ] {
        rejected(reset(&mut client, &longest, next).await, expected, &format!("{next:?}"));
    }
    for name in ["", "n\0", &"n".repeat(256)] {
        let segments = ChangeRequest {
            name: name.to_owned(),
            version: "1".to_owned(),
            segments: Some(1),
            ..ChangeRequest::default()
        };
        rejected(create(&mut client, placed(name)).await, INVALID, "create");
        rejected(change(&mut client, segments).await, INVALID, "change");
        rejected(reset(&mut client, name, 0).await, INVALID, "reset");
        rejected(pause(&mut client, name).await, INVALID, "pause");
        rejected(resume(&mut client, name).await, INVALID, "resume");
        rejected(remove(&mut client, name).await, INVALID, "delete");
    }
    let listed = list(&mut client).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(
        (listed[0].name.as_str(), nexts(&listed[0])),
        (longest.as_str(), vec![0, 0])
    );
}

/// Criteria with an encoded size of `bytes`. Each has a name of 2,000 bytes, which takes 6 more, and the first one has
/// what is left.
fn criteria_of(bytes: usize) -> Vec<Criterion> {
    let names = bytes / 2_006 + 1;
    let criteria = |last: usize| -> Vec<_> {
        let name = |index: usize| format!("{index:0>width$}", width = if index == 0 { last } else { 2_000 });
        (0..names).map(|index| criterion(&[&name(index)], None)).collect()
    };
    let without = any(&criteria(200)).encoded_len() - 200;
    let criteria = criteria(bytes - without);
    assert_eq!(any(&criteria).encoded_len(), bytes);
    criteria
}

async fn the_largest_criteria_are_stored(storage: Storage) {
    let node = storage.node_with(|config| config.events.criteria_terms = 4_096).await;
    let mut client = with_events(&node, 1).await;
    let with = |criteria: &[Criterion]| CreateRequest {
        criteria: Some(any(criteria)),
        ..placed("mails")
    };
    let largest = criteria_of(MAX_CRITERIA_BYTES);
    let larger = criteria_of(MAX_CRITERIA_BYTES + 1);
    rejected(create(&mut client, with(&larger)).await, TOO_LARGE, "create");
    let (outcome, created) = create(&mut client, with(&largest)).await.unwrap();
    assert_eq!(outcome, Create::Created);
    assert_eq!(created.criteria.as_ref().unwrap().any.len(), largest.len());

    let change_to = |criteria: &[Criterion]| ChangeRequest {
        name: "mails".to_owned(),
        version: created.version.clone(),
        criteria: Some(any(criteria)),
        segments: None,
    };
    rejected(change(&mut client, change_to(&larger)).await, TOO_LARGE, "change");
    let listed = list(&mut client).await.unwrap();
    assert!(listed.iter().eq([&created]), "nothing has changed");
}

async fn a_subscription_needs_its_context(storage: Storage) {
    let (node, mut client) = started(&storage, 1).await;
    let (_, created) = create(&mut client, placed("mails")).await.unwrap();
    let segments = ChangeRequest {
        name: "mails".to_owned(),
        version: created.version,
        segments: Some(1),
        ..ChangeRequest::default()
    };
    Contexts::of(&node).await.delete("default").await.unwrap();
    rejected(create(&mut client, placed("mails")).await, MISSING, "create");
    rejected(change(&mut client, segments).await, MISSING, "change");
    rejected(reset(&mut client, "mails", 0).await, MISSING, "reset");
    rejected(pause(&mut client, "mails").await, MISSING, "pause");
    rejected(resume(&mut client, "mails").await, MISSING, "resume");
    rejected(remove(&mut client, "mails").await, MISSING, "delete");
    rejected(list(&mut client).await, MISSING, "list");

    let connection = channel(node.address).await;
    let mut unnamed =
        lamport_frontend::proto::subscriptions::subscriptions_service_client::SubscriptionsServiceClient::new(
            connection,
        );
    rejected(unnamed.create(placed("mails")).await, INVALID, "no context");
}

async fn a_new_context_has_no_subscription_of_a_deleted_one(storage: Storage) {
    let (node, mut client) = started(&storage, 1).await;
    create(&mut client, placed("mails")).await.unwrap();
    let mut contexts = Contexts::of(&node).await;
    contexts.create("other").await.unwrap();
    let elsewhere = in_context("other", Request::new(placed("mails")));
    assert_eq!(create(&mut client, elsewhere).await.unwrap().0, Create::Created);

    contexts.delete("default").await.unwrap();
    contexts.create("default").await.unwrap();
    assert_eq!(list(&mut client).await.unwrap(), []);
    let (outcome, _) = create(&mut client, placed("mails")).await.unwrap();
    assert_eq!(outcome, Create::Created);
}

async fn subscriptions_survive_a_restart(database: &Database) {
    let source;
    let before = {
        let node = Node::with(|config| config.database = database.clone()).await;
        let mut client = with_events(&node, 3).await;
        for (name, next) in [("invoices", 1), ("mails", 3)] {
            let request = CreateRequest {
                next: Some(next),
                ..placed(name)
            };
            create(&mut client, request).await.unwrap();
        }
        pause(&mut client, "mails").await.unwrap();
        let shipments = CreateRequest {
            order: Some(everything()),
            segments: 1,
            ..placed("shipments")
        };
        let (_, shipments) = create(&mut client, shipments).await.unwrap();
        let mut consumer = Consumer::open(&client, &shipments, "shipper", 10).await;
        source = consumer.granted().await.source;
        assert_eq!(consumer.positions(1, 3).await, [0, 1, 2]);
        assert_eq!(consumer.confirmed(1, 2).await, 2);
        consumer.leave();
        consumer.end().await.unwrap();
        let listed = list(&mut client).await.unwrap();
        drop(client);
        node.stop().await.unwrap().unwrap();
        listed
    };
    assert_eq!(
        before.iter().map(nexts).collect::<Vec<_>>(),
        [vec![1, 1], vec![3, 3], vec![2]]
    );
    assert_eq!(
        before.iter().map(|one| one.paused).collect::<Vec<_>>(),
        [false, true, false]
    );
    let node = Node::without_contexts(|config| config.database = database.clone()).await;
    let mut client = subscriptions(&node).await;
    assert_eq!(list(&mut client).await.unwrap(), before);

    // A consumer continues after the last confirmed event, and can recognize the others as duplicates.
    let mut consumer = Consumer::open(&client, &before[2], "shipper", 10).await;
    let granted = consumer.granted().await;
    assert_eq!((granted.next, granted.source), (2, source));
    assert_eq!(consumer.positions(1, 1).await, [2]);
}

#[tokio::test]
async fn turso_subscriptions_in_a_file_survive_a_restart() {
    let directory =
        std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("subscriptions-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let path = Some(directory.join("lamport.db"));
    subscriptions_survive_a_restart(&Database::Embedded { path }).await;
    std::fs::remove_dir_all(&directory).unwrap();
}

#[tokio::test]
async fn postgres_subscriptions_survive_a_restart() {
    let postgres = Postgres::start().await;
    subscriptions_survive_a_restart(&postgres_on(postgres.port())).await;
}

/// The client accepts 4 MiB, as client libraries do by default.
#[tokio::test]
async fn postgres_the_largest_subscription_is_listed() {
    let postgres = Postgres::start().await;
    let node = Node::with(|config| {
        config.database = postgres_on(postgres.port());
        config.events.criteria_terms = 4_096;
    })
    .await;
    let mut client = with_events(&node, 1).await;
    let mut consumers_open = Vec::new();
    for name in ["a", "b"] {
        let largest = CreateRequest {
            criteria: Some(any(&criteria_of(MAX_CRITERIA_BYTES))),
            order: Some(by_tag(&[7; 2_048])),
            segments: 1_024,
            ..placed(&name.repeat(255))
        };
        let (_, created) = create(&mut client, largest).await.unwrap();
        let mut consumer = Consumer::open(&client, &created, &"c".repeat(255), 1).await;
        consumer.granted().await;
        consumers_open.push(consumer);
    }
    let mut database = connection(postgres.port()).await;
    let fail = "UPDATE subscription_segments SET next_position = 9223372036854775807, failure = repeat('x', 1024)";
    database.execute(fail).await.unwrap();

    let listed = list(&mut client).await.unwrap();
    assert_eq!(listed.len(), 2);
    for subscription in listed {
        assert!(
            subscription
                .segments
                .iter()
                .all(|segment| segment.failure.len() == 1_024 && segment.consumer.len() == 255)
        );
        let response = ListResponse {
            subscription: Some(subscription),
        };
        let size = response.encoded_len();
        assert!((3 << 20..4 << 20).contains(&size), "{size}");
    }
}

//! Appends over Lamport's own protocol: what is stored, what is refused, and how a cluster
//! makes each of them once.

use lamport_tests as common;

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use common::identity::Issuer;
use common::native::{Events, client, client_with, criterion, order_event, order_tag};
use common::{EVENTUALLY, Fixture, Proxy, drain};
use lamport_frontend::proto::grpc::event::dcb::SourceEventsRequest;
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::source_events_response::Result as Sourced;
use lamport_frontend_native::CONTEXT_METADATA_KEY;
use lamport_frontend_native::proto::append_reply::Outcome;
use lamport_frontend_native::proto::handled::Of;
use lamport_frontend_native::proto::value::Kind;
use lamport_frontend_native::proto::{
    AppendRequest, Appended, Binary, Condition, Conflict, Criterion, Event, EventInTheWay, Handled, Message,
    ReadRequest, Tag, Value,
};
use lamport_persistence::Store;
use lamport_server::{Access, LeaderSettings, Limits};
use tonic::metadata::MetadataValue;
use tonic::{Code, Request, Status};

/// Holds if nothing that matches `criterion` was stored since `next`.
fn unchanged(next: i64, criteria: &[(&[&str], Option<&str>)]) -> Condition {
    Condition {
        next,
        criteria: criteria.iter().map(|(names, order)| criterion(names, *order)).collect(),
    }
}

fn appending(events: Vec<Event>, conditions: Vec<Condition>) -> AppendRequest {
    AppendRequest {
        events,
        conditions,
        ..AppendRequest::default()
    }
}

async fn append(client: &mut Events, request: AppendRequest) -> Result<Outcome, Status> {
    let reply = client.append(request).await?.into_inner();
    Ok(reply.outcome.expect("an append has an outcome"))
}

/// The positions an append got: that of its first event, and the one after its last.
fn at(first: i64, next: i64) -> Outcome {
    Outcome::Appended(Appended { first, next })
}

/// Reads every event of the context of `client`, without positions.
async fn stored(client: &mut Events) -> Vec<Event> {
    let everything = ReadRequest {
        tags: true,
        ..ReadRequest::default()
    };
    let replies = drain(&mut client.read(everything).await.unwrap().into_inner()).await;
    replies
        .into_iter()
        .flat_map(|reply| reply.events)
        .map(|stored| stored.event.unwrap())
        .collect()
}

async fn identifiers(client: &mut Events) -> Vec<String> {
    stored(client).await.into_iter().map(|event| event.identifier).collect()
}

fn named(identifier: &str) -> Event {
    Event {
        identifier: identifier.to_owned(),
        ..order_event("Placed", "1")
    }
}

#[tokio::test]
async fn an_event_is_stored_as_it_was_given_and_read_by_clients_of_axon_server() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;
    let value = |kind| Value { kind: Some(kind) };
    let event = Event {
        identifier: "e-1".to_owned(),
        time: 1_700_000_000_123,
        name: "OrderPlaced".to_owned(),
        version: "2".to_owned(),
        payload: vec![0, 1, 255],
        metadata: HashMap::from([
            ("text".to_owned(), value(Kind::Text("t".to_owned()))),
            ("number".to_owned(), value(Kind::Integer(-7))),
            ("yes".to_owned(), value(Kind::Boolean(true))),
            ("real".to_owned(), value(Kind::Real(1.5))),
            (
                "bytes".to_owned(),
                value(Kind::Binary(Binary {
                    r#type: "Trace".to_owned(),
                    version: "3".to_owned(),
                    data: vec![9],
                })),
            ),
        ]),
        tags: vec![
            order_tag("1"),
            Tag {
                key: vec![0, 159],
                value: vec![255],
            },
        ],
    };

    let appended = append(&mut client, appending(vec![event.clone(), named("e-2")], Vec::new())).await;

    assert_eq!(appended.unwrap(), at(0, 2));
    assert_eq!(stored(&mut client).await, [event, named("e-2")]);
    // Nothing to store, so it says where the context is.
    assert_eq!(append(&mut client, AppendRequest::default()).await.unwrap(), at(2, 2));

    let mut axon = DcbEventStoreClient::new(channel);
    let replies = drain(&mut axon.source(SourceEventsRequest::default()).await.unwrap().into_inner()).await;
    let Some(Sourced::Event(first)) = replies[0].result.clone() else {
        panic!("an event comes first, not {replies:?}");
    };
    let first = first.event.unwrap();
    assert_eq!(
        (first.identifier.as_str(), first.name.as_str(), first.version.as_str()),
        ("e-1", "OrderPlaced", "2")
    );
    assert_eq!((first.timestamp, first.payload), (1_700_000_000_123, vec![0, 1, 255]));
    assert_eq!(
        (first.metadata["text"].as_str(), first.metadata["number"].as_str()),
        ("t", "-7")
    );
}

#[tokio::test]
async fn an_append_is_stored_if_every_condition_holds() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;
    let placed = vec![
        order_event("Placed", "1"),
        order_event("Placed", "2"),
        order_event("Paid", "2"),
    ];
    append(&mut client, appending(placed, Vec::new())).await.unwrap();
    let event = || vec![order_event("Shipped", "3")];
    let in_the_way = |conditions: &[i32], position, name: &str, order| {
        Outcome::Conflict(Conflict {
            conditions: conditions.to_vec(),
            event: Some(EventInTheWay {
                position,
                name: name.to_owned(),
                tags: vec![order_tag(order)],
            }),
            head: 3,
        })
    };

    // Each of these leaves the context as it is, with its head at 3.
    for (what, conditions, expected) in [
        (
            "a tag that was written since",
            vec![unchanged(0, &[(&[], Some("2"))])],
            in_the_way(&[0], 1, "Placed", "2"),
        ),
        (
            "from behind the first match",
            vec![unchanged(2, &[(&[], Some("2"))])],
            in_the_way(&[0], 2, "Paid", "2"),
        ),
        (
            "a tag and a name",
            vec![unchanged(0, &[(&["Paid"], Some("2"))])],
            in_the_way(&[0], 2, "Paid", "2"),
        ),
        (
            "one of two criteria",
            vec![unchanged(0, &[(&["Lost"], None), (&["Paid"], None)])],
            in_the_way(&[0], 2, "Paid", "2"),
        ),
        (
            "the second and the third of three conditions",
            vec![
                unchanged(0, &[(&["Lost"], None)]),
                unchanged(0, &[(&[], Some("2"))]),
                unchanged(0, &[(&["Placed"], Some("2"))]),
            ],
            in_the_way(&[1, 2], 1, "Placed", "2"),
        ),
        // Without criteria nothing at all may have been stored since.
        ("anything", vec![unchanged(1, &[])], in_the_way(&[0], 1, "Placed", "2")),
        (
            "anything, beside a condition that holds",
            vec![unchanged(2, &[(&["Lost"], None)]), unchanged(2, &[])],
            in_the_way(&[1], 2, "Paid", "2"),
        ),
        (
            "from beyond the head",
            vec![unchanged(4, &[(&["Lost"], None)]), unchanged(4, &[])],
            Outcome::Conflict(Conflict {
                conditions: vec![0, 1],
                event: None,
                head: 3,
            }),
        ),
    ] {
        let conflict = append(&mut client, appending(event(), conditions.clone()))
            .await
            .unwrap();
        assert_eq!(conflict, expected, "{what}");
        // The same is asked of an append that stores nothing.
        let conflict = append(&mut client, appending(Vec::new(), conditions)).await.unwrap();
        assert_eq!(conflict, expected, "{what}, without events");
    }

    let conditions = vec![unchanged(3, &[]), unchanged(3, &[(&[], Some("1"))])];
    let kept = append(&mut client, appending(event(), conditions)).await.unwrap();
    assert_eq!(kept, at(3, 4));
    let one = append(
        &mut client,
        appending(event(), vec![unchanged(1, &[(&["Placed"], Some("1"))])]),
    )
    .await;
    assert_eq!(one.unwrap(), at(4, 5));
}

#[tokio::test]
async fn an_append_sent_again_under_its_name_is_stored_once() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;
    let once = |write_id: &str| AppendRequest {
        write_id: write_id.to_owned(),
        // Its own event would be in its way the second time.
        ..appending(vec![named("e-1")], vec![unchanged(0, &[])])
    };

    let first = append(&mut client, once("w-1")).await.unwrap();
    append(&mut client, appending(vec![named("e-2")], Vec::new()))
        .await
        .unwrap();
    let again = append(&mut client, once("w-1")).await.unwrap();

    assert_eq!((first, again), (at(0, 1), at(0, 1)));
    assert_eq!(identifiers(&mut client).await, ["e-1", "e-2"]);
    let another = append(&mut client, once("w-2")).await.unwrap();
    assert!(matches!(another, Outcome::Conflict(_)), "{another:?}");
}

#[tokio::test]
async fn an_append_that_makes_no_sense_is_refused_and_stores_nothing() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;
    let one = || appending(vec![named("e-1")], Vec::new());
    let event = |event| appending(vec![event], Vec::new());
    let under = |write_id: &str| AppendRequest {
        write_id: write_id.to_owned(),
        ..one()
    };
    let tagged = |key: usize, value: usize| Event {
        tags: vec![Tag {
            key: vec![1; key],
            value: vec![2; value],
        }],
        ..named("e-1")
    };
    let many_names = |name: &str| Event {
        name: name.to_owned(),
        ..named("e-1")
    };

    for (what, request) in [
        (
            "a condition from below 0",
            appending(Vec::new(), vec![unchanged(-1, &[])]),
        ),
        ("a name for the append with a space", under("w 1")),
        ("a name for the append that is no ASCII", under("w-\u{e9}")),
        ("a name for the append that is too long", under(&"w".repeat(129))),
        ("an event without a name", event(many_names(""))),
        (
            "an event without a version, which Axon Framework cannot read",
            event(Event {
                version: String::new(),
                ..named("e-1")
            }),
        ),
        ("an event name the database cannot hold", event(many_names("a\0b"))),
        ("an event name no index takes", event(many_names(&"n".repeat(2_049)))),
        ("a tag no index takes", event(tagged(1_024, 1_025))),
        (
            "a criterion no event can match",
            appending(Vec::new(), vec![unchanged(0, &[(&["a\0b"], None)])]),
        ),
        (
            "metadata of a kind this server does not know",
            event(Event {
                metadata: HashMap::from([("k".to_owned(), Value { kind: None })]),
                ..named("e-1")
            }),
        ),
    ] {
        let refusal = append(&mut client, request).await.expect_err(what);
        assert_eq!(refusal.code(), Code::InvalidArgument, "{what}: {refusal}");
    }
    assert_eq!(stored(&mut client).await, []);

    let mut nowhere = common::native::client(&fixture, 0, "nowhere").await;
    let refusal = append(&mut nowhere, one()).await.unwrap_err();
    assert_eq!(refusal.code(), Code::NotFound, "{refusal}");
}

#[tokio::test]
async fn an_append_that_asks_for_what_is_not_built_is_refused_and_stores_nothing() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;

    for (what, request) in [
        (
            "the message that was handled",
            AppendRequest {
                handled: vec![Handled {
                    of: Some(Of::Delivered("m-1".to_owned())),
                }],
                ..appending(vec![named("e-1")], Vec::new())
            },
        ),
        (
            "messages to deliver",
            AppendRequest {
                messages: vec![Message::default()],
                ..appending(vec![named("e-1")], Vec::new())
            },
        ),
        (
            "conditions from different positions",
            appending(vec![named("e-1")], vec![unchanged(0, &[]), unchanged(1, &[])]),
        ),
    ] {
        let refusal = append(&mut client, request).await.expect_err(what);
        assert_eq!(refusal.code(), Code::Unimplemented, "{what}: {refusal}");
    }
    assert_eq!(stored(&mut client).await, []);
}

#[tokio::test]
async fn an_append_just_within_the_bounds_of_names_and_tags_is_stored() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;

    let named_append = AppendRequest {
        write_id: "w".repeat(128),
        ..appending(vec![named("e-1")], Vec::new())
    };
    append(&mut client, named_append).await.unwrap();
    let noise = |seed: u32| {
        let mut state = seed;
        std::iter::repeat_with(move || {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            state.to_be_bytes()[0]
        })
    };
    let largest = Event {
        name: noise(1).take(2_048).map(|byte| char::from(b'!' + byte % 94)).collect(),
        tags: vec![Tag {
            key: noise(2).take(1_024).collect(),
            value: noise(3).take(1_024).collect(),
        }],
        ..named("e-2")
    };
    append(&mut client, appending(vec![largest.clone()], Vec::new()))
        .await
        .unwrap();
    assert_eq!(stored(&mut client).await[1], largest);
}

#[tokio::test]
async fn an_append_holds_no_more_than_the_limits() {
    let mut fixture = Fixture::without_servers("node", Access::open()).await;
    fixture.limit_clients(Limits {
        append_events: 3,
        append_bytes: 10_000,
        criteria_terms: 2,
        ..Limits::default()
    });
    fixture.add_server().await;
    fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;
    let bare = || Event {
        tags: Vec::new(),
        ..named("e")
    };
    let of = |bytes: usize| {
        let payload = Event {
            payload: vec![1; bytes],
            ..bare()
        };
        appending(vec![payload], Vec::new())
    };
    let labelled = |tags: usize, entries: usize| {
        let labelled = Event {
            tags: vec![Tag::default(); tags],
            metadata: (0..entries)
                .map(|entry| {
                    (
                        entry.to_string(),
                        Value {
                            kind: Some(Kind::Boolean(true)),
                        },
                    )
                })
                .collect(),
            ..bare()
        };
        appending(vec![labelled], Vec::new())
    };
    let refused = async |client: &mut Events, request| {
        let refusal = append(client, request).await.unwrap_err();
        assert_eq!(refusal.code(), Code::ResourceExhausted, "{refusal}");
    };

    append(&mut client, appending(vec![bare(); 3], Vec::new()))
        .await
        .unwrap();
    refused(&mut client, appending(vec![bare(); 4], Vec::new())).await;
    append(&mut client, of(9_900)).await.unwrap();
    refused(&mut client, of(10_001)).await;
    // Refused before it is received whole.
    refused(&mut client, of(20_000_000)).await;
    // Small as they are to send, each takes memory and a row.
    append(&mut client, labelled(35, 35)).await.unwrap();
    refused(&mut client, labelled(80, 0)).await;
    refused(&mut client, labelled(0, 80)).await;
    let terms = |count| appending(Vec::new(), vec![unchanged(5, &[]); count]);
    append(&mut client, terms(2)).await.unwrap();
    refused(&mut client, terms(3)).await;
    let sought = |bytes: usize| {
        let tag = Tag {
            key: vec![1; bytes],
            value: Vec::new(),
        };
        let criteria = vec![Criterion {
            tags: vec![tag],
            names: Vec::new(),
        }];
        appending(Vec::new(), vec![Condition { next: 0, criteria }])
    };
    append(&mut client, sought(4 * 1024 * 1024 - 100)).await.unwrap();
    refused(&mut client, sought(4 * 1024 * 1024)).await;
    assert_eq!(stored(&mut client).await.len(), 5);
}

#[tokio::test]
async fn an_append_needs_the_role_to_write_in_its_context() {
    let issuer = Issuer::new();
    let mut fixture = Fixture::start_as("native-roles", issuer.access().await).await;
    if !common::embedded() {
        fixture.add_server().await;
    }
    let created = reqwest::Client::new()
        .post(format!("{}/api/v1/contexts", fixture.http(0)))
        .bearer_auth(issuer.token("admin", &["lamport-system:admin"]))
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    // Whichever node leads, one of these calls is sent on, with its caller's token.
    let servers = if common::embedded() { 1 } else { 2 };
    for server in 0..servers {
        for (permission, expected) in [
            ("orders:write", Ok(())),
            ("orders:read", Err(Code::PermissionDenied)),
            ("billing:admin", Err(Code::PermissionDenied)),
        ] {
            let bearer = format!("Bearer {}", issuer.token("somebody", &[permission]));
            let metadata = [(CONTEXT_METADATA_KEY, "orders"), ("authorization", bearer.as_str())];
            let mut client = client_with(&fixture, server, &metadata).await;
            let outcome = append(&mut client, appending(vec![named("e")], Vec::new())).await;
            let outcome = outcome.map(|_| ()).map_err(|refusal| refusal.code());
            assert_eq!(outcome, expected, "{permission} at {server}");
        }
    }
}

// ---- Several nodes ------------------------------------------------------------------------

/// Starts two servers, of which the first leads `orders`, and returns a client of each. The
/// second reaches the first through the relay returned, and lets a write wait for
/// `leader_wait`.
async fn led_by_the_first(prefix: &str, leader_wait: Duration) -> (Fixture, Proxy, Events, Events) {
    let relay = Proxy::unbound().await;
    let mut fixture = Fixture::without_servers(prefix, Access::open()).await;
    let first = fixture
        .add_server_with(Fixture::leader_settings(), Some(relay.port()))
        .await;
    relay.forward_to(&fixture.grpc(first));
    fixture.context("orders").await;
    let store = Store::connect(fixture.database_url()).await.unwrap();
    let begun = tokio::time::Instant::now();
    while store
        .context_leader("orders")
        .await
        .unwrap()
        .is_none_or(|leader| leader.node.is_none())
    {
        assert!(begun.elapsed() < EVENTUALLY, "the only node leads");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let settings = LeaderSettings {
        leader_wait,
        ..Fixture::leader_settings()
    };
    let second = fixture.add_server_with(settings, None).await;
    let leader = client(&fixture, first, "orders").await;
    let other = client(&fixture, second, "orders").await;
    (fixture, relay, leader, other)
}

/// Returns the value of the series of `node` for the context `orders`.
async fn metric(fixture: &Fixture, name: &str, node: &str) -> f64 {
    let scraped = reqwest::get(fixture.metrics(0)).await.unwrap().text().await.unwrap();
    let series = scraped.lines().find(|line| {
        line.split('{').next() == Some(name)
            && line.contains(&format!("node=\"{node}\""))
            && line.contains("context=\"orders\"")
    });
    series
        .and_then(|line| line.rsplit_once(' '))
        .map_or(0.0, |(_, value)| value.parse().unwrap())
}

#[tokio::test]
async fn an_append_through_another_node_is_made_by_the_leader() {
    let (fixture, _relay, mut leader, mut other) = led_by_the_first("native-sent", Duration::from_secs(8)).await;
    let conditional = |identifier: &str, next| appending(vec![named(identifier)], vec![unchanged(next, &[])]);

    assert_eq!(append(&mut other, conditional("e-1", 0)).await.unwrap(), at(0, 1));
    assert_eq!(append(&mut leader, conditional("e-2", 1)).await.unwrap(), at(1, 2));
    // The leader's answer, whoever is asked, down to the event in the way.
    let of_leader = append(&mut leader, conditional("e-3", 1)).await.unwrap();
    let of_other = append(&mut other, conditional("e-3", 1)).await.unwrap();
    let Outcome::Conflict(conflict) = &of_other else {
        panic!("not a conflict: {of_other:?}");
    };
    assert_eq!((conflict.event.as_ref().unwrap().position, conflict.head), (1, 2));
    assert_eq!(of_other, of_leader);
    // The name an append is given holds for every node.
    let named_append = || AppendRequest {
        write_id: "w-1".to_owned(),
        ..conditional("e-4", 2)
    };
    assert_eq!(append(&mut other, named_append()).await.unwrap(), at(2, 3));
    assert_eq!(append(&mut leader, named_append()).await.unwrap(), at(2, 3));
    // One larger than a message of gRPC is unless told otherwise.
    let large = Event {
        payload: vec![7; 5 * 1024 * 1024],
        ..named("e-5")
    };
    assert_eq!(
        append(&mut other, appending(vec![large], Vec::new())).await.unwrap(),
        at(3, 4)
    );

    let (first, second) = ("native-sent-0", "native-sent-1");
    // Four events, and the one of the append that was answered a second time.
    assert_eq!(metric(&fixture, "lamport_events_appended_total", first).await, 5.0);
    assert_eq!(metric(&fixture, "lamport_events_appended_total", second).await, 0.0);
    // Counted where they are decided.
    assert_eq!(
        metric(&fixture, "lamport_events_append_conflicts_total", first).await,
        2.0
    );
    assert_eq!(
        metric(&fixture, "lamport_events_append_conflicts_total", second).await,
        0.0
    );
}

#[tokio::test]
async fn an_event_in_the_way_is_told_through_another_node_however_many_tags_it_has() {
    let (_fixture, _relay, leader, other) = led_by_the_first("native-tags", Duration::from_secs(8)).await;
    // More than a client of gRPC takes in one message unless told otherwise, as these are.
    let (mut leader, mut other) = [leader, other]
        .map(|client| client.max_decoding_message_size(usize::MAX))
        .into();
    let tags = (0..2_200_u16).map(|tag| Tag {
        key: tag.to_be_bytes().to_vec(),
        value: vec![7; 2_046],
    });
    let labelled = Event {
        tags: tags.collect(),
        ..named("e-1")
    };
    append(&mut leader, appending(vec![labelled], Vec::new()))
        .await
        .unwrap();

    let conditional = || appending(vec![named("e-2")], vec![unchanged(0, &[])]);
    let of_leader = append(&mut leader, conditional()).await.unwrap();
    let of_other = append(&mut other, conditional()).await.unwrap();

    let Outcome::Conflict(Conflict { event: Some(event), .. }) = &of_other else {
        panic!("not a conflict with an event");
    };
    assert_eq!(event.tags.len(), 2_200);
    // Not shown, for its size.
    let alike = of_other == of_leader;
    assert!(alike, "the leader's answer comes as it was given");
}

#[tokio::test]
async fn an_append_that_was_sent_on_is_not_sent_on_again() {
    let (_fixture, _relay, _leader, mut other) = led_by_the_first("native-loop", Duration::from_secs(8)).await;
    let mut sent_on = Request::new(appending(vec![named("e-1")], Vec::new()));
    sent_on
        .metadata_mut()
        .insert("lamport-forwarded-by", MetadataValue::from_static("somewhere"));

    let refusal = tokio::time::timeout(Duration::from_secs(1), other.append(sent_on)).await;

    let refusal = refusal.expect("the refusal does not wait").unwrap_err();
    assert_eq!(refusal.code(), Code::Unavailable, "{refusal}");
    assert_eq!(stored(&mut other).await, []);
}

#[tokio::test]
async fn an_append_without_a_leader_to_make_it_is_unavailable() {
    let (_fixture, relay, _leader, mut other) = led_by_the_first("native-none", Duration::from_millis(500)).await;
    // The leader goes on leading, and the other node does not reach it.
    relay.disable();

    let refusal = append(&mut other, appending(vec![named("e-1")], Vec::new()))
        .await
        .unwrap_err();

    assert_eq!(refusal.code(), Code::Unavailable, "{refusal}");
    // Nothing of the other protocol is in the answer.
    let keys: Vec<_> = refusal.metadata().keys().map(|key| format!("{key:?}")).collect();
    assert!(
        !keys.iter().any(|key| key.to_lowercase().contains("axoniq")),
        "{keys:?}"
    );
    relay.enable();
    assert_eq!(
        append(&mut other, appending(vec![named("e-2")], Vec::new()))
            .await
            .unwrap(),
        at(0, 1)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_whose_calls_break_between_the_nodes_are_stored_once() {
    let (fixture, relay, _leader, mut other) = led_by_the_first("native-broken", Duration::from_secs(8)).await;
    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..8 {
        let mut client = client(&fixture, 1, "orders").await;
        writers.spawn(async move {
            let mut outcomes = Vec::new();
            for attempt in 0..60 {
                let identifier = format!("{writer}-{attempt}");
                let outcome = append(&mut client, appending(vec![named(&identifier)], Vec::new())).await;
                outcomes.push((identifier, outcome));
            }
            outcomes
        });
    }
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        relay.disable();
        tokio::time::sleep(Duration::from_millis(40)).await;
        relay.enable();
    }
    let outcomes: Vec<_> = writers.join_all().await.into_iter().flatten().collect();

    let identifiers = identifiers(&mut other).await;
    for (identifier, outcome) in &outcomes {
        let Ok(Outcome::Appended(appended)) = outcome else {
            panic!("{identifier}: {outcome:?}");
        };
        assert_eq!(&identifiers[usize::try_from(appended.first).unwrap()], identifier);
    }
    assert_eq!(identifiers.len(), 8 * 60);
    assert_eq!(identifiers.iter().collect::<HashSet<_>>().len(), 8 * 60);
    assert!(
        metric(&fixture, "lamport_writes_resent_total", "native-broken-1").await >= 1.0,
        "calls did break under way"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_appends_decided_on_the_same_read_one_is_stored_whichever_node_they_reach() {
    let (fixture, _relay, _leader, mut other) = led_by_the_first("native-race", Duration::from_secs(8)).await;
    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..6 {
        let mut client = client(&fixture, writer % 2, "orders").await;
        writers.spawn(async move {
            let mut stored = 0;
            // Each adds one to a count that is the number of events, and starts over when
            // another was faster.
            while stored < 20 {
                let read = client.read(ReadRequest::default()).await.unwrap();
                let next = drain(&mut read.into_inner()).await.last().unwrap().next.unwrap();
                let count = named(&next.to_string());
                match append(&mut client, appending(vec![count], vec![unchanged(next, &[])])).await {
                    Ok(Outcome::Appended(appended)) => {
                        assert_eq!(appended.first, next);
                        stored += 1;
                    }
                    Ok(Outcome::Conflict(conflict)) => {
                        assert!(conflict.head > next, "{conflict:?}");
                        assert_eq!(conflict.event.unwrap().position, next);
                    }
                    outcome => panic!("{outcome:?}"),
                }
            }
        });
    }
    writers.join_all().await;

    let expected: Vec<String> = (0..120).map(|count| count.to_string()).collect();
    assert_eq!(identifiers(&mut other).await, expected);
}

//! Lamport's own protocol, `lamport.v1`: what its clients read, and which of them may.

use lamport_tests as common;

use std::collections::HashMap;

use common::identity::Issuer;
use common::native::{Events, client, client_with, criterion, order_tag};
use common::{Fixture, InContext, domain_event, drain, next};
use lamport_frontend::proto::compat::ACCESS_TOKEN_METADATA_KEY;
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::{self, AppendEventsRequest, TaggedEvent};
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::meta_data_value::Data;
use lamport_frontend::proto::grpc::{MetaDataValue, SerializedObject};
use lamport_frontend_native::proto::value::Kind;
use lamport_frontend_native::proto::{
    Binary, Criterion, Event, Handled, ReadReply, ReadRequest, StoredEvent, Tag, Value,
};
use lamport_frontend_native::{CONTEXT_METADATA_KEY, DEFAULT_CONTEXT};
use lamport_server::{Access, Limits};
use prost::Message as _;
use tonic::Code;
use tonic::codegen::Service as _;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;

/// The application token and the admin token of a server that asks for one.
const TOKENS: (&str, &str) = ("app-token", "admin-token");

type Tagged = DcbEventStoreClient<InterceptedService<Channel, InContext>>;

/// Stores `events` of the names, payloads and values of the tag `order`, through Axon's protocol.
async fn store(client: &mut Tagged, events: impl IntoIterator<Item = (&str, Vec<u8>, &str)>) {
    let appended = events
        .into_iter()
        .enumerate()
        .map(|(index, (name, payload, order))| TaggedEvent {
            event: Some(dcb::Event {
                identifier: format!("{name}-{index}"),
                timestamp: 1_000,
                name: name.to_owned(),
                payload,
                ..dcb::Event::default()
            }),
            tag: vec![dcb::Tag {
                key: b"order".to_vec(),
                value: order.as_bytes().to_vec(),
            }],
        });
    // A message for each event, so that no message is larger than one may be.
    let requests: Vec<_> = appended
        .map(|event| AppendEventsRequest {
            condition: None,
            event: vec![event],
        })
        .collect();
    client.append(tokio_stream::iter(requests)).await.unwrap();
}

/// Stores `count` small events whose tag alternates between the orders 0 and 1.
async fn store_many(client: &mut Tagged, count: usize) {
    let events = (0..count).map(|index| ("Placed", Vec::new(), if index % 2 == 0 { "0" } else { "1" }));
    store(client, events).await;
}

/// Creates the context calls apply to that name none, as the caller that presents `token`.
async fn create_default(fixture: &Fixture, token: &str) {
    let created = reqwest::Client::new()
        .post(format!("{}/api/v1/contexts", fixture.http(0)))
        .bearer_auth(token)
        .json(&serde_json::json!({ "name": DEFAULT_CONTEXT }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
}

async fn read(client: &mut Events, request: ReadRequest) -> Vec<ReadReply> {
    drain(&mut client.read(request).await.unwrap().into_inner()).await
}

/// Reads to the end, and returns the positions and `next`, which only the last reply has.
async fn positions(client: &mut Events, request: ReadRequest) -> (Vec<i64>, Option<i64>) {
    let replies = read(client, request).await;
    let (last, others) = replies.split_last().expect("a read has a reply");
    assert!(
        others.iter().all(|reply| reply.next.is_none()),
        "only the last has `next`"
    );
    let positions = events(&replies).map(|stored| stored.position).collect();
    (positions, last.next)
}

fn events(replies: &[ReadReply]) -> impl Iterator<Item = &StoredEvent> {
    replies.iter().flat_map(|reply| &reply.events)
}

/// Makes a call of `path` with an empty message, and returns the status it is answered with.
async fn call(fixture: &Fixture, path: &str, metadata: &[(&str, &[u8])]) -> Code {
    // Not compressed, and of no bytes.
    call_with(fixture, path, metadata, vec![0; 5]).await
}

/// Calls `path` with the bytes `body`, and returns the status it is refused with.
async fn call_with(fixture: &Fixture, path: &str, metadata: &[(&str, &[u8])], body: Vec<u8>) -> Code {
    let mut channel = Channel::from_shared(fixture.grpc(0)).unwrap().connect().await.unwrap();
    let mut request = tonic::codegen::http::Request::post(path).header("content-type", "application/grpc");
    for (key, value) in metadata {
        request = request.header(*key, *value);
    }
    let message = axum::body::Body::from(body);
    let request = request.body(tonic::body::Body::new(message)).unwrap();
    std::future::poll_fn(|context| channel.poll_ready(context))
        .await
        .unwrap();
    let response = channel.call(request).await.unwrap();
    let status = response
        .headers()
        .get("grpc-status")
        .expect("the call is refused at once");
    Code::from_bytes(status.as_bytes())
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "what is stored and what is read are spelled out")]
async fn events_stored_through_axon_servers_protocol_come_back_unchanged() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let value = |data| MetaDataValue { data: Some(data) };
    let mut classic = domain_event("placed", "o-1", 0);
    classic.payload.as_mut().unwrap().revision = "3".to_owned();
    classic.meta_data = HashMap::from([
        ("text".to_owned(), value(Data::TextValue("t".to_owned()))),
        ("number".to_owned(), value(Data::NumberValue(-7))),
        ("yes".to_owned(), value(Data::BooleanValue(true))),
        ("real".to_owned(), value(Data::DoubleValue(1.5))),
        (
            "bytes".to_owned(),
            value(Data::BytesValue(SerializedObject {
                r#type: "com.example.Trace".to_owned(),
                revision: "2".to_owned(),
                data: vec![0, 1, 255],
            })),
        ),
    ]);
    EventStoreClient::new(channel.clone())
        .append_event(tokio_stream::iter([classic]))
        .await
        .unwrap();
    let tagged = AppendEventsRequest {
        condition: None,
        event: vec![TaggedEvent {
            event: Some(dcb::Event {
                identifier: "e-2".to_owned(),
                timestamp: 2_000,
                name: "Shipped".to_owned(),
                version: "4".to_owned(),
                payload: vec![9, 8],
                metadata: HashMap::from([("cause".to_owned(), "c-1".to_owned())]),
            }),
            tag: vec![dcb::Tag {
                key: vec![0, 159],
                value: vec![255],
            }],
        }],
    };
    DcbEventStoreClient::new(channel)
        .append(tokio_stream::iter([tagged]))
        .await
        .unwrap();
    let kind = |kind| Value { kind: Some(kind) };
    let expected = [
        StoredEvent {
            position: 0,
            event: Some(Event {
                identifier: "id-placed".to_owned(),
                time: 1_000,
                name: "string".to_owned(),
                version: "3".to_owned(),
                payload: b"placed".to_vec(),
                metadata: HashMap::from([
                    ("text".to_owned(), kind(Kind::Text("t".to_owned()))),
                    ("number".to_owned(), kind(Kind::Integer(-7))),
                    ("yes".to_owned(), kind(Kind::Boolean(true))),
                    ("real".to_owned(), kind(Kind::Real(1.5))),
                    (
                        "bytes".to_owned(),
                        kind(Kind::Binary(Binary {
                            r#type: "com.example.Trace".to_owned(),
                            version: "2".to_owned(),
                            data: vec![0, 1, 255],
                        })),
                    ),
                ]),
                tags: vec![
                    Tag {
                        key: b"AGGREGATE_ID".to_vec(),
                        value: b"o-1".to_vec(),
                    },
                    Tag {
                        key: b"Aggregate".to_vec(),
                        value: b"o-1".to_vec(),
                    },
                ],
            }),
        },
        StoredEvent {
            position: 1,
            event: Some(Event {
                identifier: "e-2".to_owned(),
                time: 2_000,
                name: "Shipped".to_owned(),
                version: "4".to_owned(),
                payload: vec![9, 8],
                metadata: HashMap::from([("cause".to_owned(), kind(Kind::Text("c-1".to_owned())))]),
                tags: vec![Tag {
                    key: vec![0, 159],
                    value: vec![255],
                }],
            }),
        },
    ];
    let mut client = client(&fixture, 0, "orders").await;

    let mut with_tags = read(
        &mut client,
        ReadRequest {
            tags: true,
            ..ReadRequest::default()
        },
    )
    .await;
    let without_tags = read(&mut client, ReadRequest::default()).await;

    // The order of an event's tags is not part of the contract.
    for stored in with_tags.iter_mut().flat_map(|reply| &mut reply.events) {
        stored.event.as_mut().unwrap().tags.sort_by(|a, b| a.key.cmp(&b.key));
    }
    let read_back: Vec<_> = events(&with_tags).cloned().collect();
    assert_eq!(read_back, expected);
    let expected_without: Vec<_> = expected
        .iter()
        .cloned()
        .map(|mut stored| {
            stored.event.as_mut().unwrap().tags.clear();
            stored
        })
        .collect();
    let read_back: Vec<_> = events(&without_tags).cloned().collect();
    assert_eq!(read_back, expected_without);
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "what is stored and what is read are spelled out")]
async fn a_read_returns_what_it_asks_for_and_where_it_ended() {
    let fixture = Fixture::start().await;
    let mut tagged = DcbEventStoreClient::new(fixture.context("orders").await);
    // Positions 0 to 5.
    store(
        &mut tagged,
        [
            ("Placed", Vec::new(), "1"),
            ("Placed", Vec::new(), "2"),
            ("Paid", Vec::new(), "1"),
            ("Shipped", Vec::new(), "1"),
            ("Paid", Vec::new(), "2"),
            ("Shipped", Vec::new(), "2"),
        ],
    )
    .await;
    let mut client = client(&fixture, 0, "orders").await;
    let one = || vec![criterion(&[], Some("1"))];
    let all = ReadRequest::default;

    for (what, request, expected) in [
        ("everything", all(), (vec![0, 1, 2, 3, 4, 5], 6)),
        (
            "a tag",
            ReadRequest {
                criteria: one(),
                ..all()
            },
            (vec![0, 2, 3], 6),
        ),
        (
            "a tag and one of two names",
            ReadRequest {
                criteria: vec![criterion(&["Placed", "Shipped"], Some("1"))],
                ..all()
            },
            (vec![0, 3], 6),
        ),
        (
            "either of two criteria",
            ReadRequest {
                criteria: vec![criterion(&["Paid"], None), criterion(&["Shipped"], Some("2"))],
                ..all()
            },
            (vec![2, 4, 5], 6),
        ),
        ("from a position", ReadRequest { from: 4, ..all() }, (vec![4, 5], 6)),
        (
            "up to a position",
            ReadRequest {
                before: Some(2),
                ..all()
            },
            (vec![0, 1], 2),
        ),
        (
            "a tag between positions",
            ReadRequest {
                criteria: one(),
                from: 1,
                before: Some(3),
                ..all()
            },
            (vec![2], 3),
        ),
        (
            "up to beyond the head",
            ReadRequest {
                before: Some(99),
                ..all()
            },
            (vec![0, 1, 2, 3, 4, 5], 6),
        ),
        // Seen up to the last event returned: there may be more after it.
        (
            "two of a tag",
            ReadRequest {
                criteria: one(),
                limit: 2,
                ..all()
            },
            (vec![0, 2], 3),
        ),
        (
            "as many as there are",
            ReadRequest {
                criteria: one(),
                limit: 3,
                ..all()
            },
            (vec![0, 2, 3], 4),
        ),
        (
            "more than there are",
            ReadRequest {
                criteria: one(),
                limit: 4,
                ..all()
            },
            (vec![0, 2, 3], 6),
        ),
        (
            "nothing that matches",
            ReadRequest {
                criteria: vec![criterion(&["Lost"], None)],
                ..all()
            },
            (vec![], 6),
        ),
        ("from beyond the head", ReadRequest { from: 9, ..all() }, (vec![], 6)),
        (
            "nothing at all",
            ReadRequest {
                before: Some(0),
                ..all()
            },
            (vec![], 0),
        ),
        (
            "up to below the first",
            ReadRequest {
                from: 4,
                before: Some(2),
                ..all()
            },
            (vec![], 2),
        ),
    ] {
        let (found, next) = positions(&mut client, request).await;
        assert_eq!((found, next), (expected.0, Some(expected.1)), "{what}");
    }

    fixture.context("empty").await;
    let mut empty = client_with(&fixture, 0, &[(CONTEXT_METADATA_KEY, "empty")]).await;
    assert_eq!(positions(&mut empty, all()).await, (vec![], Some(0)));
}

#[tokio::test]
async fn a_long_read_comes_whole_and_in_order() {
    const EVENTS: i64 = 1_100;
    let fixture = Fixture::start().await;
    let mut tagged = DcbEventStoreClient::new(fixture.context("orders").await);
    store_many(&mut tagged, usize::try_from(EVENTS).unwrap()).await;
    let mut client = client(&fixture, 0, "orders").await;

    let every: Vec<i64> = (0..EVENTS).collect();
    let even: Vec<i64> = (0..EVENTS).step_by(2).collect();
    for tags in [false, true] {
        let all = || ReadRequest {
            tags,
            ..ReadRequest::default()
        };
        let of_one = || ReadRequest {
            criteria: vec![criterion(&[], Some("0"))],
            ..all()
        };
        let whole = read(&mut client, all()).await;
        for stored in events(&whole) {
            let order = if stored.position % 2 == 0 { "0" } else { "1" };
            let expected = if tags { vec![order_tag(order)] } else { Vec::new() };
            assert_eq!(stored.event.as_ref().unwrap().tags, expected, "{}", stored.position);
        }
        assert_eq!(positions(&mut client, all()).await, (every.clone(), Some(EVENTS)));
        assert_eq!(positions(&mut client, of_one()).await, (even.clone(), Some(EVENTS)));
        let limited = ReadRequest { limit: 300, ..of_one() };
        assert_eq!(positions(&mut client, limited).await, (even[..300].to_vec(), Some(599)));
        let bounded = ReadRequest {
            before: Some(1_000),
            ..all()
        };
        assert_eq!(
            positions(&mut client, bounded).await,
            (every[..1_000].to_vec(), Some(1_000))
        );
    }
}

#[tokio::test]
async fn a_read_of_large_events_comes_in_replies_a_client_takes() {
    const MIB: usize = 1024 * 1024;
    let fixture = Fixture::start().await;
    let mut tagged = DcbEventStoreClient::new(fixture.context("orders").await);
    let sizes = [MIB / 2, MIB / 4, MIB / 2, 3 * MIB, 10, MIB / 2, MIB / 2, 10];
    store(&mut tagged, sizes.iter().map(|size| ("Placed", vec![7; *size], "1"))).await;
    let mut client = client(&fixture, 0, "orders").await;

    let replies = read(&mut client, ReadRequest::default()).await;

    let read_back: Vec<usize> = events(&replies)
        .map(|stored| stored.event.as_ref().unwrap().payload.len())
        .collect();
    assert_eq!(read_back, sizes);
    let counts: Vec<usize> = replies.iter().map(|reply| reply.events.len()).collect();
    assert_eq!(counts, [2, 1, 1, 2, 2], "each with less than 1 MiB, or one event");
    for reply in replies.iter().filter(|reply| reply.events.len() > 1) {
        assert!(reply.encoded_len() <= MIB, "{} bytes", reply.encoded_len());
    }
    assert_eq!(replies.last().unwrap().next, Some(8));
}

/// Together they are several pages, and the node reads the large ones apart from the small ones.
#[tokio::test]
async fn large_events_between_small_ones_are_read_once_and_in_order_in_every_direction() {
    const COUNT: usize = 40;
    let fixture = Fixture::start().await;
    let mut tagged = DcbEventStoreClient::new(fixture.context("orders").await);
    let payload =
        |index: usize| vec![u8::try_from(index).unwrap(); if index.is_multiple_of(2) { 3 } else { 1024 * 1024 }];
    store(&mut tagged, (0..COUNT).map(|index| ("Placed", payload(index), "1"))).await;
    let mut client = client(&fixture, 0, "orders").await;

    let head = i64::try_from(COUNT).unwrap();
    let by_order = ReadRequest {
        criteria: vec![criterion(&[], Some("1"))],
        tags: true,
        ..ReadRequest::default()
    };
    for request in [ReadRequest::default(), by_order] {
        for (backward, follow) in [(false, false), (true, false), (false, true)] {
            let request = ReadRequest {
                backward,
                follow,
                ..request.clone()
            };
            let described = format!("backward {backward}, following {follow}, tags {}", request.tags);
            let mut answers = client.read(request).await.unwrap().into_inner();
            let mut replies: Vec<ReadReply> = Vec::new();
            // One that follows has no end.
            while !follow || events(&replies).count() < COUNT {
                let Some(reply) = answers.message().await.unwrap() else {
                    break;
                };
                replies.push(reply);
            }
            let read: Vec<_> = events(&replies)
                .map(|stored| (stored.position, stored.event.as_ref().unwrap().payload.clone()))
                .collect();
            let mut expected: Vec<_> = (0..).zip((0..COUNT).map(payload)).collect();
            if backward {
                expected.reverse();
            }
            assert!(read == expected, "{described}: {} events", read.len());
            let next = if backward { replies.first() } else { replies.last() };
            assert_eq!(next.unwrap().next, Some(head), "{described}");
        }
    }
}

#[tokio::test]
async fn a_read_whose_context_is_deleted_under_it_fails_and_says_no_position() {
    let fixture = Fixture::start().await;
    // A context made anew under the name is another one, that has not come as far.
    for made_anew in [false, true] {
        let mut tagged = DcbEventStoreClient::new(fixture.context("orders").await);
        // Far more than what is on its way to a client that does not read.
        store(&mut tagged, (0..1_500).map(|_| ("Placed", vec![7; 32 * 1024], "1"))).await;
        let mut client = client(&fixture, 0, "orders").await;
        let mut replies = client.read(ReadRequest::default()).await.unwrap().into_inner();
        assert!(next(&mut replies).await.next.is_none());

        let deleted = reqwest::Client::new()
            .delete(format!("{}/v1/context/orders", fixture.http(0)))
            .send()
            .await
            .unwrap();
        assert!(deleted.status().is_success(), "{}", deleted.status());

        if made_anew {
            fixture.context("orders").await;
        }

        let failure = loop {
            match replies.message().await {
                Ok(Some(reply)) => assert_eq!(reply.next, None, "the read did not see all of it"),
                Ok(None) => panic!("the read ended as if it were whole"),
                Err(failure) => break failure,
            }
        };
        assert_eq!(failure.code(), Code::NotFound, "{failure}");
    }
}

#[tokio::test]
async fn what_makes_no_sense_and_what_is_not_built_is_refused() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut events = client(&fixture, 0, "orders").await;
    let all = ReadRequest::default;

    for (request, expected) in [
        (ReadRequest { from: -1, ..all() }, Code::InvalidArgument),
        (
            ReadRequest {
                before: Some(-1),
                ..all()
            },
            Code::InvalidArgument,
        ),
        (ReadRequest { limit: -1, ..all() }, Code::InvalidArgument),
        // No event has such a name, and the database takes no text with it.
        (
            ReadRequest {
                criteria: vec![criterion(&["a\0b"], None)],
                ..all()
            },
            Code::InvalidArgument,
        ),
        (
            ReadRequest {
                snapshot: Some(b"o-1".to_vec()),
                ..all()
            },
            Code::Unimplemented,
        ),
    ] {
        let refusal = events.read(request.clone()).await.expect_err("the read is refused");
        assert_eq!(refusal.code(), expected, "{request:?}: {refusal}");
    }
    let refusal = events.is_handled(Handled::default()).await.unwrap_err();
    assert_eq!(refusal.code(), Code::Unimplemented);

    let mut nowhere = client(&fixture, 0, "nowhere").await;
    let refusal = nowhere.read(all()).await.expect_err("there is no such context");
    assert_eq!(refusal.code(), Code::NotFound, "{refusal}");
}

#[tokio::test]
async fn a_read_asks_for_no_more_tags_and_names_than_the_limit() {
    let mut fixture = Fixture::without_servers("node", Access::open()).await;
    fixture.limit_clients(Limits {
        criteria_terms: 4,
        ..Limits::default()
    });
    fixture.add_server().await;
    fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;
    let asking = |criteria| ReadRequest {
        criteria,
        ..ReadRequest::default()
    };

    let most = vec![criterion(&["a"], Some("1")), criterion(&["b"], Some("2"))];
    assert_eq!(positions(&mut client, asking(most.clone())).await, (vec![], Some(0)));

    let mut more = most;
    more.push(criterion(&["c"], None));
    let refusal = client.read(asking(more)).await.expect_err("one name too many");
    assert_eq!(refusal.code(), Code::ResourceExhausted, "{refusal}");
    // A criterion that asks for nothing costs the database as much as one that asks for a tag.
    let refusal = client
        .read(asking(vec![criterion(&[], None); 5]))
        .await
        .expect_err("one criterion too many");
    assert_eq!(refusal.code(), Code::ResourceExhausted, "{refusal}");

    // A tag may be long, for as long as the request has the size of any other.
    let long = |bytes: usize| {
        let tag = Tag {
            key: vec![1; bytes],
            value: Vec::new(),
        };
        asking(vec![Criterion {
            tags: vec![tag],
            names: Vec::new(),
        }])
    };
    let (mib, room) = (1024 * 1024, 100);
    assert_eq!(positions(&mut client, long(4 * mib - room)).await, (vec![], Some(0)));
    for bytes in [4 * mib, 80 * mib] {
        let refusal = client.read(long(bytes)).await.expect_err("the request is too large");
        assert_eq!(refusal.code(), Code::ResourceExhausted, "{refusal}");
    }
}

#[tokio::test]
async fn a_call_needs_a_token_where_the_server_asks_for_one() {
    let fixture = Fixture::start_with(Access::restricted(TOKENS.0, TOKENS.1)).await;
    create_default(&fixture, TOKENS.1).await;
    let read = |metadata: Vec<(&'static str, &'static str)>| {
        let fixture = &fixture;
        async move {
            let mut client = client_with(fixture, 0, &metadata).await;
            match client.read(ReadRequest::default()).await {
                Ok(_) => Code::Ok,
                Err(refusal) => refusal.code(),
            }
        }
    };

    assert_eq!(read(vec![("authorization", "Bearer app-token")]).await, Code::Ok);
    assert_eq!(read(vec![("authorization", "bearer admin-token")]).await, Code::Ok);
    assert_eq!(read(vec![]).await, Code::Unauthenticated);
    assert_eq!(
        read(vec![("authorization", "Bearer guess")]).await,
        Code::Unauthenticated
    );
    assert_eq!(read(vec![("authorization", "Bearer ")]).await, Code::Unauthenticated);
    // Only a bearer token is one.
    assert_eq!(read(vec![("authorization", "app-token")]).await, Code::Unauthenticated);
    assert_eq!(
        read(vec![("authorization", "Basic app-token")]).await,
        Code::Unauthenticated
    );
    // Nor is it read from where Axon Server's clients put it.
    assert_eq!(
        read(vec![(ACCESS_TOKEN_METADATA_KEY, "app-token")]).await,
        Code::Unauthenticated
    );
}

#[tokio::test]
async fn a_method_the_server_does_not_have_is_unimplemented_to_a_known_caller_only() {
    let fixture = Fixture::start_with(Access::restricted(TOKENS.0, TOKENS.1)).await;
    let known: (&str, &[u8]) = ("authorization", b"Bearer app-token");
    let unknown: (&str, &[u8]) = ("authorization", b"Bearer guess");

    for path in [
        "/lamport.v1.Events/MadeUp",
        "/lamport.v1.MadeUp/Read",
        "/lamport.v1.Events",
        "/lamport.v1./",
    ] {
        assert_eq!(call(&fixture, path, &[known]).await, Code::Unimplemented, "{path}");
        assert_eq!(call(&fixture, path, &[]).await, Code::Unauthenticated, "{path}");
        assert_eq!(call(&fixture, path, &[unknown]).await, Code::Unauthenticated, "{path}");
    }
}

#[tokio::test]
async fn a_request_that_is_no_message_is_the_clients_fault() {
    let fixture = Fixture::start().await;
    fixture.context(DEFAULT_CONTEXT).await;
    let no_text: &[u8] = &[0, 0, 0, 0, 5, 0x0a, 3, 0x1a, 1, 0xff];
    for (what, body) in [
        ("an event whose name is no text", no_text),
        ("a number for an event", &[0, 0, 0, 0, 2, 0x08, 1]),
        ("a tag that breaks off", &[0, 0, 0, 0, 5, 0x0a, 3, 0x3a, 1, 0x0a]),
        ("less than was announced", &[0, 0, 0, 0, 5, 0x0a]),
        ("nothing", &[]),
        ("a compressed request", &[1, 0, 0, 0, 0]),
    ] {
        // After a fault of the server, a client sends its append again.
        let code = call_with(&fixture, "/lamport.v1.Events/Append", &[], body.to_vec()).await;
        assert_eq!(code, Code::InvalidArgument, "{what}");
    }
}

#[tokio::test]
async fn a_call_names_a_context_there_can_be() {
    let fixture = Fixture::start().await;
    let path = "/lamport.v1.Events/Read";
    let long = [b'c'; 256];

    let not_text: (&str, &[u8]) = (CONTEXT_METADATA_KEY, "ordr\u{e9}".as_bytes());
    assert_eq!(call(&fixture, path, &[not_text]).await, Code::InvalidArgument);
    assert_eq!(
        call(&fixture, path, &[(CONTEXT_METADATA_KEY, &long)]).await,
        Code::InvalidArgument
    );
    assert_eq!(
        call(&fixture, path, &[(CONTEXT_METADATA_KEY, &long[..255])]).await,
        Code::NotFound
    );
}

#[tokio::test]
async fn a_read_needs_the_role_to_read_in_its_context() {
    let issuer = Issuer::new();
    let fixture = Fixture::start_with(issuer.access().await).await;
    create_default(&fixture, &issuer.token("admin", &["lamport-system:admin"])).await;
    let read = |permission: &'static str, context: &'static str| {
        let (fixture, token) = (&fixture, issuer.token("somebody", &[permission]));
        async move {
            let bearer = format!("Bearer {token}");
            let metadata = [(CONTEXT_METADATA_KEY, context), ("authorization", bearer.as_str())];
            let mut client = client_with(fixture, 0, &metadata).await;
            match client.read(ReadRequest::default()).await {
                Ok(_) => Code::Ok,
                Err(refusal) => refusal.code(),
            }
        }
    };

    assert_eq!(read("default:read", "default").await, Code::Ok);
    assert_eq!(read("lamport-system:read", "default").await, Code::Ok);
    assert_eq!(read("default:worker", "default").await, Code::PermissionDenied);
    assert_eq!(read("orders:admin", "default").await, Code::PermissionDenied);
    // Whether a context exists is not for everybody to know.
    assert_eq!(read("default:read", "nowhere").await, Code::PermissionDenied);

    // A missing method is told from a missing role.
    let token = issuer.token("somebody", &["default:worker"]);
    let bearer = format!("Bearer {token}");
    let known: (&str, &[u8]) = ("authorization", bearer.as_bytes());
    assert_eq!(
        call(&fixture, "/lamport.v1.Events/MadeUp", &[known]).await,
        Code::Unimplemented
    );
    // Not so in the other protocol, whose answer to what it does not know stays its own.
    assert_eq!(
        call(&fixture, "/lamport.v1x.Events/Read", &[known]).await,
        Code::PermissionDenied
    );
}

#[tokio::test]
async fn a_call_is_counted_under_its_method_and_a_made_up_one_under_none() {
    let fixture = Fixture::start_as("native-metrics", Access::open()).await;
    fixture.context(DEFAULT_CONTEXT).await;
    let mut client = client_with(&fixture, 0, &[]).await;
    read(&mut client, ReadRequest::default()).await;
    client.read(ReadRequest::default()).await.unwrap();
    client
        .read(ReadRequest {
            limit: -1,
            ..ReadRequest::default()
        })
        .await
        .unwrap_err();
    call(&fixture, "/lamport.v1.Events/MadeUp", &[]).await;
    call(&fixture, "/lamport.v1.MadeUp/Read", &[]).await;

    let scraped = reqwest::get(fixture.metrics(0)).await.unwrap().text().await.unwrap();
    let calls = |labels: &[&str]| {
        let sample = scraped.lines().find(|line| {
            line.starts_with("lamport_rpc_server_calls_total{")
                && line.contains("node=\"native-metrics-0\"")
                && labels.iter().all(|label| line.contains(label))
        });
        sample
            .and_then(|line| line.rsplit_once(' '))
            .map(|(_, value)| value.to_owned())
    };
    let read = ["service=\"lamport.v1.Events\"", "method=\"Read\""];
    assert_eq!(calls(&[read[0], read[1], "status=\"OK\""]).as_deref(), Some("2"));
    assert_eq!(
        calls(&[read[0], read[1], "status=\"INVALID_ARGUMENT\""]).as_deref(),
        Some("1")
    );
    assert_eq!(
        calls(&["service=\"\"", "method=\"\"", "status=\"UNIMPLEMENTED\""]).as_deref(),
        Some("2")
    );
    assert!(!scraped.contains("MadeUp"));
}

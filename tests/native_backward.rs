//! Reading newest first, and finding a position, over Lamport's own protocol.

use std::time::Duration;

use lamport_tests as common;

use common::identity::Issuer;
use common::native::{Events, client, client_with, criterion, order_event, order_tag};
use common::{Fixture, drain, next};
use lamport_frontend_native::CONTEXT_METADATA_KEY;
use lamport_frontend_native::proto::append_reply::Outcome;
use lamport_frontend_native::proto::{
    AppendReply, AppendRequest, Condition, Event, FindRequest, Next, ReadReply, ReadRequest, find_request,
};
use prost::Message as _;
use tonic::{Code, Status};

const MIB: usize = 1024 * 1024;

/// How many events [`append_large`] stores.
const LARGE: i64 = 1_500;

async fn append(client: &mut Events, events: Vec<Event>) {
    let request = AppendRequest {
        events,
        ..AppendRequest::default()
    };
    client.append(request).await.unwrap();
}

/// Stores [`LARGE`] events that are far more than a page, and than what is on its way to a
/// client that does not read.
async fn append_large(client: &mut Events) {
    for _ in 0..LARGE / 100 {
        let large = |_| Event {
            payload: vec![7; 32 * 1024],
            ..order_event("Placed", "1")
        };
        append(client, (0..100).map(large).collect()).await;
    }
}

fn backward() -> ReadRequest {
    ReadRequest {
        backward: true,
        ..ReadRequest::default()
    }
}

async fn read(client: &mut Events, request: ReadRequest) -> Vec<ReadReply> {
    drain(&mut client.read(request).await.unwrap().into_inner()).await
}

/// Reads to the end, and returns the positions and `next`, which only the first reply has.
async fn positions(client: &mut Events, request: ReadRequest) -> (Vec<i64>, Option<i64>) {
    let replies = read(client, request).await;
    let (first, others) = replies.split_first().expect("a read has a reply");
    assert!(
        others.iter().all(|reply| reply.next.is_none()),
        "only the first has `next`"
    );
    let events = replies.iter().flat_map(|reply| &reply.events);
    (events.map(|stored| stored.position).collect(), first.next)
}

async fn find(client: &mut Events, of: find_request::Of) -> Result<i64, Status> {
    let found = client.find(FindRequest { of: Some(of) }).await?;
    Ok(found.into_inner().position)
}

async fn delete_context(fixture: &Fixture, context: &str) {
    let deleted = reqwest::Client::new()
        .delete(format!("{}/v1/context/{context}", fixture.http(0)))
        .send()
        .await
        .unwrap();
    assert!(deleted.status().is_success(), "{}", deleted.status());
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "what is asked for and what is read are spelled out"
)]
async fn a_backward_read_returns_the_newest_first_and_says_where_it_began() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;
    // Positions 0 to 5.
    let stored = [
        ("Placed", "1"),
        ("Placed", "2"),
        ("Paid", "1"),
        ("Shipped", "1"),
        ("Paid", "2"),
        ("Shipped", "2"),
    ];
    append(
        &mut client,
        stored.iter().map(|(name, order)| order_event(name, order)).collect(),
    )
    .await;
    let one = || vec![criterion(&[], Some("1"))];

    for (what, request, expected) in [
        ("everything", backward(), (vec![5, 4, 3, 2, 1, 0], 6)),
        (
            "a tag",
            ReadRequest {
                criteria: one(),
                ..backward()
            },
            (vec![3, 2, 0], 6),
        ),
        (
            "either of two criteria",
            ReadRequest {
                criteria: vec![criterion(&["Paid"], None), criterion(&["Shipped"], Some("2"))],
                ..backward()
            },
            (vec![5, 4, 2], 6),
        ),
        (
            "the newest of a tag",
            ReadRequest {
                criteria: one(),
                limit: 1,
                ..backward()
            },
            (vec![3], 6),
        ),
        (
            "the next one, below it",
            ReadRequest {
                criteria: one(),
                limit: 1,
                before: Some(3),
                ..backward()
            },
            (vec![2], 3),
        ),
        (
            "more than there are",
            ReadRequest {
                criteria: one(),
                limit: 4,
                ..backward()
            },
            (vec![3, 2, 0], 6),
        ),
        (
            "down to a position",
            ReadRequest { from: 4, ..backward() },
            (vec![5, 4], 6),
        ),
        // There are two more of the tag below it.
        (
            "a tag down to a position",
            ReadRequest {
                criteria: one(),
                from: 3,
                limit: 3,
                ..backward()
            },
            (vec![3], 6),
        ),
        (
            "a tag between positions",
            ReadRequest {
                criteria: one(),
                from: 1,
                before: Some(3),
                ..backward()
            },
            (vec![2], 3),
        ),
        (
            "below beyond the head",
            ReadRequest {
                before: Some(99),
                from: 4,
                ..backward()
            },
            (vec![5, 4], 6),
        ),
        (
            "nothing that matches",
            ReadRequest {
                criteria: vec![criterion(&["Lost"], None)],
                ..backward()
            },
            (vec![], 6),
        ),
        (
            "down to beyond the head",
            ReadRequest { from: 9, ..backward() },
            (vec![], 6),
        ),
        (
            "nothing at all",
            ReadRequest {
                before: Some(0),
                ..backward()
            },
            (vec![], 0),
        ),
        (
            "down to above the last",
            ReadRequest {
                from: 4,
                before: Some(2),
                ..backward()
            },
            (vec![], 2),
        ),
    ] {
        let (found, next) = positions(&mut client, request).await;
        assert_eq!((found, next), (expected.0, Some(expected.1)), "{what}");
    }

    fixture.context("empty").await;
    let mut empty = client_with(&fixture, 0, &[(CONTEXT_METADATA_KEY, "empty")]).await;
    assert_eq!(positions(&mut empty, backward()).await, (vec![], Some(0)));
    let mut nowhere = client_with(&fixture, 0, &[(CONTEXT_METADATA_KEY, "nowhere")]).await;
    let refusal = nowhere.read(backward()).await.expect_err("there is no such context");
    assert_eq!(refusal.code(), Code::NotFound, "{refusal}");
}

#[tokio::test]
async fn a_long_backward_read_comes_whole_and_in_order() {
    const EVENTS: i64 = 1_100;
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;
    let order = |position: i64| if position % 2 == 0 { "0" } else { "1" };
    append(
        &mut client,
        (0..EVENTS)
            .map(|position| order_event("Placed", order(position)))
            .collect(),
    )
    .await;

    let every: Vec<i64> = (0..EVENTS).rev().collect();
    let even: Vec<i64> = every.iter().copied().filter(|position| position % 2 == 0).collect();
    for tags in [false, true] {
        let all = || ReadRequest { tags, ..backward() };
        let of_one = || ReadRequest {
            criteria: vec![criterion(&[], Some("0"))],
            ..all()
        };
        for stored in read(&mut client, all()).await.iter().flat_map(|reply| &reply.events) {
            let expected = if tags {
                vec![order_tag(order(stored.position))]
            } else {
                Vec::new()
            };
            assert_eq!(stored.event.as_ref().unwrap().tags, expected, "{}", stored.position);
        }
        assert_eq!(positions(&mut client, all()).await, (every.clone(), Some(EVENTS)));
        assert_eq!(positions(&mut client, of_one()).await, (even.clone(), Some(EVENTS)));
        let limited = ReadRequest { limit: 300, ..of_one() };
        assert_eq!(
            positions(&mut client, limited).await,
            (even[..300].to_vec(), Some(EVENTS))
        );
        let bounded = ReadRequest { from: 100, ..all() };
        assert_eq!(
            positions(&mut client, bounded).await,
            (every[..1_000].to_vec(), Some(EVENTS))
        );
    }

    // A page at a time, each from below the last event of the one before.
    let (mut paged, mut before) = (Vec::new(), None);
    // Eleven pages, and one that finds nothing.
    for _ in 0..12 {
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
    assert_eq!(paged, every);
}

#[tokio::test]
async fn a_backward_read_leaves_out_what_is_stored_while_it_goes_on() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;
    append_large(&mut client).await;

    let mut replies = client.read(backward()).await.unwrap().into_inner();
    // The rest is not read before the client takes more.
    let first = next(&mut replies).await;
    assert_eq!(first.next, Some(LARGE));
    append(&mut client, vec![order_event("Paid", "1")]).await;

    let mut found: Vec<i64> = first.events.iter().map(|stored| stored.position).collect();
    for reply in drain(&mut replies).await {
        assert_eq!(reply.next, None);
        assert!(reply.encoded_len() <= MIB, "{} bytes", reply.encoded_len());
        found.extend(reply.events.iter().map(|stored| stored.position));
    }
    assert_eq!(found, (0..LARGE).rev().collect::<Vec<_>>());
}

#[tokio::test]
async fn a_backward_read_misses_no_event_below_its_next_while_others_are_stored() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut writer = client(&fixture, 0, "orders").await;
    let mut reader = client(&fixture, 0, "orders").await;
    append(&mut writer, vec![order_event("Placed", "1")]).await;

    let storing = async {
        for _ in 0..200 {
            append(&mut writer, vec![order_event("Placed", "1")]).await;
        }
    };
    let reading = async {
        let mut head = 0;
        while head < 201 {
            let newest = ReadRequest { limit: 1, ..backward() };
            let (found, next) = positions(&mut reader, newest).await;
            head = next.unwrap();
            assert_eq!(found, [head - 1], "the newest event is the one below `next`");
        }
    };
    let both = async { tokio::join!(storing, reading) };
    tokio::time::timeout(Duration::from_secs(60), both)
        .await
        .expect("the reader sees the last event");
}

#[tokio::test]
async fn an_append_can_be_decided_on_the_newest_event_alone() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;
    let events = ["1", "1", "2"].map(|order| order_event("Placed", order));
    append(&mut client, events.to_vec()).await;
    let of_one = || vec![criterion(&[], Some("1"))];
    let newest = ReadRequest {
        criteria: of_one(),
        limit: 1,
        ..backward()
    };
    let (found, next) = positions(&mut client, newest).await;
    assert_eq!((found, next), (vec![1], Some(3)));

    let decided = AppendRequest {
        events: vec![order_event("Paid", "1")],
        conditions: vec![Condition {
            next: next.unwrap(),
            criteria: of_one(),
        }],
        ..AppendRequest::default()
    };
    let outcome = |reply: AppendReply| reply.outcome.unwrap();
    let stored = client.append(decided.clone()).await.unwrap().into_inner();
    assert!(matches!(outcome(stored), Outcome::Appended(_)));
    let refused = client.append(decided).await.unwrap().into_inner();
    assert!(matches!(outcome(refused), Outcome::Conflict(_)));
}

#[tokio::test]
async fn a_backward_read_whose_context_is_deleted_under_it_fails() {
    let fixture = Fixture::start().await;
    // A context made anew under the name is another one, that has not come as far.
    for made_anew in [false, true] {
        fixture.context("orders").await;
        let mut client = client(&fixture, 0, "orders").await;
        append_large(&mut client).await;
        let mut replies = client.read(backward()).await.unwrap().into_inner();
        next(&mut replies).await;
        delete_context(&fixture, "orders").await;
        if made_anew {
            fixture.context("orders").await;
        }

        let failure = loop {
            match replies.message().await {
                Ok(Some(_)) => {}
                Ok(None) => panic!("the read ended as if it were whole"),
                Err(failure) => break failure,
            }
        };
        assert_eq!(failure.code(), Code::NotFound, "{failure}");
    }
}

#[tokio::test]
async fn a_read_goes_one_way_only() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;

    for request in [
        ReadRequest {
            follow: true,
            ..backward()
        },
        ReadRequest {
            snapshot: Some(b"o-1".to_vec()),
            ..backward()
        },
    ] {
        let refusal = client.read(request.clone()).await.expect_err("the read is refused");
        assert_eq!(refusal.code(), Code::InvalidArgument, "{request:?}: {refusal}");
    }
}

#[tokio::test]
async fn a_position_is_found_by_time_and_at_the_head() {
    use find_request::Of;

    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut events = client(&fixture, 0, "orders").await;
    let head = || Of::Next(Next {});
    assert_eq!(find(&mut events, head()).await.unwrap(), 0);
    assert_eq!(find(&mut events, Of::Time(1_000)).await.unwrap(), 0);

    // An event may say that it happened before one that is stored already.
    let at = |time| Event {
        time,
        ..order_event("Placed", "1")
    };
    append(&mut events, vec![at(1_000), at(3_000), at(2_000), at(5_000)]).await;

    assert_eq!(find(&mut events, head()).await.unwrap(), 4);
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
        let found = find(&mut events, Of::Time(time)).await.unwrap();
        assert_eq!(found, expected, "{time}");
    }

    let refusal = events.find(FindRequest::default()).await.unwrap_err();
    assert_eq!(refusal.code(), Code::InvalidArgument, "{refusal}");
    let mut nowhere = client(&fixture, 0, "nowhere").await;
    for of in [head(), Of::Time(0)] {
        let refusal = find(&mut nowhere, of).await.unwrap_err();
        assert_eq!(refusal.code(), Code::NotFound, "{refusal}");
    }
}

#[tokio::test]
async fn finding_a_position_needs_the_role_to_read() {
    let issuer = Issuer::new();
    let fixture = Fixture::start_with(issuer.access().await).await;
    let find = |permission: &'static str| {
        let (fixture, token) = (&fixture, issuer.token("somebody", &[permission]));
        async move {
            let bearer = format!("Bearer {token}");
            let mut client = client_with(fixture, 0, &[("authorization", &bearer)]).await;
            let of = find_request::Of::Next(Next {});
            find(&mut client, of).await.map_err(|refusal| refusal.code())
        }
    };
    // It got as far as there being no such context.
    assert_eq!(find("default:read").await, Err(Code::NotFound));
    assert_eq!(find("default:worker").await, Err(Code::PermissionDenied));
    assert_eq!(find("orders:read").await, Err(Code::PermissionDenied));
}

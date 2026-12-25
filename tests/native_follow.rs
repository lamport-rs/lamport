//! Following events over Lamport's own protocol: reads that go on past the head.

use lamport_tests as common;

use common::native::{Events, client, criterion, order_event};
use common::{EVENTUALLY, Fixture, assert_quiet, next};
use lamport_frontend_native::proto::{AppendRequest, Event, ReadReply, ReadRequest};
use tokio_stream::StreamExt as _;
use tonic::{Code, Status, Streaming};

async fn append(client: &mut Events, events: Vec<Event>) {
    let request = AppendRequest {
        events,
        ..AppendRequest::default()
    };
    client.append(request).await.unwrap();
}

fn following(from: i64) -> ReadRequest {
    ReadRequest {
        from,
        follow: true,
        ..ReadRequest::default()
    }
}

async fn follow(client: &mut Events, request: ReadRequest) -> Streaming<ReadReply> {
    // The answer does not wait for an event.
    let answered = tokio::time::timeout(EVENTUALLY, client.read(request)).await;
    answered.expect("it is answered at once").unwrap().into_inner()
}

/// The positions of the events of `reply`, and how far its reader has come.
fn shown(reply: &ReadReply) -> (Vec<i64>, Option<i64>) {
    (reply.events.iter().map(|event| event.position).collect(), reply.next)
}

/// Waits for `replies` to fail.
async fn failure(replies: &mut Streaming<ReadReply>) -> Status {
    let ended = async {
        loop {
            match replies.next().await {
                Some(Ok(_)) => {}
                Some(Err(failure)) => return failure,
                None => panic!("it ended as if there were no more"),
            }
        }
    };
    tokio::time::timeout(EVENTUALLY, ended).await.expect("it ends in time")
}

#[tokio::test]
async fn a_follower_gets_what_is_stored_and_then_what_is_stored_since() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;
    append(
        &mut client,
        vec![
            order_event("Placed", "1"),
            order_event("Placed", "2"),
            order_event("Paid", "1"),
        ],
    )
    .await;

    let mut all = follow(&mut client, following(1)).await;
    let mut paid = follow(
        &mut client,
        ReadRequest {
            criteria: vec![criterion(&["Paid"], Some("1"))],
            tags: true,
            ..following(0)
        },
    )
    .await;
    // From the head, there is only the head to tell.
    let mut from_head = follow(&mut client, following(3)).await;
    assert_eq!(shown(&next(&mut all).await), (vec![1, 2], Some(3)));
    let reply = next(&mut paid).await;
    assert_eq!(shown(&reply), (vec![2], Some(3)));
    assert_eq!(reply.events[0].event, Some(order_event("Paid", "1")));
    assert_eq!(shown(&next(&mut from_head).await), (vec![], Some(3)));
    assert_quiet(&mut all).await;

    append(&mut client, vec![order_event("Placed", "3")]).await;
    assert_eq!(shown(&next(&mut all).await), (vec![3], Some(4)));
    assert_eq!(shown(&next(&mut from_head).await), (vec![3], Some(4)));
    // Nothing for this one, but it knows how far it is.
    assert_eq!(shown(&next(&mut paid).await), (vec![], Some(4)));

    append(&mut client, vec![order_event("Paid", "1")]).await;
    let reply = next(&mut paid).await;
    assert_eq!(shown(&reply), (vec![4], Some(5)));
    assert_eq!(reply.events[0].event, Some(order_event("Paid", "1")));
}

#[tokio::test]
async fn a_follower_that_catches_up_while_events_are_stored_gets_each_once_and_in_order() {
    let mut fixture = Fixture::start().await;
    fixture.context("orders").await;
    if !common::embedded() {
        fixture.add_server().await;
    }
    let mut writer = client(&fixture, 0, "orders").await;
    // The last node may not be the one that writes.
    let mut reader = client(&fixture, usize::from(!common::embedded()), "orders").await;
    for _ in 0..3 {
        append(&mut writer, vec![order_event("Placed", "1"); 300]).await;
    }

    let mut replies = follow(&mut reader, following(0)).await;
    let writing = tokio::spawn(async move {
        for _ in 0..200 {
            append(&mut writer, vec![order_event("Placed", "1"), order_event("Paid", "1")]).await;
        }
    });
    let mut seen = 0;
    while seen < 1_300 {
        let reply = next(&mut replies).await;
        for event in &reply.events {
            assert_eq!(event.position, seen);
            seen += 1;
        }
        if let Some(next) = reply.next {
            assert_eq!(next, seen, "all events up to there match");
        }
    }
    writing.await.unwrap();
    assert_quiet(&mut replies).await;
}

#[tokio::test]
async fn followers_that_start_while_events_are_stored_miss_none() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut writer = client(&fixture, 0, "orders").await;
    let mut reader = client(&fixture, 0, "orders").await;

    let writing = tokio::spawn(async move {
        for _ in 0..150 {
            append(&mut writer, vec![order_event("Placed", "1")]).await;
        }
    });
    let mut followers = Vec::new();
    while !writing.is_finished() && followers.len() < 30 {
        followers.push(follow(&mut reader, following(0)).await);
    }
    writing.await.unwrap();

    assert!(followers.len() > 1, "they start while events are stored");
    // Nothing is stored any more that would wake one that slept too early.
    for (number, follower) in followers.iter_mut().enumerate() {
        let mut seen = Some(0);
        while seen != Some(150) {
            let reply = tokio::time::timeout(EVENTUALLY, follower.next()).await;
            let reply = reply.unwrap_or_else(|_| panic!("follower {number} sleeps at {seen:?}"));
            seen = reply.unwrap().unwrap().next;
        }
    }
}

#[tokio::test]
async fn every_reply_says_where_to_follow_from_after_a_break() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;
    let large = Event {
        payload: vec![7; 700 * 1024],
        ..order_event("Placed", "1")
    };
    append(
        &mut client,
        vec![large.clone(), order_event("Paid", "1"), large.clone(), large],
    )
    .await;

    let mut replies = follow(&mut client, following(0)).await;
    // No two of the large ones fit in a reply.
    assert_eq!(shown(&next(&mut replies).await), (vec![0, 1], Some(2)));
    assert_eq!(shown(&next(&mut replies).await), (vec![2], Some(3)));
    assert_eq!(shown(&next(&mut replies).await), (vec![3], Some(4)));
}

#[tokio::test]
async fn nobody_follows_from_beyond_the_head_or_to_an_end() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut events = client(&fixture, 0, "orders").await;
    append(&mut events, vec![order_event("Placed", "1")]).await;

    for (request, expected) in [
        // It would wait without a word, for what another context may have held.
        (following(2), Code::OutOfRange),
        (following(-1), Code::InvalidArgument),
        (
            ReadRequest {
                before: Some(5),
                ..following(0)
            },
            Code::InvalidArgument,
        ),
        (
            ReadRequest {
                limit: 5,
                ..following(0)
            },
            Code::InvalidArgument,
        ),
    ] {
        let refusal = events.read(request.clone()).await.expect_err("it is refused");
        assert_eq!(refusal.code(), expected, "{request:?}: {refusal}");
    }
    let mut nowhere = client(&fixture, 0, "nowhere").await;
    let refusal = nowhere.read(following(0)).await.expect_err("there is no such context");
    assert_eq!(refusal.code(), Code::NotFound, "{refusal}");
}

#[tokio::test]
async fn a_follower_hears_that_its_context_is_deleted() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;
    append(&mut client, vec![order_event("Placed", "1")]).await;
    let mut replies = follow(&mut client, following(0)).await;
    assert_eq!(shown(&next(&mut replies).await), (vec![0], Some(1)));

    let deleted = reqwest::Client::new()
        .delete(format!("{}/v1/context/orders", fixture.http(0)))
        .send()
        .await
        .unwrap();
    assert!(deleted.status().is_success(), "{}", deleted.status());

    let failure = failure(&mut replies).await;
    assert_eq!(failure.code(), Code::NotFound, "{failure}");
}

#[tokio::test]
async fn a_follower_does_not_go_on_into_another_context_of_the_same_name() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = client(&fixture, 0, "orders").await;
    // More than what is on its way to a client that does not read.
    let large = Event {
        payload: vec![7; 32 * 1024],
        ..order_event("Placed", "1")
    };
    for _ in 0..5 {
        append(&mut client, vec![large.clone(); 300]).await;
    }
    let mut replies = follow(&mut client, following(0)).await;
    next(&mut replies).await;

    let deleted = reqwest::Client::new()
        .delete(format!("{}/v1/context/orders", fixture.http(0)))
        .send()
        .await
        .unwrap();
    assert!(deleted.status().is_success(), "{}", deleted.status());
    fixture.context("orders").await;
    append(&mut client, vec![order_event("Another", "1"); 3_000]).await;

    let failure = loop {
        match tokio::time::timeout(EVENTUALLY, replies.next()).await.unwrap() {
            Some(Ok(reply)) => {
                let another = reply.events.iter().filter_map(|stored| stored.event.as_ref());
                assert_eq!(another.filter(|event| event.name == "Another").count(), 0);
            }
            Some(Err(failure)) => break failure,
            None => panic!("it ended as if there were no more"),
        }
    };
    assert_eq!(failure.code(), Code::NotFound, "{failure}");
}

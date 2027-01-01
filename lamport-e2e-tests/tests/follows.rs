//! Following events: those that are stored, and then each new one.

mod support;

use std::time::Duration;

use lamport_frontend::proto::commands::answer::Outcome as Answered;
use lamport_frontend::proto::events::{AppendRequest, Criterion, Event, FollowRequest};
use lamport_server::EventLimits;
use lamport_testing::{Postgres, Relay};
use support::contexts::Contexts;
use support::events::{
    Events, Follower, Storage, append, appending, criterion, event, events, following, identified, on_both_databases,
    postgres_on, store,
};
use support::{
    Handler, Node, answer, command, done, in_context, in_default, outcome, reason, send, slow_channel, soon,
};
use tonic::{Code, Request};

on_both_databases!(
    a_follower_receives_the_stored_events_and_then_each_new_one,
    a_follower_that_catches_up_while_events_are_stored_receives_each_once_and_in_order,
    followers_that_start_while_events_are_stored_miss_none,
    every_response_says_where_to_continue,
    a_follower_hears_nothing_of_an_append_that_stores_nothing,
    what_cannot_be_followed_is_rejected,
    a_follower_ends_when_its_context_is_deleted,
    a_follower_does_not_continue_in_a_new_context_of_the_same_name,
);

fn refused(code: Code, reason: &str) -> (Code, String) {
    (code, reason.to_owned())
}

async fn a_follower_receives_the_stored_events_and_then_each_new_one(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    let stored = [("Placed", "1"), ("Placed", "2"), ("Paid", "1")];
    store(&mut client, stored.map(|(name, order)| event(name, order)).to_vec()).await;

    let mut all = Follower::start(&mut client, following(1)).await;
    let by_criteria = FollowRequest {
        criteria: vec![criterion(&["Paid"], Some("1"))],
        tags: true,
        ..following(0)
    };
    let mut paid = Follower::start(&mut client, by_criteria).await;
    let mut from_head = Follower::start(&mut client, following(3)).await;
    assert_eq!(all.positions().await, (vec![1, 2], 3));
    let response = paid.next().await.unwrap();
    assert_eq!((response.events[0].position, response.next), (2, 3));
    assert_eq!(response.events[0].event, Some(event("Paid", "1")));
    assert_eq!(from_head.positions().await, (vec![], 3));
    all.hears_nothing().await;

    store(&mut client, vec![event("Placed", "3")]).await;
    let response = all.next().await.unwrap();
    assert_eq!((response.events[0].position, response.next), (3, 4));
    let without_tags = Event {
        tags: Vec::new(),
        ..event("Placed", "3")
    };
    assert_eq!(response.events[0].event, Some(without_tags));
    assert_eq!(from_head.positions().await, (vec![3], 4));
    // Nothing that matches, but the client can continue later on.
    assert_eq!(paid.positions().await, (vec![], 4));

    store(&mut client, vec![event("Paid", "1")]).await;
    assert_eq!(paid.positions().await, (vec![4], 5));
}

async fn a_follower_that_catches_up_while_events_are_stored_receives_each_once_and_in_order(storage: Storage) {
    let node = storage.node().await;
    let (mut writer, mut reader) = (events(&node).await, events(&node).await);
    store(&mut writer, vec![event("Placed", "1"); 900]).await;

    let mut follower = Follower::start(&mut reader, following(0)).await;
    let writing = tokio::spawn(async move {
        for _ in 0..200 {
            store(&mut writer, vec![event("Placed", "1"), event("Paid", "1")]).await;
        }
    });
    let mut seen = 0;
    while seen < 1_300 {
        let (positions, next) = follower.positions().await;
        for position in positions {
            assert_eq!(position, seen);
            seen += 1;
        }
        assert_eq!(next, seen);
    }
    writing.await.unwrap();
    follower.hears_nothing().await;
}

async fn followers_that_start_while_events_are_stored_miss_none(storage: Storage) {
    let node = storage.node().await;
    let (mut writer, mut reader) = (events(&node).await, events(&node).await);
    let writing = tokio::spawn(async move {
        for _ in 0..150 {
            store(&mut writer, vec![event("Placed", "1")]).await;
        }
    });
    let mut followers = Vec::new();
    while !writing.is_finished() && followers.len() < 30 {
        followers.push(Follower::start(&mut reader, following(0)).await);
    }
    writing.await.unwrap();

    assert!(followers.len() > 1, "they start while events are stored");
    // No further append would wake one that missed the last.
    for follower in &mut followers {
        while follower.next().await.unwrap().next != 150 {}
    }
}

async fn every_response_says_where_to_continue(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    let large = Event {
        payload: vec![7; 700 * 1024],
        ..identified("large")
    };
    store(
        &mut client,
        vec![large.clone(), event("Paid", "1"), large.clone(), large],
    )
    .await;

    // No two of the large ones fit in a response.
    let mut follower = Follower::start(&mut client, following(0)).await;
    assert_eq!(follower.positions().await, (vec![0, 1], 2));
    assert_eq!(follower.positions().await, (vec![2], 3));
    assert_eq!(follower.positions().await, (vec![3], 4));

    let mut broken = Follower::start(&mut client, following(0)).await;
    let (_, next) = broken.positions().await;
    drop(broken);
    store(&mut client, vec![event("Paid", "2")]).await;
    let mut follower = Follower::start(&mut client, following(next)).await;
    let mut received = Vec::new();
    while received.len() < 3 {
        received.extend(follower.positions().await.0);
    }
    assert_eq!(received, [2, 3, 4]);
}

async fn a_follower_hears_nothing_of_an_append_that_stores_nothing(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    let once = AppendRequest {
        write_id: "once".to_owned(),
        ..appending(vec![event("Placed", "1")], None)
    };
    append(&mut client, once.clone()).await.unwrap();
    let mut follower = Follower::start(&mut client, following(0)).await;
    assert_eq!(follower.positions().await, (vec![0], 1));
    append(&mut client, once).await.unwrap();
    append(&mut client, appending(Vec::new(), None)).await.unwrap();
    follower.hears_nothing().await;
}

async fn what_cannot_be_followed_is_rejected(storage: Storage) {
    let limits = EventLimits {
        criteria_terms: 3,
        ..EventLimits::default()
    };
    let node = storage.node_with(|config| config.events = limits).await;
    let mut client = events(&node).await;
    store(&mut client, vec![event("Placed", "1")]).await;
    let by = |criteria| FollowRequest {
        criteria,
        ..following(0)
    };
    let terms = || vec![criterion(&["a"], Some("1")), Criterion::default()];
    Follower::start(&mut client, by(terms())).await.next().await.unwrap();
    let invalid = || refused(Code::InvalidArgument, "REQUEST_INVALID");
    for (request, expected) in [
        (following(2), refused(Code::OutOfRange, "POSITION_BEYOND_HEAD")),
        (following(-1), invalid()),
        (by(vec![criterion(&["a\0b"], None)]), invalid()),
        (
            by([terms(), vec![Criterion::default()]].concat()),
            refused(Code::ResourceExhausted, "REQUEST_TOO_LARGE"),
        ),
    ] {
        let status = client.follow(request.clone()).await.unwrap_err();
        assert_eq!(reason(&status), expected, "{request:?}");
    }
    let nowhere = in_context("nowhere", Request::new(following(0)));
    let status = client.follow(nowhere).await.unwrap_err();
    assert_eq!(reason(&status), refused(Code::NotFound, "CONTEXT_MISSING"));
}

async fn a_follower_ends_when_its_context_is_deleted(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    store(&mut client, vec![event("Placed", "1")]).await;
    let mut follower = Follower::start(&mut client, following(0)).await;
    assert_eq!(follower.positions().await, (vec![0], 1));

    assert!(Contexts::of(&node).await.delete("default").await.unwrap());
    let ended = follower.failure().await;
    assert_eq!(reason(&ended), refused(Code::NotFound, "CONTEXT_MISSING"));
}

async fn a_follower_does_not_continue_in_a_new_context_of_the_same_name(storage: Storage) {
    let node = storage.node().await;
    let mut client = events(&node).await;
    // More than is on its way to a client that doesn't read.
    let large = Event {
        payload: vec![7; 32 * 1024],
        ..identified("large")
    };
    for _ in 0..6 {
        store(&mut client, vec![large.clone(); 100]).await;
    }
    let mut slow = Events::new(in_default(slow_channel(&node).await));
    let mut old = Follower::start(&mut slow, following(0)).await;
    old.next().await.unwrap();

    let mut contexts = Contexts::of(&node).await;
    assert!(contexts.delete("default").await.unwrap());
    contexts.create("default").await.unwrap();
    // At once, because the deletion can still be on its way to the followers.
    let mut new = Follower::start(&mut client, following(0)).await;
    store(&mut client, vec![identified("new"); 1_000]).await;

    let ended = loop {
        match old.next().await {
            Ok(response) => {
                let events = response.events.iter().filter_map(|stored| stored.event.as_ref());
                assert!(events.into_iter().all(|event| event.identifier == "large"));
            }
            Err(status) => break status,
        }
    };
    assert_eq!(reason(&ended), refused(Code::NotFound, "CONTEXT_MISSING"));
    while new.next().await.unwrap().next != 1_000 {}
}

/// Handlers can store the last events of what they run, and followers receive them.
#[tokio::test]
async fn a_server_that_stops_ends_its_followers_after_the_running_calls() {
    let node = Node::start().await;
    let mut client = events(&node).await;
    let commands = node.client().await;
    let mut handler = Handler::connect(&commands, "one", "name", 1).await;
    let sent = send(&commands, command("c-1", "name"));
    let (delivery, _) = handler.received().await;
    let mut follower = Follower::start(&mut client, following(0)).await;
    assert_eq!(follower.positions().await, (vec![], 0));

    let ended = node.stop();
    follower.hears_nothing().await;
    store(&mut client, vec![event("Placed", "1")]).await;
    assert_eq!(follower.positions().await, (vec![0], 1));
    handler.say(answer(delivery, Answered::Done(done("")))).await;
    outcome(sent).await.unwrap();
    let failure = follower.failure().await;
    assert_eq!(reason(&failure), refused(Code::Unavailable, "NODE_STOPPING"));
    soon(ended).await.unwrap().unwrap();
}

#[tokio::test]
async fn postgres_a_follower_without_new_events_stays_while_the_database_is_away() {
    let postgres = Postgres::start().await;
    let mut relay = Relay::start(postgres.port()).await;
    let node = Node::with(|config| config.database = postgres_on(relay.port())).await;
    let mut client = events(&node).await;
    let mut follower = Follower::start(&mut client, following(0)).await;
    assert_eq!(follower.positions().await, (vec![], 0));
    // The node's first subscription to changes wakes it once more. A read that loses its connection would end it.
    follower.hears_nothing().await;

    relay.refuse().await;
    relay.close();
    // Longer than the time between two attempts to subscribe.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    relay.admit().await;
    store(&mut client, vec![event("Placed", "1")]).await;
    assert_eq!(follower.positions().await, (vec![0], 1));
}

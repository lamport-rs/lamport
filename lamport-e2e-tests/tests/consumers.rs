//! Consuming subscriptions: what a consumer receives, and how segments move between consumers.

mod support;

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use lamport_frontend::proto::events::{Event, StoredEvent};
use lamport_frontend::proto::subscriptions::consume_request::Kind as Sent;
use lamport_frontend::proto::subscriptions::consume_response::Kind;
use lamport_frontend::proto::subscriptions::ended::Reason;
use lamport_frontend::proto::subscriptions::{
    ChangeRequest, CreateRequest, Delivery, Ended, Granted, Open, Subscription, change_response, closed,
};
use lamport_testing::{Postgres, Relay};
use sqlx::Executor as _;
use support::contexts::Contexts;
use support::events::{
    Storage, connection, criterion, event, events, identified, on_both_databases, postgres_on, store, tag,
};
use support::subscriptions::{
    Consumer, Subscriptions, any, becomes, change, confirm, consumers, create, everything, failed, listed, nexts,
    opening, pause, placed, release, remove, reset, resume, slow_subscriptions, subscriptions,
};
use support::{Node, in_context, reason, soon};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};
use tonic::{Code, Request};

/// How long a revoked segment waits for its consumer, and how long a client can leave something unread.
const LIMIT: Duration = Duration::from_secs(30);

const KIB: usize = 1024;

on_both_databases!(
    a_consumer_receives_the_selected_events_within_its_window,
    events_have_their_tags_if_asked_for_and_each_order_stays_in_one_segment,
    a_subscription_continues_where_the_last_consumer_confirmed,
    a_segment_moves_once_its_consumer_is_done,
    a_revoked_segment_waits_30_seconds_for_its_consumer,
    a_reset_starts_the_segments_again_and_earlier_confirmations_do_not_count,
    another_number_of_segments_waits_for_all_events_that_consumers_have,
    a_paused_subscription_delivers_nothing_and_continues_without_a_gap,
    a_paused_subscription_can_be_reset_changed_and_deleted,
    consumers_follow_what_a_cancelled_call_has_stored,
    a_change_reaches_every_consumer_before_an_event_is_skipped,
    a_change_moves_segments_without_events_at_once,
    a_consumer_is_told_that_its_subscription_was_deleted,
    a_stream_opens_one_subscription_that_exists,
    an_invalid_message_ends_the_stream,
    a_confirmation_counts_although_the_stream_breaks_after_it,
    a_failure_is_listed_until_the_next_confirmation,
    a_position_moves_past_events_that_are_not_selected,
    an_event_with_two_values_of_a_tag_reaches_the_subscription_of_each,
    large_events_are_divided_into_messages_that_clients_accept,
    a_window_has_a_limit,
    a_client_that_reads_nothing_loses_its_segments_after_30_seconds,
    confirmations_count_while_the_client_reads_nothing,
    consumers_continue_after_the_node_needed_the_memory_of_their_events,
    no_event_is_skipped_or_out_of_order_while_consumers_come_and_go,
    a_node_that_stops_lets_consumers_finish,
);

const INVALID: (Code, &str) = (Code::InvalidArgument, "REQUEST_INVALID");
const TOO_LARGE: (Code, &str) = (Code::ResourceExhausted, "REQUEST_TOO_LARGE");
const LEFT_UNREAD: (Code, &str) = (Code::ResourceExhausted, "LEFT_UNREAD");
const STOPPING: (Code, &str) = (Code::Unavailable, "NODE_STOPPING");
const CONTEXT_MISSING: (Code, &str) = (Code::NotFound, "CONTEXT_MISSING");

fn is(failure: &(Code, String), expected: (Code, &str)) {
    assert_eq!((failure.0, failure.1.as_str()), expected);
}

async fn started(storage: &Storage) -> (Node, Subscriptions) {
    let node = storage.node().await;
    let client = subscriptions(&node).await;
    (node, client)
}

/// Creates a subscription to every event from the first one on, in one sequence.
async fn to_everything(client: &mut Subscriptions, name: &str) -> Subscription {
    let request = CreateRequest {
        criteria: None,
        order: Some(everything()),
        segments: 1,
        ..placed(name)
    };
    create(client, request).await.unwrap().1
}

/// Creates a subscription to every event from the first one on, in the sequence of each order.
async fn by_order(client: &mut Subscriptions, name: &str, segments: i32) -> Subscription {
    let request = CreateRequest {
        criteria: None,
        segments,
        ..placed(name)
    };
    create(client, request).await.unwrap().1
}

/// Stores one event with the name `name` for each of `orders`.
async fn append(node: &Node, name: &str, orders: impl IntoIterator<Item = usize>) {
    let stored = orders.into_iter().map(|order| event(name, &order.to_string()));
    store(&mut events(node).await, stored.collect()).await;
}

/// The positions of the next `count` events, by grant.
async fn received(consumer: &mut Consumer, count: usize) -> BTreeMap<i64, Vec<i64>> {
    let mut received: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    while received.values().map(Vec::len).sum::<usize>() < count {
        match consumer.told().await {
            Kind::Delivery(delivery) => {
                let positions = delivery.events.iter().map(|event| event.position);
                received.entry(delivery.grant).or_default().extend(positions);
            }
            other => panic!("not events: {other:?}"),
        }
    }
    received
}

fn segments_of(subscription: &Subscription, segments: i32) -> ChangeRequest {
    ChangeRequest {
        name: subscription.name.clone(),
        version: subscription.version.clone(),
        criteria: None,
        segments: Some(segments),
    }
}

fn names_of(subscription: &Subscription, names: &[&str]) -> ChangeRequest {
    ChangeRequest {
        name: subscription.name.clone(),
        version: subscription.version.clone(),
        criteria: Some(any(&[criterion(names, None)])),
        segments: None,
    }
}

/// Checks that almost all of the 30 seconds are left.
fn nearly_all(left: Duration) {
    assert!(left <= LIMIT && left + Duration::from_secs(5) > LIMIT, "{left:?}");
}

async fn a_consumer_receives_the_selected_events_within_its_window(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    append(&node, "Placed", [1, 2]).await;
    append(&node, "Paid", [1]).await;
    append(&node, "Placed", [3, 4]).await;
    let request = CreateRequest {
        order: Some(everything()),
        segments: 1,
        ..placed("mails")
    };
    let (_, mails) = create(&mut client, request).await.unwrap();

    let mut consumer = Consumer::open(&client, &mails, "mailer", 3).await;
    let granted = consumer.granted().await;
    assert_eq!((granted.grant, granted.segment, granted.next), (1, 0, 0));
    assert_ne!(granted.source, "");
    let without_tags = |order| Event {
        tags: Vec::new(),
        ..event("Placed", order)
    };
    let received = consumer.received(1, 3).await;
    let received: Vec<_> = received
        .into_iter()
        .map(|one| (one.position, one.event.unwrap()))
        .collect();
    assert_eq!(
        received,
        [(0, without_tags("1")), (1, without_tags("2")), (3, without_tags("3"))]
    );
    consumer.hears_nothing().await;

    // Room for one, and then for more than there is.
    assert_eq!(consumer.confirmed(1, 1).await, 1);
    assert_eq!(consumer.positions(1, 1).await, [4]);
    assert_eq!(consumer.confirmed(1, 5).await, 5);
    append(&node, "Placed", [5]).await;
    assert_eq!(consumer.positions(1, 1).await, [5]);

    // The answer to a repeated or earlier confirmation is what is stored.
    assert_eq!(consumer.confirmed(1, 2).await, 5);
    let listed = listed(&mut client, "mails").await;
    assert_eq!((nexts(&listed), consumers(&listed)), (vec![5], vec!["mailer"]));
}

async fn events_have_their_tags_if_asked_for_and_each_order_stays_in_one_segment(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    let mails = by_order(&mut client, "mails", 4).await;
    let mut stored: Vec<Event> = (0..20).map(|index| event("Placed", &(index % 8).to_string())).collect();
    // The first of two values decides, and events without the tag belong together.
    stored[8].tags.push(tag("order", "99"));
    stored[11].tags.clear();
    stored[13].tags.clear();
    store(&mut events(&node).await, stored.clone()).await;

    let open = Open {
        tags: true,
        ..opening(&mails, "mailer", 100)
    };
    let mut consumer = Consumer::opened(&client, open).await;
    for segment in 0..4 {
        let granted = consumer.granted().await;
        assert_eq!((granted.grant, granted.segment), (i64::from(segment) + 1, segment));
    }
    let mut received: Vec<(i64, StoredEvent)> = Vec::new();
    while received.len() < stored.len() {
        match consumer.told().await {
            Kind::Delivery(delivery) => {
                received.extend(delivery.events.into_iter().map(|event| (delivery.grant, event)));
            }
            other => panic!("not events: {other:?}"),
        }
    }
    let mut grants = HashMap::new();
    let mut last = HashMap::new();
    for (grant, StoredEvent { position, event }) in received {
        let event = event.unwrap();
        assert_eq!(event, stored[usize::try_from(position).unwrap()]);
        let order = event.tags.first().map(|tag| tag.value.clone());
        assert_eq!(*grants.entry(order).or_insert(grant), grant);
        assert!(
            last.insert(grant, position) < Some(position),
            "in order within a segment"
        );
    }
    assert!(last.len() > 1, "the orders are divided");
}

async fn a_subscription_continues_where_the_last_consumer_confirmed(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    append(&node, "Placed", 0..4).await;
    let mails = to_everything(&mut client, "mails").await;
    let mut first = Consumer::open(&client, &mails, "first", 10).await;
    let granted = first.granted().await;
    assert_eq!(first.positions(1, 4).await, [0, 1, 2, 3]);
    assert_eq!(first.confirmed(1, 2).await, 2);
    // Without the end of its side, as after a crash.
    drop(first);

    let mut second = Consumer::open(&client, &mails, "second", 10).await;
    let again = second.granted().await;
    assert_eq!((again.next, &again.source), (2, &granted.source));
    assert_eq!(second.positions(1, 2).await, [2, 3]);

    // What a consumer sent before the end of its side is stored and answered.
    second.say(confirm(1, 3)).await;
    second.leave();
    assert_eq!(second.answered(1).await, 3);
    second.end().await.unwrap();
    assert_eq!(consumers(&listed(&mut client, "mails").await), [""]);
    let mut third = Consumer::open(&client, &mails, "third", 10).await;
    assert_eq!(third.granted().await.next, 3);
    assert_eq!(third.positions(1, 1).await, [3]);
}

async fn a_segment_moves_once_its_consumer_is_done(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    append(&node, "Placed", 0..40).await;
    let mails = by_order(&mut client, "mails", 2).await;
    let mut first = Consumer::open(&client, &mails, "first", 100).await;
    for segment in 0..2 {
        assert_eq!(first.granted().await.segment, segment);
    }
    let of_second = received(&mut first, 40).await.remove(&2).unwrap();

    let mut second = Consumer::open(&client, &mails, "second", 100).await;
    let (grant, reason, left) = first.revoking().await;
    assert_eq!((grant, reason), (2, Reason::Moved));
    nearly_all(left);
    second.hears_nothing().await;
    // The first one receives no more of them for the second segment.
    append(&node, "Placed", 0..40).await;

    // It finishes two events, and gives the segment back at once.
    let next = of_second[1] + 1;
    first.say(confirm(2, next)).await;
    first.say(release(2)).await;
    let mut answers = Vec::new();
    while answers.len() < 2 {
        match first.told().await {
            Kind::Delivery(delivery) => assert_eq!(delivery.grant, 1),
            other => answers.push(other),
        }
    }
    assert!(matches!(&answers[0], Kind::Confirmed(confirmed) if (confirmed.grant, confirmed.next) == (2, next)));
    assert!(matches!(&answers[1], Kind::Ended(ended) if (ended.grant, ended.reason()) == (2, Reason::Moved)));

    let granted = second.granted().await;
    assert_eq!((granted.grant, granted.segment, granted.next), (1, 1, next));
    let left = of_second.len() - 2;
    let taken = second.positions(1, left + of_second.len()).await;
    assert_eq!(taken[..left], of_second[2..]);

    // Messages for a grant that has ended are late, and not invalid.
    first.say(confirm(2, 40)).await;
    first.say(release(2)).await;
    assert_eq!(second.confirmed(1, next + 1).await, next + 1);
    let listed = listed(&mut client, "mails").await;
    assert_eq!(
        (nexts(&listed)[1], consumers(&listed)),
        (next + 1, vec!["first", "second"])
    );
}

async fn a_revoked_segment_waits_30_seconds_for_its_consumer(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    append(&node, "Placed", 0..20).await;
    let moved = by_order(&mut client, "moved", 2).await;
    let kept = to_everything(&mut client, "kept").await;
    let paused = to_everything(&mut client, "paused").await;
    let mut slow = Consumer::open(&client, &kept, "slow", 1).await;
    slow.granted().await;
    slow.received(1, 1).await;
    let mut silent = Consumer::open(&client, &paused, "silent", 1).await;
    silent.granted().await;
    silent.received(1, 1).await;
    let mut stuck = Consumer::open(&client, &moved, "stuck", 100).await;
    stuck.granted().await;
    stuck.granted().await;
    received(&mut stuck, 20).await;

    let mut waiting = Consumer::open(&client, &moved, "waiting", 1).await;
    assert_eq!(stuck.revoking().await.0, 2);
    let since = Instant::now();
    pause(&mut client, "paused").await.unwrap();
    assert_eq!(silent.revoking().await.1, Reason::Paused);
    tokio::time::sleep(LIMIT.saturating_sub(Duration::from_secs(1))).await;
    stuck.hears_nothing().await;
    assert_eq!(stuck.ended().await, (2, Reason::Moved));
    let waited = since.elapsed();
    assert!(waited + Duration::from_millis(500) > LIMIT, "{waited:?}");
    let granted = waiting.granted().await;
    assert_eq!((granted.segment, granted.next), (1, 0));
    assert_eq!(silent.ended().await, (1, Reason::Paused));
    assert_eq!(consumers(&listed(&mut client, "paused").await), [""]);

    // Confirmations after that are ignored.
    stuck.say(confirm(2, 1)).await;
    stuck.say(release(2)).await;
    stuck.confirmed(1, 1).await;
    assert_eq!(nexts(&listed(&mut client, "moved").await)[1], 0);

    // Without another consumer, a handler has any time.
    assert_eq!(slow.confirmed(1, 1).await, 1);
}

async fn a_reset_starts_the_segments_again_and_earlier_confirmations_do_not_count(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    append(&node, "Placed", 0..3).await;
    let mails = to_everything(&mut client, "mails").await;
    let mut consumer = Consumer::open(&client, &mails, "mailer", 10).await;
    let before = consumer.granted().await;
    consumer.received(1, 3).await;
    assert_eq!(consumer.confirmed(1, 2).await, 2);

    assert!(reset(&mut client, "mails", 1).await.unwrap());
    let (grant, reason, left) = consumer.revoking().await;
    assert_eq!((grant, reason), (1, Reason::Restarted));
    nearly_all(left);
    consumer.say(confirm(1, 3)).await;
    assert_eq!(consumer.ended().await, (1, Reason::Restarted), "without an answer");
    let after = consumer.granted().await;
    assert_eq!((after.grant, after.next), (2, 1));
    assert_ne!(after.source, before.source);
    assert_eq!(consumer.positions(2, 2).await, [1, 2]);
    assert_eq!(consumer.confirmed(2, 3).await, 3);

    // There is nothing to wait for without an unconfirmed event.
    assert!(reset(&mut client, "mails", 1).await.unwrap());
    assert_eq!(consumer.ended().await, (2, Reason::Restarted));
    assert_eq!(consumer.granted().await.next, 1);
    assert_eq!(consumer.positions(3, 2).await, [1, 2]);

    // A consumer that confirms while the reset is made can't undo it.
    for _ in 0..20 {
        let grant = {
            consumer.say(confirm(3, 3)).await;
            assert!(reset(&mut client, "mails", 2).await.unwrap());
            assert_eq!(nexts(&listed(&mut client, "mails").await), [2]);
            loop {
                match consumer.told().await {
                    Kind::Granted(granted) => break granted.grant,
                    Kind::Revoking(revoking) => consumer.say(release(revoking.grant)).await,
                    _ => {}
                }
            }
        };
        assert_eq!(consumer.positions(grant, 1).await, [2]);
        assert_eq!(nexts(&listed(&mut client, "mails").await), [2]);
        consumer.say(confirm(grant, 3)).await;
    }
}

async fn another_number_of_segments_waits_for_all_events_that_consumers_have(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    append(&node, "Placed", 0..40).await;
    let mails = by_order(&mut client, "mails", 2).await;
    let mut first = Consumer::open(&client, &mails, "first", 100).await;
    first.granted().await;
    let mut second = Consumer::open(&client, &mails, "second", 100).await;
    loop {
        match first.told().await {
            Kind::Revoking(revoking) => first.say(release(revoking.grant)).await,
            Kind::Ended(_) => break,
            _ => {}
        }
    }
    second.granted().await;
    let count = 40 - received(&mut second, 1).await[&1].len();
    assert!(count > 0, "the first one has events as well");

    change(&mut client, segments_of(&mails, 3)).await.unwrap();
    assert_eq!(second.revoking().await.1, Reason::Restarted);
    second.say(release(1)).await;
    assert_eq!(second.ended().await, (1, Reason::Restarted));
    // Each of the three has events of orders that the first one still has.
    second.hears_nothing().await;
    assert_eq!(consumers(&listed(&mut client, "mails").await), ["", "", ""]);

    loop {
        match first.told().await {
            Kind::Revoking(revoking) if revoking.reason() == Reason::Restarted => {
                first.say(release(revoking.grant)).await;
            }
            Kind::Granted(granted) if granted.grant > 2 => break assert_eq!(granted.segment, 0),
            Kind::Delivery(_) | Kind::Ended(_) | Kind::Granted(_) => {}
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(second.granted().await.segment, 2);
    becomes(&mut client, "mails", |listed| {
        consumers(listed) == ["first", "first", "second"]
    })
    .await;
}

async fn a_paused_subscription_delivers_nothing_and_continues_without_a_gap(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    append(&node, "Placed", 0..3).await;
    let mails = to_everything(&mut client, "mails").await;
    let mut consumer = Consumer::open(&client, &mails, "mailer", 10).await;
    let before = consumer.granted().await;
    consumer.received(1, 3).await;

    assert!(pause(&mut client, "mails").await.unwrap());
    let (grant, reason, left) = consumer.revoking().await;
    assert_eq!((grant, reason), (1, Reason::Paused));
    nearly_all(left);
    assert_eq!(consumers(&listed(&mut client, "mails").await), ["mailer"]);
    // It finishes two of the three events.
    consumer.say(confirm(1, 2)).await;
    consumer.say(release(1)).await;
    assert_eq!(consumer.answered(1).await, 2);
    assert_eq!(consumer.ended().await, (1, Reason::Paused));
    let paused = listed(&mut client, "mails").await;
    assert_eq!(
        (paused.paused, nexts(&paused), consumers(&paused)),
        (true, vec![2], vec![""])
    );

    append(&node, "Placed", [3]).await;
    let mut late = Consumer::open(&client, &mails, "late", 10).await;
    assert!(pause(&mut client, "mails").await.unwrap(), "again");
    tokio::join!(consumer.hears_nothing(), late.hears_nothing());
    late.leave();
    late.end().await.unwrap();

    assert!(resume(&mut client, "mails").await.unwrap());
    let after = consumer.granted().await;
    assert_eq!((after.grant, after.next, &after.source), (2, 2, &before.source));
    assert_eq!(consumer.positions(2, 2).await, [2, 3]);
    assert!(resume(&mut client, "mails").await.unwrap(), "again");
    assert_eq!(consumer.confirmed(2, 4).await, 4);
}

/// The safe way to handle events again, because no handler is running during the reset.
async fn a_paused_subscription_can_be_reset_changed_and_deleted(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    append(&node, "Placed", 0..3).await;
    let mails = to_everything(&mut client, "mails").await;
    let mut consumer = Consumer::open(&client, &mails, "mailer", 10).await;
    let before = consumer.granted().await;
    consumer.received(1, 3).await;
    consumer.confirmed(1, 2).await;
    pause(&mut client, "mails").await.unwrap();
    assert_eq!(consumer.revoking().await.1, Reason::Paused);

    // The consumer still has an event, whose confirmation no longer counts.
    reset(&mut client, "mails", 1).await.unwrap();
    consumer.say(confirm(1, 3)).await;
    let (grant, reason) = consumer.ended().await;
    assert_eq!(grant, 1, "without an answer");
    // The consumer can be done before the reset has reached it.
    assert!(matches!(reason, Reason::Restarted | Reason::Paused), "{reason:?}");
    consumer.hears_nothing().await;
    let paused = listed(&mut client, "mails").await;
    assert_eq!((paused.paused, nexts(&paused)), (true, vec![1]));

    resume(&mut client, "mails").await.unwrap();
    let after = consumer.granted().await;
    assert_eq!((after.grant, after.next), (2, 1));
    assert_ne!(after.source, before.source);
    assert_eq!(consumer.positions(2, 2).await, [1, 2]);
    assert_eq!(consumer.confirmed(2, 3).await, 3);

    pause(&mut client, "mails").await.unwrap();
    assert_eq!(consumer.ended().await, (2, Reason::Paused));
    let (_, changed) = change(&mut client, names_of(&mails, &["Shipped"])).await.unwrap();
    let changed = changed.unwrap();
    assert!(changed.paused);
    assert_eq!(consumer.closed().await, closed::Reason::Changed);
    let mut consumer = Consumer::open(&client, &changed, "mailer", 10).await;
    assert!(remove(&mut client, "mails").await.unwrap());
    assert_eq!(consumer.closed().await, closed::Reason::Deleted);
}

/// A client that cancels its call doesn't know whether it was executed. The consumers have to follow either way.
async fn consumers_follow_what_a_cancelled_call_has_stored(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    append(&node, "Placed", 0..3).await;
    let mails = to_everything(&mut client, "mails").await;
    let mut consumer = Consumer::open(&client, &mails, "mailer", 10).await;
    let mut granted: Option<Granted> = None;
    for round in 0..60_u64 {
        let cancelled = Duration::from_micros(round * 50);
        let _cancelled = match round % 3 {
            0 => timeout(cancelled, pause(&mut client, "mails")).await.is_ok(),
            1 => timeout(cancelled, resume(&mut client, "mails")).await.is_ok(),
            _ => timeout(cancelled, reset(&mut client, "mails", 1)).await.is_ok(),
        };
        let agree = async {
            loop {
                let stored = listed(&mut client, "mails").await;
                // The consumer confirms nothing, so its segment is where the last reset left it.
                let expected = (!stored.paused).then(|| stored.segments[0].next);
                while let Ok(message) = timeout(Duration::from_millis(20), consumer.told.message()).await {
                    match message.unwrap().unwrap().kind.unwrap() {
                        Kind::Granted(new) => granted = Some(new),
                        Kind::Revoking(revoking) => consumer.say(release(revoking.grant)).await,
                        Kind::Ended(_) => granted = None,
                        _ => {}
                    }
                }
                if granted.as_ref().map(|granted| granted.next) == expected {
                    break;
                }
            }
        };
        soon(agree).await;
    }
    resume(&mut client, "mails").await.unwrap();
    becomes(&mut client, "mails", |listed| consumers(listed) == ["mailer"]).await;
}

/// The old version of an application has no handler for the new event, however soon after the change it is stored.
async fn a_change_reaches_every_consumer_before_an_event_is_skipped(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    for round in 0..5 {
        let (name, start) = (format!("mails-{round}"), round * 3);
        append(&node, "Placed", [1, 2]).await;
        let request = CreateRequest {
            order: Some(everything()),
            segments: 1,
            next: Some(start),
            ..placed(&name)
        };
        let (_, old) = create(&mut client, request).await.unwrap();
        let mut before = Consumer::open(&client, &old, "old", 10).await;
        before.granted().await;
        assert_eq!(before.positions(1, 2).await, [start, start + 1]);
        before.confirmed(1, start + 1).await;

        let (outcome, new) = change(&mut client, names_of(&old, &["Placed", "Shipped"]))
            .await
            .unwrap();
        assert_eq!(outcome, change_response::Outcome::Changed);
        append(&node, "Shipped", [1]).await;
        let mut after = Consumer::open(&client, &new.unwrap(), "new", 10).await;

        let (grant, reason, _) = before.revoking().await;
        assert_eq!((grant, reason), (1, Reason::Changed));
        before.say(confirm(1, start + 2)).await;
        assert_eq!(before.ended().await, (1, Reason::Changed));
        assert_eq!(before.closed().await, closed::Reason::Changed);

        assert_eq!(
            after.granted().await.next,
            start + 1,
            "the late confirmation doesn't count"
        );
        assert_eq!(after.positions(1, 2).await, [start + 1, start + 2]);
        let mut again = Consumer::sending(&client, Some(Sent::Open(opening(&old, "old", 1))))
            .await
            .unwrap();
        assert_eq!(again.closed().await, closed::Reason::Changed);
    }
}

async fn a_change_moves_segments_without_events_at_once(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    let request = CreateRequest {
        segments: 4,
        ..placed("mails")
    };
    let (_, old) = create(&mut client, request).await.unwrap();
    append(&node, "Placed", [1]).await;
    let mut before = Consumer::open(&client, &old, "old", 10).await;
    let mut segments = HashMap::new();
    for _ in 0..4 {
        let granted = before.granted().await;
        segments.insert(granted.grant, granted.segment);
    }
    let busy = *received(&mut before, 1).await.keys().next().unwrap();

    let (_, new) = change(&mut client, names_of(&old, &["Placed", "Shipped"]))
        .await
        .unwrap();
    let mut after = Consumer::open(&client, &new.unwrap(), "new", 10).await;
    for _ in 0..3 {
        assert_ne!(after.granted().await.segment, segments[&busy]);
    }
    after.hears_nothing().await;
    loop {
        match before.told().await {
            Kind::Ended(ended) => assert_ne!(ended.grant, busy),
            Kind::Revoking(revoking) => break assert_eq!(revoking.grant, busy),
            other => panic!("{other:?}"),
        }
    }
    before.say(release(busy)).await;
    let last = after.granted().await;
    assert_eq!((last.segment, last.next), (segments[&busy], 0));
    after.received(last.grant, 1).await;
}

async fn a_consumer_is_told_that_its_subscription_was_deleted(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    append(&node, "Placed", [1]).await;
    let mails = to_everything(&mut client, "mails").await;
    let invoices = to_everything(&mut client, "invoices").await;
    let mut deleted = Consumer::open(&client, &mails, "mailer", 10).await;
    deleted.granted().await;
    deleted.received(1, 1).await;
    let mut without_context = Consumer::open(&client, &invoices, "biller", 10).await;
    without_context.granted().await;
    without_context.received(1, 1).await;

    // Also if a new one with its name exists at once, in which the old confirmation means nothing.
    deleted.say(confirm(1, 1)).await;
    assert!(remove(&mut client, "mails").await.unwrap());
    let mails = to_everything(&mut client, "mails").await;
    let mut new = Consumer::open(&client, &mails, "new", 10).await;
    let last = loop {
        match deleted.told().await {
            Kind::Closed(closed) => break closed.reason(),
            Kind::Confirmed(_) => {}
            other => panic!("{other:?}"),
        }
    };
    assert_eq!(last, closed::Reason::Deleted);
    deleted.end().await.unwrap();
    assert_eq!(new.granted().await.next, 0);

    let mut contexts = Contexts::of(&node).await;
    assert!(contexts.delete("default").await.unwrap());
    is(&without_context.failure().await, CONTEXT_MISSING);
    contexts.create("default").await.unwrap();
    is(&new.last_failure().await, CONTEXT_MISSING);
}

async fn a_stream_opens_one_subscription_that_exists(storage: Storage) {
    let (_node, mut client) = started(&storage).await;
    let mails = to_everything(&mut client, "mails").await;
    let open = opening(&mails, "mailer", 1);
    let changed = |change: fn(&mut Open)| {
        let mut open = open.clone();
        change(&mut open);
        Some(Sent::Open(open))
    };
    for first in [
        None,
        Some(release(1)),
        changed(|open| *open = Open::default()),
        changed(|open| open.name.clear()),
        changed(|open| open.version.clear()),
        changed(|open| open.consumer.clear()),
        changed(|open| open.consumer = "c".repeat(256)),
        changed(|open| open.consumer.push('\0')),
        changed(|open| open.window = 0),
        changed(|open| open.window = -1),
        changed(|open| open.window = 10_001),
    ] {
        let shown = format!("{first:?}");
        let failure = Consumer::sending(&client, first).await.unwrap().failure().await;
        assert_eq!((failure.0, failure.1.as_str()), INVALID, "{shown}");
    }
    for (first, expected) in [
        (changed(|open| open.name.push('s')), closed::Reason::Missing),
        (changed(|open| open.version.push('0')), closed::Reason::Changed),
    ] {
        let mut consumer = Consumer::sending(&client, first).await.unwrap();
        assert_eq!(consumer.closed().await, expected);
    }
    let mut silent = Consumer::sending(&client, Some(Sent::Open(open))).await.unwrap();
    silent.leave();
    while soon(silent.told.message()).await.unwrap().is_some() {}

    let nowhere = Request::new(futures_util::stream::pending());
    let refused = soon(client.consume(in_context("nowhere", nowhere)))
        .await
        .err()
        .unwrap();
    is(&reason(&refused), CONTEXT_MISSING);
}

async fn an_invalid_message_ends_the_stream(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    append(&node, "Placed", [1, 2]).await;
    let mails = to_everything(&mut client, "mails").await;
    for (message, expected) in [
        (None, INVALID),
        (Some(Sent::Open(opening(&mails, "mailer", 1))), INVALID),
        (Some(confirm(1, None)), INVALID),
        (Some(confirm(1, -1)), INVALID),
        // The window has room for one of the two events.
        (Some(confirm(1, 2)), INVALID),
        (Some(confirm(2, 1)), INVALID),
        (Some(confirm(0, 1)), INVALID),
        (Some(release(1)), INVALID),
        (Some(release(2)), INVALID),
        (Some(failed(2, "broken")), INVALID),
        (Some(failed(1, &"x".repeat(4 * KIB * KIB))), TOO_LARGE),
    ] {
        let shown: String = format!("{message:?}").chars().take(100).collect();
        let mut consumer = Consumer::open(&client, &mails, "mailer", 1).await;
        assert_eq!(consumer.granted().await.next, 0, "{shown}");
        consumer.received(1, 1).await;
        consumer.say(message).await;
        let failure = consumer.failure().await;
        assert_eq!((failure.0, failure.1.as_str()), expected, "{shown}");
        assert_eq!(consumers(&listed(&mut client, "mails").await), [""], "{shown}");
    }
}

async fn a_confirmation_counts_although_the_stream_breaks_after_it(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    append(&node, "Placed", 0..20).await;
    let mails = to_everything(&mut client, "mails").await;
    // The node mostly finds both messages at once.
    for next in 1..=20 {
        let mut consumer = Consumer::open(&client, &mails, "mailer", 1).await;
        assert_eq!(consumer.granted().await.next, next - 1);
        consumer.received(1, 1).await;
        consumer.say(confirm(1, next)).await;
        consumer.say(None).await;
        is(&consumer.last_failure().await, INVALID);
        assert_eq!(nexts(&listed(&mut client, "mails").await), [next]);
    }
}

async fn a_failure_is_listed_until_the_next_confirmation(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    append(&node, "Placed", [1, 2]).await;
    let mails = to_everything(&mut client, "mails").await;
    let mut consumer = Consumer::open(&client, &mails, "mailer", 10).await;
    consumer.granted().await;
    consumer.received(1, 2).await;
    // The confirmation just before it doesn't remove it.
    consumer.say(confirm(1, 1)).await;
    consumer.say(failed(1, "no such\0customer")).await;
    assert_eq!(consumer.answered(1).await, 1);
    becomes(&mut client, "mails", |listed| {
        listed.segments[0].failure == "no such customer"
    })
    .await;
    consumer.say(failed(1, &"x".repeat(5_000))).await;
    becomes(&mut client, "mails", |listed| {
        listed.segments[0].failure == "x".repeat(1_024)
    })
    .await;
    consumer.hears_nothing().await;
    assert_eq!(consumer.confirmed(1, 2).await, 2);
    assert_eq!(listed(&mut client, "mails").await.segments[0].failure, "");
}

async fn a_position_moves_past_events_that_are_not_selected(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    append(&node, "Placed", [1]).await;
    let request = CreateRequest {
        order: Some(everything()),
        segments: 1,
        ..placed("mails")
    };
    let (_, mails) = create(&mut client, request).await.unwrap();
    let mut consumer = Consumer::open(&client, &mails, "mailer", 10).await;
    consumer.granted().await;
    consumer.received(1, 1).await;
    append(&node, "Paid", 0..3).await;
    // Longer than the time between two times that such positions are stored.
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(
        nexts(&listed(&mut client, "mails").await),
        [0],
        "the consumer has an event"
    );

    assert!(consumer.confirmed(1, 1).await >= 1);
    append(&node, "Paid", 0..2).await;
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(nexts(&listed(&mut client, "mails").await), [6]);
    consumer.hears_nothing().await;
    append(&node, "Placed", [2]).await;
    assert_eq!(consumer.positions(1, 1).await, [6]);
}

async fn an_event_with_two_values_of_a_tag_reaches_the_subscription_of_each(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    let mut both = event("Merged", "1");
    both.tags.push(tag("order", "2"));
    let stored = vec![event("Placed", "1"), both, event("Placed", "2")];
    store(&mut events(&node).await, stored).await;
    for (order, expected) in [("1", [0, 1]), ("2", [1, 2])] {
        let request = CreateRequest {
            criteria: Some(any(&[criterion(&[], Some(order))])),
            segments: 1,
            ..placed(order)
        };
        let (_, subscription) = create(&mut client, request).await.unwrap();
        let mut consumer = Consumer::open(&client, &subscription, "c", 10).await;
        consumer.granted().await;
        assert_eq!(consumer.positions(1, 2).await, expected);
    }
}

fn large(bytes: usize) -> Event {
    Event {
        payload: vec![7; bytes],
        ..event("Placed", "1")
    }
}

async fn large_events_are_divided_into_messages_that_clients_accept(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    let mut events = events(&node).await;
    store(&mut events, vec![large(600 * KIB); 5]).await;
    store(&mut events, vec![large(2_000 * KIB), large(10), large(10)]).await;
    let mails = to_everything(&mut client, "mails").await;
    let mut consumer = Consumer::open(&client, &mails, "mailer", 100).await;
    consumer.granted().await;
    let mut deliveries = Vec::new();
    while deliveries.iter().sum::<usize>() < 8 {
        match consumer.told().await {
            Kind::Delivery(delivery) => deliveries.push(delivery.events.len()),
            other => panic!("not events: {other:?}"),
        }
    }
    assert_eq!(deliveries, [1, 1, 1, 1, 1, 1, 2]);
}

async fn a_window_has_a_limit(storage: Storage) {
    const WINDOW: i64 = 10_000;
    let (node, mut client) = started(&storage).await;
    let mut events = events(&node).await;
    for _ in 0..11 {
        store(&mut events, vec![event("Placed", "1"); 1_000]).await;
    }
    let mails = to_everything(&mut client, "mails").await;
    let mut consumer = Consumer::open(&client, &mails, "mailer", 10_000).await;
    consumer.granted().await;
    assert_eq!(consumer.positions(1, 10_000).await, (0..WINDOW).collect::<Vec<_>>());
    consumer.hears_nothing().await;
    assert_eq!(consumer.confirmed(1, 1).await, 1);
    assert_eq!(consumer.positions(1, 1).await, [WINDOW]);
}

/// One client has a large page unread, and the other one events that were sent one by one.
async fn a_client_that_reads_nothing_loses_its_segments_after_30_seconds(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    let mut events = events(&node).await;
    let mails = to_everything(&mut client, "mails").await;
    let invoices = to_everything(&mut client, "invoices").await;
    let mut small = Consumer::open(&slow_subscriptions(&node).await, &invoices, "stuck", 10_000).await;
    small.granted().await;
    for _ in 0..100 {
        store(&mut events, vec![large(2_000)]).await;
    }
    let mut page = Consumer::open(&slow_subscriptions(&node).await, &mails, "stuck", 100).await;
    page.granted().await;

    let mut waiting = Vec::new();
    for subscription in [&mails, &invoices] {
        waiting.push(Consumer::open(&client, subscription, "waiting", 1).await);
    }
    // The time of each runs since its first unread event, which was stored a while ago.
    tokio::time::sleep(Duration::from_secs(20)).await;
    for name in ["mails", "invoices"] {
        assert_eq!(consumers(&listed(&mut client, name).await), ["stuck"]);
    }
    for consumer in &mut waiting {
        let message = timeout(Duration::from_secs(20), consumer.told.message()).await;
        let message = message.expect("the segment is free").unwrap().unwrap().kind;
        assert!(
            matches!(&message, Some(Kind::Granted(granted)) if granted.next == 0),
            "{message:?}"
        );
    }
    for stuck in [&mut small, &mut page] {
        is(&stuck.last_failure().await, LEFT_UNREAD);
    }
}

async fn confirmations_count_while_the_client_reads_nothing(storage: Storage) {
    let (node, mut client) = started(&storage).await;
    let mut events = events(&node).await;
    store(&mut events, vec![event("Placed", "1"); 2]).await;
    let mails = to_everything(&mut client, "mails").await;
    let mut slow = Consumer::open(&slow_subscriptions(&node).await, &mails, "slow", 1_000).await;
    slow.granted().await;
    slow.received(1, 2).await;
    for _ in 0..8 {
        store(&mut events, vec![large(64 * KIB); 20]).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    slow.say(confirm(1, 2)).await;
    becomes(&mut client, "mails", |listed| nexts(listed) == [2]).await;
}

async fn consumers_continue_after_the_node_needed_the_memory_of_their_events(storage: Storage) {
    let node = storage.node_with(|config| config.sending_bytes = 3 * KIB * KIB).await;
    let mut client = subscriptions(&node).await;
    store(&mut events(&node).await, vec![large(64 * KIB); 20]).await;
    let mut stalled = Vec::new();
    for index in 0..5 {
        let subscription = to_everything(&mut client, &format!("mails-{index}")).await;
        let mut consumer = Consumer::open(&slow_subscriptions(&node).await, &subscription, "stalled", 100).await;
        consumer.granted().await;
        // Its events take the memory now.
        tokio::time::sleep(Duration::from_millis(100)).await;
        stalled.push((subscription, consumer));
    }
    let mut dropped = 0;
    for (subscription, mut consumer) in stalled {
        let name = &subscription.name;
        if consumers(&listed(&mut client, name).await) == [""] {
            dropped += 1;
            // The client of the gRPC library hides the status of a message that isn't complete.
            while soon(consumer.told.message()).await.is_ok() {}
            consumer = Consumer::open(&client, &subscription, "again", 100).await;
            assert_eq!(consumer.granted().await.next, 0);
        }
        assert_eq!(consumer.positions(1, 20).await, (0..20).collect::<Vec<_>>(), "{name}");
    }
    // Two of 1.25 MiB fit. Those that open again can take the place of more.
    assert!(dropped >= 3, "{dropped}");
}

/// What was handled: the order and the position of each event.
type Handled = Arc<Mutex<Vec<(String, i64)>>>;

fn handle(handled: &Handled, stored: StoredEvent) -> i64 {
    let order = stored.event.unwrap().identifier;
    handled.lock().unwrap().push((order, stored.position));
    stored.position
}

/// Handles events for a while, without confirming each, and leaves: with the end of its side, or without.
async fn work(client: &Subscriptions, mails: &Subscription, number: u64, handled: &Handled) {
    let mut consumer = Consumer::open(client, mails, &format!("c-{number}"), 7).await;
    let until = Instant::now() + Duration::from_millis(100 + 60 * (number % 7));
    let mut revoked = Vec::new();
    while let Ok(message) = tokio::time::timeout_at(until, consumer.told.message()).await {
        match message.unwrap().unwrap().kind.unwrap() {
            Kind::Delivery(delivery) => {
                assert!(!revoked.contains(&delivery.grant), "events after `Revoking`");
                for stored in delivery.events {
                    let position = handle(handled, stored);
                    if position % 3 != 0 {
                        consumer.say(confirm(delivery.grant, position + 1)).await;
                    }
                }
            }
            Kind::Revoking(revoking) => {
                revoked.push(revoking.grant);
                consumer.say(release(revoking.grant)).await;
            }
            // Neither appends nor other consumers restart a grant.
            Kind::Ended(ended) => assert_eq!(Ended::reason(&ended), Reason::Moved),
            Kind::Granted(_) | Kind::Confirmed(_) => {}
            other => panic!("{other:?}"),
        }
    }
    if number.is_multiple_of(2) {
        consumer.leave();
        while soon(consumer.told.message()).await.unwrap().is_some() {}
    }
}

async fn no_event_is_skipped_or_out_of_order_while_consumers_come_and_go(storage: Storage) {
    const ORDERS: usize = 12;
    const ROUNDS: usize = 60;
    let (node, mut client) = started(&storage).await;
    let mails = by_order(&mut client, "mails", 4).await;
    let handled = Handled::default();
    let mut workers = JoinSet::new();
    for lane in 0..4 {
        let (client, mails, handled) = (client.clone(), mails.clone(), Arc::clone(&handled));
        workers.spawn(async move {
            for turn in 0..8 {
                work(&client, &mails, turn * 4 + lane, &handled).await;
            }
        });
    }
    let mut events = events(&node).await;
    for _ in 0..ROUNDS {
        let each = (0..ORDERS).map(|order| Event {
            tags: vec![tag("order", &order.to_string())],
            ..identified(&order.to_string())
        });
        store(&mut events, each.collect()).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    workers.join_all().await;

    // The last consumer receives the rest.
    let total = i64::try_from(ORDERS * ROUNDS).unwrap();
    let mut last = Consumer::open(&client, &mails, "last", 100).await;
    while nexts(&listed(&mut client, "mails").await)
        .iter()
        .any(|next| *next != total)
    {
        let message = timeout(Duration::from_secs(8), last.told.message()).await;
        if let Some(Kind::Delivery(delivery)) = message.expect("the rest").unwrap().unwrap().kind {
            for stored in delivery.events {
                let position = handle(&handled, stored);
                last.say(confirm(delivery.grant, position + 1)).await;
            }
        }
    }

    let mut orders: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    for (order, position) in handled.lock().unwrap().drain(..) {
        orders.entry(order).or_default().push(position);
    }
    assert_eq!(orders.len(), ORDERS);
    for (order, positions) in orders {
        // An event can come again, and the later ones with it. None comes before all earlier ones.
        let mut next = order.parse::<i64>().unwrap();
        for position in positions {
            assert!(position <= next, "{order}: {position} before {next}");
            if position == next {
                next += i64::try_from(ORDERS).unwrap();
            }
        }
        assert!(next >= total, "{order}: nobody handled {next}");
    }
}

async fn a_node_that_stops_lets_consumers_finish(storage: Storage) {
    let node = storage.node_with(|config| config.drain = Duration::from_secs(2)).await;
    let mut client = subscriptions(&node).await;
    append(&node, "Placed", [1, 2]).await;
    let mut consumers = Vec::new();
    for name in ["finishes", "idle", "silent"] {
        let subscription = to_everything(&mut client, name).await;
        let mut consumer = Consumer::open(&client, &subscription, name, 10).await;
        consumer.granted().await;
        consumer.received(1, 2).await;
        consumers.push(consumer);
    }
    let [finishes, idle, silent] = &mut *consumers else {
        unreachable!("three were opened")
    };
    assert_eq!(idle.confirmed(1, 2).await, 2);

    let since = Instant::now();
    let ended = node.stop();
    assert_eq!(idle.ended().await, (1, Reason::Moved));
    is(&idle.failure().await, STOPPING);
    let (grant, reason, left) = finishes.revoking().await;
    assert_eq!((grant, reason), (1, Reason::Moved));
    assert!(
        left > Duration::from_secs(1) && left <= Duration::from_secs(2),
        "{left:?}"
    );
    assert_eq!(finishes.confirmed(1, 2).await, 2);
    assert_eq!(finishes.ended().await, (1, Reason::Moved));
    is(&finishes.failure().await, STOPPING);

    silent.revoking().await;
    assert_eq!(silent.ended().await, (1, Reason::Moved));
    is(&silent.failure().await, STOPPING);
    assert!(since.elapsed() + Duration::from_millis(100) > Duration::from_secs(2));
    soon(ended).await.unwrap().unwrap();

    // What was confirmed is stored.
    if let Some(port) = storage.port() {
        let node = Node::without_contexts(|config| config.database = postgres_on(port)).await;
        let stored = support::subscriptions::list(&mut subscriptions(&node).await)
            .await
            .unwrap();
        assert_eq!(stored.iter().map(nexts).collect::<Vec<_>>(), [[2], [2], [0]]);
        assert!(stored.iter().all(|one| support::subscriptions::consumers(one) == [""]));
    }
}

/// The time of the handlers runs already while the database doesn't answer.
#[tokio::test]
async fn postgres_a_node_that_stops_tells_its_consumers_during_a_read() {
    let storage = Storage::postgres().await;
    let node = storage.node().await;
    let mut client = subscriptions(&node).await;
    append(&node, "Placed", 0..6).await;
    let mails = by_order(&mut client, "mails", 2).await;
    let mut consumer = Consumer::open(&client, &mails, "mailer", 1).await;
    consumer.granted().await;
    consumer.granted().await;
    let received = received(&mut consumer, 2).await;
    // The window of both is full, so there is nothing to read until a confirmation.
    let mut database = connection(storage.port().unwrap()).await;
    database.execute("BEGIN; LOCK TABLE events").await.unwrap();
    assert_eq!(consumer.confirmed(1, received[&1][0] + 1).await, received[&1][0] + 1);
    consumer.hears_nothing().await;

    let ended = node.stop();
    assert_eq!(consumer.revoking().await.0, 2);
    assert_eq!(consumer.ended().await, (1, Reason::Moved));
    consumer.say(release(2)).await;
    assert_eq!(consumer.ended().await, (2, Reason::Moved));
    is(&consumer.failure().await, STOPPING);
    database.execute("ROLLBACK").await.unwrap();
    soon(ended).await.unwrap().unwrap();
}

/// The node can look at the subscription only once there is a new one with its name.
#[tokio::test]
async fn postgres_a_consumer_of_a_replaced_subscription_hears_only_that_it_was_deleted() {
    let storage = Storage::postgres().await;
    let node = storage.node().await;
    let mut client = subscriptions(&node).await;
    append(&node, "Placed", [1]).await;
    let mails = to_everything(&mut client, "mails").await;
    let mut consumer = Consumer::open(&client, &mails, "mailer", 10).await;
    consumer.granted().await;
    consumer.received(1, 1).await;
    let delete = "DELETE FROM subscription_segments; DELETE FROM subscriptions";
    connection(storage.port().unwrap()).await.execute(delete).await.unwrap();
    let mails = to_everything(&mut client, "mails").await;
    let mut new = Consumer::open(&client, &mails, "new", 10).await;
    assert_eq!(consumer.closed().await, closed::Reason::Deleted);
    assert_eq!(new.granted().await.next, 0);
}

/// With criteria that hardly any event matches, a read can take longer than the time that a revoked segment waits.
#[tokio::test]
async fn postgres_a_read_delays_neither_confirmations_nor_changes() {
    let storage = Storage::postgres().await;
    let node = storage.node().await;
    let mut client = subscriptions(&node).await;
    append(&node, "Placed", 0..6).await;
    let mails = by_order(&mut client, "mails", 2).await;
    let mut first = Consumer::open(&client, &mails, "first", 1).await;
    first.granted().await;
    first.granted().await;
    let had = received(&mut first, 2).await;
    let mut database = connection(storage.port().unwrap()).await;
    database.execute("BEGIN; LOCK TABLE events").await.unwrap();
    // The first confirmation makes room, and the node reads.
    let of_first = first.confirmed(1, had[&1][0] + 1).await;
    first.hears_nothing().await;

    let of_second = first.confirmed(2, had[&2][0] + 1).await;
    let mut second = Consumer::open(&client, &mails, "second", 10).await;
    assert_eq!(first.ended().await, (2, Reason::Moved));
    assert_eq!(second.granted().await.next, of_second);
    pause(&mut client, "mails").await.unwrap();
    assert_eq!(first.ended().await, (1, Reason::Paused));
    assert_eq!(second.ended().await, (1, Reason::Paused));
    resume(&mut client, "mails").await.unwrap();
    assert_eq!(first.granted().await.next, of_first);
    assert_eq!(second.granted().await.next, of_second);

    database.execute("ROLLBACK").await.unwrap();
    let mut rest = vec![had[&1][0], had[&2][0]];
    while rest.len() < 6 {
        let (told, consumer) = tokio::select! {
            told = first.told() => (told, &first),
            told = second.told() => (told, &second),
        };
        if let Kind::Delivery(Delivery { grant, events }) = told {
            rest.extend(events.iter().map(|event| event.position));
            consumer.say(confirm(grant, *rest.last().unwrap() + 1)).await;
        }
    }
    rest.sort_unstable();
    assert_eq!(rest, (0..6).collect::<Vec<_>>());
}

/// A segment can have many events to pass that are for another one, for example behind an event that failed.
#[tokio::test]
async fn postgres_a_segment_far_behind_does_not_delay_the_new_events_of_another() {
    let storage = Storage::postgres().await;
    let node = storage.node().await;
    let mut client = subscriptions(&node).await;
    append(&node, "Placed", 0..8).await;
    let mails = by_order(&mut client, "mails", 2).await;
    let mut consumer = Consumer::open(&client, &mails, "before", 8).await;
    consumer.granted().await;
    consumer.granted().await;
    let had = received(&mut consumer, 8).await;
    drop(consumer);
    let [behind, ahead] = [1, 2].map(|grant| usize::try_from(had[&grant][0]).unwrap());
    for _ in 0..4 {
        append(&node, "Placed", std::iter::repeat_n(ahead, 5_000)).await;
    }
    let done = "UPDATE subscription_segments SET next_position = 20008 WHERE segment = 1";
    connection(storage.port().unwrap()).await.execute(done).await.unwrap();

    // With a small window, the node reads the events in many small pages.
    let mut consumer = Consumer::open(&client, &mails, "after", 8).await;
    consumer.granted().await;
    consumer.granted().await;
    received(&mut consumer, had[&1].len()).await;
    append(&node, "Placed", [ahead, behind]).await;
    assert_eq!(consumer.positions(2, 1).await, [20_008]);
    // The segment that is behind is still on its way to its own new event.
    consumer.hears_nothing().await;
}

/// Other events get the positions of those that were lost, before the node looks at the subscription.
#[tokio::test]
async fn postgres_events_that_replace_lost_ones_are_not_skipped() {
    let storage = Storage::postgres().await;
    let node = storage.node().await;
    let mut client = subscriptions(&node).await;
    append(&node, "Placed", 0..40).await;
    let mails = to_everything(&mut client, "mails").await;
    let mut consumer = Consumer::open(&client, &mails, "mailer", 1_000).await;
    let before = consumer.granted().await;
    consumer.received(1, 40).await;
    assert_eq!(consumer.confirmed(1, 5).await, 5);
    let lose = "DELETE FROM events WHERE position >= 5; DELETE FROM event_tags WHERE position >= 5; \
                UPDATE contexts SET next_position = 5; \
                SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'LISTEN%'";
    connection(storage.port().unwrap()).await.execute(lose).await.unwrap();
    // The confirmation is of events that no longer exist.
    consumer.say(confirm(1, 40)).await;
    let mut grant = 1;
    let mut shipped = Vec::new();
    for _ in 0..50 {
        append(&node, "Shipped", [9]).await;
    }
    while shipped.last() != Some(&54) {
        match consumer.told().await {
            Kind::Delivery(delivery) => {
                assert_eq!(delivery.grant, grant);
                let events = delivery.events.iter();
                shipped.extend(events.map(|stored| stored.position));
                assert!(
                    delivery
                        .events
                        .iter()
                        .all(|stored| stored.event.as_ref().unwrap().name == "Shipped")
                );
            }
            Kind::Revoking(revoking) => consumer.say(release(revoking.grant)).await,
            Kind::Ended(ended) => assert_eq!(ended.reason(), Reason::Restarted),
            Kind::Granted(granted) => {
                assert_eq!((granted.next, &granted.source), (5, &before.source));
                grant = granted.grant;
                shipped.clear();
            }
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(shipped, (5..55).collect::<Vec<_>>());
}

#[tokio::test]
async fn postgres_consumers_outlast_a_database_that_was_away() {
    let postgres = Postgres::start().await;
    let mut relay = Relay::start(postgres.port()).await;
    let node = Node::with(|config| config.database = postgres_on(relay.port())).await;
    let mut client = subscriptions(&node).await;
    append(&node, "Placed", [1]).await;
    let mails = to_everything(&mut client, "mails").await;
    let invoices = to_everything(&mut client, "invoices").await;
    let mut idle = Consumer::open(&client, &mails, "idle", 10).await;
    idle.granted().await;
    idle.received(1, 1).await;
    assert_eq!(idle.confirmed(1, 1).await, 1);
    let mut busy = Consumer::open(&client, &invoices, "busy", 10).await;
    busy.granted().await;
    busy.received(1, 1).await;
    idle.hears_nothing().await;

    relay.refuse().await;
    relay.close();
    // A confirmation that can't be stored ends the stream, and frees the segment at once.
    busy.say(confirm(1, 1)).await;
    let end = timeout(LIMIT + Duration::from_secs(5), busy.told.message()).await;
    let failure = reason(&end.expect("the stream ends").unwrap_err());
    is(&failure, (Code::Unavailable, "DATABASE_AWAY"));
    relay.admit().await;

    let mut again = timeout(LIMIT, async {
        loop {
            let open = Sent::Open(opening(&invoices, "again", 10));
            let Ok(mut consumer) = Consumer::sending(&client, Some(open)).await else {
                continue;
            };
            if let Ok(Some(_opened)) = consumer.told.message().await {
                break consumer;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(again.granted().await.next, 0);
    // Longer than the time for which the node uses an idle connection without a check.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    append(&node, "Placed", [2]).await;
    assert_eq!(idle.positions(1, 1).await, [1], "it has its segment still");
}

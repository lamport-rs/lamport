//! Consuming subscriptions over Lamport's own protocol: what a consumer gets, and how segments
//! move between consumers on any node without an event being passed over.

use lamport_tests as common;

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::identity::Issuer;
use common::native::{
    Subscriptions, client, criterion, narrow_subscriptions, order_event, order_tag, subscriptions, subscriptions_with,
};
use common::{EVENTUALLY, Fixture, Proxy, QUIET};
use lamport_frontend_native::proto::consumer_message::Kind as Sent;
use lamport_frontend_native::proto::order::By;
use lamport_frontend_native::proto::subscription_message::Kind;
use lamport_frontend_native::proto::{
    AppendRequest, ChangeRequest, Confirm, Confirmed, ConsumerMessage, CreateRequest, Criteria, Criterion,
    DeleteRequest, Ended, Event, Everything, Failed, Granted, ListRequest, Open, Opened, Order, Release, ResetRequest,
    StoredEvent, Subscription, SubscriptionMessage, change_reply, closed, ended,
};
use lamport_server::Access;
use sqlx::Connection as _;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Status, Streaming};

/// How long a segment waits for a consumer that says nothing.
const LIMIT: Duration = Duration::from_secs(30);

fn by_order() -> By {
    By::Tag(b"order".to_vec())
}

fn one_by_one() -> By {
    By::Everything(Everything {})
}

/// Makes a subscription in `orders` from its first event on.
async fn create(client: &mut Subscriptions, name: &str, any: &[Criterion], by: By, segments: i32) -> Subscription {
    let request = CreateRequest {
        name: name.to_owned(),
        criteria: Some(Criteria { any: any.to_vec() }),
        order: Some(Order { by: Some(by) }),
        segments,
        next: Some(0),
    };
    client.create(request).await.unwrap().into_inner().subscription.unwrap()
}

/// Makes a subscription to every event, one after the other.
async fn everything(client: &mut Subscriptions, name: &str) -> Subscription {
    create(client, name, &[], one_by_one(), 1).await
}

async fn listed(client: &mut Subscriptions, name: &str) -> Subscription {
    let listed = client.list(ListRequest {}).await.unwrap().into_inner().subscriptions;
    listed.into_iter().find(|listed| listed.name == name).unwrap()
}

/// Waits until the listing of `name` is as `expected`.
async fn becomes(client: &mut Subscriptions, name: &str, expected: impl Fn(&Subscription) -> bool) {
    let deadline = Instant::now() + EVENTUALLY;
    loop {
        let now = listed(client, name).await;
        if expected(&now) {
            return;
        }
        assert!(Instant::now() < deadline, "{now:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Stores `events` in `orders`.
async fn append(fixture: &Fixture, events: Vec<Event>) {
    let request = AppendRequest {
        events,
        ..AppendRequest::default()
    };
    client(fixture, 0, "orders").await.append(request).await.unwrap();
}

/// Events named `name`, one for each of `orders`.
fn events(name: &str, orders: &[&str]) -> Vec<Event> {
    orders.iter().map(|order| order_event(name, order)).collect()
}

/// A consumer as a client drives it.
struct Consumer {
    requests: Option<mpsc::Sender<ConsumerMessage>>,
    messages: Streaming<SubscriptionMessage>,
}

impl Consumer {
    /// Sends `first` on a new stream.
    async fn send_first(client: &mut Subscriptions, first: Option<Sent>) -> Self {
        let (requests, outbound) = mpsc::channel(1_024);
        requests.send(ConsumerMessage { kind: first }).await.unwrap();
        let messages = client
            .consume(ReceiverStream::new(outbound))
            .await
            .unwrap()
            .into_inner();
        Self {
            requests: Some(requests),
            messages,
        }
    }

    /// Opens `subscription` as the consumer `name`, and waits until it takes part.
    async fn open(client: &mut Subscriptions, subscription: &Subscription, name: &str, window: i32) -> Self {
        let open = Open {
            name: subscription.name.clone(),
            version: subscription.version.clone(),
            consumer: name.to_owned(),
            window,
            tags: false,
        };
        let mut consumer = Self::send_first(client, Some(Sent::Open(open))).await;
        assert_eq!(consumer.next().await, Kind::Opened(Opened {}));
        consumer
    }

    async fn send(&self, kind: Sent) {
        let requests = self.requests.as_ref().expect("it did not leave");
        requests.send(ConsumerMessage { kind: Some(kind) }).await.unwrap();
    }

    async fn confirm(&self, grant: i64, next: i64) {
        self.send(Sent::Confirm(Confirm {
            grant,
            next: Some(next),
        }))
        .await;
    }

    async fn release(&self, grant: i64) {
        self.send(Sent::Release(Release { grant })).await;
    }

    async fn next_within(&mut self, wait: Duration) -> Kind {
        let message = tokio::time::timeout(wait, self.messages.message()).await;
        let message = message.expect("a message in time").expect("the stream goes on");
        message.expect("the stream did not end").kind.unwrap()
    }

    async fn next(&mut self) -> Kind {
        self.next_within(EVENTUALLY).await
    }

    /// Reads again after having taken nothing `since`, and expects to be told what came of that.
    ///
    /// Its segment may have moved before, as segments do when another consumer comes, and a client
    /// that reads again in time would go on without one. So this waits until it is too late.
    async fn was_given_up(&mut self, since: Instant) {
        // What is on its way has its time as well: 1 MiB takes 8 seconds on the slowest link.
        let late = LIMIT + Duration::from_secs(16);
        tokio::time::sleep(late.saturating_sub(since.elapsed())).await;
        let told = async {
            loop {
                match self.messages.message().await {
                    Ok(message) => assert!(message.is_some(), "it is told that it lost them"),
                    Err(refusal) => break refusal,
                }
            }
        };
        let refusal = tokio::time::timeout(EVENTUALLY, told).await.expect("its stream ends");
        assert_eq!(refusal.code(), Code::ResourceExhausted);
    }

    async fn granted(&mut self) -> Granted {
        match self.next().await {
            Kind::Granted(granted) => granted,
            other => panic!("not a grant: {other:?}"),
        }
    }

    /// Waits for `count` events of `grant`, and returns them.
    async fn delivered(&mut self, grant: i64, count: usize) -> Vec<StoredEvent> {
        let mut events = Vec::new();
        while events.len() < count {
            match self.next().await {
                Kind::Delivery(delivery) => {
                    assert_eq!(delivery.grant, grant);
                    events.extend(delivery.events);
                }
                other => panic!("not events: {other:?}"),
            }
        }
        assert_eq!(events.len(), count, "no more than that");
        events
    }

    async fn positions(&mut self, grant: i64, count: usize) -> Vec<i64> {
        let events = self.delivered(grant, count).await;
        events.iter().map(|event| event.position).collect()
    }

    async fn confirmed(&mut self) -> (i64, i64) {
        match self.next().await {
            Kind::Confirmed(Confirmed { grant, next }) => (grant, next),
            other => panic!("not a confirmation: {other:?}"),
        }
    }

    async fn revoking(&mut self) -> (i64, ended::Reason, Duration) {
        match self.next().await {
            Kind::Revoking(revoking) => {
                let left = u64::try_from(revoking.milliseconds_left).unwrap();
                (revoking.grant, revoking.reason(), Duration::from_millis(left))
            }
            other => panic!("not to be revoked: {other:?}"),
        }
    }

    async fn ended(&mut self) -> (i64, ended::Reason) {
        match self.next().await {
            Kind::Ended(ended) => (ended.grant, Ended::reason(&ended)),
            other => panic!("not the end of a grant: {other:?}"),
        }
    }

    async fn closed(&mut self) -> closed::Reason {
        let reason = match self.next().await {
            Kind::Closed(closed) => closed.reason(),
            other => panic!("not closed: {other:?}"),
        };
        assert!(self.end().await.is_ok(), "it is the last message");
        reason
    }

    /// Waits for the end of the stream, without another message.
    async fn end(&mut self) -> Result<(), Status> {
        let end = tokio::time::timeout(EVENTUALLY, self.messages.message()).await;
        match end.expect("the stream ends") {
            Ok(None) => Ok(()),
            Ok(Some(message)) => panic!("not the end: {message:?}"),
            Err(failure) => Err(failure),
        }
    }

    async fn quiet(&mut self) {
        self.nothing_within(QUIET).await;
    }

    async fn nothing_within(&mut self, wait: Duration) {
        let message = tokio::time::timeout(wait, self.messages.message()).await;
        assert!(message.is_err(), "{message:?}");
    }
}

const MOVED: ended::Reason = ended::Reason::Moved;
const RESTARTED: ended::Reason = ended::Reason::Restarted;
const CHANGED: ended::Reason = ended::Reason::Changed;

/// Two nodes where the database allows for it, and a client of each.
async fn two_nodes() -> (Fixture, Subscriptions, Subscriptions) {
    two_nodes_that_wait(Duration::from_secs(1)).await
}

/// The same, where the second node waits for its clients for `drain` when it stops.
async fn two_nodes_that_wait(drain: Duration) -> (Fixture, Subscriptions, Subscriptions) {
    let mut fixture = Fixture::start().await;
    fixture.context("orders").await;
    fixture.drain_for(drain);
    let second = if common::embedded() {
        0
    } else {
        fixture.add_server().await
    };
    let one = subscriptions(&fixture, 0, "orders").await;
    let other = subscriptions(&fixture, second, "orders").await;
    (fixture, one, other)
}

#[tokio::test]
async fn a_consumer_gets_what_is_selected_as_it_is_stored_and_stays_within_its_window() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    append(&fixture, events("Placed", &["1", "2"])).await;
    append(&fixture, events("Paid", &["1"])).await;
    append(&fixture, events("Placed", &["3", "4"])).await;
    let selected = [criterion(&["Placed"], None)];
    let mails = create(&mut client, "mails", &selected, one_by_one(), 1).await;

    let mut consumer = Consumer::open(&mut client, &mails, "mailer", 3).await;
    let granted = consumer.granted().await;
    assert_eq!((granted.grant, granted.segment, granted.next), (1, 0, 0));
    assert_ne!(granted.source, "");
    let delivered = consumer.delivered(1, 3).await;
    let shown = |event: &StoredEvent| (event.position, event.event.clone().unwrap());
    let without_tags = |name, order| Event {
        tags: Vec::new(),
        ..order_event(name, order)
    };
    assert_eq!(
        delivered.iter().map(shown).collect::<Vec<_>>(),
        [
            (0, without_tags("Placed", "1")),
            (1, without_tags("Placed", "2")),
            (3, without_tags("Placed", "3")),
        ]
    );
    consumer.quiet().await;

    // Room for one, and then for more than there is.
    consumer.confirm(1, 1).await;
    assert_eq!(consumer.confirmed().await, (1, 1));
    assert_eq!(consumer.positions(1, 1).await, [4]);
    consumer.confirm(1, 5).await;
    assert_eq!(consumer.confirmed().await, (1, 5));
    append(&fixture, events("Placed", &["5"])).await;
    assert_eq!(consumer.positions(1, 1).await, [5]);

    // What is confirmed again, or was before, is answered with what is stored.
    consumer.confirm(1, 2).await;
    assert_eq!(consumer.confirmed().await, (1, 5));

    let listed = listed(&mut client, "mails").await;
    assert_eq!(
        (listed.segments[0].next, listed.segments[0].consumer.as_str()),
        (5, "mailer")
    );
}

#[tokio::test]
async fn events_come_with_their_tags_if_asked_for_and_ordered_by_one() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    let mails = create(&mut client, "mails", &[], by_order(), 4).await;
    let orders: Vec<String> = (0..20).map(|order| (order % 8).to_string()).collect();
    let mut stored: Vec<Event> = orders.iter().map(|order| order_event("Placed", order)).collect();
    // One of two orders goes by the first, and those of none go together.
    stored[8].tags.push(order_tag("99"));
    stored[11].tags.clear();
    stored[13].tags.clear();
    append(&fixture, stored.clone()).await;

    let open = Open {
        name: "mails".to_owned(),
        version: mails.version.clone(),
        consumer: "mailer".to_owned(),
        window: 100,
        tags: true,
    };
    let mut consumer = Consumer::send_first(&mut client, Some(Sent::Open(open))).await;
    assert_eq!(consumer.next().await, Kind::Opened(Opened {}));
    for segment in 0..4 {
        let granted = consumer.granted().await;
        assert_eq!((granted.grant, granted.segment), (i64::from(segment) + 1, segment));
    }
    let mut got: BTreeMap<i64, Vec<StoredEvent>> = BTreeMap::new();
    while got.values().map(Vec::len).sum::<usize>() < stored.len() {
        match consumer.next().await {
            Kind::Delivery(delivery) => got.entry(delivery.grant).or_default().extend(delivery.events),
            other => panic!("{other:?}"),
        }
    }
    let mut grant_of: HashMap<Option<Vec<u8>>, i64> = HashMap::new();
    let mut positions = Vec::new();
    for (grant, events) in &got {
        assert!(events.is_sorted_by_key(|event| event.position), "{events:?}");
        for StoredEvent { position, event } in events {
            let event = event.as_ref().unwrap();
            assert_eq!(event, &stored[usize::try_from(*position).unwrap()]);
            let order = event.tags.first().map(|tag| tag.value.clone());
            assert_eq!(
                grant_of.entry(order).or_insert(*grant),
                grant,
                "an order stays in one segment"
            );
            positions.push(*position);
        }
    }
    positions.sort_unstable();
    assert_eq!(positions, (0..20).collect::<Vec<_>>());
    assert!(got.len() > 1, "they are spread");
}

#[tokio::test]
async fn a_subscription_goes_on_where_the_last_consumer_confirmed() {
    let (fixture, mut one, mut other) = two_nodes().await;
    append(&fixture, events("Placed", &["1", "2", "3", "4"])).await;
    let mails = everything(&mut one, "mails").await;
    let mut first = Consumer::open(&mut one, &mails, "first", 10).await;
    let granted = first.granted().await;
    assert_eq!(first.positions(1, 4).await, [0, 1, 2, 3]);
    first.confirm(1, 2).await;
    assert_eq!(first.confirmed().await, (1, 2));
    // It is gone in the middle of two events.
    drop(first);

    let mut second = Consumer::open(&mut other, &mails, "second", 10).await;
    let again = second.granted().await;
    assert_eq!((again.next, &again.source), (2, &granted.source));
    assert_eq!(second.positions(again.grant, 2).await, [2, 3]);

    // One that ends its side is answered what it confirmed, and its segment is free at once.
    second.confirm(again.grant, 3).await;
    second.requests = None;
    assert_eq!(second.confirmed().await, (again.grant, 3));
    second.end().await.unwrap();
    assert_eq!(listed(&mut one, "mails").await.segments[0].consumer, "");
    let mut third = Consumer::open(&mut one, &mails, "third", 10).await;
    assert_eq!(third.granted().await.next, 3);
    assert_eq!(third.positions(1, 1).await, [3]);
}

#[tokio::test]
async fn a_segment_moves_once_its_consumer_is_done() {
    let (fixture, mut one, mut other) = two_nodes().await;
    let orders: Vec<String> = (0..40).map(|order| order.to_string()).collect();
    let orders: Vec<&str> = orders.iter().map(String::as_str).collect();
    append(&fixture, events("Placed", &orders)).await;
    let mails = create(&mut one, "mails", &[], by_order(), 2).await;
    let mut first = Consumer::open(&mut one, &mails, "first", 100).await;
    for segment in 0..2 {
        assert_eq!(first.granted().await.segment, segment);
    }
    let mut positions: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
    while positions.values().map(Vec::len).sum::<usize>() < 40 {
        let Kind::Delivery(delivery) = first.next().await else {
            panic!("events")
        };
        let of = delivery.events.iter().map(|event| event.position);
        positions.entry(delivery.grant).or_default().extend(of);
    }
    let of_second = positions[&2].clone();

    let mut second = Consumer::open(&mut other, &mails, "second", 100).await;
    let (grant, reason, left) = first.revoking().await;
    assert_eq!((grant, reason), (2, MOVED));
    assert!(left <= LIMIT && left + Duration::from_secs(5) > LIMIT, "{left:?}");
    second.quiet().await;
    // More is stored, of which it gets no more there.
    append(&fixture, events("Placed", &orders)).await;

    // It finishes two, and gives the rest back in the same breath.
    first.confirm(2, of_second[1] + 1).await;
    first.release(2).await;
    let mut answers = Vec::new();
    while answers.len() < 2 {
        match first.next().await {
            Kind::Delivery(delivery) => assert_eq!(delivery.grant, 1),
            other => answers.push(other),
        }
    }
    let next = of_second[1] + 1;
    assert_eq!(answers[0], Kind::Confirmed(Confirmed { grant: 2, next }));
    assert!(matches!(&answers[1], Kind::Ended(ended) if ended.grant == 2 && ended.reason() == MOVED));

    let granted = second.granted().await;
    assert_eq!((granted.grant, granted.segment, granted.next), (1, 1, next));
    let taken = second.positions(1, of_second.len() - 2 + of_second.len()).await;
    assert_eq!(taken[..of_second.len() - 2], of_second[2..]);

    // What the first says of it now is late, and no fault.
    first.confirm(2, 40).await;
    first.release(2).await;
    second.confirm(1, next + 1).await;
    assert!(matches!(second.confirmed().await, (1, stored) if stored == next + 1));
    assert_eq!(listed(&mut one, "mails").await.segments[1].next, next + 1);
}

/// 30 seconds each, beside each other.
#[tokio::test]
async fn a_segment_waits_for_a_handler_only_while_it_moves_and_not_for_ever() {
    let (fixture, mut one, mut other) = two_nodes().await;
    let orders: Vec<String> = (0..20).map(|order| order.to_string()).collect();
    let orders: Vec<&str> = orders.iter().map(String::as_str).collect();
    append(&fixture, events("Placed", &orders)).await;
    let moved = create(&mut one, "moved", &[], by_order(), 2).await;
    let kept = everything(&mut one, "kept").await;
    let mut slow = Consumer::open(&mut one, &kept, "slow", 1).await;
    slow.granted().await;
    slow.delivered(1, 1).await;

    let mut stuck = Consumer::open(&mut one, &moved, "stuck", 100).await;
    stuck.granted().await;
    stuck.granted().await;
    let mut delivered = 0;
    while delivered < orders.len() {
        match stuck.next().await {
            Kind::Delivery(delivery) => delivered += delivery.events.len(),
            other => panic!("{other:?}"),
        }
    }
    let mut joined = Consumer::open(&mut other, &moved, "joined", 1).await;
    let (grant, reason, _) = stuck.revoking().await;
    assert_eq!((grant, reason), (2, MOVED));
    let since = Instant::now();
    let ended = stuck.next_within(LIMIT + EVENTUALLY).await;
    assert!(matches!(ended, Kind::Ended(ended) if (ended.grant, ended.reason()) == (2, MOVED)));
    let waited = since.elapsed();
    assert!(waited + Duration::from_secs(3) > LIMIT, "{waited:?}");
    let granted = joined.granted().await;
    assert_eq!((granted.segment, granted.next), (1, 0));
    // The first comes to its senses, too late to count.
    stuck.confirm(2, 1).await;
    stuck.release(2).await;
    stuck.confirm(1, 1).await;
    assert_eq!(stuck.confirmed().await.0, 1);
    assert_eq!(listed(&mut one, "moved").await.segments[1].next, 0);

    // A handler may take as long as it likes while nobody else is there.
    slow.confirm(1, 1).await;
    assert_eq!(slow.confirmed().await, (1, 1));
}

#[tokio::test]
async fn a_reset_starts_the_segments_again_and_what_was_under_way_does_not_count() {
    let (fixture, mut one, mut other) = two_nodes().await;
    append(&fixture, events("Placed", &["1", "2", "3"])).await;
    let mails = everything(&mut one, "mails").await;
    let mut consumer = Consumer::open(&mut one, &mails, "mailer", 10).await;
    let before = consumer.granted().await;
    consumer.delivered(1, 3).await;
    consumer.confirm(1, 2).await;
    assert_eq!(consumer.confirmed().await, (1, 2));

    let reset = ResetRequest {
        name: "mails".to_owned(),
        next: Some(1),
    };
    assert!(other.reset(reset.clone()).await.unwrap().into_inner().reset);
    let (grant, reason, _) = consumer.revoking().await;
    assert_eq!((grant, reason), (1, RESTARTED));
    consumer.confirm(1, 3).await;
    assert_eq!(consumer.ended().await, (1, RESTARTED), "without an answer to that");
    let after = consumer.granted().await;
    assert_eq!((after.grant, after.next), (2, 1));
    assert_ne!(after.source, before.source);
    assert_eq!(consumer.positions(2, 2).await, [1, 2]);
    consumer.confirm(2, 3).await;
    assert_eq!(consumer.confirmed().await, (2, 3));

    // With nothing under way there is nothing to wait for.
    other.reset(reset).await.unwrap();
    assert_eq!(consumer.ended().await, (2, RESTARTED));
    assert_eq!(consumer.granted().await.next, 1);
    assert_eq!(consumer.positions(3, 2).await, [1, 2]);

    // Another number of segments, too.
    let by_order = create(&mut one, "by-order", &[], by_order(), 1).await;
    let mut consumer = Consumer::open(&mut one, &by_order, "mailer", 10).await;
    consumer.granted().await;
    consumer.delivered(1, 3).await;
    let wider = ChangeRequest {
        name: "by-order".to_owned(),
        version: by_order.version.clone(),
        criteria: None,
        segments: Some(2),
    };
    other.change(wider).await.unwrap();
    assert_eq!(consumer.revoking().await.1, RESTARTED);
    // The segment that is new is there at once.
    assert_eq!(consumer.granted().await.segment, 1);
    consumer.release(1).await;
    loop {
        match consumer.next().await {
            Kind::Delivery(delivery) => assert_eq!(delivery.grant, 2),
            Kind::Ended(ended) => break assert_eq!((ended.grant, ended.reason()), (1, RESTARTED)),
            other => panic!("{other:?}"),
        }
    }
}

/// An event the old version of an application has no handler for must reach the new one, however
/// close to the change it is stored.
#[tokio::test]
async fn a_change_reaches_every_consumer_before_an_event_is_passed_over() {
    let (fixture, mut one, mut other) = two_nodes().await;
    let placed = criterion(&["Placed"], None);
    for round in 0..5 {
        let name = format!("mails-{round}");
        let start = i64::from(round) * 3;
        append(&fixture, events("Placed", &["1", "2"])).await;
        let request = CreateRequest {
            name: name.clone(),
            criteria: Some(Criteria {
                any: vec![placed.clone()],
            }),
            order: Some(Order { by: Some(one_by_one()) }),
            segments: 1,
            next: Some(start),
        };
        let old = one.create(request).await.unwrap().into_inner().subscription.unwrap();
        let mut before = Consumer::open(&mut one, &old, "old", 10).await;
        before.granted().await;
        assert_eq!(before.positions(1, 2).await, [start, start + 1]);
        before.confirm(1, start + 1).await;
        assert_eq!(before.confirmed().await, (1, start + 1));

        let grown = ChangeRequest {
            name: name.clone(),
            version: old.version.clone(),
            criteria: Some(Criteria {
                any: vec![placed.clone(), criterion(&["Shipped"], None)],
            }),
            segments: None,
        };
        let reply = other.change(grown).await.unwrap().into_inner();
        assert_eq!(reply.outcome(), change_reply::Outcome::Changed);
        append(&fixture, events("Shipped", &["1"])).await;
        let new = reply.subscription.unwrap();
        let mut after = Consumer::open(&mut other, &new, "new", 10).await;

        let (grant, reason, _) = before.revoking().await;
        assert_eq!((grant, reason), (1, CHANGED));
        before.confirm(1, start + 2).await;
        assert_eq!(before.ended().await, (1, CHANGED));
        assert_eq!(before.closed().await, closed::Reason::Changed);

        let granted = after.granted().await;
        assert_eq!(
            granted.next,
            start + 1,
            "what was confirmed after the change does not count"
        );
        assert_eq!(after.positions(granted.grant, 2).await, [start + 1, start + 2]);
        after.confirm(granted.grant, start + 3).await;
        after.confirmed().await;

        // The old version is told so when it opens again.
        let open = Open {
            name,
            version: old.version,
            consumer: "old".to_owned(),
            window: 1,
            tags: false,
        };
        let mut again = Consumer::send_first(&mut one, Some(Sent::Open(open))).await;
        assert_eq!(again.closed().await, closed::Reason::Changed);
    }
}

#[tokio::test]
async fn a_consumer_hears_that_its_subscription_is_gone() {
    let (fixture, mut one, mut other) = two_nodes().await;
    append(&fixture, events("Placed", &["1"])).await;
    let mails = everything(&mut one, "mails").await;
    let invoices = everything(&mut one, "invoices").await;
    let mut deleted = Consumer::open(&mut one, &mails, "mailer", 10).await;
    deleted.granted().await;
    deleted.delivered(1, 1).await;
    let mut without_context = Consumer::open(&mut one, &invoices, "biller", 10).await;
    without_context.granted().await;
    without_context.delivered(1, 1).await;

    let name = "mails".to_owned();
    assert!(other.delete(DeleteRequest { name }).await.unwrap().into_inner().deleted);
    assert_eq!(deleted.closed().await, closed::Reason::Deleted);

    let gone = reqwest::Client::new()
        .delete(format!("{}/api/v1/contexts/orders", fixture.http(0)))
        .send();
    assert!(gone.await.unwrap().status().is_success());
    assert_eq!(without_context.closed().await, closed::Reason::Deleted);
}

#[tokio::test]
async fn a_stream_opens_one_subscription_that_there_is() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    let mails = everything(&mut client, "mails").await;
    let open = Open {
        name: "mails".to_owned(),
        version: mails.version.clone(),
        consumer: "mailer".to_owned(),
        window: 1,
        tags: false,
    };
    for faulty in [
        None,
        Some(Sent::Release(Release { grant: 1 })),
        Some(Sent::Open(Open::default())),
        Some(Sent::Open(Open {
            name: String::new(),
            ..open.clone()
        })),
        Some(Sent::Open(Open {
            version: String::new(),
            ..open.clone()
        })),
        Some(Sent::Open(Open {
            consumer: String::new(),
            ..open.clone()
        })),
        Some(Sent::Open(Open {
            consumer: "c".repeat(256),
            ..open.clone()
        })),
        Some(Sent::Open(Open {
            window: 0,
            ..open.clone()
        })),
        Some(Sent::Open(Open {
            window: -1,
            ..open.clone()
        })),
    ] {
        let shown = format!("{faulty:?}");
        let refusal = Consumer::send_first(&mut client, faulty).await.end().await.unwrap_err();
        assert_eq!(refusal.code(), Code::InvalidArgument, "{shown}: {refusal}");
    }
    let missing = Open {
        name: "nobody".to_owned(),
        ..open.clone()
    };
    let mut consumer = Consumer::send_first(&mut client, Some(Sent::Open(missing))).await;
    assert_eq!(consumer.closed().await, closed::Reason::Missing);
    let mut nowhere = subscriptions(&fixture, 0, "nowhere").await;
    let mut consumer = Consumer::send_first(&mut nowhere, Some(Sent::Open(open))).await;
    assert_eq!(consumer.end().await.unwrap_err().code(), Code::NotFound);
}

#[tokio::test]
async fn what_a_consumer_may_not_send_ends_its_stream() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    append(&fixture, events("Placed", &["1", "2"])).await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    let mails = everything(&mut client, "mails").await;
    let open = Open {
        name: "mails".to_owned(),
        version: mails.version.clone(),
        consumer: "mailer".to_owned(),
        window: 1,
        tags: false,
    };
    let invalid = Code::InvalidArgument;
    let confirm = |grant, next| Some(Sent::Confirm(Confirm { grant, next }));
    for (faulty, expected) in [
        (None, invalid),
        (Some(Sent::Open(open)), invalid),
        (confirm(1, None), invalid),
        (confirm(1, Some(-1)), invalid),
        // The window has room for one of the two.
        (confirm(1, Some(2)), invalid),
        (confirm(2, Some(1)), invalid),
        (confirm(0, Some(1)), invalid),
        (Some(Sent::Release(Release { grant: 1 })), invalid),
        (Some(Sent::Release(Release { grant: 2 })), invalid),
        (
            Some(Sent::Failed(Failed {
                grant: 2,
                failure: "broken".to_owned(),
            })),
            invalid,
        ),
        (
            Some(Sent::Failed(Failed {
                grant: 1,
                failure: "x".repeat(4 * 1024 * 1024),
            })),
            Code::ResourceExhausted,
        ),
    ] {
        let shown: String = format!("{faulty:?}").chars().take(100).collect();
        let mut consumer = Consumer::open(&mut client, &mails, "mailer", 1).await;
        let grant = consumer.granted().await;
        assert_eq!(grant.next, 0, "nothing was confirmed: {shown}");
        consumer.delivered(1, 1).await;
        let requests = consumer.requests.as_ref().unwrap();
        requests.send(ConsumerMessage { kind: faulty }).await.unwrap();
        let refusal = consumer.end().await.unwrap_err();
        assert_eq!(refusal.code(), expected, "{shown}: {refusal}");
        becomes(&mut client, "mails", |listed| listed.segments[0].consumer.is_empty()).await;
    }
}

#[tokio::test]
async fn a_failure_is_shown_until_the_consumer_gets_on() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    append(&fixture, events("Placed", &["1", "2"])).await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    let mails = everything(&mut client, "mails").await;
    let mut consumer = Consumer::open(&mut client, &mails, "mailer", 10).await;
    consumer.granted().await;
    consumer.delivered(1, 2).await;
    let failed = |failure: &str| {
        Sent::Failed(Failed {
            grant: 1,
            failure: failure.to_owned(),
        })
    };
    // What was confirmed just before does not clear it.
    consumer.confirm(1, 1).await;
    consumer.send(failed("no such\0customer")).await;
    assert_eq!(consumer.confirmed().await, (1, 1));
    becomes(&mut client, "mails", |listed| {
        listed.segments[0].failure == "no such customer"
    })
    .await;
    consumer.send(failed(&"ä".repeat(5_000))).await;
    becomes(&mut client, "mails", |listed| {
        listed.segments[0].failure == "ä".repeat(4_096)
    })
    .await;
    consumer.quiet().await;
    consumer.confirm(1, 2).await;
    assert_eq!(consumer.confirmed().await, (1, 2));
    assert_eq!(listed(&mut client, "mails").await.segments[0].failure, "");
}

#[tokio::test]
async fn a_segment_moves_on_past_events_that_are_not_for_it_while_nothing_is_under_way() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    append(&fixture, events("Placed", &["1"])).await;
    let selected = [criterion(&["Placed"], None)];
    let mails = create(&mut client, "mails", &selected, one_by_one(), 1).await;
    let mut consumer = Consumer::open(&mut client, &mails, "mailer", 10).await;
    consumer.granted().await;
    consumer.delivered(1, 1).await;
    append(&fixture, events("Paid", &["1", "2", "3"])).await;
    // Longer than a position waits to be stored.
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert_eq!(listed(&mut client, "mails").await.segments[0].next, 0);

    consumer.confirm(1, 1).await;
    let (_, next) = consumer.confirmed().await;
    assert!(next >= 1, "{next}");
    append(&fixture, events("Paid", &["4", "5"])).await;
    let deadline = Instant::now() + Duration::from_secs(12);
    while listed(&mut client, "mails").await.segments[0].next != 6 {
        assert!(Instant::now() < deadline, "it does not move on");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    consumer.quiet().await;
    append(&fixture, events("Placed", &["6"])).await;
    assert_eq!(consumer.positions(1, 1).await, [6]);
}

#[tokio::test]
async fn an_event_with_two_values_of_a_tag_reaches_the_subscription_of_each() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    let mut both = order_event("Merged", "1");
    both.tags.push(order_tag("2"));
    append(
        &fixture,
        vec![order_event("Placed", "1"), both, order_event("Placed", "2")],
    )
    .await;
    for (order, expected) in [("1", [0, 1]), ("2", [1, 2])] {
        let of = [criterion(&[], Some(order))];
        let subscription = create(&mut client, order, &of, by_order(), 1).await;
        let mut consumer = Consumer::open(&mut client, &subscription, "c", 10).await;
        consumer.granted().await;
        assert_eq!(consumer.positions(1, 2).await, expected);
    }
}

#[tokio::test]
async fn large_events_come_in_messages_a_client_takes() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    let large = |bytes: usize| Event {
        payload: vec![7; bytes],
        ..order_event("Placed", "1")
    };
    let kib = 1024;
    append(&fixture, vec![large(600 * kib); 5]).await;
    append(&fixture, vec![large(2_000 * kib), large(10), large(10)]).await;
    let mails = everything(&mut client, "mails").await;
    let mut consumer = Consumer::open(&mut client, &mails, "mailer", 100).await;
    consumer.granted().await;
    let mut deliveries = Vec::new();
    while deliveries.iter().sum::<usize>() < 8 {
        match consumer.next().await {
            Kind::Delivery(delivery) => deliveries.push(delivery.events.len()),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(deliveries, [1, 1, 1, 1, 1, 1, 2]);
}

/// Its connection lives, and what it was not sent yet fits into the server: a message on the way
/// to it, and others that wait for that one.
#[tokio::test]
async fn a_client_that_takes_nothing_gives_up_its_segments_but_not_at_once() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let large = |_| Event {
        payload: vec![7; 64 * 1_024],
        ..order_event("Placed", "1")
    };
    append(&fixture, (0..40).map(large).collect()).await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    let mails = everything(&mut client, "mails").await;
    let mut narrow = narrow_subscriptions(&fixture, "orders").await;
    let mut stuck = Consumer::open(&mut narrow, &mails, "stuck", 1_000).await;
    stuck.granted().await;
    // A segment that its consumer was sent nothing of would go to the other one at once.
    let first = stuck.next().await;
    assert!(matches!(first, Kind::Delivery(_)), "{first:?}");
    let since = Instant::now();
    let holder = async |client: &mut Subscriptions| listed(client, "mails").await.segments[0].consumer.clone();
    assert_eq!(holder(&mut client).await, "stuck");

    // Longer than a consumer counts that is not renewed, and than one looks for others.
    let mut other = Consumer::open(&mut client, &mails, "other", 1).await;
    tokio::time::sleep(Duration::from_secs(13)).await;
    assert_eq!(holder(&mut client).await, "stuck");
    let granted = other.next_within(Duration::from_secs(40)).await;
    assert!(
        matches!(&granted, Kind::Granted(granted) if granted.next == 0),
        "{granted:?}"
    );
    let waited = since.elapsed();
    assert!(waited + Duration::from_secs(1) > LIMIT, "{waited:?}");
    stuck.was_given_up(since).await;
}

/// The old instances of an application finish what they have begun. What they have not begun is
/// the new ones' at once.
#[tokio::test]
async fn a_change_moves_what_nobody_is_at_without_waiting_for_the_rest() {
    let (fixture, mut one, mut other) = two_nodes().await;
    let placed = criterion(&["Placed"], None);
    let old = create(&mut one, "mails", std::slice::from_ref(&placed), by_order(), 4).await;
    append(&fixture, events("Placed", &["1"])).await;
    let mut before = Consumer::open(&mut one, &old, "old", 10).await;
    for _ in 0..4 {
        before.granted().await;
    }
    let Kind::Delivery(busy) = before.next().await else {
        panic!("an event")
    };
    let grown = ChangeRequest {
        name: "mails".to_owned(),
        version: old.version,
        criteria: Some(Criteria {
            any: vec![placed, criterion(&["Shipped"], None)],
        }),
        segments: None,
    };
    let new = other.change(grown).await.unwrap().into_inner().subscription.unwrap();
    let mut after = Consumer::open(&mut other, &new, "new", 10).await;
    let mut segments: Vec<i32> = Vec::new();
    for _ in 0..3 {
        segments.push(after.granted().await.segment);
    }
    assert!(
        !segments.contains(&i32::try_from(busy.grant - 1).unwrap()),
        "{segments:?}"
    );
    after.quiet().await;
    // It says that it is done with the last one, and is waited for no longer.
    loop {
        match before.next().await {
            Kind::Ended(ended) => assert_ne!(ended.grant, busy.grant),
            Kind::Revoking(revoking) => break assert_eq!(revoking.grant, busy.grant),
            other => panic!("{other:?}"),
        }
    }
    before.release(busy.grant).await;
    while let Kind::Ended(_) = before.next().await {}
    let last = after.granted().await;
    assert_eq!((last.segment, last.next), (i32::try_from(busy.grant - 1).unwrap(), 0));
    after.delivered(last.grant, 1).await;
}

#[tokio::test]
async fn a_window_has_a_limit() {
    const LIMIT: i64 = 10_000;
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    for _ in 0..101 {
        append(&fixture, vec![order_event("Placed", "1"); 100]).await;
    }
    let mut client = subscriptions(&fixture, 0, "orders").await;
    let mails = everything(&mut client, "mails").await;
    let mut consumer = Consumer::open(&mut client, &mails, "mailer", i32::MAX).await;
    consumer.granted().await;
    let positions = consumer.positions(1, 10_000).await;
    assert_eq!(positions, (0..LIMIT).collect::<Vec<_>>());
    consumer.quiet().await;
    consumer.confirm(1, 1).await;
    assert_eq!(consumer.confirmed().await, (1, 1));
    assert_eq!(consumer.positions(1, 1).await, [LIMIT]);
}

/// Consumers come and go on two nodes while events are stored and confirmed.
#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one scene")]
async fn no_event_is_passed_over_or_out_of_order_while_consumers_come_and_go() {
    const ORDERS: usize = 12;
    const ROUNDS: usize = 60;
    /// What was handled: the consumer, the order, and which of its events.
    type Handled = Arc<Mutex<Vec<(usize, String, i64)>>>;

    /// Handles a random part of what it gets, and leaves: in good order, or not.
    async fn work(mut client: Subscriptions, mails: Subscription, number: usize, handled: Handled) {
        let mut consumer = Consumer::open(&mut client, &mails, &format!("c-{number}"), 7).await;
        let until = Instant::now() + Duration::from_millis(300 + 170 * (number as u64 % 7));
        let mut revoked = Vec::new();
        while Instant::now() < until {
            let Ok(message) = tokio::time::timeout(Duration::from_millis(50), consumer.messages.message()).await else {
                continue;
            };
            match message.unwrap().unwrap().kind.unwrap() {
                Kind::Delivery(delivery) => {
                    for StoredEvent { position, event } in delivery.events {
                        if revoked.contains(&delivery.grant) {
                            break;
                        }
                        let order = event.unwrap().identifier;
                        handled.lock().unwrap().push((number, order, position));
                        if position % 3 != 0 {
                            consumer.confirm(delivery.grant, position + 1).await;
                        }
                    }
                }
                Kind::Revoking(revoking) => {
                    revoked.push(revoking.grant);
                    consumer.release(revoking.grant).await;
                }
                Kind::Granted(_) | Kind::Confirmed(_) | Kind::Ended(_) => {}
                other => panic!("{other:?}"),
            }
        }
        if number.is_multiple_of(2) {
            consumer.requests = None;
            while let Ok(Some(_)) = consumer.messages.message().await {}
        }
    }

    let (fixture, mut one, other) = two_nodes().await;
    let mails = create(&mut one, "mails", &[], by_order(), 4).await;
    let handled: Handled = Arc::default();
    let mut workers = JoinSet::new();
    for lane in 0..4 {
        let clients = [one.clone(), other.clone()];
        let (mails, handled) = (mails.clone(), Arc::clone(&handled));
        workers.spawn(async move {
            for turn in 0..8 {
                let number = turn * 4 + lane;
                let client = clients[(turn + lane) % 2].clone();
                work(client, mails.clone(), number, Arc::clone(&handled)).await;
            }
        });
    }
    let orders: Vec<String> = (0..ORDERS).map(|order| order.to_string()).collect();
    let orders: Vec<&str> = orders.iter().map(String::as_str).collect();
    for _ in 0..ROUNDS {
        append(&fixture, events("Placed", &orders)).await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    while let Some(done) = workers.join_next().await {
        done.unwrap();
    }

    // The last one gets the rest.
    let total = i64::try_from(ORDERS * ROUNDS).unwrap();
    let mut last = Consumer::open(&mut one, &mails, "last", 100).await;
    let mut done = HashMap::new();
    let deadline = Instant::now() + EVENTUALLY * 2;
    loop {
        let listed = listed(&mut one, "mails").await;
        if listed.segments.iter().all(|segment| segment.next == total) {
            break;
        }
        assert!(Instant::now() < deadline, "{listed:?}");
        while let Ok(message) = tokio::time::timeout(QUIET, last.messages.message()).await {
            if let Some(Kind::Delivery(delivery)) = message.unwrap().unwrap().kind {
                let position = delivery.events.last().unwrap().position;
                for StoredEvent { position, event } in delivery.events {
                    handled.lock().unwrap().push((99, event.unwrap().identifier, position));
                }
                done.insert(delivery.grant, position);
                last.confirm(delivery.grant, position + 1).await;
            }
        }
    }

    let handled = handled.lock().unwrap();
    let mut by_order: BTreeMap<&str, Vec<i64>> = BTreeMap::new();
    for (_, order, position) in handled.iter() {
        by_order.entry(order).or_default().push(*position);
    }
    assert_eq!(by_order.len(), ORDERS);
    let mut seen = 0;
    for (order, positions) in by_order {
        // An event may come again, and those after it with it, but none before the ones before it.
        let mut furthest = -1;
        for position in positions {
            let next = furthest + i64::try_from(ORDERS).unwrap();
            if position > furthest {
                assert!(
                    furthest == -1 || position == next,
                    "{order}: {position} after {furthest}"
                );
                furthest = position;
                seen += 1;
            }
        }
    }
    assert_eq!(seen, total, "every event was handled");
}

#[tokio::test]
async fn a_consumer_goes_on_with_the_events_there_are_after_the_database_lost_some() {
    if common::embedded() {
        return;
    }
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    append(&fixture, events("Placed", &["1", "2", "3", "4", "5"])).await;
    let mails = everything(&mut client, "mails").await;
    let mut consumer = Consumer::open(&mut client, &mails, "mailer", 10).await;
    let before = consumer.granted().await;
    consumer.delivered(1, 5).await;
    consumer.confirm(1, 2).await;
    assert_eq!(consumer.confirmed().await, (1, 2));

    fixture
        .in_database(
            "DELETE FROM dcb_events WHERE sequence >= 3; UPDATE contexts SET next_token = 3 WHERE name = 'orders'; \
             SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'LISTEN%'",
        )
        .await;
    consumer.confirm(1, 5).await;
    let mut ended = consumer.next().await;
    if matches!(ended, Kind::Revoking(_)) {
        ended = consumer.next().await;
    }
    assert!(matches!(ended, Kind::Ended(ended) if ended.reason() == RESTARTED));
    let after = consumer.granted().await;
    assert_eq!((after.grant, after.next, after.source), (2, 2, before.source));
    append(&fixture, events("Shipped", &["9"])).await;
    let events = consumer.delivered(2, 2).await;
    let shown: Vec<_> = events
        .iter()
        .map(|stored| (stored.position, stored.event.as_ref().unwrap().identifier.as_str()))
        .collect();
    assert_eq!(shown, [(2, "Placed-3"), (3, "Shipped-9")]);
}

/// While nobody can say that they are there, nobody is taken for gone.
#[tokio::test]
async fn an_idle_consumer_outlasts_a_database_that_was_away() {
    if common::embedded() {
        return;
    }
    let (fixture, mut one, mut other) = two_nodes().await;
    append(&fixture, events("Placed", &["1"])).await;
    let mails = everything(&mut one, "mails").await;
    let mut first = Consumer::open(&mut one, &mails, "first", 10).await;
    first.granted().await;
    first.delivered(1, 1).await;
    first.confirm(1, 1).await;
    first.confirmed().await;

    // Longer than the others wait for one that says nothing.
    fixture
        .in_database("BEGIN; LOCK TABLE persistent_stream_connections, persistent_streams; SELECT pg_sleep(12); COMMIT")
        .await;
    append(&fixture, events("Placed", &["2"])).await;
    // It goes on, or its stream ended without a word on the subscription, and it opens again.
    let message = tokio::time::timeout(EVENTUALLY, first.messages.message()).await;
    if let Ok(Some(message)) = message.expect("it is heard of") {
        assert!(matches!(message.kind, Some(Kind::Delivery(_))), "{message:?}");
    } else {
        let mut again = Consumer::open(&mut other, &mails, "again", 10).await;
        assert_eq!(again.granted().await.next, 1);
        assert_eq!(again.positions(1, 1).await, [1]);
    }
}

/// A consumer whose stream ended with the database cannot be removed until that is back. Left
/// there, it would keep its segments for 10 seconds from then on.
#[tokio::test]
async fn a_consumer_that_ended_while_the_database_was_away_keeps_no_segment() {
    if common::embedded() {
        return;
    }
    let mut fixture = Fixture::without_servers("node", Access::open()).await;
    let (_, address) = fixture.database_url().rsplit_once('@').unwrap();
    let (address, database) = address.split_once('/').unwrap();
    let relay = Proxy::start(address).await;
    let relayed = format!("postgres://postgres:postgres@127.0.0.1:{}/{database}", relay.port());
    fixture.reach_database_at(relayed);
    fixture.add_server().await;
    fixture.context("orders").await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    append(&fixture, events("Placed", &["1"])).await;
    let mails = everything(&mut client, "mails").await;
    let mut first = Consumer::open(&mut client, &mails, "first", 10).await;
    first.granted().await;
    first.delivered(1, 1).await;

    relay.disable();
    first.confirm(1, 1).await;
    first.end().await.expect_err("the database is away");
    // Longer than a connection to the database may be idle and still be used without being asked.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    relay.enable();

    let mut again = Consumer::open(&mut client, &mails, "again", 10).await;
    let granted = tokio::time::timeout(Duration::from_secs(5), again.granted()).await;
    let granted = granted.expect("the segment is free soon after the database is back");
    assert_eq!(granted.next, 0);
}

/// A position is stored for what was looked at, so a replica that stands still, or shows another
/// context of the name, has no say in it.
#[tokio::test]
async fn a_replica_that_is_behind_holds_up_no_subscription_and_loses_it_nothing() {
    if common::embedded() {
        return;
    }
    let mut fixture = Fixture::without_servers("consume-replica", lamport_server::Access::open()).await;
    fixture.add_replica().await;
    fixture.add_server().await;
    fixture.context("orders").await;
    append(&fixture, events("Old", &["1", "2", "3", "4", "5", "6"])).await;
    let shown = "SELECT next_token FROM contexts WHERE name = 'orders'";
    let deadline = Instant::now() + EVENTUALLY;
    while fixture.in_replica(shown).await != "6" {
        assert!(Instant::now() < deadline, "the replica does not follow");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    fixture.pause_replica().await;

    let gone = reqwest::Client::new()
        .delete(format!("{}/api/v1/contexts/orders", fixture.http(0)))
        .send();
    assert!(gone.await.unwrap().status().is_success());
    fixture.context("orders").await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    let mails = everything(&mut client, "mails").await;
    let mut consumer = Consumer::open(&mut client, &mails, "mailer", 10).await;
    assert_eq!(consumer.granted().await.next, 0);
    consumer.quiet().await;
    append(&fixture, events("New", &["1", "2"])).await;
    let events = consumer.delivered(1, 2).await;
    assert!(events.iter().all(|stored| stored.event.as_ref().unwrap().name == "New"));
    consumer.confirm(1, 2).await;
    assert_eq!(consumer.confirmed().await, (1, 2));
    fixture.resume_replica().await;
}

#[tokio::test]
async fn consuming_needs_the_role_to_read() {
    let issuer = Issuer::new();
    let fixture = Fixture::start_with(issuer.access().await).await;
    let consume = async |permission: &str| {
        let bearer = format!("Bearer {}", issuer.token("somebody", &[permission]));
        let mut client = subscriptions_with(&fixture, 0, &[("authorization", &bearer)]).await;
        let open = Open {
            name: "mails".to_owned(),
            version: "1".to_owned(),
            consumer: "mailer".to_owned(),
            window: 1,
            tags: false,
        };
        let open = ConsumerMessage {
            kind: Some(Sent::Open(open)),
        };
        match client.consume(tokio_stream::iter([open])).await {
            Ok(messages) => messages.into_inner().message().await.unwrap_err().code(),
            Err(refusal) => refusal.code(),
        }
    };
    // It got as far as there being no such context.
    assert_eq!(consume("default:read").await, Code::NotFound);
    assert_eq!(consume("default:worker").await, Code::PermissionDenied);
    assert_eq!(consume("orders:read").await, Code::PermissionDenied);
}

/// Other events come to the positions of those that were lost, faster than a consumer looks at
/// its segments.
#[tokio::test]
async fn what_replaces_events_the_database_lost_is_not_passed_over() {
    if common::embedded() {
        return;
    }
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    append(&fixture, vec![order_event("Placed", "1"); 40]).await;
    let mails = everything(&mut client, "mails").await;
    let mut consumer = Consumer::open(&mut client, &mails, "mailer", 1_000).await;
    consumer.granted().await;
    consumer.delivered(1, 40).await;
    consumer.confirm(1, 5).await;
    consumer.confirmed().await;
    fixture
        .in_database(
            "DELETE FROM dcb_events WHERE sequence >= 5; UPDATE contexts SET next_token = 5 WHERE name = 'orders'; \
             SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'LISTEN%'",
        )
        .await;
    for _ in 0..50 {
        append(&fixture, events("Shipped", &["9"])).await;
    }
    let mut grant = 1;
    let mut shipped = Vec::new();
    while shipped.last() != Some(&54) {
        match consumer.next().await {
            Kind::Delivery(delivery) => {
                assert_eq!(delivery.grant, grant);
                shipped.extend(delivery.events.iter().map(|event| event.position));
            }
            Kind::Revoking(revoking) => consumer.release(revoking.grant).await,
            Kind::Ended(ended) => assert_eq!(ended.reason(), RESTARTED),
            Kind::Granted(granted) => {
                assert_eq!(granted.next, 5);
                grant = granted.grant;
                shipped.clear();
            }
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(shipped, (5..55).collect::<Vec<_>>());
}

/// Its handlers get the time that the node waits for its clients. Nobody else has their events
/// meanwhile, and what they finish is not handled again.
#[tokio::test]
async fn a_node_that_stops_lets_handlers_finish_before_their_segment_moves() {
    if common::embedded() {
        return;
    }
    let (mut fixture, mut one, mut other) = two_nodes_that_wait(Duration::from_secs(12)).await;
    append(&fixture, events("Placed", &["1", "2"])).await;
    let mails = everything(&mut one, "mails").await;
    let mut leaving = Consumer::open(&mut other, &mails, "leaving", 10).await;
    leaving.granted().await;
    leaving.delivered(1, 2).await;

    let handled = async {
        let (grant, reason, left) = leaving.revoking().await;
        assert_eq!((grant, reason), (1, MOVED));
        // Three quarters of 12 seconds.
        assert!(
            left > Duration::from_secs(5) && left <= Duration::from_secs(9),
            "{left:?}"
        );
        let mut staying = Consumer::open(&mut one, &mails, "staying", 10).await;
        staying.quiet().await;
        leaving.confirm(1, 2).await;
        assert_eq!(leaving.confirmed().await, (1, 2));
        assert_eq!(leaving.ended().await, (1, MOVED));
        assert_eq!(leaving.end().await.unwrap_err().code(), Code::Unavailable);
        staying
    };
    let ((), mut staying) = tokio::join!(fixture.stop(1), handled);
    assert_eq!(staying.granted().await.next, 2);
}

/// A stop is noticed while the database is slow to answer a read: the time that handlers have
/// runs already.
#[tokio::test]
async fn a_node_that_stops_says_so_while_it_reads() {
    if common::embedded() {
        return;
    }
    let (mut fixture, mut one, mut other) = two_nodes_that_wait(Duration::from_secs(12)).await;
    append(&fixture, events("Placed", &["1", "2", "3", "4", "5", "6"])).await;
    let mails = create(&mut one, "mails", &[], by_order(), 2).await;
    let mut consumer = Consumer::open(&mut other, &mails, "leaving", 1).await;
    consumer.granted().await;
    consumer.granted().await;
    // It has as much of both as it may, and so has nothing to read.
    let read = consumer.positions(1, 1).await[0];
    consumer.delivered(2, 1).await;

    let mut database = sqlx::PgConnection::connect(fixture.database_url()).await.unwrap();
    let mut lock = database.begin().await.unwrap();
    sqlx::query("LOCK TABLE dcb_events").execute(&mut *lock).await.unwrap();
    consumer.confirm(1, read + 1).await;
    consumer.confirmed().await;
    consumer.quiet().await;
    let told = async {
        assert_eq!(consumer.ended().await, (1, MOVED));
        let (grant, reason, left) = consumer.revoking().await;
        assert_eq!((grant, reason), (2, MOVED));
        assert!(left > Duration::from_secs(5), "{left:?}");
        consumer.release(2).await;
        assert_eq!(consumer.ended().await, (2, MOVED));
        assert_eq!(consumer.end().await.unwrap_err().code(), Code::Unavailable);
    };
    tokio::join!(fixture.stop(1), told);
    lock.rollback().await.unwrap();
}

/// The others need not wait until they take the consumers of the node for gone, also if one of
/// them is not done in time.
#[tokio::test]
async fn a_node_that_stops_gives_its_segments_back() {
    if common::embedded() {
        return;
    }
    let (mut fixture, mut one, mut other) = two_nodes_that_wait(Duration::from_secs(4)).await;
    append(&fixture, events("Placed", &["1", "2"])).await;
    let mails = everything(&mut one, "mails").await;
    let mut leaving = Consumer::open(&mut other, &mails, "leaving", 10).await;
    leaving.granted().await;
    leaving.delivered(1, 2).await;
    leaving.confirm(1, 1).await;
    leaving.confirmed().await;

    fixture.stop(1).await;
    // By now the process would be gone.
    let left = listed(&mut one, "mails").await.segments.remove(0);
    assert_eq!((left.next, left.consumer.as_str()), (1, ""));
    leaving.revoking().await;
    assert_eq!(leaving.ended().await, (1, MOVED));
    assert_eq!(leaving.end().await.unwrap_err().code(), Code::Unavailable);
    let mut staying = Consumer::open(&mut one, &mails, "staying", 10).await;
    assert_eq!(staying.granted().await.next, 1);
}

/// A client that reads slowly is heard all the same: what it confirmed does not come again if it
/// then loses its segments.
#[tokio::test]
async fn what_a_client_confirms_counts_while_it_takes_nothing() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    append(&fixture, events("Placed", &["1", "2"])).await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    let mails = everything(&mut client, "mails").await;
    let mut narrow = narrow_subscriptions(&fixture, "orders").await;
    let mut slow = Consumer::open(&mut narrow, &mails, "slow", 1_000).await;
    slow.granted().await;
    slow.delivered(1, 2).await;
    // More than fits on the way to it and into the server, which has two pages of 4 MiB there.
    let large = |_| Event {
        payload: vec![7; 64 * 1_024],
        ..order_event("Placed", "1")
    };
    for _ in 0..12 {
        append(&fixture, (0..20).map(large).collect()).await;
    }
    tokio::time::sleep(QUIET).await;

    slow.confirm(1, 2).await;
    becomes(&mut client, "mails", |listed| listed.segments[0].next == 2).await;
}

/// A consumer that waits long for the database to answer a read is there all the same.
#[tokio::test]
async fn a_slow_read_costs_a_consumer_no_segment() {
    if common::embedded() {
        return;
    }
    let (fixture, mut one, mut other) = two_nodes().await;
    append(&fixture, events("Placed", &["1", "2", "3", "4", "5", "6"])).await;
    let mails = create(&mut one, "mails", &[], by_order(), 2).await;
    let mut first = Consumer::open(&mut one, &mails, "first", 1).await;
    first.granted().await;
    first.granted().await;
    // It has as much of both as it may, and so has nothing to read.
    first.delivered(1, 1).await;
    first.delivered(2, 1).await;
    // Longer than a consumer waits before it takes others for gone.
    tokio::time::sleep(Duration::from_secs(10)).await;

    let locked = "BEGIN; LOCK TABLE dcb_events; SELECT pg_sleep(14); COMMIT";
    let lock = fixture.in_database(locked);
    let second = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let mut second = Consumer::open(&mut other, &mails, "second", 1).await;
        let (grant, _, _) = first.revoking().await;
        first.release(grant).await;
        assert_eq!(first.ended().await, (grant, MOVED));
        assert_eq!(second.granted().await.next, 0);
        second
    };
    let (_, mut second) = tokio::join!(lock, second);
    second.delivered(1, 1).await;
    first.quiet().await;
}

/// Small events leave the node together, so that the last one is on its way when the client's
/// window is full: that it was handed over does not say that it was taken.
#[tokio::test]
async fn a_client_that_takes_no_small_events_gives_up_its_segments_too() {
    let fixture = Fixture::start().await;
    fixture.context("orders").await;
    let mut client = subscriptions(&fixture, 0, "orders").await;
    let mails = everything(&mut client, "mails").await;
    let mut narrow = narrow_subscriptions(&fixture, "orders").await;
    let mut stuck = Consumer::open(&mut narrow, &mails, "stuck", 10_000).await;
    becomes(&mut client, "mails", |listed| listed.segments[0].consumer == "stuck").await;
    let small = || Event {
        payload: vec![7; 2_000],
        ..order_event("Placed", "1")
    };
    // One by one, as they are stored, and more than fits on the way to the client.
    for _ in 0..100 {
        append(&fixture, vec![small()]).await;
    }
    let since = Instant::now();
    let mut other = Consumer::open(&mut client, &mails, "other", 1).await;
    let granted = other.next_within(LIMIT + EVENTUALLY).await;
    assert!(
        matches!(&granted, Kind::Granted(granted) if granted.next == 0),
        "{granted:?}"
    );
    stuck.was_given_up(since).await;
}

//! Events that another node stored, read once for all the streams that follow them here.
//!
//! Two nodes: the first leads and stores, and streams of every kind follow on the second.

use lamport_tests as common;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::connector::EventStream;
use common::native::{Events, Subscriptions, client, criterion, order_event, subscriptions};
use common::{EVENTUALLY, Fixture, QUIET, subscribe};
use lamport_eventstore::{EventStore, Node};
use lamport_frontend::proto::grpc::event::QueryEventsRequest;
use lamport_frontend::proto::grpc::event::dcb::StreamEventsRequest;
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::query_events_response::Data;
use lamport_frontend::proto::grpc::event::query_value::Data as Value;
use lamport_frontend::proto::grpc::streams::persistent_stream_service_client::PersistentStreamServiceClient;
use lamport_frontend::proto::grpc::streams::stream_request::Request as Action;
use lamport_frontend::proto::grpc::streams::stream_signal::Type as Signal;
use lamport_frontend::proto::grpc::streams::{
    InitializationProperties, Open as OpenStream, Requests, SequencingPolicy, StreamRequest,
};
use lamport_frontend_native::proto::consumer_message::Kind as Sent;
use lamport_frontend_native::proto::order::By;
use lamport_frontend_native::proto::subscription_message::Kind;
use lamport_frontend_native::proto::{
    AppendRequest, Confirm, ConsumerMessage, CreateRequest, Criteria, Event, Everything, Open, Order, ReadRequest,
    Release, Subscription,
};
use lamport_persistence::{NewDcbEvent, Store};
use lamport_server::Access;
use sqlx::Connection as _;
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinSet};
use tokio::time::Instant;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::ReceiverStream;

/// The node the streams are on, which does not lead.
const HERE: usize = 1;

/// More events than a node keeps in memory for one context.
const MORE_THAN_MEMORY: usize = 5_000;

/// The name of the events that narrow streams select.
const RARE: &str = "Paid";

/// The events a stream got, as position and name, in the order they came.
type Log = Arc<Mutex<Vec<(i64, String)>>>;

/// A stream that writes down what it gets.
struct Follower {
    kind: &'static str,
    got: Log,
    /// Whether it asked for [`RARE`] events only.
    narrow: bool,
    /// Whether events may come in another order than they were stored in.
    unordered: bool,
    task: AbortHandle,
}

/// The context `orders`, what was stored in it, and the streams that follow it.
struct Orders {
    fixture: Fixture,
    writer: Events,
    /// The names of the events, each at its position.
    stored: Vec<String>,
    followers: Vec<Follower>,
    tasks: JoinSet<()>,
}

impl Orders {
    async fn start(prefix: &str) -> Self {
        let fixture = Fixture::start_as(prefix, Access::open()).await;
        fixture.require_postgres();
        fixture.context("orders").await;
        Self::with_another_node(fixture).await
    }

    /// Adds the node of the streams to `fixture`.
    async fn with_another_node(mut fixture: Fixture) -> Self {
        assert_eq!(fixture.add_server().await, HERE);
        let writer = client(&fixture, 0, "orders").await;
        Self {
            fixture,
            writer,
            stored: Vec::new(),
            followers: Vec::new(),
            tasks: JoinSet::new(),
        }
    }

    /// Stores one event for each of `names`, all in one append.
    async fn append(&mut self, names: &[&str]) {
        // A name of its own for each, which decides the segment it goes to.
        let events = (self.stored.len()..).zip(names).map(|(position, name)| Event {
            identifier: position.to_string(),
            ..order_event(name, "1")
        });
        let request = AppendRequest {
            events: events.collect(),
            ..AppendRequest::default()
        };
        self.writer.append(request).await.unwrap();
        self.stored.extend(names.iter().map(|name| (*name).to_owned()));
    }

    /// Stores `count` events in as many appends, the last of which everybody wants.
    async fn append_one_by_one(&mut self, count: usize) {
        for _ in 1..count {
            self.append(&["Placed"]).await;
        }
        self.append(&[RARE]).await;
    }

    /// Stores more events than memory holds, and one that everybody wants after them.
    async fn burst(&mut self) {
        for _ in 0..MORE_THAN_MEMORY / 500 {
            self.append(&["Placed"; 500]).await;
        }
        self.append(&[RARE]).await;
    }

    fn follow<F>(&mut self, kind: &'static str, stream: impl FnOnce(Log) -> F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let got = Log::default();
        let task = self.tasks.spawn(stream(Arc::clone(&got)));
        self.followers.push(Follower {
            kind,
            got,
            narrow: false,
            unordered: false,
            task,
        });
    }

    /// Follows with a read of Lamport's own protocol, `narrow` or of every event.
    async fn read(&mut self, narrow: bool) {
        let mut client = client(&self.fixture, HERE, "orders").await;
        self.follow("read", |got| async move {
            let request = ReadRequest {
                follow: true,
                criteria: narrow.then(|| criterion(&[RARE], None)).into_iter().collect(),
                ..ReadRequest::default()
            };
            let mut replies = client.read(request).await.unwrap().into_inner();
            while let Some(Ok(reply)) = replies.next().await {
                for event in reply.events {
                    note(&got, event.position, &event.event.unwrap().name);
                }
            }
        });
        self.followers.last_mut().unwrap().narrow = narrow;
    }

    /// Follows as the only consumer of a subscription of its own to every event.
    async fn consume(&mut self, name: &'static str) {
        self.compete(name, 1).await;
    }

    /// Waits until the database answers the `question` with yes.
    async fn until_database_says(&self, question: &str) {
        let deadline = Instant::now() + EVENTUALLY;
        while self.fixture.in_database(question).await != "t" {
            assert!(Instant::now() < deadline, "not so: {question}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Follows as so many `consumers` of one subscription, which has one segment. One of them has
    /// it at a time.
    async fn compete(&mut self, name: &'static str, consumers: usize) {
        let mut client = subscriptions(&self.fixture, HERE, "orders").await;
        let request = CreateRequest {
            name: name.to_owned(),
            criteria: Some(Criteria::default()),
            order: Some(Order {
                by: Some(By::Everything(Everything {})),
            }),
            segments: 1,
            next: Some(0),
        };
        let subscription = client.create(request).await.unwrap().into_inner().subscription.unwrap();
        self.follow("consumer", |got| async move {
            let consumers = (0..consumers).map(|_| consumer(client.clone(), subscription.clone(), Arc::clone(&got)));
            let mut consumers: JoinSet<()> = consumers.collect();
            while let Some(ended) = consumers.join_next().await {
                ended.unwrap();
            }
        });
    }

    /// Follows with the tagged stream of Axon Server's protocol.
    async fn stream(&mut self) {
        let mut store = DcbEventStoreClient::new(self.fixture.channel_to(HERE, "orders").await);
        self.follow("tagged stream", |got| async move {
            let mut events = subscribe(async move { store.stream(StreamEventsRequest::default()).await });
            while let Some(reply) = events.next_within(Duration::from_secs(3_600)).await {
                let event = reply.event.unwrap();
                note(&got, event.sequence, &event.event.unwrap().name);
            }
        });
    }

    /// Follows with the tracking stream of Axon Server's protocol.
    async fn track(&mut self) {
        let store = EventStoreClient::new(self.fixture.channel_to(HERE, "orders").await);
        self.follow("tracking stream", |got| async move {
            let mut events = EventStream::open(&store, -1, 1_000);
            while let Some(event) = events.next_within(Duration::from_secs(3_600)).await {
                note(&got, event.token, &event.event.unwrap().payload.unwrap().r#type);
            }
        });
    }

    /// Follows with a persistent stream that has `segments`, all of them here.
    async fn persist(&mut self, segments: i32) {
        let mut client = PersistentStreamServiceClient::new(self.fixture.channel_to(HERE, "orders").await);
        self.follow("persistent stream", |got| async move {
            let (requests, outbound) = mpsc::channel(1_024);
            let send = async |action| {
                let request = StreamRequest { request: Some(action) };
                requests.send(request).await.unwrap();
            };
            let created = InitializationProperties {
                segments,
                initial_position: 0,
                sequencing_policy: Some(SequencingPolicy {
                    policy_name: "FullConcurrencyPolicy".to_owned(),
                    parameter: Vec::new(),
                }),
                filter: String::new(),
                stream_name: "projection".to_owned(),
            };
            send(Action::Open(OpenStream {
                stream_id: "projection".to_owned(),
                client_id: "client".to_owned(),
                initialization_properties: Some(created),
            }))
            .await;
            let mut signals = client
                .open_stream(ReceiverStream::new(outbound))
                .await
                .unwrap()
                .into_inner();
            let mut last = BTreeMap::new();
            while let Some(Ok(signal)) = signals.next().await {
                match signal.r#type {
                    Some(Signal::Open(_)) => {
                        send(Action::Requests(Requests {
                            segment: signal.segment,
                            requests: 1_000_000,
                        }))
                        .await;
                    }
                    Some(Signal::Event(delivered)) => {
                        let event = delivered.event.unwrap();
                        let before = last.insert(signal.segment, event.token);
                        assert!(before < Some(event.token), "in order within a segment");
                        note(&got, event.token, &event.event.unwrap().payload.unwrap().r#type);
                    }
                    // The stream ends with its context.
                    Some(Signal::Closed(_)) => {}
                    other => panic!("not of a segment: {other:?}"),
                }
            }
        });
        // Its segments do not wait for each other.
        self.followers.last_mut().unwrap().unordered = true;
    }

    /// Follows with a live query, which shows what is stored newest first, and then what comes.
    async fn query(&mut self) {
        let mut store = EventStoreClient::new(self.fixture.channel_to(HERE, "orders").await);
        self.follow("live query", |got| async move {
            let request = QueryEventsRequest {
                query: "token >= 0".to_owned(),
                live_events: true,
                number_of_permits: 1_000_000,
                ..QueryEventsRequest::default()
            };
            // The call goes on for as long as its requests do, whether or not anybody reads.
            let (more, requests) = mpsc::channel(1);
            more.send(request).await.unwrap();
            let requests = ReceiverStream::new(requests);
            let mut rows = subscribe(async move { store.query_events(requests).await });
            while let Some(message) = rows.next_within(Duration::from_secs(3_600)).await {
                let Some(Data::Row(mut row)) = message.data else {
                    continue;
                };
                let mut value = |column| row.values.remove(column).and_then(|value| value.data);
                // One without is the count of the others.
                if let Some(Value::NumberValue(position)) = value("token") {
                    let Some(Value::TextValue(name)) = value("type") else {
                        panic!("an event has a type")
                    };
                    note(&got, position, &name);
                }
            }
        });
        self.followers.last_mut().unwrap().unordered = true;
    }

    /// Has 20 streams follow, of every kind there is.
    async fn follow_in_every_way(&mut self) {
        for narrow in [true, true, true, true, true, false, false, false, false] {
            self.read(narrow).await;
        }
        self.query().await;
        for name in ["mails", "invoices", "stock"] {
            self.consume(name).await;
            self.stream().await;
            self.track().await;
        }
        self.persist(3).await;
        assert_eq!(self.followers.len(), 20);
    }

    /// Leaves with the streams that came after the first `count`.
    fn leave_all_but(&mut self, count: usize) {
        for follower in self.followers.drain(count..) {
            follower.task.abort();
        }
    }

    /// Waits until every stream got everything it wants, each event once and in order. That may
    /// take long, as long as somebody gets something.
    async fn everyone_has_all(&self) {
        let mut before = 0;
        let mut deadline = Instant::now() + EVENTUALLY;
        loop {
            for follower in &self.followers {
                assert!(!follower.task.is_finished(), "a {} ended", follower.kind);
            }
            let lacks: Vec<_> = self.followers.iter().filter_map(|one| self.lack(one)).collect();
            if lacks.is_empty() {
                return;
            }
            let got = self.followers.iter().map(|one| one.got.lock().unwrap().len()).sum();
            if got != before {
                (before, deadline) = (got, Instant::now() + EVENTUALLY);
            }
            assert!(Instant::now() < deadline, "of {} events: {lacks:?}", self.stored.len());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Says how much `follower` got if that is not all yet. Fails if it got anything else.
    fn lack(&self, follower: &Follower) -> Option<String> {
        let mut got = follower.got.lock().unwrap().clone();
        if follower.unordered {
            got.sort_unstable();
        }
        let positions = (0..).zip(&self.stored);
        let wanted = positions.filter(|(_, name)| !follower.narrow || *name == RARE);
        let wanted: Vec<_> = wanted.map(|(position, name)| (position, name.clone())).collect();
        if got == wanted {
            return None;
        }
        let in_order = follower.unordered || wanted.starts_with(&got);
        let once = got.windows(2).all(|two| two[0].0 < two[1].0);
        assert!(
            in_order && once && got.len() < wanted.len(),
            "{}: {:?} of {:?}",
            follower.kind,
            got.iter().rev().take(5).collect::<Vec<_>>(),
            wanted.iter().rev().take(5).collect::<Vec<_>>()
        );
        Some(format!("{} has {}", follower.kind, got.len()))
    }

    /// Waits until everyone has everything, and asserts that nothing more comes.
    async fn everyone_has_all_and_no_more(&self) {
        self.everyone_has_all().await;
        tokio::time::sleep(QUIET).await;
        self.everyone_has_all().await;
    }

    /// Appends events one by one until those of the other node are read once for everybody.
    async fn until_shared(&mut self) {
        let deadline = Instant::now() + EVENTUALLY;
        loop {
            let before = self.reads().await;
            self.append(&[RARE]).await;
            self.everyone_has_all().await;
            let after = self.reads().await;
            if after.once > before.once && after.themselves == before.themselves {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "each stream still reads for itself: {after:?}"
            );
        }
    }

    /// Appends events, each of which spares the streams of `kind` that many `reads`.
    async fn spares_reads(&mut self, reads: u64, kind: &str) {
        let before = self.reads().await;
        for _ in 0..10 {
            self.append(&["Placed"]).await;
            self.everyone_has_all().await;
        }
        let after = self.reads().await;
        let spared = after.from_memory - before.from_memory;
        assert!(spared >= 10 * reads, "a {kind} reads for itself: {before:?}, {after:?}");
    }

    /// Appends events until the node of the streams reads none of them, because all have left.
    async fn until_nothing_is_read(&mut self) {
        let deadline = Instant::now() + EVENTUALLY;
        loop {
            let before = self.reads().await;
            self.append(&["Placed"]).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            let after = self.reads().await;
            if after == before {
                return;
            }
            assert!(Instant::now() < deadline, "somebody stayed: {before:?}, {after:?}");
        }
    }

    /// The reads of the node the streams are on, so far.
    async fn reads(&self) -> Reads {
        let scraped = reqwest::get(self.fixture.metrics(HERE)).await.unwrap();
        let scraped = scraped.text().await.unwrap();
        let node = format!("node=\"{}\"", self.fixture.node(HERE));
        let count = |metric: &str, label: &str| {
            let mut lines = scraped.lines();
            let line = lines.find(|line| line.starts_with(metric) && line.contains(&node) && line.contains(label));
            line.map_or(0, |line| line.rsplit(' ').next().unwrap().parse().unwrap())
        };
        Reads {
            once: count("lamport_shared_reads_total{", ""),
            themselves: count("lamport_follower_reads_total{", "source=\"database\""),
            from_memory: count("lamport_follower_reads_total{", "source=\"shared\""),
        }
    }

    /// Has the node `leader` give up `orders` to the other one.
    fn give_up(&self, leader: usize) -> impl Future<Output = ()> + use<> {
        let release = format!("{}/api/v1/cluster/groups/orders/release", self.fixture.http(leader));
        async {
            let answered = reqwest::Client::new().post(release).send().await.unwrap();
            assert_eq!(answered.status(), 200);
        }
    }

    /// Runs `sql` beside everything else.
    fn sql(&self, sql: String) -> impl Future<Output = ()> + use<> {
        let database = self.fixture.database_url().to_owned();
        async move {
            let mut connection = sqlx::PgConnection::connect(&database).await.unwrap();
            sqlx::raw_sql(&sql).execute(&mut connection).await.unwrap();
        }
    }

    /// Announces an append to `orders` that left its head at `head`.
    async fn announce(&self, head: i64) {
        self.sql(format!("SELECT pg_notify('lamport_appended', '{head}:orders')"))
            .await;
    }

    /// Ends the subscriptions of both nodes to each other's changes. They make others.
    fn cut_subscriptions(&self) -> impl Future<Output = ()> + use<> {
        let cut = "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'LISTEN%'";
        self.sql(cut.to_owned())
    }

    /// Deletes `orders`, waits until every stream has ended, and makes it anew.
    async fn begin_anew(&mut self) {
        let context = format!("{}/v1/context/orders", self.fixture.http(0));
        let answered = reqwest::Client::new().delete(context).send().await.unwrap();
        assert!(answered.status().is_success());
        let ended = async {
            while let Some(ended) = self.tasks.join_next().await {
                ended.unwrap();
            }
        };
        tokio::time::timeout(EVENTUALLY, ended)
            .await
            .expect("every stream ends");
        self.followers.clear();
        self.stored.clear();
        self.fixture.context("orders").await;
        // Either node may have taken the lead of what is new to both.
        self.is_led_by(0).await;
    }

    /// Waits until the node `leader` leads `orders`, and has the other one give that up.
    async fn is_led_by(&self, leader: usize) {
        let other = 1 - leader;
        let deadline = Instant::now() + EVENTUALLY;
        loop {
            let leads = "SELECT node_id FROM replication_groups WHERE name = 'orders'";
            let leads = self.fixture.in_database(leads).await;
            if leads == self.fixture.node(leader) {
                return;
            }
            if leads == self.fixture.node(other) {
                self.give_up(other).await;
            }
            assert!(Instant::now() < deadline, "led by {leads:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    fn head(&self) -> i64 {
        i64::try_from(self.stored.len()).unwrap()
    }
}

/// Reads of the database for the streams that follow a context.
#[derive(Debug, PartialEq)]
struct Reads {
    /// For all of them at once.
    once: u64,
    /// For one of them.
    themselves: u64,
    /// Those that were none, because the events were there.
    from_memory: u64,
}

/// A task that ends with the test.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Takes part in `subscription` as a consumer that does with an event what [`note`] does.
async fn consumer(mut client: Subscriptions, subscription: Subscription, got: Log) {
    let (requests, outbound) = mpsc::channel(1_024);
    let send = async |kind| requests.send(ConsumerMessage { kind: Some(kind) }).await.unwrap();
    send(Sent::Open(Open {
        name: subscription.name,
        version: subscription.version,
        consumer: "consumer".to_owned(),
        window: 1_000,
        tags: false,
    }))
    .await;
    let mut messages = client
        .consume(ReceiverStream::new(outbound))
        .await
        .unwrap()
        .into_inner();
    while let Some(Ok(message)) = messages.next().await {
        match message.kind {
            Some(Kind::Delivery(delivery)) => {
                let next = delivery.events.last().map(|event| event.position + 1);
                for event in delivery.events {
                    note(&got, event.position, &event.event.unwrap().name);
                }
                let grant = delivery.grant;
                send(Sent::Confirm(Confirm { grant, next })).await;
            }
            // It is done with what it got: another consumer has the segment next.
            Some(Kind::Revoking(revoking)) => send(Sent::Release(Release { grant: revoking.grant })).await,
            _ => {}
        }
    }
}

fn note(got: &Log, position: i64, name: &str) {
    got.lock().unwrap().push((position, name.to_owned()));
}

/// The first event of `orders` once more, stored where nobody can read it yet: whoever reads events waits
/// until it is there.
struct Withheld(sqlx::PgConnection);

/// The sessions that wait to read events, with what each sent.
const WAITING: &str = "FROM pg_locks l JOIN pg_stat_activity a USING (pid) \
                       WHERE NOT l.granted AND l.relation = 'dcb_events'::regclass";

/// The read for all, which alone takes every column of the events themselves.
const FOR_ALL: &str = "%e.timestamp, e.name, e.body%";

impl Withheld {
    async fn store(orders: &mut Orders) -> Self {
        let mut connection = sqlx::PgConnection::connect(orders.fixture.database_url())
            .await
            .unwrap();
        let store = "BEGIN;
             LOCK TABLE dcb_events IN ACCESS EXCLUSIVE MODE;
             INSERT INTO dcb_events (context_id, sequence, timestamp, name, body, tag_keys, tag_values)
             SELECT c.id, c.next_token, e.timestamp, e.name, e.body, e.tag_keys, e.tag_values
             FROM contexts c JOIN dcb_events e ON e.context_id = c.id WHERE c.name = 'orders' AND e.sequence = 0;
             UPDATE contexts SET next_token = next_token + 1 WHERE name = 'orders';";
        sqlx::raw_sql(store).execute(&mut connection).await.unwrap();
        orders.stored.push(orders.stored[0].clone());
        Self(connection)
    }

    /// Waits until `count` reads wait for it, or more.
    async fn is_awaited_by(&mut self, count: usize) {
        let deadline = Instant::now() + EVENTUALLY;
        loop {
            let waiting = self.readers().await;
            if waiting.len() >= count {
                return;
            }
            assert!(Instant::now() < deadline, "{} of {count} wait", waiting.len());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Waits until a stream waits to read it for itself.
    async fn is_awaited_by_a_stream(&mut self) {
        let deadline = Instant::now() + EVENTUALLY;
        let waiting = format!("SELECT count(*) {WAITING} AND a.query NOT LIKE '{FOR_ALL}'");
        while sqlx::query_scalar::<_, i64>(&waiting)
            .fetch_one(&mut self.0)
            .await
            .unwrap()
            == 0
        {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// The sessions that wait to read it.
    async fn readers(&mut self) -> Vec<i32> {
        let waiting = "SELECT pid FROM pg_locks WHERE NOT granted AND relation = 'dcb_events'::regclass";
        sqlx::query_scalar(waiting).fetch_all(&mut self.0).await.unwrap()
    }

    /// Waits until somebody waits for it. It is the only one, who reads for all.
    async fn is_awaited_by_one(&mut self) {
        self.is_awaited_by(1).await;
        assert_eq!(self.readers().await.len(), 1, "one reads for all");
    }

    /// Cuts the connections of whoever reads it for all, again and again, until `count` streams
    /// wait to read it themselves, or more.
    async fn cut_until_it_is_awaited_by(&mut self, count: usize) {
        let deadline = Instant::now() + EVENTUALLY;
        loop {
            let cut = format!(
                "SELECT count(*) FILTER (WHERE CASE WHEN a.query LIKE '{FOR_ALL}' \
                                         THEN pg_terminate_backend(a.pid) ELSE false END), count(*) {WAITING}"
            );
            let (cut, waiting): (i64, i64) = sqlx::query_as(&cut).fetch_one(&mut self.0).await.unwrap();
            if cut == 0 && usize::try_from(waiting).unwrap() >= count {
                return;
            }
            assert!(Instant::now() < deadline, "{waiting} of {count} wait");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn show(mut self) {
        sqlx::raw_sql("COMMIT").execute(&mut self.0).await.unwrap();
    }
}

#[tokio::test]
async fn what_another_node_stored_is_read_once_for_twenty_streams() {
    let mut orders = Orders::start("shared-once").await;
    orders.follow_in_every_way().await;
    orders.until_shared().await;

    let before = orders.reads().await;
    for _ in 0..50 {
        orders.append(&["Placed"]).await;
        orders.everyone_has_all().await;
    }
    let after = orders.reads().await;
    let made = after.once - before.once + after.themselves - before.themselves;
    assert!(made <= 100, "{made} reads for 50 appends: {before:?}, {after:?}");
    // The persistent stream reads for each of its segments.
    let spared = after.from_memory - before.from_memory;
    assert!(spared >= 50 * 22, "every stream takes part: {before:?}, {after:?}");
    // Live queries and tracking streams look once more after an event.
    assert!(spared <= 50 * 36, "a stream is woken once: {before:?}, {after:?}");
    orders.append(&[RARE]).await;
    orders.everyone_has_all_and_no_more().await;
}

#[tokio::test]
async fn every_kind_of_stream_takes_its_events_from_memory() {
    let mut orders = Orders::start("shared-kinds").await;
    for kind in ["read", "live query", "consumer", "tagged stream", "tracking stream"] {
        for name in ["1", "2"] {
            match kind {
                "read" => orders.read(false).await,
                "live query" => orders.query().await,
                "consumer" => orders.consume(name).await,
                "tagged stream" => orders.stream().await,
                _ => orders.track().await,
            }
        }
        orders.until_shared().await;
        orders.spares_reads(2, kind).await;
        orders.leave_all_but(0);
        orders.until_nothing_is_read().await;
    }
}

#[tokio::test]
async fn a_persistent_stream_counts_for_each_segment_it_has_here() {
    let mut orders = Orders::start("shared-segments").await;
    orders.persist(2).await;
    orders.until_shared().await;
    orders.spares_reads(2, "persistent stream").await;
    orders.everyone_has_all_and_no_more().await;
}

/// To read for all fetches every event whole, for nobody if the consumers wait for a segment.
#[tokio::test]
async fn a_consumer_counts_only_while_it_has_a_segment() {
    let mut orders = Orders::start("shared-waiting").await;
    // While they open: none is among those that share the segment yet.
    let mut held_up = sqlx::PgConnection::connect(orders.fixture.database_url())
        .await
        .unwrap();
    let lock = "BEGIN; LOCK TABLE persistent_stream_connections IN SHARE MODE";
    sqlx::raw_sql(lock).execute(&mut held_up).await.unwrap();
    orders.compete("mails", 9).await;
    let waiting = "SELECT count(*) >= 9 FROM pg_locks WHERE NOT granted";
    orders.until_database_says(waiting).await;
    tokio::time::sleep(QUIET).await;
    assert_eq!(orders.reads().await.once, 0, "none has a segment");
    held_up.close().await.unwrap();

    // While one has the segment, which goes to the one with the lowest identifier in the end.
    orders
        .until_database_says(
            "SELECT count(*) = 9 AND (SELECT owner = min(c.id) AND closing_since IS NULL FROM persistent_stream_segments) \
             FROM persistent_stream_connections c",
        )
        .await;
    orders.append(&[RARE]).await;
    orders.everyone_has_all().await;
    let before = orders.reads().await;
    for _ in 0..10 {
        orders.append(&["Placed"]).await;
        orders.everyone_has_all().await;
    }
    let after = orders.reads().await;
    assert_eq!(after.once, before.once, "one of the nine reads");
    assert!(after.themselves > before.themselves, "{before:?}, {after:?}");

    // With one more that has one, there are two.
    orders.consume("1").await;
    orders.until_shared().await;
    orders.everyone_has_all_and_no_more().await;
}

#[tokio::test]
async fn every_stream_gets_a_burst_that_is_larger_than_memory() {
    let mut orders = Orders::start("shared-burst").await;
    orders.follow_in_every_way().await;
    orders.until_shared().await;
    orders.burst().await;
    orders.everyone_has_all().await;
    orders.until_shared().await;
    orders.everyone_has_all_and_no_more().await;
}

/// The node of the streams stores more as the leader than its own memory holds.
#[tokio::test]
async fn every_stream_goes_on_when_the_leader_changes() {
    let mut orders = Orders::start("shared-leader").await;
    orders.follow_in_every_way().await;
    orders.until_shared().await;

    let given_up = orders.give_up(0);
    tokio::join!(orders.append_one_by_one(100), given_up);
    orders.everyone_has_all().await;
    orders.is_led_by(HERE).await;
    orders.burst().await;
    orders.everyone_has_all().await;

    let given_up = orders.give_up(HERE);
    tokio::join!(orders.append_one_by_one(100), given_up);
    orders.everyone_has_all().await;
    orders.is_led_by(0).await;
    orders.until_shared().await;
    orders.everyone_has_all_and_no_more().await;
}

#[tokio::test]
async fn every_stream_goes_on_when_the_node_hears_nothing_for_a_while() {
    let mut orders = Orders::start("shared-subscription").await;
    orders.follow_in_every_way().await;
    orders.until_shared().await;
    for _ in 0..3 {
        let cut = orders.cut_subscriptions();
        tokio::join!(orders.append_one_by_one(50), cut);
        orders.everyone_has_all().await;
    }
    orders.until_shared().await;
    orders.everyone_has_all_and_no_more().await;
}

#[tokio::test]
async fn every_stream_reads_for_itself_when_the_read_for_all_fails() {
    let mut orders = Orders::start("shared-cut").await;
    orders.follow_in_every_way().await;
    orders.until_shared().await;
    let before = orders.reads().await;

    let mut withheld = Withheld::store(&mut orders).await;
    orders.announce(orders.head()).await;
    withheld.is_awaited_by_one().await;
    withheld.cut_until_it_is_awaited_by(8).await;
    withheld.show().await;
    orders.everyone_has_all().await;
    let after = orders.reads().await;
    assert!(after.themselves >= before.themselves + 8, "{before:?}, {after:?}");

    orders.until_shared().await;
    orders.everyone_has_all_and_no_more().await;
}

#[tokio::test]
async fn a_context_made_anew_shows_nothing_of_the_one_before() {
    let mut orders = Orders::start("shared-anew").await;
    for _ in 0..2 {
        orders.follow_in_every_way().await;
        orders.append(&["Before", RARE, "Before"]).await;
        orders.until_shared().await;
        orders.begin_anew().await;
    }

    orders.follow_in_every_way().await;
    // Of an append to the context before, and it comes late.
    orders.announce(1_000).await;
    orders.append(&["Placed", RARE]).await;
    orders.everyone_has_all().await;
    orders.until_shared().await;
    orders.announce(2_000).await;
    orders.append(&["Placed", RARE]).await;
    orders.everyone_has_all().await;
    orders.until_shared().await;
    orders.everyone_has_all_and_no_more().await;
}

#[tokio::test]
async fn the_streams_that_are_left_read_for_themselves_once_they_are_few() {
    let mut orders = Orders::start("shared-few").await;
    for _ in 0..2 {
        orders.read(false).await;
    }
    orders.until_shared().await;
    // While nothing is read.
    orders.leave_all_but(1);
    tokio::time::sleep(QUIET).await;
    orders.append(&["Placed"]).await;
    orders.everyone_has_all().await;

    // While something is.
    orders.read(false).await;
    orders.until_shared().await;
    let mut withheld = Withheld::store(&mut orders).await;
    orders.announce(orders.head()).await;
    withheld.is_awaited_by_one().await;
    // The read for all is given up, and nothing is announced again.
    orders.leave_all_but(1);
    withheld.is_awaited_by_a_stream().await;
    withheld.show().await;
    orders.everyone_has_all().await;

    let before = orders.reads().await;
    orders.append(&["Placed"]).await;
    orders.everyone_has_all_and_no_more().await;
    let after = orders.reads().await;
    assert_eq!(after.once, before.once, "nothing is read for all any more");
}

#[tokio::test]
async fn no_stream_is_left_behind_while_others_come_and_go() {
    let mut orders = Orders::start("shared-flapping").await;
    let mut others = client(&orders.fixture, HERE, "orders").await;
    let flapping = AbortOnDrop(tokio::spawn(async move {
        loop {
            let mut open = Vec::new();
            for _ in 0..3 {
                let request = ReadRequest {
                    follow: true,
                    ..ReadRequest::default()
                };
                open.push(others.read(request).await.unwrap().into_inner());
            }
            for replies in &mut open {
                replies.next().await.unwrap().unwrap();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
            drop(open);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }));
    // One alone, so that each time the others come and go its events are read for all, and then not.
    for narrow in [true, false] {
        orders.leave_all_but(0);
        orders.read(narrow).await;
        let before = orders.reads().await;
        for _ in 0..20 {
            orders.append_one_by_one(50).await;
            orders.everyone_has_all().await;
        }
        let after = orders.reads().await;
        assert!(after.from_memory > before.from_memory, "some are read for all");
        assert!(!flapping.0.is_finished());
    }
    drop(flapping);
    orders.everyone_has_all_and_no_more().await;
}

/// Streams that read from a replica are woken once it shows an append, and read for themselves.
/// Consumers of subscriptions read from the database itself.
#[tokio::test]
async fn streams_on_a_replica_take_no_part_beside_those_that_do() {
    let mut fixture = Fixture::start_as("shared-replica", Access::open()).await;
    fixture.require_postgres();
    fixture.context("orders").await;
    fixture.add_replica().await;
    let mut orders = Orders::with_another_node(fixture).await;
    for _ in 0..4 {
        orders.read(false).await;
        orders.stream().await;
        orders.track().await;
    }
    // One that would share, if there were another.
    orders.consume("1").await;
    orders.append_one_by_one(20).await;
    orders.everyone_has_all().await;
    let reads = orders.reads().await;
    assert_eq!((reads.once, reads.from_memory), (0, 0), "nobody asks for it: {reads:?}");

    orders.consume("2").await;
    orders.everyone_has_all().await;
    orders.append_one_by_one(20).await;
    orders.everyone_has_all().await;
    let before = orders.reads().await;
    orders.append_one_by_one(20).await;
    orders.burst().await;
    orders.everyone_has_all_and_no_more().await;
    let after = orders.reads().await;
    assert!(after.from_memory > before.from_memory, "{before:?}, {after:?}");

    let before = orders.reads().await;
    for _ in 0..10 {
        orders.append(&["Placed"]).await;
        orders.everyone_has_all().await;
    }
    let after = orders.reads().await;
    let themselves = after.themselves - before.themselves;
    assert!(
        themselves >= 10 * 12,
        "a stream left the replica: {before:?}, {after:?}"
    );
}

#[tokio::test]
async fn events_do_not_stay_in_memory_for_long() {
    let fixture = Fixture::without_servers("node", Access::open()).await;
    let writer = Store::connect(fixture.database_url()).await.unwrap();
    writer.create_context("orders").await.unwrap();
    let store = Store::connect(fixture.database_url()).await.unwrap();
    let events = Arc::new(EventStore::new(store.clone()));
    let _streams = [events.watch("orders"), events.watch("orders")];
    let running = Arc::clone(&events);
    let _running = AbortOnDrop(tokio::spawn(async move {
        let node = Node {
            name: "here".to_owned(),
            host_name: "localhost".to_owned(),
            grpc_port: 1,
            http_port: 1,
        };
        running.run(&node, std::future::pending(), Duration::ZERO).await;
    }));
    let holds = async |expected: std::ops::Range<i64>| {
        // Twice as long as an event stays at most.
        let deadline = Instant::now() + 2 * EVENTUALLY;
        while store.in_shared_memory("orders") != Some(expected.clone()) {
            assert!(Instant::now() < deadline, "{:?}", store.in_shared_memory("orders"));
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let append = async || {
        let event = NewDcbEvent {
            timestamp: 1_000,
            name: "OrderPlaced".to_owned(),
            tags: Vec::new(),
            body: Vec::new(),
        };
        let appended = writer.append_dcb_events("orders", None, None, None, vec![event]);
        appended.await.unwrap();
    };
    // Memory begins after the first event the node hears of.
    while !events.listening() {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    append().await;
    holds(1..1).await;
    append().await;
    holds(1..2).await;
    // Where the next one goes stays known.
    holds(2..2).await;
}

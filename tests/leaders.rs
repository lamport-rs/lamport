//! The leadership of contexts: one node at a time leads a context and writes its appends,
//! and the other nodes send theirs on to it. Contexts are led by the replication group; a
//! context created without one has a group of its own name, so most tests here name the
//! group by its only context.
//!
//! The first part runs servers and observes them as a client and an operator do. The second
//! part, from [`sessions`] on, uses the storage layer directly, where a change of leader can
//! be placed exactly: that is where an append of a term that has ended is shown to be refused.

use lamport_tests as common;

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::commands::{command, handler_of, start};
use common::{ContextChannel, ELECTION_INTERVAL, EVENTUALLY, Fixture, Proxy, domain_event, event, subscribe};
use lamport_frontend::metrics::{APPEND, CONTEXT_LABEL, NODE_LABEL};
use lamport_frontend::proto::WRITE_ID_METADATA_KEY;
use lamport_frontend::proto::compat::{
    ACCESS_TOKEN_METADATA_KEY, CONSISTENCY_CONDITION_NOT_MET, CONTEXT_METADATA_KEY, ERROR_CODE_METADATA_KEY,
    NO_LEADER_CODE, OTHER_ERROR_CODE,
};
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::dcb_snapshot_store_client::DcbSnapshotStoreClient;
use lamport_frontend::proto::grpc::event::dcb::{
    AddSnapshotRequest, AddTagsRequest, AppendEventsRequest, AppendEventsResponse, ConsistencyCondition, Criterion,
    DeleteSnapshotsRequest, Event as TaggedBody, GetHeadRequest, GetLastSnapshotRequest, GetTagsRequest,
    RemoveTagsRequest, Snapshot, SourceEventsRequest, StreamEventsRequest, Tag, TaggedEvent, TagsAndNamesCriterion,
};
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::{GetEventsRequest, GetLastTokenRequest};
use lamport_persistence::{ContextLeader, Database, Error, LeaderSession, NewDcbEvent, Store, StreamDefinition};
use lamport_server::{Access, LeaderSettings, Limits};
use prost::Message as _;
use sqlx::Connection as _;
use sqlx::postgres::PgAdvisoryLock;
use tokio_stream::StreamExt as _;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic::{Code, Request, Status};

/// Request metadata key of a call one node sent on to another.
const FORWARDED_BY_KEY: &str = "lamport-forwarded-by";

/// Response metadata key of the refusal of a call sent to a node that does not lead.
const NOT_LEADER_KEY: &str = "lamport-not-leader";

/// Appends made to each context by the test of appends made at once.
const APPENDS: usize = 90;

/// How long the storage-layer tests let a leader session go unanswered, or unused: longer
/// than any of them takes.
const SESSION_TIMEOUT: Duration = Duration::from_secs(60);

/// How long a node that stepped down stays out of the election of the context.
const STEP_DOWN_PAUSE: Duration = Duration::from_millis(2 * 250);

async fn store(fixture: &Fixture) -> Store {
    Store::connect(fixture.database_url())
        .await
        .expect("the database is reachable")
}

/// Waits until the registry names a leader of `context` that `accept` accepts.
async fn leader(store: &Store, context: &str, accept: impl Fn(&ContextLeader) -> bool) -> ContextLeader {
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    loop {
        let registered = store.context_leader(context).await.expect("the registry is readable");
        if let Some(registered) = registered.filter(|leader| leader.node.is_some() && accept(leader)) {
            return registered;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{context} gets the expected leader in time"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Waits until `context` has a leader, whoever it is.
async fn any_leader(store: &Store, context: &str) -> ContextLeader {
    leader(store, context, |_| true).await
}

fn name(leader: &ContextLeader) -> String {
    leader.node.clone().expect("the context has a leader")
}

async fn connection(fixture: &Fixture) -> sqlx::PgConnection {
    sqlx::PgConnection::connect(fixture.database_url())
        .await
        .expect("the database is reachable")
}

/// Returns how many locks of replication groups are held in the database. A leader session holds
/// others as well, for the name of its node.
async fn advisory_locks(fixture: &Fixture) -> i64 {
    let mut connection = connection(fixture).await;
    let groups: Vec<String> = sqlx::query_scalar("SELECT name FROM replication_groups")
        .fetch_all(&mut connection)
        .await
        .expect("the groups are listed");
    let keys: Vec<i64> = groups
        .iter()
        .filter_map(|group| {
            PgAdvisoryLock::new(format!("lamport/group-leader/{group}"))
                .key()
                .as_bigint()
        })
        .collect();
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objsubid = 1 AND granted \
         AND ((classid::bigint << 32) | objid::bigint) = ANY($1)",
    )
    .bind(keys)
    .fetch_one(&mut connection)
    .await
    .expect("the locks are listed")
}

/// Prefix of the application name PostgreSQL shows for a node's leader session, followed by
/// the node's name; it is how an operator finds the session in `pg_stat_activity`.
const LEADER_SESSION_PREFIX: &str = "lamport-leader/";

/// Ends the database session a node holds its context locks on, as a network failure or a
/// database failover does, and returns how many sessions were ended.
async fn end_leader_session(fixture: &Fixture, node: &str) -> usize {
    sqlx::query("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1")
        .bind(format!("{LEADER_SESSION_PREFIX}{node}"))
        .fetch_all(&mut connection(fixture).await)
        .await
        .expect("the session is ended")
        .len()
}

async fn step_down(fixture: &Fixture, server: usize, context: &str) {
    let answered = reqwest::Client::new()
        .post(format!(
            "{}/api/v1/cluster/groups/{context}/release",
            fixture.http(server)
        ))
        .send()
        .await
        .expect("the request is answered");
    assert_eq!(answered.status(), 200);
}

/// A leader that dies between storing an event and announcing it leaves an event nobody has
/// heard of.
#[tokio::test]
async fn an_event_its_leader_never_announced_reaches_other_nodes_with_the_next_term() {
    let fixture = cluster("unannounced", 2).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let leader = any_leader(&store, "orders").await;
    let (leading, other) = (fixture.server_named(&name(&leader)), follower(&fixture, &leader, 2));
    let first = AppendEventsRequest {
        condition: None,
        event: vec![tagged("first", Vec::new())],
    };
    DcbEventStoreClient::new(fixture.channel_to(leading, "orders").await)
        .append(tokio_stream::iter(vec![first]))
        .await
        .unwrap();
    let mut reader = DcbEventStoreClient::new(fixture.channel_to(other, "orders").await);
    let mut stream = subscribe(async move { reader.stream(StreamEventsRequest::default()).await });
    assert_eq!(stream.next().await.event.unwrap().sequence, 0);

    let unannounced = "WITH context AS ( \
           UPDATE contexts SET next_token = next_token + 1 WHERE name = 'orders' RETURNING id) \
         INSERT INTO dcb_events (context_id, sequence, timestamp, name, body) \
         SELECT context_id, 1, timestamp, name, body FROM dcb_events JOIN context ON context_id = id \
         WHERE sequence = 0";
    assert_eq!(fixture.in_database(unannounced).await, "INSERT 0 1");
    stream.assert_quiet().await;

    step_down(&fixture, leading, "orders").await;
    assert_eq!(stream.next().await.event.unwrap().sequence, 1);
}

/// Makes sure `context` is led by another node than the one named by `not`, and returns
/// its leader.
async fn led_elsewhere(fixture: &Fixture, store: &Store, context: &str, not: &ContextLeader) -> ContextLeader {
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    loop {
        let current = any_leader(store, context).await;
        if current.node != not.node {
            return current;
        }
        // The node gives the context's group up and stays out of its election for a while, in
        // which the other node takes it. Asked again in case the node had the term in the registry
        // a moment before it knew.
        step_down(fixture, fixture.server_named(&name(not)), &current.group).await;
        assert!(
            tokio::time::Instant::now() < deadline,
            "{context} changes hands in time"
        );
        tokio::time::sleep(STEP_DOWN_PAUSE / 5).await;
    }
}

fn tag(key: &str, value: &str) -> Tag {
    Tag {
        key: key.as_bytes().to_vec(),
        value: value.as_bytes().to_vec(),
    }
}

fn tagged(identifier: &str, tags: Vec<Tag>) -> TaggedEvent {
    TaggedEvent {
        event: Some(TaggedBody {
            identifier: identifier.to_owned(),
            name: "happened".to_owned(),
            ..TaggedBody::default()
        }),
        tag: tags,
    }
}

/// Appends one tagged event named by `identifier` through `channel`.
async fn append(channel: ContextChannel, identifier: &str) -> Result<AppendEventsResponse, Status> {
    let request = AppendEventsRequest {
        condition: None,
        event: vec![tagged(identifier, Vec::new())],
    };
    DcbEventStoreClient::new(channel)
        .append(tokio_stream::iter(vec![request]))
        .await
        .map(tonic::Response::into_inner)
}

/// Returns the identifiers of the tagged events stored in `context`, in order.
async fn stored(store: &Store, context: &str) -> Vec<String> {
    let head = store.next_position(context).await.expect("the context exists");
    let events = store
        .read_dcb_events(context, 0, head, &[], head.max(1))
        .await
        .expect("the events are readable")
        .events;
    assert_eq!(
        events.iter().map(|event| event.position).collect::<Vec<_>>(),
        (0..head).collect::<Vec<_>>(),
        "positions are gap-free"
    );
    events
        .iter()
        .map(|event| {
            TaggedBody::decode(event.body.as_slice())
                .expect("a tagged event")
                .identifier
        })
        .collect()
}

fn sample(scrape: &str, name: &str, labels: &[(&str, &str)]) -> f64 {
    scrape
        .lines()
        .filter(|line| !line.starts_with('#'))
        .find_map(|line| {
            let (series, value) = line.rsplit_once(' ')?;
            let (series_name, series_labels) = series.split_once('{').unwrap_or((series, ""));
            let matches = series_name == name
                && labels
                    .iter()
                    .all(|(label, expected)| series_labels.contains(&format!("{label}=\"{expected}\"")));
            if matches { value.parse().ok() } else { None }
        })
        .unwrap_or(0.0)
}

async fn scrape(fixture: &Fixture, server: usize) -> String {
    reqwest::get(fixture.metrics(server))
        .await
        .expect("the scrape is answered")
        .text()
        .await
        .expect("the scrape has a body")
}

/// Starts a fixture of `servers` servers whose nodes are named after `prefix`.
async fn cluster(prefix: &str, servers: usize) -> Fixture {
    let mut fixture = Fixture::start_as(prefix, Access::open()).await;
    for _ in 1..servers {
        fixture.add_server().await;
    }
    fixture
}

/// Returns the index of a server that does not lead according to `leader`.
fn follower(fixture: &Fixture, leader: &ContextLeader, servers: usize) -> usize {
    let leading = fixture.server_named(&name(leader));
    (0..servers)
        .find(|server| *server != leading)
        .expect("there is another server")
}

// ---- One leader per context --------------------------------------------------------------

#[tokio::test]
async fn every_context_has_exactly_one_leader() {
    let fixture = cluster("one", 3).await;
    let store = store(&fixture).await;
    let contexts = ["a", "b", "c", "d", "e"];
    for context in contexts {
        fixture.context(context).await;
    }

    let mut elected = Vec::new();
    for context in contexts {
        let leader = any_leader(&store, context).await;
        assert!(["one-0", "one-1", "one-2"].contains(&name(&leader).as_str()));
        assert!(leader.endpoint.as_deref().is_some_and(|url| url.starts_with("http://")));
        elected.push(leader);
    }
    // One lock per context, however many nodes stand for it.
    assert_eq!(advisory_locks(&fixture).await, 5);

    // Nothing changes hands while every node keeps standing for every context.
    tokio::time::sleep(ELECTION_INTERVAL * 6).await;
    for (context, leader) in contexts.iter().zip(&elected) {
        assert_eq!(store.context_leader(context).await.unwrap().as_ref(), Some(leader));
    }
    assert_eq!(advisory_locks(&fixture).await, 5);

    // The epochs of the terms are all different, and each context has had one term.
    let epochs: BTreeSet<i64> = elected.iter().map(|leader| leader.epoch).collect();
    assert_eq!(epochs.len(), 5);
}

#[tokio::test]
async fn the_api_shows_the_leader_of_every_context() {
    let fixture = cluster("shown", 2).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let leader = any_leader(&store, "orders").await;

    let listed: serde_json::Value = reqwest::get(format!("{}/api/v1/contexts", fixture.http(1)))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let orders = listed
        .as_array()
        .unwrap()
        .iter()
        .find(|context| context["name"] == "orders")
        .expect("the context is listed");
    assert_eq!(orders["leader"], name(&leader));
    assert_eq!(orders["leaderEpoch"], leader.epoch);
    assert_eq!(orders["leaderEndpoint"], leader.endpoint.unwrap());
}

#[tokio::test]
async fn a_deleted_context_has_no_leader_and_one_created_again_starts_a_later_term() {
    let fixture = cluster("deleted", 2).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;
    assert_eq!(advisory_locks(&fixture).await, 1);

    reqwest::Client::new()
        .delete(format!("{}/v1/context/orders", fixture.http(1)))
        .send()
        .await
        .unwrap();
    assert_eq!(store.context_leader("orders").await.unwrap(), None);
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    while advisory_locks(&fixture).await != 0 {
        assert!(tokio::time::Instant::now() < deadline, "the lock is released in time");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let gone = append(fixture.channel_to(1, "orders").await, "late").await.unwrap_err();
    assert_eq!(gone.code(), Code::NotFound);
    assert_eq!(gone.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(), OTHER_ERROR_CODE);

    fixture.context("orders").await;
    let second = any_leader(&store, "orders").await;
    assert!(second.epoch > first.epoch, "{second:?} follows {first:?}");
    assert_eq!(
        append(fixture.channel_to(1, "orders").await, "again")
            .await
            .unwrap()
            .sequence_of_the_first_event,
        0
    );
}

// ---- Different contexts, different leaders -----------------------------------------------

#[tokio::test]
async fn contexts_are_led_independently_of_each_other() {
    let mut fixture = cluster("apart", 2).await;
    let store = store(&fixture).await;
    fixture.context("a").await;
    fixture.context("b").await;
    let leader_of_a = any_leader(&store, "a").await;
    let a = fixture.server_named(&name(&leader_of_a));
    // Whoever leads `a` gives up `b`, if it has it, so the two have different leaders.
    let leader_of_b = led_elsewhere(&fixture, &store, "b", &leader_of_a).await;
    let b = fixture.server_named(&name(&leader_of_b));
    assert_ne!(a, b);
    assert_eq!(store.context_leader("a").await.unwrap(), Some(leader_of_a.clone()));

    // Each node writes the context it leads and sends on the appends to the other.
    for (server, context) in [(a, "a"), (a, "b"), (b, "a"), (b, "b")] {
        append(
            fixture.channel_to(server, context).await,
            &format!("{context}-via-{server}"),
        )
        .await
        .unwrap();
    }
    assert_eq!(stored(&store, "a").await, [format!("a-via-{a}"), format!("a-via-{b}")]);
    assert_eq!(stored(&store, "b").await, [format!("b-via-{a}"), format!("b-via-{b}")]);
    let forwarded = |scrape: &str, server: usize, context: &str| {
        sample(
            scrape,
            "lamport_writes_forwarded_total",
            &[(NODE_LABEL, &fixture.node(server)), (CONTEXT_LABEL, context)],
        )
    };
    let scrape = scrape(&fixture, 0).await;
    assert_eq!(
        (forwarded(&scrape, a, "a"), forwarded(&scrape, a, "b")),
        (0.0, 1.0),
        "the leader of a sends on only the append to b"
    );
    assert_eq!((forwarded(&scrape, b, "a"), forwarded(&scrape, b, "b")), (1.0, 0.0));

    // The leader of `a` going away changes nothing for `b`: same leader, same term.
    fixture.stop(a).await;
    let moved = leader(&store, "a", |leader| leader.node == leader_of_b.node).await;
    assert!(moved.epoch > leader_of_a.epoch);
    assert_eq!(store.context_leader("b").await.unwrap(), Some(leader_of_b));
    append(fixture.channel_to(b, "b").await, "b-after").await.unwrap();
    append(fixture.channel_to(b, "a").await, "a-after").await.unwrap();
    assert_eq!(stored(&store, "a").await.len(), 3);
    assert_eq!(stored(&store, "b").await.len(), 3);
}

// ---- Contexts that share a replication group ---------------------------------------------

#[tokio::test]
async fn the_contexts_of_a_replication_group_have_one_leader_and_change_hands_together() {
    let fixture = cluster("grouped", 2).await;
    let store = store(&fixture).await;
    fixture.context_in(0, "orders", "sales").await;
    fixture.context_in(1, "invoices", "sales").await;
    fixture.context("stock").await;

    let first = any_leader(&store, "orders").await;
    let of_invoices = any_leader(&store, "invoices").await;
    assert_eq!(first.group, "sales");
    assert_eq!(
        (&of_invoices.group, &of_invoices.node, of_invoices.epoch),
        (&first.group, &first.node, first.epoch),
        "one term for both contexts"
    );
    let of_stock = any_leader(&store, "stock").await;
    assert_eq!(of_stock.group, "stock");
    // One lock per group, not per context.
    assert_eq!(advisory_locks(&fixture).await, 2);

    // Both surfaces name the group of a context.
    let listed: serde_json::Value = reqwest::get(format!("{}/api/v1/contexts", fixture.http(1)))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let groups: Vec<(&str, &str)> = listed
        .as_array()
        .unwrap()
        .iter()
        .map(|context| {
            (
                context["name"].as_str().unwrap(),
                context["replicationGroup"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(groups, [("invoices", "sales"), ("orders", "sales"), ("stock", "stock")]);
    let listed: serde_json::Value = reqwest::get(format!("{}/internal/raft/contexts", fixture.http(0)))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let invoices = listed
        .as_array()
        .unwrap()
        .iter()
        .find(|context| context["context"] == "invoices")
        .expect("the context is listed");
    assert_eq!(invoices["replicationGroup"], "sales");

    // The group is given up by its name, and both contexts go to the other node in one
    // term. A context of another group stays where it is.
    let moved = led_elsewhere(&fixture, &store, "orders", &first).await;
    assert!(moved.epoch > first.epoch);
    assert_eq!(store.context_leader("stock").await.unwrap(), Some(of_stock));
    for context in ["orders", "invoices"] {
        let leader = store.context_leader(context).await.unwrap().unwrap();
        assert_eq!((&leader.node, leader.epoch), (&moved.node, moved.epoch), "{context}");
    }
    for (server, context) in [(0, "orders"), (1, "orders"), (0, "invoices"), (1, "invoices")] {
        append(
            fixture.channel_to(server, context).await,
            &format!("{context}-via-{server}"),
        )
        .await
        .unwrap();
    }
    assert_eq!(stored(&store, "orders").await, ["orders-via-0", "orders-via-1"]);
    assert_eq!(stored(&store, "invoices").await, ["invoices-via-0", "invoices-via-1"]);
    assert_eq!(advisory_locks(&fixture).await, 2);

    let leading = fixture.server_named(&name(&moved));
    let scrape = scrape(&fixture, leading).await;
    let node = fixture.node(leading);
    assert_eq!(
        sample(&scrape, "lamport_groups_led", &[(NODE_LABEL, &node)]) + 1.0,
        sample(&scrape, "lamport_contexts_led", &[(NODE_LABEL, &node)]),
        "the group counts once, its contexts each"
    );
}

#[tokio::test]
async fn a_context_that_joins_a_led_group_is_written_at_once_in_the_groups_term() {
    let fixture = cluster("joined", 2).await;
    let store = store(&fixture).await;
    fixture.context_in(0, "orders", "sales").await;
    let leader = any_leader(&store, "orders").await;
    let other = follower(&fixture, &leader, 2);

    // Created through the node that does not lead, and written through both.
    fixture.context_in(other, "invoices", "sales").await;
    for server in [0, 1] {
        append(fixture.channel_to(server, "invoices").await, &format!("via-{server}"))
            .await
            .unwrap();
    }
    assert_eq!(stored(&store, "invoices").await, ["via-0", "via-1"]);
    let joined = store.context_leader("invoices").await.unwrap().unwrap();
    assert_eq!(
        (&joined.node, joined.epoch),
        (&leader.node, leader.epoch),
        "no election"
    );

    // The group outlives a context that leaves it, in the same term.
    reqwest::Client::new()
        .delete(format!("{}/v1/context/orders", fixture.http(other)))
        .send()
        .await
        .unwrap();
    append(fixture.channel_to(other, "invoices").await, "after")
        .await
        .unwrap();
    assert_eq!(store.context_leader("invoices").await.unwrap(), Some(joined));
    assert_eq!(advisory_locks(&fixture).await, 1);
}

// ---- Appends that reach another node than the leader -------------------------------------

#[tokio::test]
async fn an_append_through_another_node_is_written_by_the_leader() {
    let fixture = cluster("sent", 2).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let leader = any_leader(&store, "orders").await;
    let leading = fixture.server_named(&name(&leader));
    let other = follower(&fixture, &leader, 2);

    // Both APIs, through the node that does not lead.
    let first = append(fixture.channel_to(other, "orders").await, "tagged")
        .await
        .unwrap();
    assert_eq!(
        (
            first.sequence_of_the_first_event,
            first.transaction_size,
            first.consistency_marker
        ),
        (0, 1, 1)
    );
    let mut events = EventStoreClient::new(fixture.channel_to(other, "orders").await);
    let second = events
        .append_event(tokio_stream::iter(vec![event("plain", 1), event("plain-2", 2)]))
        .await
        .unwrap()
        .into_inner();
    assert!(second.success);
    assert_eq!(second.consistency_marker.unwrap().token, 3);
    // And one through the leader itself.
    let third = append(fixture.channel_to(leading, "orders").await, "direct")
        .await
        .unwrap();
    assert_eq!(third.sequence_of_the_first_event, 3);

    // Both nodes read what was written.
    for server in [leading, other] {
        let mut events = EventStoreClient::new(fixture.channel_to(server, "orders").await);
        let last = events
            .get_last_token(GetLastTokenRequest {})
            .await
            .unwrap()
            .into_inner();
        assert_eq!(last.token, 3);
    }

    let scrape = scrape(&fixture, other).await;
    let of = |server: usize| [(NODE_LABEL, fixture.node(server)), (CONTEXT_LABEL, "orders".to_owned())];
    let count = |metric: &str, server: usize| {
        let labels = of(server);
        sample(
            &scrape,
            metric,
            &[(labels[0].0, &labels[0].1), (labels[1].0, &labels[1].1)],
        )
    };
    assert_eq!(count("lamport_writes_forwarded_total", other), 2.0);
    assert_eq!(count("lamport_writes_forwarded_total", leading), 0.0);
    // Events are counted once, where they are written.
    assert_eq!(count(APPEND.count.unwrap(), leading), 4.0);
    assert_eq!(count(APPEND.count.unwrap(), other), 0.0);
    assert_eq!(count("lamport_writes_fenced_total", leading), 0.0);
}

#[tokio::test]
async fn the_leaders_refusal_reaches_the_client_of_another_node_unchanged() {
    let fixture = cluster("refused", 2).await;
    let store = store(&fixture).await;
    fixture.context("courses").await;
    let leader = any_leader(&store, "courses").await;
    let seat = tag("seat", "1");
    let book = |server: usize, student: &'static str| {
        let seat = seat.clone();
        let fixture = &fixture;
        async move {
            let request = AppendEventsRequest {
                condition: Some(ConsistencyCondition {
                    consistency_marker: 0,
                    criterion: vec![Criterion {
                        tags_and_names: Some(TagsAndNamesCriterion {
                            name: Vec::new(),
                            tag: vec![seat.clone()],
                        }),
                    }],
                }),
                event: vec![tagged(student, vec![seat])],
            };
            DcbEventStoreClient::new(fixture.channel_to(server, "courses").await)
                .append(tokio_stream::iter(vec![request]))
                .await
        }
    };
    let leading = fixture.server_named(&name(&leader));
    let other = follower(&fixture, &leader, 2);

    book(other, "first").await.unwrap();
    let through_other = book(other, "second").await.unwrap_err();
    let through_leader = book(leading, "third").await.unwrap_err();

    for refusal in [&through_other, &through_leader] {
        assert_eq!(refusal.code(), Code::Cancelled);
        assert_eq!(refusal.message(), CONSISTENCY_CONDITION_NOT_MET);
        assert_eq!(
            refusal.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(),
            OTHER_ERROR_CODE
        );
    }
    // Nothing of the conversation between the nodes reaches the client.
    assert!(through_other.metadata().get(NOT_LEADER_KEY).is_none());
    assert_eq!(stored(&store, "courses").await, ["first"]);
}

#[tokio::test]
async fn a_call_that_was_sent_on_is_not_sent_on_again() {
    let fixture = cluster("loop", 2).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let leader = any_leader(&store, "orders").await;
    let leading = fixture.server_named(&name(&leader));
    let other = follower(&fixture, &leader, 2);
    let sent_on = |server: usize| {
        let fixture = &fixture;
        async move {
            let part = AppendEventsRequest {
                condition: None,
                event: vec![tagged("sent-on", Vec::new())],
            };
            let mut call = Request::new(tokio_stream::iter(vec![part]));
            call.metadata_mut()
                .insert(FORWARDED_BY_KEY, MetadataValue::from_static("somewhere"));
            DcbEventStoreClient::new(fixture.channel_to(server, "orders").await)
                .append(call)
                .await
        }
    };

    // The node that does not lead refuses, at once and without writing; it does not pass
    // the call to the leader, which a second node doing the same would turn into a loop.
    let started = tokio::time::Instant::now();
    let refusal = sent_on(other).await.unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(1), "the refusal does not wait");
    assert_eq!(refusal.code(), Code::Unavailable);
    assert_eq!(
        refusal.metadata().get(NOT_LEADER_KEY).unwrap().to_str().unwrap(),
        fixture.node(other)
    );
    assert_eq!(store.next_position("orders").await.unwrap(), 0);

    // The leader writes it.
    sent_on(leading).await.unwrap();
    assert_eq!(stored(&store, "orders").await, ["sent-on"]);
}

#[tokio::test]
async fn an_append_sent_on_carries_the_callers_token() {
    let mut fixture = Fixture::start_as("token", Access::restricted("app-token", "admin-token")).await;
    fixture.add_server().await;
    let store = store(&fixture).await;
    let created = reqwest::Client::new()
        .post(format!("{}/api/v1/contexts", fixture.http(0)))
        .bearer_auth("admin-token")
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    let leader = any_leader(&store, "orders").await;
    let other = follower(&fixture, &leader, 2);
    let client = |token: Option<&'static str>| {
        let endpoint = fixture.grpc(other);
        async move {
            let channel = Channel::from_shared(endpoint).unwrap().connect().await.unwrap();
            EventStoreClient::with_interceptor(channel, move |mut request: Request<()>| {
                let metadata = request.metadata_mut();
                metadata.insert(CONTEXT_METADATA_KEY, MetadataValue::from_static("orders"));
                if let Some(token) = token {
                    metadata.insert(ACCESS_TOKEN_METADATA_KEY, MetadataValue::from_static(token));
                }
                Ok(request)
            })
        }
    };

    let refused = client(None)
        .await
        .append_event(tokio_stream::iter(vec![event("anonymous", 1)]))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
    client(Some("app-token"))
        .await
        .append_event(tokio_stream::iter(vec![event("known", 1)]))
        .await
        .unwrap();
    assert_eq!(store.next_position("orders").await.unwrap(), 1);
}

#[tokio::test]
async fn an_append_sent_on_is_authorized_by_the_leader_with_the_callers_token() {
    let issuer = common::identity::Issuer::new();
    let mut fixture = Fixture::start_as("oidc", issuer.access().await).await;
    fixture.add_server().await;
    let store = store(&fixture).await;
    let created = reqwest::Client::new()
        .post(format!("{}/api/v1/contexts", fixture.http(0)))
        .bearer_auth(issuer.token("operator", &["lamport-system:admin"]))
        .json(&serde_json::json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    let leader = any_leader(&store, "orders").await;
    let other = follower(&fixture, &leader, 2);
    let client = |token: String| {
        let endpoint = fixture.grpc(other);
        async move {
            let channel = Channel::from_shared(endpoint).unwrap().connect().await.unwrap();
            let token = MetadataValue::try_from(token).unwrap();
            EventStoreClient::with_interceptor(channel, move |mut request: Request<()>| {
                let metadata = request.metadata_mut();
                metadata.insert(CONTEXT_METADATA_KEY, MetadataValue::from_static("orders"));
                metadata.insert(ACCESS_TOKEN_METADATA_KEY, token.clone());
                Ok(request)
            })
        }
    };

    client(issuer.token("writer", &["orders:write"]))
        .await
        .append_event(tokio_stream::iter(vec![event("known", 1)]))
        .await
        .unwrap();
    assert_eq!(store.next_position("orders").await.unwrap(), 1);
    let refused = client(issuer.token("reader", &["orders:read"]))
        .await
        .append_event(tokio_stream::iter(vec![event("reader", 2)]))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
    assert_eq!(store.next_position("orders").await.unwrap(), 1);
}

// ---- A leader that goes away -------------------------------------------------------------

#[tokio::test]
async fn a_leader_that_stops_hands_its_contexts_over() {
    let mut fixture = cluster("stopped", 2).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;
    let leading = fixture.server_named(&name(&first));
    let other = follower(&fixture, &first, 2);
    append(fixture.channel_to(other, "orders").await, "before")
        .await
        .unwrap();

    fixture.stop(leading).await;

    // The stopped node gave its term up; the other did not have to find it dead.
    let second = leader(&store, "orders", |leader| leader.node != first.node).await;
    assert_eq!(name(&second), fixture.node(other));
    assert!(second.epoch > first.epoch);
    append(fixture.channel_to(other, "orders").await, "after")
        .await
        .unwrap();
    assert_eq!(stored(&store, "orders").await, ["before", "after"]);
    assert_eq!(advisory_locks(&fixture).await, 1);
}

#[tokio::test]
async fn a_leader_that_dies_is_replaced_and_appends_wait_for_its_successor() {
    let mut fixture = cluster("died", 3).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;
    let leading = fixture.server_named(&name(&first));
    let survivors: Vec<usize> = (0..3).filter(|server| *server != leading).collect();
    for survivor in &survivors {
        append(
            fixture.channel_to(*survivor, "orders").await,
            &format!("before-{survivor}"),
        )
        .await
        .unwrap();
    }
    // Opened while the leader is alive, as a client's connection would be.
    let channels = [
        fixture.channel_to(survivors[0], "orders").await,
        fixture.channel_to(survivors[1], "orders").await,
    ];

    fixture.crash(leading);

    // The registry still names the dead node, and nobody told the survivors. Their appends
    // find out and wait for the election instead of failing.
    let [one, other] = channels;
    let (one, other) = tokio::join!(append(one, "after-0"), append(other, "after-1"));
    one.unwrap();
    other.unwrap();

    let second = any_leader(&store, "orders").await;
    assert_ne!(second.node, first.node);
    assert!(second.epoch > first.epoch);
    let identifiers = stored(&store, "orders").await;
    assert_eq!(identifiers.len(), 4);
    assert_eq!(identifiers.iter().collect::<HashSet<_>>().len(), 4);
}

/// A node reads the registry on the connection of its leader session. Those its clients read
/// through may all be taken for longer than the session may go unused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_whose_clients_take_every_connection_still_takes_over() {
    let mut fixture = cluster("crowded", 2).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;
    let leading = fixture.server_named(&name(&first));
    let (mut holder, readers) = take_every_connection(&fixture, 1 - leading).await;

    fixture.crash(leading);
    let second = leader(&store, "orders", |leader| leader.node != first.node).await;
    assert!(second.epoch > first.epoch);

    sqlx::raw_sql("ROLLBACK").execute(&mut holder).await.unwrap();
    readers.join_all().await;
}

/// The node hears of the context on the connection of its leader session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_hears_of_a_new_context_while_clients_take_every_connection() {
    let fixture = cluster("heard", 2).await;
    fixture.context("orders").await;
    any_leader(&store(&fixture).await, "orders").await;
    let (mut holder, readers) = take_every_connection(&fixture, 1).await;

    let channel = fixture.channel_to(1, "new").await;
    let writing = tokio::spawn(append(channel, "early"));
    // It looks for the context by then.
    tokio::time::sleep(Duration::from_millis(500)).await;
    fixture.context("new").await;
    // It waits for the events' table once it is with the leader, as everything else does.
    let mut looking = connection(&fixture).await;
    while !writing.is_finished() && waiting_for_locks(&mut looking).await <= i64::from(Database::DEFAULT_CONNECTIONS) {}
    sqlx::raw_sql("ROLLBACK").execute(&mut holder).await.unwrap();
    writing.await.unwrap().expect("the context has a leader");
    readers.join_all().await;
}

/// Has clients take every connection of `server` that they read through, until the transaction
/// on the connection that is returned ends.
async fn take_every_connection(fixture: &Fixture, server: usize) -> (sqlx::PgConnection, tokio::task::JoinSet<()>) {
    let channel = fixture.channel_to(server, "orders").await;
    // Nobody gets to read an event, and each who tries keeps a connection.
    let mut holder = connection(fixture).await;
    sqlx::raw_sql("BEGIN; LOCK TABLE dcb_events")
        .execute(&mut holder)
        .await
        .unwrap();
    let mut readers = tokio::task::JoinSet::new();
    for _ in 0..3 * Database::DEFAULT_CONNECTIONS {
        let channel = channel.clone();
        readers.spawn(async move {
            let everything = SourceEventsRequest {
                from_sequence: 0,
                criterion: Vec::new(),
            };
            let mut source = DcbEventStoreClient::new(channel)
                .source(everything)
                .await
                .unwrap()
                .into_inner();
            while source.next().await.transpose().unwrap().is_some() {}
        });
    }
    let mut looking = connection(fixture).await;
    let asked = tokio::time::Instant::now();
    while waiting_for_locks(&mut looking).await < i64::from(Database::DEFAULT_CONNECTIONS) {
        assert!(asked.elapsed() < EVENTUALLY, "the clients take every connection");
    }
    (holder, readers)
}

/// Returns how many sessions of the database wait for a lock.
async fn waiting_for_locks(looking: &mut sqlx::PgConnection) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'")
        .fetch_one(looking)
        .await
        .unwrap()
}

#[tokio::test]
async fn a_leader_that_loses_its_session_stops_leading_and_stands_again() {
    let fixture = cluster("session", 1).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    fixture.context("invoices").await;
    let orders = any_leader(&store, "orders").await;
    let invoices = any_leader(&store, "invoices").await;
    append(fixture.channel("orders").await, "before").await.unwrap();

    assert_eq!(end_leader_session(&fixture, "session-0").await, 1);

    // The locks went with the session; the node notices, and begins new terms on a new one.
    let again = leader(&store, "orders", |leader| leader.epoch > orders.epoch).await;
    assert_eq!(again.node, orders.node);
    leader(&store, "invoices", |leader| leader.epoch > invoices.epoch).await;
    // No append fails for it: one that arrives in between waits for the new term.
    for attempt in 0..20 {
        append(fixture.channel("orders").await, &format!("after-{attempt}"))
            .await
            .unwrap();
    }
    assert_eq!(stored(&store, "orders").await.len(), 21);

    let scrape = scrape(&fixture, 0).await;
    let node = [(NODE_LABEL, "session-0")];
    assert_eq!(sample(&scrape, "lamport_leader_losses_total", &node), 2.0);
    assert_eq!(sample(&scrape, "lamport_leader_elections_total", &node), 4.0);
    assert_eq!(sample(&scrape, "lamport_contexts_led", &node), 2.0);
    assert_eq!(advisory_locks(&fixture).await, 2);
}

#[tokio::test]
async fn a_lost_session_of_one_node_moves_only_what_that_node_led() {
    let fixture = cluster("moved", 2).await;
    let store = store(&fixture).await;
    fixture.context("a").await;
    fixture.context("b").await;
    let leader_of_a = any_leader(&store, "a").await;
    let leader_of_b = led_elsewhere(&fixture, &store, "b", &leader_of_a).await;

    assert_eq!(end_leader_session(&fixture, &name(&leader_of_a)).await, 1);

    // `a` gets a new term, with whichever node takes it; `b` stays as it was.
    let next = leader(&store, "a", |leader| leader.epoch > leader_of_a.epoch).await;
    for server in 0..2 {
        append(fixture.channel_to(server, "a").await, &format!("a-{server}"))
            .await
            .unwrap();
        append(fixture.channel_to(server, "b").await, &format!("b-{server}"))
            .await
            .unwrap();
    }
    assert_eq!(store.context_leader("b").await.unwrap(), Some(leader_of_b));
    assert_eq!(store.context_leader("a").await.unwrap(), Some(next));
    assert_eq!(stored(&store, "a").await.len(), 2);
    assert_eq!(stored(&store, "b").await.len(), 2);
    assert_eq!(advisory_locks(&fixture).await, 2);
}

#[tokio::test]
async fn stepping_down_hands_the_context_to_another_node() {
    let fixture = cluster("stepped", 2).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;
    let leading = fixture.server_named(&name(&first));
    let other = follower(&fixture, &first, 2);

    // A node that does not lead has nothing to give up.
    step_down(&fixture, other, "orders").await;
    tokio::time::sleep(ELECTION_INTERVAL).await;
    assert_eq!(store.context_leader("orders").await.unwrap(), Some(first.clone()));

    step_down(&fixture, leading, "orders").await;
    let second = leader(&store, "orders", |leader| leader.epoch > first.epoch).await;
    assert_eq!(name(&second), fixture.node(other));
    // The node that stepped down sends its appends on from now.
    append(fixture.channel_to(leading, "orders").await, "after")
        .await
        .unwrap();
    assert_eq!(stored(&store, "orders").await, ["after"]);
}

#[tokio::test]
async fn a_node_alone_leads_again_after_stepping_down() {
    let fixture = cluster("alone", 1).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;

    step_down(&fixture, 0, "orders").await;

    // Between the terms the context has no leader, and an append waits for one.
    let vacant = store.context_leader("orders").await.unwrap().unwrap();
    assert_eq!((vacant.node, vacant.endpoint), (None, None));
    assert!(vacant.epoch > first.epoch);
    let started = tokio::time::Instant::now();
    append(fixture.channel("orders").await, "waited").await.unwrap();
    assert!(
        started.elapsed() >= STEP_DOWN_PAUSE / 2,
        "the append waited for the new term"
    );
    let second = any_leader(&store, "orders").await;
    assert_eq!(second.node, first.node);
    assert!(second.epoch > vacant.epoch);
}

/// A database that failed may come back without its last changes of leader, and it gives the terms
/// that begin then lower numbers than those the nodes remember.
#[tokio::test]
async fn every_node_finds_the_leader_after_the_database_went_back() {
    let fixture = cluster("wentback", 3).await;
    let store = store(&fixture).await;
    let next_epoch = async |epoch: i64| {
        let set = format!("SELECT setval('replication_group_epochs', {epoch})");
        assert_eq!(fixture.in_database(&set).await, epoch.to_string());
    };
    next_epoch(1000).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;
    assert!(first.epoch > 1000);
    let through_every_node = async |when: &str| {
        for server in 0..3 {
            let appended = append(fixture.channel_to(server, "orders").await, &format!("{when} {server}")).await;
            assert_eq!(
                appended.map(|_| ()).map_err(|refused| refused.message().to_owned()),
                Ok(()),
                "{when} {server}"
            );
        }
    };
    through_every_node("before").await;

    next_epoch(10).await;
    // Stays out of the next election, so another node wins it.
    step_down(&fixture, fixture.server_named(&name(&first)), "orders").await;
    let second = any_leader(&store, "orders").await;
    assert!(second.epoch < first.epoch && second.node != first.node, "{second:?}");
    through_every_node("after").await;
    assert_eq!(stored(&store, "orders").await.len(), 6);
}

#[tokio::test]
async fn an_append_is_refused_when_no_leader_takes_it_in_time() {
    // No server leads here: the only one that stands for the context is not serving.
    let mut fixture = cluster("nobody", 2).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;
    let leading = fixture.server_named(&name(&first));
    let other = follower(&fixture, &first, 2);
    // A session that is not a server's takes the lock the moment the leader lets go of it,
    // and keeps it: a leader the other node cannot reach.
    let mut squatter = store.leader_session("squatter", SESSION_TIMEOUT).await.unwrap();
    fixture.stop(leading).await;
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    let mut taken = squatter.try_lead("orders", "http://127.0.0.1:1").await.unwrap();
    while taken.is_none() && store.context_leader("orders").await.unwrap().unwrap().node != Some("squatter".into()) {
        // The other node won the election; make it step down and try again.
        step_down(&fixture, other, "orders").await;
        taken = squatter.try_lead("orders", "http://127.0.0.1:1").await.unwrap();
        assert!(tokio::time::Instant::now() < deadline, "the lock is taken in time");
    }

    let refusal = append(fixture.channel_to(other, "orders").await, "nowhere")
        .await
        .unwrap_err();

    assert_eq!(refusal.code(), Code::NotFound);
    assert_eq!(
        refusal.message(),
        "squatter, which leads the context orders, cannot be reached"
    );
    assert_eq!(refusal.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(), NO_LEADER_CODE);
    assert_eq!(store.next_position("orders").await.unwrap(), 0);

    // Once the lock is free the node takes over and appends go through again.
    squatter.close().await.unwrap();
    append(fixture.channel_to(other, "orders").await, "somewhere")
        .await
        .unwrap();
    assert_eq!(name(&any_leader(&store, "orders").await), fixture.node(other));
}

/// How long a write waits for a leader holds for the looks at the registry too, which a
/// database that went silent never answers.
#[tokio::test]
async fn an_append_is_refused_in_time_when_the_registry_does_not_answer() {
    let mut fixture = Fixture::without_servers("mute", Access::open()).await;
    let store = store(&fixture).await;
    // Led at an endpoint nobody listens at, so that every write has to look again.
    let mut squatter = store.leader_session("squatter", Duration::from_secs(60)).await.unwrap();
    for context in ["orders", "invoices"] {
        assert!(store.create_context(context).await.unwrap());
        squatter.try_lead(context, "http://127.0.0.1:1").await.unwrap().unwrap();
    }
    fixture.add_server().await;
    let mut holder = connection(&fixture).await;
    sqlx::raw_sql("BEGIN; LOCK TABLE replication_groups IN ACCESS EXCLUSIVE MODE")
        .execute(&mut holder)
        .await
        .unwrap();

    // One context the node knows, and one it has never heard of.
    for context in ["orders", "unheard"] {
        let refused = tokio::time::timeout(
            Duration::from_secs(7),
            append(fixture.channel_to(0, context).await, "nowhere"),
        )
        .await
        .expect("the append is refused in time")
        .unwrap_err();
        assert_eq!(refused.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(), NO_LEADER_CODE);
    }
}

// ---- Many appends at once ----------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_made_at_once_through_every_node_are_each_written_once_and_in_order() {
    let fixture = cluster("many", 3).await;
    let store = store(&fixture).await;
    let contexts = ["a", "b"];
    for context in contexts {
        fixture.context(context).await;
        any_leader(&store, context).await;
    }
    // A stream on one node, open before anything is written.
    let mut reader = EventStoreClient::new(fixture.channel_to(2, "a").await);
    let mut stream = subscribe(async move {
        let from_start = GetEventsRequest {
            tracking_token: 0,
            number_of_permits: 10_000,
            ..GetEventsRequest::default()
        };
        reader
            .list_events(tokio_stream::iter(vec![from_start]).chain(tokio_stream::pending()))
            .await
    });

    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..APPENDS * contexts.len() {
        let context = contexts[writer % contexts.len()];
        let channel = fixture.channel_to(writer % 3, context).await;
        writers.spawn(async move {
            // Two events per append, so that a position handed out twice would show.
            let request = AppendEventsRequest {
                condition: None,
                event: vec![
                    tagged(&format!("{context}-{writer}-0"), Vec::new()),
                    tagged(&format!("{context}-{writer}-1"), Vec::new()),
                ],
            };
            let appended = DcbEventStoreClient::new(channel)
                .append(tokio_stream::iter(vec![request]))
                .await
                .expect("every append is accepted")
                .into_inner();
            (context, appended.sequence_of_the_first_event)
        });
    }
    let appended = writers.join_all().await;

    for context in contexts {
        let firsts: BTreeSet<i64> = appended
            .iter()
            .filter(|(written, _)| *written == context)
            .map(|(_, first)| *first)
            .collect();
        let expected: BTreeSet<i64> = (0..i64::try_from(APPENDS).unwrap()).map(|append| append * 2).collect();
        assert_eq!(
            firsts, expected,
            "every append of {context} got two positions of its own"
        );
        let identifiers = stored(&store, context).await;
        assert_eq!(identifiers.len(), APPENDS * 2);
        assert_eq!(identifiers.iter().collect::<HashSet<_>>().len(), APPENDS * 2);
        // The two events of an append are next to each other.
        for pair in identifiers.chunks(2) {
            assert_eq!(pair[0].strip_suffix("-0"), pair[1].strip_suffix("-1"));
            assert!(pair[0].ends_with("-0"), "{pair:?}");
        }
    }
    let tokens: Vec<i64> = stream.take(APPENDS * 2).await.iter().map(|event| event.token).collect();
    assert_eq!(tokens, (0..i64::try_from(APPENDS * 2).unwrap()).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_consistency_condition_holds_while_the_leader_keeps_changing() {
    let fixture = cluster("churn", 3).await;
    let store = store(&fixture).await;
    fixture.context("courses").await;
    let first = any_leader(&store, "courses").await;
    let seat = tag("seat", "1");

    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..60 {
        let channel = fixture.channel_to(writer % 3, "courses").await;
        let seat = seat.clone();
        writers.spawn(async move {
            // Spread over the changes of leader below.
            tokio::time::sleep(Duration::from_millis(10 * u64::try_from(writer).unwrap())).await;
            let request = AppendEventsRequest {
                condition: Some(ConsistencyCondition {
                    consistency_marker: 0,
                    criterion: vec![Criterion {
                        tags_and_names: Some(TagsAndNamesCriterion {
                            name: Vec::new(),
                            tag: vec![seat.clone()],
                        }),
                    }],
                }),
                event: vec![tagged(&format!("student-{writer}"), vec![seat])],
            };
            DcbEventStoreClient::new(channel)
                .append(tokio_stream::iter(vec![request]))
                .await
        });
    }
    // Meanwhile every node is told to step down, over and over.
    for round in 0..12 {
        step_down(&fixture, round % 3, "courses").await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let outcomes = writers.join_all().await;
    let refusals: Vec<&Status> = outcomes.iter().filter_map(|outcome| outcome.as_ref().err()).collect();
    assert_eq!(outcomes.len() - refusals.len(), 1, "one student gets the seat");
    for refusal in refusals {
        assert_eq!(
            (refusal.code(), refusal.message()),
            (Code::Cancelled, CONSISTENCY_CONDITION_NOT_MET),
            "every other student is refused for the seat being taken, not for the changes of leader"
        );
    }
    assert_eq!(stored(&store, "courses").await.len(), 1);
    assert!(any_leader(&store, "courses").await.epoch > first.epoch);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_was_confirmed_is_stored_once_when_the_leader_dies_under_load() {
    let mut fixture = cluster("load", 3).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;
    let leading = fixture.server_named(&name(&first));
    let survivors: Vec<usize> = (0..3).filter(|server| *server != leading).collect();

    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..8 {
        let channel = fixture.channel_to(survivors[writer % 2], "orders").await;
        writers.spawn(async move {
            let mut outcomes = Vec::new();
            for attempt in 0..40 {
                let identifier = format!("{writer}-{attempt}");
                let outcome = append(channel.clone(), &identifier).await;
                outcomes.push((identifier, outcome.map(|appended| appended.sequence_of_the_first_event)));
            }
            outcomes
        });
    }
    tokio::time::sleep(Duration::from_millis(60)).await;
    fixture.crash(leading);
    let outcomes: Vec<(String, Result<i64, Status>)> = writers.join_all().await.into_iter().flatten().collect();

    let second = leader(&store, "orders", |leader| leader.node != first.node).await;
    assert!(second.epoch > first.epoch);
    let identifiers = stored(&store, "orders").await;
    assert_eq!(
        identifiers.iter().collect::<HashSet<_>>().len(),
        identifiers.len(),
        "nothing is stored twice"
    );
    // Every append was confirmed. Those that were on their way to the leader when it died
    // were sent again to its successor, under the identifier they had been given, and the
    // successor wrote those the dead leader had not, and only those.
    for (identifier, outcome) in &outcomes {
        let position = outcome
            .as_ref()
            .unwrap_or_else(|failure| panic!("{identifier} failed with {failure:?}"));
        assert_eq!(&identifiers[usize::try_from(*position).unwrap()], identifier);
    }
    assert_eq!(identifiers.len(), 8 * 40);
    // And the survivors go on.
    append(fixture.channel_to(survivors[0], "orders").await, "afterwards")
        .await
        .unwrap();
}

// ---- Snapshots and tags ------------------------------------------------------------------

#[tokio::test]
async fn snapshots_and_tags_are_written_by_the_leader_as_well() {
    let fixture = cluster("kinds", 2).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let leader = any_leader(&store, "orders").await;
    let leading = fixture.server_named(&name(&leader));
    let other = follower(&fixture, &leader, 2);
    let nodes = &fixture;
    let events = |server: usize| async move { DcbEventStoreClient::new(nodes.channel_to(server, "orders").await) };
    let snapshots =
        |server: usize| async move { DcbSnapshotStoreClient::new(nodes.channel_to(server, "orders").await) };
    append(fixture.channel_to(leading, "orders").await, "tagged")
        .await
        .unwrap();

    // Tags, through the node that does not lead; read on both.
    let (colour, size) = (tag("colour", "red"), tag("size", "large"));
    events(other)
        .await
        .add_tags(AddTagsRequest {
            sequence: 0,
            tag: vec![colour.clone(), size.clone()],
        })
        .await
        .unwrap();
    events(other)
        .await
        .remove_tags(RemoveTagsRequest {
            sequence: 0,
            tag: vec![size],
        })
        .await
        .unwrap();
    for server in [leading, other] {
        let tags = events(server)
            .await
            .get_tags(GetTagsRequest { sequence: 0 })
            .await
            .unwrap()
            .into_inner()
            .tag;
        assert_eq!(tags, std::slice::from_ref(&colour));
    }

    // Snapshots of both APIs, the same way.
    let snapshot = |sequence: i64| AddSnapshotRequest {
        key: b"order-1".to_vec(),
        sequence,
        prune: false,
        snapshot: Some(Snapshot {
            name: "state".to_owned(),
            version: "1".to_owned(),
            payload: sequence.to_string().into_bytes(),
            ..Snapshot::default()
        }),
    };
    snapshots(other).await.add(snapshot(3)).await.unwrap();
    snapshots(other).await.add(snapshot(7)).await.unwrap();
    snapshots(other)
        .await
        .delete(DeleteSnapshotsRequest {
            key: b"order-1".to_vec(),
            to_sequence: 5,
        })
        .await
        .unwrap();
    EventStoreClient::new(fixture.channel_to(other, "orders").await)
        .append_snapshot(domain_event("aggregate-state", "order-2", 4))
        .await
        .unwrap();
    for server in [leading, other] {
        let last = snapshots(server)
            .await
            .get_last(GetLastSnapshotRequest {
                key: b"order-1".to_vec(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!((last.sequence, last.snapshot.unwrap().payload), (7, b"7".to_vec()));
    }
    let summary = store.context_summaries().await.unwrap();
    assert_eq!(
        summary
            .iter()
            .find(|context| context.name == "orders")
            .unwrap()
            .snapshots,
        2
    );

    // Six writes went from the one node to the other, and none was refused on the way.
    let scrape = scrape(&fixture, other).await;
    let of = |server: usize| fixture.node(server);
    let count = |metric: &str, node: &str| sample(&scrape, metric, &[(NODE_LABEL, node), (CONTEXT_LABEL, "orders")]);
    assert_eq!(count("lamport_writes_forwarded_total", &of(other)), 6.0);
    assert_eq!(count("lamport_writes_forwarded_total", &of(leading)), 0.0);
    assert_eq!(count("lamport_writes_fenced_total", &of(leading)), 0.0);

    // A context that does not exist is said not to, whichever node is asked.
    let nowhere = DcbSnapshotStoreClient::new(fixture.channel_to(other, "missing").await)
        .add(snapshot(1))
        .await
        .unwrap_err();
    assert_eq!(nowhere.code(), Code::NotFound);
}

// ---- A leader whose term ended without its knowing ---------------------------------------

#[tokio::test]
async fn a_leader_whose_term_ended_unnoticed_is_stopped_by_the_database() {
    // One server that looks at the registry once an hour: left to itself it does not find
    // out that its term has ended.
    let mut fixture = Fixture::without_servers("stale", Access::open()).await;
    fixture
        .add_server_with(
            LeaderSettings {
                election_interval: Duration::from_secs(3600),
                ..Fixture::leader_settings()
            },
            None,
        )
        .await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;
    append(fixture.channel("orders").await, "in-term").await.unwrap();
    let end_term = || async {
        // What the start of another term does to the context, without a word to the node.
        sqlx::query(
            "WITH term AS ( \
                 UPDATE replication_groups SET epoch = nextval('replication_group_epochs') \
                 WHERE name = 'orders' RETURNING name, epoch \
             ) \
             UPDATE contexts c SET leader_epoch = term.epoch FROM term WHERE c.replication_group = term.name",
        )
        .execute(&mut connection(&fixture).await)
        .await
        .unwrap();
    };

    // The node still believes it leads and takes the append as leader. The database
    // refuses it; the node gives the term up, stands again, and writes it in a new term.
    end_term().await;
    append(fixture.channel("orders").await, "after-the-term").await.unwrap();

    let second = any_leader(&store, "orders").await;
    assert_eq!(second.node, first.node);
    assert!(
        second.epoch > first.epoch + 1,
        "a term after the one that was ended from outside"
    );
    assert_eq!(stored(&store, "orders").await, ["in-term", "after-the-term"]);

    // The same goes for a snapshot.
    end_term().await;
    DcbSnapshotStoreClient::new(fixture.channel("orders").await)
        .add(AddSnapshotRequest {
            key: b"k".to_vec(),
            sequence: 1,
            prune: false,
            snapshot: Some(Snapshot::default()),
        })
        .await
        .unwrap();
    assert!(any_leader(&store, "orders").await.epoch > second.epoch + 1);

    let scrape = scrape(&fixture, 0).await;
    let node = [(NODE_LABEL, "stale-0")];
    let context = [(NODE_LABEL, "stale-0"), (CONTEXT_LABEL, "orders")];
    assert_eq!(sample(&scrape, "lamport_writes_fenced_total", &context), 2.0);
    assert_eq!(sample(&scrape, "lamport_leader_losses_total", &node), 2.0);
    assert_eq!(sample(&scrape, "lamport_leader_elections_total", &node), 3.0);
    // The refused append is not among the appends that failed: the client never saw it.
    assert_eq!(sample(&scrape, APPEND.errors.unwrap(), &context), 0.0);
    assert_eq!(sample(&scrape, APPEND.count.unwrap(), &context), 2.0);
}

// ---- Writes that are sent again ----------------------------------------------------------

/// Appends one tagged event through `channel` as a node sends an append on: under `id`.
async fn append_as(channel: ContextChannel, identifier: &str, id: &str) -> Result<AppendEventsResponse, Status> {
    let part = AppendEventsRequest {
        condition: None,
        event: vec![tagged(identifier, Vec::new())],
    };
    let mut call = Request::new(tokio_stream::iter(vec![part]));
    call.metadata_mut()
        .insert(WRITE_ID_METADATA_KEY, MetadataValue::try_from(id).unwrap());
    DcbEventStoreClient::new(channel)
        .append(call)
        .await
        .map(tonic::Response::into_inner)
}

#[tokio::test]
async fn an_append_that_is_sent_twice_is_written_once_whoever_leads_by_then() {
    let mut fixture = cluster("twice", 2).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;
    let leading = fixture.server_named(&name(&first));
    let other = follower(&fixture, &first, 2);
    append(fixture.channel_to(leading, "orders").await, "before")
        .await
        .unwrap();

    // The leader is sent the same append twice, as when its first answer was lost.
    let once = append_as(fixture.channel_to(leading, "orders").await, "sent", "id-1")
        .await
        .unwrap();
    append(fixture.channel_to(leading, "orders").await, "between")
        .await
        .unwrap();
    let again = append_as(fixture.channel_to(leading, "orders").await, "sent", "id-1")
        .await
        .unwrap();
    assert_eq!(
        again, once,
        "the answer of the first time, not that of an append made now"
    );
    assert_eq!(once.sequence_of_the_first_event, 1);

    // The leader goes away, and its successor is sent the append once more.
    fixture.stop(leading).await;
    leader(&store, "orders", |leader| leader.node != first.node).await;
    let elsewhere = append_as(fixture.channel_to(other, "orders").await, "sent", "id-1")
        .await
        .unwrap();
    assert_eq!(elsewhere, once);
    // Another identifier is another append.
    let another = append_as(fixture.channel_to(other, "orders").await, "sent-as-another", "id-2")
        .await
        .unwrap();
    assert_eq!(another.sequence_of_the_first_event, 3);
    assert_eq!(
        stored(&store, "orders").await,
        ["before", "sent", "between", "sent-as-another"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_whose_calls_break_between_the_nodes_are_sent_again_and_written_once() {
    // The second server is reached by the first through a relay the test can cut.
    let relay = Proxy::unbound().await;
    let mut fixture = cluster("broken", 1).await;
    let behind = fixture
        .add_server_with(Fixture::leader_settings(), Some(relay.port()))
        .await;
    relay.forward_to(&fixture.grpc(behind));
    let store = store(&fixture).await;
    fixture.context("orders").await;
    // The server behind the relay leads, so the appends through the other cross the relay.
    let first = any_leader(&store, "orders").await;
    if fixture.server_named(&name(&first)) != behind {
        led_elsewhere(&fixture, &store, "orders", &first).await;
    }
    let leading = any_leader(&store, "orders").await;
    let through_relay = format!(":{}", relay.port());
    assert!(
        leading
            .endpoint
            .as_deref()
            .is_some_and(|url| url.ends_with(&through_relay))
    );

    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..8 {
        let channel = fixture.channel_to(0, "orders").await;
        writers.spawn(async move {
            let mut outcomes = Vec::new();
            for attempt in 0..60 {
                let identifier = format!("{writer}-{attempt}");
                let outcome = append(channel.clone(), &identifier).await;
                outcomes.push((identifier, outcome.map(|appended| appended.sequence_of_the_first_event)));
            }
            outcomes
        });
    }
    // The connection between the nodes is cut under the calls, several times.
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(40)).await;
        relay.disable();
        tokio::time::sleep(Duration::from_millis(40)).await;
        relay.enable();
    }
    let outcomes: Vec<(String, Result<i64, Status>)> = writers.join_all().await.into_iter().flatten().collect();

    // No client saw any of it, and no append was written twice for being sent twice.
    let identifiers = stored(&store, "orders").await;
    for (identifier, outcome) in &outcomes {
        let position = outcome
            .as_ref()
            .unwrap_or_else(|failure| panic!("{identifier} failed with {failure:?}"));
        assert_eq!(&identifiers[usize::try_from(*position).unwrap()], identifier);
    }
    assert_eq!(identifiers.len(), 8 * 60);
    assert_eq!(identifiers.iter().collect::<HashSet<_>>().len(), 8 * 60);
    let scrape = scrape(&fixture, 0).await;
    let labels = [(NODE_LABEL, "broken-0"), (CONTEXT_LABEL, "orders")];
    assert!(
        sample(&scrape, "lamport_writes_resent_total", &labels) >= 1.0,
        "calls did break under way"
    );
    assert_eq!(
        any_leader(&store, "orders").await,
        leading,
        "the leader stayed what it was"
    );
}

/// Two servers: the first leads `orders` and is reached by the second through a relay, and
/// has its leader session through another. The second lets a write wait for `leader_wait`.
/// Both hold their clients to `limits`.
///
/// Returns the relay between the servers, that of the session, and a channel to the second
/// server, over which a write was just sent on: the connection between them is there.
async fn led_through_relays(
    prefix: &str,
    leader_wait: Duration,
    limits: Limits,
) -> (Fixture, Proxy, Proxy, ContextChannel) {
    let mut fixture = Fixture::without_servers(prefix, Access::open()).await;
    fixture.limit_clients(limits);
    let session = Proxy::leader_sessions(&fixture.database_address()).await;
    let between = Proxy::unbound().await;
    fixture.reach_database_through(Some(&session));
    let first = fixture
        .add_server_with(Fixture::leader_settings(), Some(between.port()))
        .await;
    between.forward_to(&fixture.grpc(first));
    fixture.reach_database_through(None);
    fixture.context("orders").await;
    any_leader(&store(&fixture).await, "orders").await;

    let second = fixture
        .add_server_with(
            LeaderSettings {
                leader_wait,
                ..Fixture::leader_settings()
            },
            None,
        )
        .await;
    let channel = fixture.channel_to(second, "orders").await;
    append(channel.clone(), "before").await.unwrap();
    (fixture, between, session, channel)
}

/// The connection to a leader whose host vanished is found broken only after two times the
/// keep-alive. By then its successor has led for seconds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_leaves_a_leader_that_went_silent_for_its_successor() {
    let (fixture, between, session, channel) =
        led_through_relays("silent", Duration::from_secs(20), Limits::default()).await;

    // The leader gets the write and makes it, and its answer never arrives.
    session.stall();
    between.mute();
    let sent = tokio::time::Instant::now();
    let write = tokio::spawn(append(channel, "during"));
    let store = store(&fixture).await;
    while stored(&store, "orders").await.len() < 2 {
        assert!(sent.elapsed() < EVENTUALLY, "the leader makes the write");
    }
    // The database gives up the session, as it does by itself with a host that vanished.
    assert_eq!(end_leader_session(&fixture, "silent-0").await, 1);

    let appended = write.await.unwrap().unwrap();
    assert!(sent.elapsed() < Duration::from_secs(4), "{:?}", sent.elapsed());
    assert_eq!(appended.sequence_of_the_first_event, 1);
    assert_eq!(name(&any_leader(&store, "orders").await), "silent-1");
    assert_eq!(stored(&store, "orders").await, ["before", "during"]);
}

/// How long a write waits is for a leader, not for an answer: one that broke on its way is
/// made again, so that its client learns what became of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_breaks_after_its_time_to_wait_is_sent_once_more() {
    let wait = Duration::from_millis(500);
    let (fixture, between, _session, channel) = led_through_relays("late", wait, Limits::default()).await;

    between.stall();
    let write = tokio::spawn(append(channel, "during"));
    tokio::time::sleep(wait * 2).await;
    assert!(!write.is_finished());
    // Closes the connection the write is on. The next one is good.
    between.enable();

    assert_eq!(write.await.unwrap().unwrap().sequence_of_the_first_event, 1);
    assert_eq!(stored(&store(&fixture).await, "orders").await, ["before", "during"]);
}

/// The leader may be at an append whose call broke, and have no room for it a second time. The
/// refusal of the second is about the second only: the client must not be told that nothing
/// is stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_sent_again_to_a_leader_without_room_gets_the_answer_of_the_first() {
    let limits = Limits {
        waiting_append_bytes: 10_000,
        ..Limits::default()
    };
    let (fixture, between, _session, channel) = led_through_relays("roomless", Duration::from_secs(8), limits).await;
    let mut holder = hold(&fixture, "orders").await;

    // There is room for one such append.
    let large = "x".repeat(7_000);
    let write = tokio::spawn({
        let large = large.clone();
        async move { append(channel, &large).await }
    });
    let mut looking = connection(&fixture).await;
    let blocked = "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'";
    let asked = tokio::time::Instant::now();
    while sqlx::query_scalar::<_, i64>(blocked)
        .fetch_one(&mut looking)
        .await
        .unwrap()
        == 0
    {
        assert!(asked.elapsed() < EVENTUALLY, "the append waits for the context");
    }
    between.disable();
    between.enable();
    tokio::time::sleep(Duration::from_millis(500)).await;
    sqlx::raw_sql("ROLLBACK").execute(&mut holder).await.unwrap();

    assert_eq!(write.await.unwrap().unwrap().sequence_of_the_first_event, 1);
    assert_eq!(stored(&store(&fixture).await, "orders").await, ["before", &large]);
}

// ---- A client whose own call goes unanswered ----------------------------------------------

#[tokio::test]
async fn a_client_that_repeats_an_append_whose_answer_was_lost_gets_that_answer() {
    let mut fixture = cluster("lost", 2).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;
    let leading = fixture.server_named(&name(&first));
    let other = follower(&fixture, &first, 2);
    // The client calls the leader itself, over a network the test can meddle with, and
    // does not wait for an answer for ever.
    let network = Proxy::start(&fixture.grpc(leading)).await;
    let channel = Channel::from_shared(network.url())
        .unwrap()
        .timeout(Duration::from_secs(1))
        .connect()
        .await
        .unwrap();
    let mut client = DcbEventStoreClient::with_interceptor(channel, |mut request: Request<()>| {
        request
            .metadata_mut()
            .insert(CONTEXT_METADATA_KEY, MetadataValue::from_static("orders"));
        Ok(request)
    });
    assert_eq!(
        client.get_head(GetHeadRequest {}).await.unwrap().into_inner().sequence,
        0
    );
    let named = |id: &'static str| {
        let part = AppendEventsRequest {
            condition: None,
            event: vec![tagged("once", Vec::new())],
        };
        let mut call = Request::new(tokio_stream::iter(vec![part]));
        call.metadata_mut()
            .insert(WRITE_ID_METADATA_KEY, MetadataValue::from_static(id));
        call
    };

    // The append reaches the leader and is written, but its answer is lost on the way back.
    network.mute();
    let unanswered = client.append(named("order-17")).await.unwrap_err();
    assert!(
        matches!(unanswered.code(), Code::Cancelled | Code::DeadlineExceeded),
        "{unanswered:?}"
    );
    assert_eq!(stored(&store, "orders").await, ["once"]);
    // Then the leader dies. The client cannot know whether its append was written.
    fixture.crash(leading);

    // It repeats the call under the name it gave the append, to the node that is left, and
    // is told what the dead leader would have told it. Nothing is written a second time.
    let repeated = append_as(fixture.channel_to(other, "orders").await, "once", "order-17")
        .await
        .unwrap();
    assert_eq!(
        (
            repeated.sequence_of_the_first_event,
            repeated.transaction_size,
            repeated.consistency_marker
        ),
        (0, 1, 1)
    );
    assert_eq!(stored(&store, "orders").await, ["once"]);
    assert_ne!(any_leader(&store, "orders").await.node, first.node);

    // Without a name the same call is another append, as it is on any server.
    append(fixture.channel_to(other, "orders").await, "once").await.unwrap();
    assert_eq!(stored(&store, "orders").await, ["once", "once"]);
}

/// Appends one tagged event named by `identifier`, as a client that wants it written once
/// does: under a name of its own, to the first node that confirms it, the leader first.
/// Returns the position and how many calls went unanswered or were refused before.
async fn append_until_confirmed(nodes: &[ContextChannel], identifier: &str) -> (i64, usize) {
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    let mut failed = 0;
    loop {
        for node in nodes {
            match append_as(node.clone(), identifier, identifier).await {
                Ok(appended) => return (appended.sequence_of_the_first_event, failed),
                Err(failure) => {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "{identifier} is confirmed in time; last failure: {failure:?}"
                    );
                    failed += 1;
                }
            }
        }
    }
}

/// How the leader of [`clients_calling_the_leader_lose_nothing`] goes away.
#[derive(Clone, Copy)]
enum Leaving {
    Killed,
    Stopped,
}

/// Clients call the leader itself, one append after another, while it goes away. Every
/// append is written exactly once and confirmed where it is stored.
async fn clients_calling_the_leader_lose_nothing(prefix: &str, leaving: Leaving) {
    let mut fixture = cluster(prefix, 3).await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;
    let leading = fixture.server_named(&name(&first));
    let others: Vec<usize> = (0..3).filter(|server| *server != leading).collect();

    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..8 {
        let nodes = [
            fixture.channel_to(leading, "orders").await,
            fixture.channel_to(others[writer % 2], "orders").await,
        ];
        writers.spawn(async move {
            let mut confirmed = Vec::new();
            for attempt in 0..40 {
                let identifier = format!("{writer}-{attempt}");
                let (position, failed) = append_until_confirmed(&nodes, &identifier).await;
                confirmed.push((identifier, position, failed));
            }
            confirmed
        });
    }
    tokio::time::sleep(Duration::from_millis(60)).await;
    match leaving {
        Leaving::Killed => fixture.crash(leading),
        Leaving::Stopped => fixture.stop(leading).await,
    }
    let confirmed: Vec<(String, i64, usize)> = writers.join_all().await.into_iter().flatten().collect();

    let identifiers = stored(&store, "orders").await;
    assert_eq!(identifiers.len(), 8 * 40, "every append is stored, and none twice");
    for (identifier, position, _) in &confirmed {
        assert_eq!(&identifiers[usize::try_from(*position).unwrap()], identifier);
    }
    let failed: usize = confirmed.iter().map(|(_, _, failed)| failed).sum();
    assert!(failed > 0, "calls to the leader did fail when it went away");
    assert_ne!(any_leader(&store, "orders").await.node, first.node);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clients_calling_a_leader_that_dies_lose_nothing_and_write_nothing_twice() {
    clients_calling_the_leader_lose_nothing("killed", Leaving::Killed).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clients_calling_a_leader_that_stops_lose_nothing_and_write_nothing_twice() {
    clients_calling_the_leader_lose_nothing("leaving", Leaving::Stopped).await;
}

// ---- A node cut off from its session -----------------------------------------------------

#[tokio::test]
async fn a_node_that_cannot_reach_its_session_stops_leading() {
    // The first server holds its context locks on a session that goes through a relay.
    let mut fixture = Fixture::without_servers("cut", Access::open()).await;
    let relay = Proxy::leader_sessions(&fixture.database_address()).await;
    fixture.reach_database_through(Some(&relay));
    fixture
        .add_server_with(
            LeaderSettings {
                session_timeout: Duration::from_secs(1),
                ..Fixture::leader_settings()
            },
            None,
        )
        .await;
    fixture.reach_database_through(None);
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;
    let other = fixture.add_server().await;
    append(fixture.channel_to(other, "orders").await, "before")
        .await
        .unwrap();

    // The network between the node and its session stops passing anything on. Nothing is
    // closed: the database still sees the session, and the lock stays where it is.
    relay.stall();
    let led = || async {
        let scrape = scrape(&fixture, 0).await;
        sample(&scrape, "lamport_contexts_led", &[(NODE_LABEL, "cut-0")])
    };
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    while led().await != 0.0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the node gives its terms up in time"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // The database gives up on a session that nobody uses any more, so the lock is free and
    // the other node takes over, although nothing was closed.
    let second = leader(&store, "orders", |leader| leader.epoch > first.epoch).await;
    assert_eq!(name(&second), fixture.node(other));
    append(fixture.channel_to(0, "orders").await, "after").await.unwrap();
    assert_eq!(stored(&store, "orders").await, ["before", "after"]);
}

/// One group that cannot be given up now must not cost the node the others.
#[tokio::test]
async fn a_context_that_stays_locked_costs_its_node_no_other_group() {
    let fixture = cluster("locked", 1).await;
    let store = store(&fixture).await;
    let mut led = Vec::new();
    for context in ["a", "b"] {
        fixture.context(context).await;
        led.push(any_leader(&store, context).await);
    }
    let mut holder = hold(&fixture, "b").await;
    step_down(&fixture, 0, "b").await;

    append(fixture.channel("a").await, "meanwhile").await.unwrap();
    assert_eq!(store.context_leaders().await.unwrap(), led);
    let scrape = scrape(&fixture, 0).await;
    let node = [(NODE_LABEL, "locked-0")];
    assert_eq!(sample(&scrape, "lamport_contexts_led", &node), 2.0);
    assert_eq!(sample(&scrape, "lamport_leader_losses_total", &node), 0.0);

    sqlx::query("ROLLBACK").execute(&mut holder).await.unwrap();
    append(fixture.channel("b").await, "after").await.unwrap();
    step_down(&fixture, 0, "b").await;
    leader(&store, "b", |leader| leader.epoch > led[1].epoch).await;
}

/// A node uses its session often enough to keep it, whatever else it has to do and however
/// seldom it looks at the registry.
#[tokio::test]
async fn a_leader_with_nothing_to_do_keeps_its_session() {
    let mut fixture = Fixture::without_servers("idle", Access::open()).await;
    fixture
        .add_server_with(
            LeaderSettings {
                election_interval: Duration::from_secs(3600),
                session_timeout: Duration::from_secs(1),
                ..Fixture::leader_settings()
            },
            None,
        )
        .await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;
    let session = "SELECT pid FROM pg_stat_activity WHERE application_name = 'lamport-leader/idle-0'";
    let backend = fixture.in_database(session).await;
    assert_ne!(backend, "");

    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(fixture.in_database(session).await, backend);
    assert_eq!(store.context_leader("orders").await.unwrap(), Some(first));
    let scrape = scrape(&fixture, 0).await;
    assert_eq!(
        sample(&scrape, "lamport_leader_losses_total", &[(NODE_LABEL, "idle-0")]),
        0.0
    );
}

/// A node that looks at the registry once an hour finds out all the same that its session
/// ended, and takes its groups back.
#[tokio::test]
async fn a_leader_notices_the_end_of_its_session_without_waiting_for_an_election() {
    let mut fixture = Fixture::without_servers("noticed", Access::open()).await;
    fixture
        .add_server_with(
            LeaderSettings {
                election_interval: Duration::from_secs(3600),
                session_timeout: Duration::from_secs(1),
                ..Fixture::leader_settings()
            },
            None,
        )
        .await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;
    assert_eq!(end_leader_session(&fixture, "noticed-0").await, 1);
    leader(&store, "orders", |leader| leader.epoch > first.epoch).await;
}

/// What it does for an announcement may be the first use of a session that ended.
#[tokio::test]
async fn a_leader_that_finds_its_session_ended_by_an_announcement_takes_its_groups_back() {
    let mut fixture = Fixture::without_servers("announced", Access::open()).await;
    fixture
        .add_server_with(
            LeaderSettings {
                election_interval: Duration::from_secs(3600),
                session_timeout: Duration::from_secs(60),
                ..Fixture::leader_settings()
            },
            None,
        )
        .await;
    let store = store(&fixture).await;
    fixture.context("orders").await;
    let first = any_leader(&store, "orders").await;
    let mut announcing = connection(&fixture).await;
    assert_eq!(end_leader_session(&fixture, "announced-0").await, 1);
    sqlx::query("SELECT pg_notify('lamport_deleted', 'nothing')")
        .execute(&mut announcing)
        .await
        .unwrap();
    leader(&store, "orders", |leader| leader.epoch > first.epoch).await;
}

// ---- Leaders spread over the nodes -------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nodes_that_even_out_end_up_leading_the_same_number_of_contexts() {
    let evening_out = || LeaderSettings {
        balance: true,
        ..Fixture::leader_settings()
    };
    let mut fixture = Fixture::without_servers("even", Access::open()).await;
    fixture.add_server_with(evening_out(), None).await;
    let store = store(&fixture).await;
    let contexts = ["a", "b", "c", "d", "e", "f"];
    for context in contexts {
        fixture.context(context).await;
        any_leader(&store, context).await;
    }
    // The one node leads everything, and has nobody to hand anything to.
    let led_by = |leaders: &[ContextLeader], server: usize| {
        let node = format!("even-{server}");
        leaders
            .iter()
            .filter(|leader| leader.node.as_deref() == Some(&node))
            .count()
    };
    assert_eq!(led_by(&store.context_leaders().await.unwrap(), 0), 6);
    fixture.add_server_with(evening_out(), None).await;
    fixture.add_server_with(evening_out(), None).await;

    // Appends go on through every node while the contexts change hands.
    let mut writers = tokio::task::JoinSet::new();
    for (writer, context) in contexts.into_iter().enumerate() {
        let channel = fixture.channel_to(writer % 3, context).await;
        writers.spawn(async move {
            for attempt in 0..100 {
                append(channel.clone(), &format!("{writer}-{attempt}"))
                    .await
                    .expect("an append is accepted while its context changes hands");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });
    }
    let spread = |leaders: &[ContextLeader]| [led_by(leaders, 0), led_by(leaders, 1), led_by(leaders, 2)];
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while spread(&store.context_leaders().await.unwrap()) != [2, 2, 2] {
        assert!(tokio::time::Instant::now() < deadline, "the leaders spread out in time");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    writers.join_all().await;
    for (writer, context) in contexts.iter().enumerate() {
        let identifiers = stored(&store, context).await;
        assert_eq!(
            identifiers,
            (0..100)
                .map(|attempt| format!("{writer}-{attempt}"))
                .collect::<Vec<_>>()
        );
    }

    // Evened out, nothing moves any more.
    let settled = store.context_leaders().await.unwrap();
    tokio::time::sleep(ELECTION_INTERVAL * 12).await;
    assert_eq!(store.context_leaders().await.unwrap(), settled);
    let scrape = scrape(&fixture, 0).await;
    assert_eq!(
        sample(&scrape, "lamport_leader_handovers_total", &[(NODE_LABEL, "even-0")]),
        4.0
    );
    assert_eq!(sample(&scrape, "lamport_contexts_led", &[(NODE_LABEL, "even-0")]), 2.0);

    // A node that stops leaves its contexts to the two that remain, three each.
    fixture.stop(2).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while spread(&store.context_leaders().await.unwrap()) != [3, 3, 0] {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the remaining nodes share the contexts in time"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // It comes back and gets its share, and then dies without giving anything up.
    let again = fixture.start_again(2).await;
    for (crash, expected) in [(false, [2, 2, 2]), (true, [3, 3, 0])] {
        if crash {
            fixture.crash(again);
        }
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        while spread(&store.context_leaders().await.unwrap()) != expected {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the contexts are spread as {expected:?} in time"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

/// The nodes that remain still count the one that stops, so each has its share and leaves the
/// groups to the other. They must not do that for a whole election interval.
#[tokio::test]
async fn the_groups_of_a_node_that_stops_are_led_again_long_before_the_next_election() {
    let settings = || LeaderSettings {
        balance: true,
        election_interval: Duration::from_secs(3),
        ..Fixture::leader_settings()
    };
    let mut fixture = Fixture::without_servers("courteous", Access::open()).await;
    for _ in 0..3 {
        fixture.add_server_with(settings(), None).await;
    }
    // Every node has looked at which nodes there are.
    tokio::time::sleep(Duration::from_secs(4)).await;
    let store = store(&fixture).await;
    let contexts = ["a", "b", "c", "d", "e", "f"];
    for context in contexts {
        fixture.context(context).await;
        any_leader(&store, context).await;
    }
    let led_by = |leaders: &[ContextLeader], server: usize| {
        let node = format!("courteous-{server}");
        leaders
            .iter()
            .filter(|leader| leader.node.as_deref() == Some(&node))
            .count()
    };
    let leaders = store.context_leaders().await.unwrap();
    assert_eq!([0, 1, 2].map(|server| led_by(&leaders, server)), [2, 2, 2]);

    fixture.stop(2).await;

    let stopped = tokio::time::Instant::now();
    loop {
        let leaders = store.context_leaders().await.unwrap();
        if led_by(&leaders, 0) + led_by(&leaders, 1) == contexts.len() {
            break;
        }
        assert!(
            stopped.elapsed() < Duration::from_secs(1),
            "every context is led again soon: {leaders:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A node announces that it gave a group up, and lets go of its lock a moment later. Whoever
/// hears of it first may be too early, and must not leave it at that.
#[tokio::test]
async fn a_group_whose_lock_is_let_go_after_the_announcement_is_not_left_to_the_next_election() {
    let mut fixture = Fixture::without_servers("early", Access::open()).await;
    let store = store(&fixture).await;
    let groups = ["a", "b", "c", "d", "e"];
    let mut resigning = Vec::new();
    for group in groups {
        assert!(store.create_context(group).await.unwrap());
        let node = format!("resigning-{group}");
        let mut session = store.leader_session(&node, SESSION_TIMEOUT).await.unwrap();
        session.try_lead(group, "http://127.0.0.1:1").await.unwrap().unwrap();
        resigning.push(session);
    }
    let settings = LeaderSettings {
        election_interval: Duration::from_secs(30),
        ..Fixture::leader_settings()
    };
    fixture.add_server_with(settings, None).await;

    let mut connection = connection(&fixture).await;
    for (group, session) in groups.into_iter().zip(resigning) {
        sqlx::raw_sql(&format!(
            "BEGIN; \
             UPDATE replication_groups SET epoch = nextval('replication_group_epochs'), \
                 node_id = NULL, endpoint = NULL WHERE name = '{group}'; \
             UPDATE contexts SET leader_epoch = (SELECT epoch FROM replication_groups WHERE name = '{group}') \
                 WHERE name = '{group}'; \
             SELECT pg_notify('lamport_leaders', '{group}'); \
             COMMIT",
        ))
        .execute(&mut connection)
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(60)).await;
        drop(session);
    }

    // Not all: on a busy machine a lock may be let go too late.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let leaders = store.context_leaders().await.unwrap();
    let led = leaders
        .iter()
        .filter(|leader| leader.node.as_deref() == Some("early-0"))
        .count();
    assert!(led >= 3, "{leaders:?}");
}

/// A node serves and registers without a leader session, but cannot take what it is given.
#[tokio::test]
async fn a_group_is_not_handed_to_a_node_that_cannot_lead() {
    let evening_out = || LeaderSettings {
        balance: true,
        ..Fixture::leader_settings()
    };
    let mut fixture = Fixture::without_servers("unable", Access::open()).await;
    fixture.add_server_with(evening_out(), None).await;
    let session = Proxy::leader_sessions(&fixture.database_address()).await;
    fixture.reach_database_through(Some(&session));
    fixture.add_server_with(evening_out(), None).await;
    // A node does not start without a session. This one loses it before there is a group.
    session.disable();
    let store = store(&fixture).await;
    for context in ["a", "b"] {
        fixture.context(context).await;
        any_leader(&store, context).await;
    }
    let before = store.context_leaders().await.unwrap();
    assert!(before.iter().all(|leader| name(leader) == "unable-0"), "{before:?}");

    tokio::time::sleep(ELECTION_INTERVAL * 12).await;
    assert_eq!(store.context_leaders().await.unwrap(), before);
    let scrape = scrape(&fixture, 0).await;
    assert_eq!(
        sample(&scrape, "lamport_leader_handovers_total", &[(NODE_LABEL, "unable-0")]),
        0.0
    );

    // Once it can lead, it gets its share.
    session.enable();
    leader(&store, "b", |leader| name(leader) == "unable-1").await;
    assert_eq!(name(&any_leader(&store, "a").await), "unable-0");
}

/// A node that gave a group up may be seen to be followed by another at once, as if it had
/// lost the group. It still leads, and still counts.
#[tokio::test]
async fn a_node_that_handed_a_group_over_still_counts() {
    let mut fixture = Fixture::without_servers("counts", Access::open()).await;
    let store = store(&fixture).await;
    for context in ["a", "b", "c", "d", "e", "f"] {
        assert!(store.create_context(context).await.unwrap());
    }
    let timeout = Duration::from_secs(60);
    let mut first = store.leader_session("fake-1", timeout).await.unwrap();
    let _second = store.leader_session("fake-2", timeout).await.unwrap();
    for group in ["d", "e", "f"] {
        assert!(first.try_lead(group, "http://fake-1").await.unwrap().is_some());
    }
    // Nobody else is registered, so the server leads the rest and keeps it.
    fixture
        .add_server_with(
            LeaderSettings {
                balance: true,
                ..Fixture::leader_settings()
            },
            None,
        )
        .await;
    for context in ["a", "b", "c"] {
        leader(&store, context, |leader| name(leader) == "counts-0").await;
    }

    // The server sees the handover of `f` in one look.
    let mut connection = connection(&fixture).await;
    sqlx::raw_sql(
        "BEGIN; \
         INSERT INTO nodes (name, host_name, grpc_port, http_port, seen_at) \
             SELECT name, 'localhost', 1, 1, now() - interval '60 seconds' \
             FROM (VALUES ('fake-1'), ('fake-2')) AS fakes (name); \
         UPDATE replication_groups SET epoch = nextval('replication_group_epochs'), \
             node_id = 'fake-2', endpoint = 'http://fake-2' WHERE name = 'f'; \
         UPDATE contexts SET leader_epoch = (SELECT epoch FROM replication_groups WHERE name = 'f') \
             WHERE name = 'f'; \
         SELECT pg_notify('lamport_leaders', 'f'); \
         COMMIT",
    )
    .execute(&mut connection)
    .await
    .unwrap();
    tokio::time::sleep(ELECTION_INTERVAL * 3).await;

    // Three nodes serve now, for as long as these registrations count: two groups each.
    sqlx::query("UPDATE nodes SET seen_at = now() - interval '2 seconds' WHERE name LIKE 'fake-%'")
        .execute(&mut connection)
        .await
        .unwrap();
    let counted = tokio::time::Instant::now();
    loop {
        let scrape = scrape(&fixture, 0).await;
        let handovers = sample(&scrape, "lamport_leader_handovers_total", &[(NODE_LABEL, "counts-0")]);
        if handovers > 0.0 {
            assert_eq!(handovers, 1.0);
            break;
        }
        assert!(
            counted.elapsed() < Duration::from_secs(5),
            "the server hands a group over while all three count"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// ---- The storage layer: locks, terms, and the fence --------------------------------------

/// A database without servers, and a context in it.
async fn sessions(context: &str) -> (Fixture, Store) {
    let fixture = Fixture::without_servers("store", Access::open()).await;
    let store = store(&fixture).await;
    assert!(store.create_context(context).await.unwrap());
    (fixture, store)
}

fn new_event(name: &str) -> NewDcbEvent {
    NewDcbEvent {
        timestamp: 0,
        name: name.to_owned(),
        tags: Vec::new(),
        body: name.as_bytes().to_vec(),
    }
}

/// A node writes from where its own last append left a context. Another writer may have
/// moved the context on since; the node must then find out and write from where it stands.
#[tokio::test]
async fn appends_take_up_from_where_another_writer_left_the_context() {
    let (fixture, mine) = sessions("orders").await;
    let theirs = store(&fixture).await;
    let tagged = |name: &str| NewDcbEvent {
        tags: vec![lamport_persistence::Tag {
            key: b"order".to_vec(),
            value: b"1".to_vec(),
        }],
        ..new_event(name)
    };
    let of_order = || {
        Some((
            0,
            vec![lamport_persistence::Criterion {
                names: Vec::new(),
                tags: vec![lamport_persistence::Tag {
                    key: b"order".to_vec(),
                    value: b"1".to_vec(),
                }],
            }],
        ))
    };

    for round in 0..3_i64 {
        let ours = mine
            .append_dcb_events("orders", None, None, None, vec![new_event("mine")])
            .await
            .unwrap();
        assert_eq!(ours.first_sequence, 2 * round);
        let others = theirs
            .append_dcb_events("orders", None, None, None, vec![new_event("theirs")])
            .await
            .unwrap();
        assert_eq!(others.first_sequence, 2 * round + 1);
    }

    // A condition is checked against what the other writer stored too.
    theirs
        .append_dcb_events("orders", None, None, None, vec![tagged("placed")])
        .await
        .unwrap();
    assert!(matches!(
        mine.append_dcb_events("orders", None, None, of_order(), vec![tagged("placed again")])
            .await,
        Err(Error::ConditionNotMet)
    ));
    // And again once this node knows where the context stands, so that the check is made
    // by the statement that would store.
    assert!(matches!(
        mine.append_dcb_events("orders", None, None, of_order(), vec![tagged("placed again")])
            .await,
        Err(Error::ConditionNotMet)
    ));
    let next = mine
        .append_dcb_events("orders", None, None, None, vec![new_event("after")])
        .await
        .unwrap();
    assert_eq!((next.first_sequence, next.head), (7, 8));
    let met = mine
        .append_dcb_events(
            "orders",
            None,
            None,
            Some((8, of_order().unwrap().1)),
            vec![tagged("next")],
        )
        .await
        .unwrap();
    assert_eq!(met.first_sequence, 8);

    let stored = mine.read_dcb_events("orders", 0, 9, &[], 9).await.unwrap().events;
    assert_eq!(
        stored.iter().map(|stored| stored.position).collect::<Vec<_>>(),
        (0..9).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn one_session_at_a_time_leads_a_context() {
    let (_fixture, store) = sessions("orders").await;
    let mut first = store.leader_session("first", SESSION_TIMEOUT).await.unwrap();
    let mut second = store.leader_session("second", SESSION_TIMEOUT).await.unwrap();

    let epoch = first
        .try_lead("orders", "http://first")
        .await
        .unwrap()
        .expect("nobody leads yet");
    assert!(first.leads("orders"));
    assert_eq!(second.try_lead("orders", "http://second").await.unwrap(), None);
    assert!(!second.leads("orders"));
    // Asking again neither starts another term nor takes the lock a second time.
    assert_eq!(first.try_lead("orders", "http://first").await.unwrap(), None);
    assert_eq!(
        store.context_leader("orders").await.unwrap().unwrap(),
        ContextLeader {
            context: "orders".to_owned(),
            group: "orders".to_owned(),
            epoch,
            node: Some("first".to_owned()),
            endpoint: Some("http://first".to_owned()),
        }
    );

    // A context that does not exist has no leader, and leaves no lock behind.
    assert_eq!(first.try_lead("nothing", "http://first").await.unwrap(), None);
    assert!(!first.leads("nothing"));
    assert_eq!(store.context_leader("nothing").await.unwrap(), None);

    // One release is enough for the next session to lead.
    first.resign("orders").await.unwrap();
    let vacant = store.context_leader("orders").await.unwrap().unwrap();
    assert_eq!((vacant.node, vacant.epoch > epoch), (None, true));
    let next = second
        .try_lead("orders", "http://second")
        .await
        .unwrap()
        .expect("the lock is free");
    assert!(next > vacant.epoch);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_racing_for_a_context_elect_one_of_them() {
    let (fixture, store) = sessions("orders").await;
    for round in 0..5 {
        let mut candidates = tokio::task::JoinSet::new();
        for candidate in 0..12 {
            let store = store.clone();
            candidates.spawn(async move {
                let node = format!("candidate-{candidate}");
                let mut session = store.leader_session(&node, SESSION_TIMEOUT).await.unwrap();
                let elected = session.try_lead("orders", &format!("http://{node}")).await.unwrap();
                (node, elected, session)
            });
        }
        let outcomes = candidates.join_all().await;

        let elected: Vec<(&String, i64)> = outcomes
            .iter()
            .filter_map(|(node, epoch, _)| epoch.map(|epoch| (node, epoch)))
            .collect();
        assert_eq!(elected.len(), 1, "round {round}: {elected:?}");
        let registered = store.context_leader("orders").await.unwrap().unwrap();
        assert_eq!(
            (registered.node.as_ref(), registered.epoch),
            (Some(elected[0].0), elected[0].1)
        );
        assert_eq!(advisory_locks(&fixture).await, 1);
        // The sessions end here, the leader's among them, without giving anything up.
        drop(outcomes);
        let deadline = tokio::time::Instant::now() + EVENTUALLY;
        while advisory_locks(&fixture).await != 0 {
            assert!(tokio::time::Instant::now() < deadline, "the lock ends with its session");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

#[tokio::test]
async fn a_session_leads_each_of_its_contexts_on_its_own() {
    let (fixture, store) = sessions("a").await;
    store.create_context("b").await.unwrap();
    let mut first = store.leader_session("first", SESSION_TIMEOUT).await.unwrap();
    let mut second = store.leader_session("second", SESSION_TIMEOUT).await.unwrap();
    let a = first.try_lead("a", "http://first").await.unwrap().unwrap();
    let b = first.try_lead("b", "http://first").await.unwrap().unwrap();
    assert_ne!(a, b);
    assert_eq!(first.led().collect::<BTreeSet<_>>(), BTreeSet::from(["a", "b"]));

    first.resign("a").await.unwrap();

    assert!(second.try_lead("a", "http://second").await.unwrap().is_some());
    assert_eq!(second.try_lead("b", "http://second").await.unwrap(), None);
    let leaders = store.context_leaders().await.unwrap();
    assert_eq!(
        leaders.iter().map(|leader| leader.node.as_deref()).collect::<Vec<_>>(),
        [Some("second"), Some("first")]
    );
    assert_eq!(leaders[1].epoch, b, "the term of b went on undisturbed");
    assert_eq!(advisory_locks(&fixture).await, 2);

    // Closing a session gives up what it still leads.
    first.close().await.unwrap();
    assert_eq!(store.context_leader("b").await.unwrap().unwrap().node, None);
    assert_eq!(advisory_locks(&fixture).await, 1);
}

#[tokio::test]
async fn a_session_leads_every_context_of_a_group_in_one_term() {
    let (fixture, store) = sessions("alone").await;
    assert!(store.create_context_in("a", "group").await.unwrap());
    assert!(store.create_context_in("b", "group").await.unwrap());
    let mut first = store.leader_session("first", SESSION_TIMEOUT).await.unwrap();
    let mut second = store.leader_session("second", SESSION_TIMEOUT).await.unwrap();

    // A context is not something to stand for; its group is.
    assert_eq!(first.try_lead("a", "http://first").await.unwrap(), None);
    let epoch = first.try_lead("group", "http://first").await.unwrap().unwrap();
    assert_eq!(second.try_lead("group", "http://second").await.unwrap(), None);
    assert_eq!(advisory_locks(&fixture).await, 1);
    let named = store.leaders_named("group").await.unwrap();
    assert_eq!(
        named
            .iter()
            .map(|leader| (leader.context.as_str(), leader.node.as_deref(), leader.epoch))
            .collect::<Vec<_>>(),
        [("a", Some("first"), epoch), ("b", Some("first"), epoch)]
    );
    assert_eq!(store.leaders_named("b").await.unwrap(), [named[1].clone()]);
    let alone = store.context_leader("alone").await.unwrap().unwrap();
    assert_eq!((alone.group.as_str(), alone.node), ("alone", None));
    for context in ["a", "b"] {
        store
            .append_dcb_events(context, Some(epoch), None, None, vec![new_event("in-term")])
            .await
            .unwrap();
    }

    // A context that joins the group is in the group's term, without another one starting.
    assert!(store.create_context_in("c", "group").await.unwrap());
    assert_eq!(store.context_leader("c").await.unwrap().unwrap().epoch, epoch);
    store
        .append_dcb_events("c", Some(epoch), None, None, vec![new_event("in-term")])
        .await
        .unwrap();
    // A name that is taken stays in its group, and no group is made for the attempt.
    assert!(!store.create_context_in("c", "elsewhere").await.unwrap());
    assert_eq!(store.context_leader("c").await.unwrap().unwrap().group, "group");
    assert_eq!(
        fixture.in_database("SELECT count(*) FROM replication_groups").await,
        "2"
    );

    // The end of the term is the end of it for every context of the group.
    first.resign("group").await.unwrap();
    let next = second.try_lead("group", "http://second").await.unwrap().unwrap();
    for context in ["a", "b", "c"] {
        assert!(matches!(
            store
                .append_dcb_events(context, Some(epoch), None, None, vec![new_event("late")])
                .await,
            Err(Error::NotLeader { .. })
        ));
        store
            .append_dcb_events(context, Some(next), None, None, vec![new_event("current")])
            .await
            .unwrap();
    }

    // The group is there for as long as a context belongs to it.
    for context in ["a", "b"] {
        assert!(store.delete_context(context).await.unwrap());
        assert_eq!(store.context_leader("c").await.unwrap().unwrap().epoch, next);
    }
    assert!(store.delete_context("c").await.unwrap());
    assert_eq!(store.leaders_named("group").await.unwrap(), []);
    assert_eq!(
        fixture.in_database("SELECT count(*) FROM replication_groups").await,
        "1"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn contexts_joining_a_group_while_its_leader_changes_are_in_its_term() {
    let (_fixture, store) = sessions("seed").await;
    assert!(store.create_context_in("first", "group").await.unwrap());
    let mut session = store.leader_session("node", SESSION_TIMEOUT).await.unwrap();
    let joining = {
        let store = store.clone();
        tokio::spawn(async move {
            for context in 0..40 {
                assert!(store.create_context_in(&format!("c{context}"), "group").await.unwrap());
            }
        })
    };
    while !joining.is_finished() {
        session.try_lead("group", "http://node").await.unwrap().unwrap();
        session.resign("group").await.unwrap();
    }
    joining.await.unwrap();
    let epoch = session.try_lead("group", "http://node").await.unwrap().unwrap();

    // Whenever a context joined, a write of the current term is accepted in it.
    for context in 0..40 {
        store
            .append_dcb_events(
                &format!("c{context}"),
                Some(epoch),
                None,
                None,
                vec![new_event("in-term")],
            )
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn epochs_only_grow_even_across_a_context_that_is_created_again() {
    let (_fixture, store) = sessions("orders").await;
    let mut session = store.leader_session("node", SESSION_TIMEOUT).await.unwrap();
    let mut epochs = Vec::new();
    for _ in 0..3 {
        epochs.push(session.try_lead("orders", "http://node").await.unwrap().unwrap());
        session.resign("orders").await.unwrap();
        epochs.push(store.context_leader("orders").await.unwrap().unwrap().epoch);
    }
    session.try_lead("orders", "http://node").await.unwrap().unwrap();
    assert!(store.delete_context("orders").await.unwrap());
    session.release("orders").await.unwrap();
    assert!(store.create_context("orders").await.unwrap());
    epochs.push(store.context_leader("orders").await.unwrap().unwrap().epoch);
    epochs.push(session.try_lead("orders", "http://node").await.unwrap().unwrap());

    assert!(epochs.windows(2).all(|pair| pair[0] < pair[1]), "{epochs:?}");
}

#[tokio::test]
async fn an_append_of_a_term_that_has_ended_is_refused_and_stores_nothing() {
    let (fixture, store) = sessions("orders").await;
    let mut stale = store.leader_session("stale", SESSION_TIMEOUT).await.unwrap();
    let old = stale.try_lead("orders", "http://stale").await.unwrap().unwrap();
    store
        .append_dcb_events("orders", Some(old), None, None, vec![new_event("in-term")])
        .await
        .unwrap();

    // The leader loses its session and does not notice; another node takes over.
    assert_eq!(end_leader_session(&fixture, "stale").await, 1);
    let mut successor = store.leader_session("successor", SESSION_TIMEOUT).await.unwrap();
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    let new = loop {
        if let Some(epoch) = successor.try_lead("orders", "http://successor").await.unwrap() {
            break epoch;
        }
        assert!(tokio::time::Instant::now() < deadline, "the lock ends with the session");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(new > old);
    assert!(stale.leads("orders"), "the stale leader still believes it leads");

    // What the stale leader still writes is refused, alone or among other appends.
    let refused = store
        .append_dcb_events("orders", Some(old), None, None, vec![new_event("stale")])
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, Error::NotLeader { context, epoch } if context == "orders" && *epoch == old),
        "{refused:?}"
    );
    let mixed = tokio::join!(
        store.append_dcb_events("orders", Some(old), None, None, vec![new_event("stale-1")]),
        store.append_dcb_events("orders", Some(new), None, None, vec![new_event("current-1")]),
        store.append_dcb_events(
            "orders",
            Some(old),
            None,
            None,
            vec![new_event("stale-2"), new_event("stale-3")]
        ),
        store.append_dcb_events("orders", Some(new), None, None, vec![new_event("current-2")]),
    );
    assert!(matches!(mixed.0, Err(Error::NotLeader { .. })));
    assert!(matches!(mixed.2, Err(Error::NotLeader { .. })));
    let (first, second) = (mixed.1.unwrap(), mixed.3.unwrap());
    assert_eq!(
        BTreeSet::from([first.first_sequence, second.first_sequence]),
        BTreeSet::from([1, 2]),
        "the refused appends took no positions"
    );
    assert_eq!(store.next_position("orders").await.unwrap(), 3);
    let names: Vec<Vec<u8>> = store
        .read_dcb_events("orders", 0, 3, &[], 3)
        .await
        .unwrap()
        .events
        .into_iter()
        .map(|event| event.body)
        .collect();
    assert_eq!(names[0], b"in-term");
    assert!(names.iter().all(|name| !name.starts_with(b"stale")));

    // Nor can the stale leader end its successor's term: its session is gone.
    stale.resign("orders").await.unwrap_err();
    let registered = store.context_leader("orders").await.unwrap().unwrap();
    assert_eq!((registered.node.as_deref(), registered.epoch), (Some("successor"), new));
}

#[tokio::test]
async fn a_leader_that_resigned_cannot_end_the_term_of_its_successor() {
    let (_fixture, store) = sessions("orders").await;
    let mut first = store.leader_session("first", SESSION_TIMEOUT).await.unwrap();
    let mut second = store.leader_session("second", SESSION_TIMEOUT).await.unwrap();
    let old = first.try_lead("orders", "http://first").await.unwrap().unwrap();
    first.resign("orders").await.unwrap();
    let new = second.try_lead("orders", "http://second").await.unwrap().unwrap();

    // Giving up twice does nothing the second time.
    first.resign("orders").await.unwrap();
    first.release("orders").await.unwrap();

    let registered = store.context_leader("orders").await.unwrap().unwrap();
    assert_eq!((registered.node.as_deref(), registered.epoch), (Some("second"), new));
    assert!(matches!(
        store
            .append_dcb_events("orders", Some(old), None, None, vec![new_event("late")])
            .await,
        Err(Error::NotLeader { .. })
    ));
    store
        .append_dcb_events("orders", Some(new), None, None, vec![new_event("current")])
        .await
        .unwrap();
}

#[tokio::test]
async fn a_consistency_condition_and_the_fence_are_checked_together() {
    let (_fixture, store) = sessions("orders").await;
    let mut session = store.leader_session("node", SESSION_TIMEOUT).await.unwrap();
    let epoch = session.try_lead("orders", "http://node").await.unwrap().unwrap();
    let everything = vec![lamport_persistence::Criterion {
        names: vec!["taken".to_owned()],
        tags: Vec::new(),
    }];
    store
        .append_dcb_events(
            "orders",
            Some(epoch),
            None,
            Some((0, everything.clone())),
            vec![new_event("taken")],
        )
        .await
        .unwrap();

    // In its term the leader is held to the condition as before.
    assert!(matches!(
        store
            .append_dcb_events(
                "orders",
                Some(epoch),
                None,
                Some((0, everything.clone())),
                vec![new_event("taken")]
            )
            .await,
        Err(Error::ConditionNotMet)
    ));
    // Out of its term the fence comes first: the append is not even judged.
    assert!(matches!(
        store
            .append_dcb_events(
                "orders",
                Some(epoch - 1),
                None,
                Some((0, everything)),
                vec![new_event("taken")]
            )
            .await,
        Err(Error::NotLeader { .. })
    ));
    assert_eq!(store.next_position("orders").await.unwrap(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_racing_a_change_of_leader_are_written_in_their_term_or_not_at_all() {
    let (_fixture, store) = sessions("orders").await;
    let mut first = store.leader_session("first", SESSION_TIMEOUT).await.unwrap();
    let mut second = store.leader_session("second", SESSION_TIMEOUT).await.unwrap();
    let old = first.try_lead("orders", "http://first").await.unwrap().unwrap();

    // Writers of the first term keep appending until the next one has begun, and a few times after.
    let begun = Arc::new(AtomicBool::new(false));
    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..8 {
        let store = store.clone();
        let begun = Arc::clone(&begun);
        writers.spawn(async move {
            let mut written = Vec::new();
            let mut refused = 0;
            let mut late = 0;
            for attempt in 0.. {
                if begun.load(Ordering::Relaxed) {
                    late += 1;
                }
                if late > 10 {
                    break;
                }
                let name = format!("{writer}-{attempt}");
                match store
                    .append_dcb_events("orders", Some(old), None, None, vec![new_event(&name)])
                    .await
                {
                    Ok(appended) => written.push((appended.first_sequence, name)),
                    Err(Error::NotLeader { .. }) => refused += 1,
                    Err(other) => panic!("unexpected failure: {other}"),
                }
            }
            (written, refused)
        });
    }
    // The term ends once its writers are at work, however long that takes them.
    while store.next_position("orders").await.unwrap() < 50 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    first.release("orders").await.unwrap();
    let new = second.try_lead("orders", "http://second").await.unwrap().unwrap();
    // The first position of the new term: nothing of the old one may land at or after it.
    let boundary = store
        .append_dcb_events("orders", Some(new), None, None, vec![new_event("new-term")])
        .await
        .unwrap()
        .first_sequence;
    begun.store(true, Ordering::Relaxed);
    let outcomes = writers.join_all().await;

    let written: Vec<&(i64, String)> = outcomes.iter().flat_map(|(written, _)| written).collect();
    let refused: usize = outcomes.iter().map(|(_, refused)| refused).sum();
    assert!(refused >= 8 * 10, "every writer is refused once the new term has begun");
    assert!(
        written.iter().all(|(position, _)| *position < boundary),
        "no append of the old term is stored after the new term began"
    );
    // Everything confirmed is stored where it was confirmed, and nothing else is.
    let head = store.next_position("orders").await.unwrap();
    assert_eq!(usize::try_from(head).unwrap(), written.len() + 1);
    let bodies = store
        .read_dcb_events("orders", 0, head, &[], head)
        .await
        .unwrap()
        .events;
    for (position, name) in written {
        assert_eq!(bodies[usize::try_from(*position).unwrap()].body, name.as_bytes());
    }
    assert_eq!(bodies[usize::try_from(boundary).unwrap()].body, b"new-term");
}

#[tokio::test]
async fn a_snapshot_or_a_tag_of_a_term_that_has_ended_is_refused_and_changes_nothing() {
    let (_fixture, store) = sessions("orders").await;
    let mut first = store.leader_session("first", SESSION_TIMEOUT).await.unwrap();
    let mut second = store.leader_session("second", SESSION_TIMEOUT).await.unwrap();
    let old = first.try_lead("orders", "http://first").await.unwrap().unwrap();
    let kept = lamport_persistence::Tag {
        key: b"kept".to_vec(),
        value: b"1".to_vec(),
    };
    let late = lamport_persistence::Tag {
        key: b"late".to_vec(),
        value: b"1".to_vec(),
    };
    store
        .append_dcb_events("orders", Some(old), None, None, vec![new_event("event")])
        .await
        .unwrap();
    store
        .add_dcb_tags("orders", Some(old), 0, std::slice::from_ref(&kept))
        .await
        .unwrap();
    store
        .add_dcb_snapshot("orders", Some(old), b"key", 1, false, b"in-term")
        .await
        .unwrap();
    first.release("orders").await.unwrap();
    let new = second.try_lead("orders", "http://second").await.unwrap().unwrap();

    let refused = |outcome: lamport_persistence::Result<()>| {
        assert!(
            matches!(&outcome, Err(Error::NotLeader { epoch, .. }) if *epoch == old),
            "{outcome:?}"
        );
    };
    refused(
        store
            .add_dcb_tags("orders", Some(old), 0, std::slice::from_ref(&late))
            .await,
    );
    refused(
        store
            .remove_dcb_tags("orders", Some(old), 0, std::slice::from_ref(&kept))
            .await,
    );
    refused(
        store
            .add_dcb_snapshot("orders", Some(old), b"key", 1, false, b"late")
            .await,
    );
    refused(
        store
            .add_dcb_snapshot("orders", Some(old), b"key", 9, true, b"late")
            .await,
    );
    refused(store.delete_dcb_snapshots("orders", Some(old), b"key", 100).await);

    assert_eq!(store.dcb_tags("orders", 0).await.unwrap(), std::slice::from_ref(&kept));
    let snapshot = store.last_dcb_snapshot("orders", b"key").await.unwrap().unwrap();
    assert_eq!((snapshot.position, snapshot.body), (1, b"in-term".to_vec()));

    // The leader of the current term does all of it, and a context that does not exist is
    // said not to.
    store
        .add_dcb_tags("orders", Some(new), 0, std::slice::from_ref(&late))
        .await
        .unwrap();
    store
        .remove_dcb_tags("orders", Some(new), 0, std::slice::from_ref(&kept))
        .await
        .unwrap();
    store
        .add_dcb_snapshot("orders", Some(new), b"key", 9, true, b"current")
        .await
        .unwrap();
    assert_eq!(store.dcb_tags("orders", 0).await.unwrap(), [late]);
    let snapshot = store.last_dcb_snapshot("orders", b"key").await.unwrap().unwrap();
    assert_eq!((snapshot.position, snapshot.body), (9, b"current".to_vec()));
    assert_eq!(
        store.dcb_snapshots("orders", b"key", 0, 100, 100).await.unwrap().len(),
        1
    );
    store
        .delete_dcb_snapshots("orders", Some(new), b"key", 100)
        .await
        .unwrap();
    assert_eq!(store.last_dcb_snapshot("orders", b"key").await.unwrap(), None);
    assert!(matches!(
        store
            .add_dcb_snapshot("missing", None, b"key", 1, false, b"nowhere")
            .await,
        Err(Error::UnknownContext(_))
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn snapshots_are_stored_while_appends_hold_the_context_and_wait_only_for_a_change_of_leader() {
    let (_fixture, store) = sessions("orders").await;
    let mut session = store.leader_session("node", SESSION_TIMEOUT).await.unwrap();
    let epoch = session.try_lead("orders", "http://node").await.unwrap().unwrap();

    // Appends, snapshots, and tags of one term, all at once: none refuses another.
    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..6_i64 {
        let store = store.clone();
        writers.spawn(async move {
            for attempt in 0..50_i64 {
                store
                    .append_dcb_events("orders", Some(epoch), None, None, vec![new_event("event")])
                    .await
                    .unwrap();
                store
                    .add_dcb_snapshot("orders", Some(epoch), &writer.to_be_bytes(), attempt, true, b"state")
                    .await
                    .unwrap();
            }
        });
    }
    writers.join_all().await;

    assert_eq!(store.next_position("orders").await.unwrap(), 300);
    for writer in 0..6_i64 {
        let snapshots = store
            .dcb_snapshots("orders", &writer.to_be_bytes(), 0, 100, 100)
            .await
            .unwrap();
        assert_eq!(
            snapshots.iter().map(|snapshot| snapshot.position).collect::<Vec<_>>(),
            [49]
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_made_again_under_its_identifier_is_answered_as_the_first_time() {
    let (_fixture, store) = sessions("orders").await;
    let mut first = store.leader_session("first", SESSION_TIMEOUT).await.unwrap();
    let mut second = store.leader_session("second", SESSION_TIMEOUT).await.unwrap();
    let old = first.try_lead("orders", "http://first").await.unwrap().unwrap();
    let append = |epoch: i64, id: &'static str, name: &'static str| {
        let store = store.clone();
        async move {
            store
                .append_dcb_events(
                    "orders",
                    Some(epoch),
                    Some(id),
                    None,
                    vec![new_event(name), new_event(name)],
                )
                .await
        }
    };

    let once = append(old, "id-1", "first").await.unwrap();
    store
        .append_dcb_events("orders", Some(old), None, None, vec![new_event("between")])
        .await
        .unwrap();
    assert_eq!(append(old, "id-1", "first").await.unwrap(), once);
    assert_eq!((once.first_sequence, once.head), (0, 2));

    // Made twice at the same moment, as when it is sent again while the first still waits.
    let (left, right) = tokio::join!(append(old, "id-2", "second"), append(old, "id-2", "second"));
    assert_eq!(left.unwrap(), right.unwrap());
    assert_eq!(store.next_position("orders").await.unwrap(), 5);

    // Many of them at once, each twice.
    let mut twice = tokio::task::JoinSet::new();
    for id in 0..40 {
        for _ in 0..2 {
            let store = store.clone();
            twice.spawn(async move {
                let appended = store
                    .append_dcb_events(
                        "orders",
                        Some(old),
                        Some(&format!("many-{id}")),
                        None,
                        vec![new_event("many")],
                    )
                    .await
                    .unwrap();
                (id, appended.first_sequence)
            });
        }
    }
    let positions: HashSet<(i32, i64)> = twice.join_all().await.into_iter().collect();
    assert_eq!(positions.len(), 40, "each of the forty got one position, told twice");
    assert_eq!(store.next_position("orders").await.unwrap(), 45);

    // The next leader answers for what the last one wrote, and refuses the last one's term.
    first.release("orders").await.unwrap();
    let new = second.try_lead("orders", "http://second").await.unwrap().unwrap();
    assert_eq!(append(new, "id-1", "first").await.unwrap(), once);
    assert!(matches!(
        append(old, "id-1", "first").await,
        Err(Error::NotLeader { .. })
    ));
    assert!(matches!(
        append(old, "id-3", "late").await,
        Err(Error::NotLeader { .. })
    ));
    // What was refused left no record: under the same identifier it is written when it may be.
    assert_eq!(append(new, "id-3", "late").await.unwrap().first_sequence, 45);
    assert_eq!(store.next_position("orders").await.unwrap(), 47);

    // The records go when they are old, those of a deleted context as well.
    assert_eq!(store.prune_append_receipts(Duration::from_secs(600)).await.unwrap(), 0);
    assert_eq!(store.prune_append_receipts(Duration::ZERO).await.unwrap(), 43);
    assert_eq!(append(new, "id-1", "first").await.unwrap().first_sequence, 47);
    assert!(store.delete_context("orders").await.unwrap());
    assert_eq!(store.prune_append_receipts(Duration::ZERO).await.unwrap(), 1);
}

#[tokio::test]
async fn a_session_sees_which_contexts_nobody_leads() {
    let (fixture, store) = sessions("a").await;
    store.create_context("b").await.unwrap();
    store.create_context("c").await.unwrap();
    let contexts = ["a".to_owned(), "b".to_owned(), "c".to_owned()];
    let mut first = store.leader_session("first", SESSION_TIMEOUT).await.unwrap();
    let mut second = store.leader_session("second", SESSION_TIMEOUT).await.unwrap();
    assert_eq!(second.free(&contexts).await.unwrap(), ["a", "b", "c"]);

    first.try_lead("a", "http://first").await.unwrap().unwrap();
    second.try_lead("c", "http://second").await.unwrap().unwrap();

    // The same for both: led is led, by whichever session.
    assert_eq!(first.free(&contexts).await.unwrap(), ["b"]);
    assert_eq!(second.free(&contexts).await.unwrap(), ["b"]);
    first.resign("a").await.unwrap();
    assert_eq!(second.free(&contexts).await.unwrap(), ["a", "b"]);
    // A lock of something else in the same database is not mistaken for one of these.
    let mut other = connection(&fixture).await;
    sqlx::query("SELECT pg_advisory_lock(42, 7)")
        .execute(&mut other)
        .await
        .unwrap();
    assert_eq!(second.free(&contexts).await.unwrap(), ["a", "b"]);
}

/// Holds the row of `context` as a transaction does that is not done with it.
async fn hold(fixture: &Fixture, context: &str) -> sqlx::PgConnection {
    let mut holder = connection(fixture).await;
    sqlx::raw_sql(&format!(
        "BEGIN; SELECT 1 FROM contexts WHERE name = '{context}' FOR UPDATE"
    ))
    .execute(&mut holder)
    .await
    .unwrap();
    holder
}

/// A change of leader waits for the writes in flight, and one of them may take its time. The
/// session is not to be given up for that: it holds the locks of every other group.
#[tokio::test]
async fn a_session_gives_up_on_a_locked_context_and_keeps_what_it_leads() {
    let (fixture, store) = sessions("orders").await;
    store.create_context("a").await.unwrap();
    let timeout = Duration::from_secs(5);
    let mut first = store.leader_session("first", timeout).await.unwrap();
    let mut second = store.leader_session("second", timeout).await.unwrap();
    let epoch = first.try_lead("a", "http://first").await.unwrap().unwrap();

    let mut holder = hold(&fixture, "orders").await;
    let elected = tokio::time::timeout(Duration::from_secs(4), first.try_lead("orders", "http://first")).await;
    assert_eq!(elected.expect("the session gives up in time").unwrap(), None);
    // Another may lead the group, and none the one that this session leads.
    let groups = ["a".to_owned(), "orders".to_owned()];
    assert_eq!(second.free(&groups).await.unwrap(), ["orders"]);
    store
        .append_dcb_events("a", Some(epoch), None, None, vec![new_event("led")])
        .await
        .unwrap();
    sqlx::query("ROLLBACK").execute(&mut holder).await.unwrap();
    let orders = first.try_lead("orders", "http://first").await.unwrap().unwrap();

    // Nor can it give up what it leads while a write is in flight, and goes on leading.
    let mut holder = hold(&fixture, "orders").await;
    let resigned = tokio::time::timeout(Duration::from_secs(4), first.resign("orders")).await;
    assert!(!resigned.expect("the session gives up in time").unwrap());
    assert!(first.leads("orders"));
    // The database ends a session whose transaction stands still.
    let state = "SELECT state FROM pg_stat_activity WHERE application_name = 'lamport-leader/first'";
    assert_eq!(fixture.in_database(state).await, "idle");
    assert_eq!(second.free(&groups).await.unwrap(), Vec::<&str>::new());
    sqlx::query("ROLLBACK").execute(&mut holder).await.unwrap();
    store
        .append_dcb_events("orders", Some(orders), None, None, vec![new_event("led")])
        .await
        .unwrap();
    assert!(first.resign("orders").await.unwrap());
    assert_eq!(second.free(&groups).await.unwrap(), ["orders"]);
}

/// Returns a store with a group `sales` of `contexts` contexts, each of which takes half a
/// second to mark, and its fixture.
async fn slow_sales(contexts: usize) -> (Fixture, Store) {
    let (fixture, store) = sessions("orders").await;
    for number in 0..contexts {
        store
            .create_context_in(&format!("sales-{number}"), "sales")
            .await
            .unwrap();
    }
    fixture
        .in_database(
            "CREATE FUNCTION slowly() RETURNS trigger LANGUAGE plpgsql AS \
             $$ BEGIN PERFORM pg_sleep(0.5); RETURN NEW; END $$; \
             CREATE TRIGGER slowly BEFORE UPDATE ON contexts FOR EACH ROW \
             WHEN (NEW.name LIKE 'sales-%') EXECUTE FUNCTION slowly()",
        )
        .await;
    (fixture, store)
}

/// The limit of the wait is not one for the work: a group with many contexts takes its time.
#[tokio::test]
async fn a_session_leads_a_group_whose_contexts_take_long_to_mark() {
    let (_fixture, store) = slow_sales(3).await;
    let mut session = store.leader_session("node", Duration::from_secs(3)).await.unwrap();
    let elected = session.try_lead("sales", "http://node").await.unwrap();
    assert!(elected.is_some(), "nobody holds the contexts");
    assert!(session.resign("sales").await.unwrap());
}

/// A node gives up a session that does not answer in time, and with it its other groups.
#[tokio::test]
async fn a_session_gives_up_on_a_group_that_takes_too_long_to_mark() {
    let (_fixture, store) = slow_sales(8).await;
    let timeout = Duration::from_secs(3);
    let mut session = store.leader_session("node", timeout).await.unwrap();
    session.try_lead("orders", "http://node").await.unwrap().unwrap();
    let elected = tokio::time::timeout(timeout, session.try_lead("sales", "http://node")).await;
    assert_eq!(elected.expect("the session gives up in time").unwrap(), None);
    assert!(session.leads("orders"));
    session.check().await.unwrap();
}

/// The time a change of leader waits is for all the contexts of a group together. Each is
/// soon free here, and all of them only after the session would have been given up.
#[tokio::test]
async fn a_session_gives_up_on_a_group_whose_contexts_are_freed_one_after_another() {
    let (fixture, store) = sessions("orders").await;
    let contexts = ["sales-1", "sales-2", "sales-3", "sales-4"];
    for context in contexts {
        store.create_context_in(context, "sales").await.unwrap();
    }
    let mut session = store.leader_session("node", Duration::from_secs(5)).await.unwrap();
    session.try_lead("orders", "http://node").await.unwrap().unwrap();

    let hold_them = async || {
        let mut holders = tokio::task::JoinSet::new();
        for (context, held) in contexts.into_iter().zip([1_500, 3_000, 4_500, 6_000]) {
            let holder = hold(&fixture, context).await;
            holders.spawn(async move {
                tokio::time::sleep(Duration::from_millis(held)).await;
                holder.close().await.unwrap();
            });
        }
        holders
    };
    let holders = hold_them().await;
    let elected = tokio::time::timeout(Duration::from_secs(3), session.try_lead("sales", "http://node")).await;
    assert_eq!(elected.expect("the session gives up in time").unwrap(), None);
    holders.join_all().await;
    session.try_lead("sales", "http://node").await.unwrap().unwrap();

    let _holders = hold_them().await;
    let resigned = tokio::time::timeout(Duration::from_secs(3), session.resign("sales")).await;
    assert!(!resigned.expect("the session gives up in time").unwrap());
    assert!(session.leads("sales") && session.leads("orders"));
    session.check().await.unwrap();
}

#[tokio::test]
async fn the_database_ends_the_session_of_a_node_that_vanished() {
    let (fixture, _) = sessions("orders").await;
    // Connected to the database's own address: the port the container runtime maps for it
    // would be closed politely when the database leaves the network.
    let direct = fixture.direct_database_url().await;
    let store = Store::connect(&direct).await.unwrap();
    // The session of a node, with two seconds of patience, and beside it an ordinary
    // session that holds a lock of its own and asked for nothing.
    let mut vanishing = store.leader_session("vanishing", Duration::from_secs(2)).await.unwrap();
    vanishing.try_lead("orders", "http://vanishing").await.unwrap().unwrap();
    let mut ordinary = sqlx::PgConnection::connect(&direct).await.unwrap();
    sqlx::query("SELECT pg_advisory_lock(42, 7)")
        .execute(&mut ordinary)
        .await
        .unwrap();
    let sessions = "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'lamport-leader/vanishing'";
    let its_locks = "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objsubid = 1";
    let ordinary_locks = "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objsubid = 2";
    assert_eq!(fixture.in_database(sessions).await, "1");
    // Of the group, of the node's name, and of its process.
    assert_eq!(fixture.in_database(its_locks).await, "3");
    assert_eq!(fixture.in_database(ordinary_locks).await, "1");

    // The node vanishes: nothing is closed, and nothing the database sends is answered.
    fixture.isolate_database().await;
    let vanished = tokio::time::Instant::now();

    // The database gives the session up, and with it the lock, for the next leader to take.
    while fixture.in_database(sessions).await != "0" {
        assert!(
            vanished.elapsed() < Duration::from_secs(30),
            "the database ends the session of a node that vanished"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        vanished.elapsed() < Duration::from_secs(10),
        "within a few times the session's timeout, not the hours an idle connection is given: {:?}",
        vanished.elapsed()
    );
    assert_eq!(fixture.in_database(its_locks).await, "0");
    // It is the session's own settings that did it: the ordinary session, as cut off as the
    // other, is still there and still holds its lock.
    assert_eq!(fixture.in_database(ordinary_locks).await, "1");
    // The node, for its part, has not been told anything; that is what the fence is for.
    assert!(vanishing.leads("orders"));
}

/// The host of a process that froze still answers for its connections, so nothing but the
/// silence of its session tells. A pooler in session mode answers for them too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_database_ends_the_session_of_a_node_that_froze() {
    let (fixture, store) = sessions("orders").await;
    let (user, _) = fixture.database_url().rsplit_once('@').unwrap();
    let relay = Proxy::pooler(&fixture.database_address()).await;
    let node = Store::connect(&format!("{user}@127.0.0.1:{}/postgres", relay.port()))
        .await
        .unwrap();
    let mut frozen = node.leader_session("frozen", Duration::from_secs(2)).await.unwrap();
    frozen.try_lead("orders", "http://frozen").await.unwrap().unwrap();
    let mut other = store.leader_session("other", SESSION_TIMEOUT).await.unwrap();
    relay.stall();

    let froze = tokio::time::Instant::now();
    let groups = ["orders".to_owned()];
    while other.free(&groups).await.unwrap().is_empty() {
        assert!(
            froze.elapsed() < Duration::from_secs(6),
            "the lock is free soon after the session's timeout"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(other.try_lead("orders", "http://other").await.unwrap().is_some());
}

// ---- One name, one node --------------------------------------------------------------------

/// Settings under which a node that is gone is noticed within a second.
fn soon_noticed() -> LeaderSettings {
    LeaderSettings {
        session_timeout: Duration::from_secs(1),
        ..Fixture::leader_settings()
    }
}

/// Returns the registered nodes, each with the port its clients reach it at.
async fn registered(store: &Store) -> Vec<(String, i32)> {
    let nodes = store.nodes().await.unwrap();
    nodes.into_iter().map(|node| (node.name, node.grpc_port)).collect()
}

/// Waits until the database answers `sql` with `expected`.
async fn until_stored(fixture: &Fixture, sql: &str, expected: &str) {
    tokio::time::timeout(EVENTUALLY, async {
        while fixture.in_database(sql).await != expected {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{sql} gives {expected}"));
}

/// Returns the port the clients of `server` reach it at.
fn port(fixture: &Fixture, server: usize) -> i32 {
    fixture.grpc(server).rsplit_once(':').unwrap().1.parse().unwrap()
}

/// Two nodes of one name would take each other for themselves: each overwrites what the other
/// registers, and neither sends the other a write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_node_of_a_name_does_not_start_and_says_why() {
    let mut fixture = Fixture::without_servers("name", Access::open()).await;
    let leaders = LeaderSettings {
        session_timeout: Duration::from_secs(3),
        ..Fixture::leader_settings()
    };
    let first = fixture.add_server_with(leaders.clone(), None).await;
    fixture.context("orders").await;
    let store = store(&fixture).await;
    let leading = any_leader(&store, "orders").await;

    let started = tokio::time::Instant::now();
    let refused = fixture.start_beside(first, leaders).await.unwrap_err();
    assert!(
        matches!(&refused, lamport_server::Error::NameTaken(name) if name == "name-0"),
        "{refused}"
    );
    assert!(refused.to_string().contains("LAMPORT_NODE_NAME"), "{refused}");
    // It had to wait for as long as a node of its name that is gone keeps the name.
    assert!(started.elapsed() > Duration::from_secs(3), "{:?}", started.elapsed());

    // The first took no notice.
    append(fixture.channel_to(first, "orders").await, "after")
        .await
        .unwrap();
    assert_eq!(any_leader(&store, "orders").await, leading);
}

/// Without a leader session a node does not know whether its name is another's, and would write
/// over what that one keeps under it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_cannot_tell_whether_its_name_is_free_does_not_start() {
    let mut fixture = Fixture::without_servers("unsure", Access::open()).await;
    let first = fixture.add_server().await;
    let store = store(&fixture).await;
    let relay = Proxy::leader_sessions(&fixture.database_address()).await;
    fixture.reach_database_through(Some(&relay));
    relay.stall();

    let refused = fixture.start_beside(first, soon_noticed()).await.unwrap_err();
    assert!(refused.to_string().contains("leader session"), "{refused}");
    assert_eq!(
        registered(&store).await,
        [("unsure-0".to_owned(), port(&fixture, first))]
    );
}

/// A process that stands still is replaced by another of its name, as a container is that was
/// moved from a host that hangs. When it goes on it is one too many: it ends at once, however
/// long a node that stops in order leaves its clients, and what is kept under the name is not
/// its own any more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_whose_name_another_has_taken_ends_and_leaves_what_is_kept_under_it() {
    let mut fixture = Fixture::without_servers("frozen", Access::open()).await;
    let relay = Proxy::start(&fixture.database_address()).await;
    fixture.reach_database_through(Some(&relay));
    fixture.delay_shutdown(Duration::from_secs(60));
    let frozen = fixture.add_server_with(soon_noticed(), None).await;
    fixture.context("orders").await;
    let store = store(&fixture).await;
    let before = any_leader(&store, "orders").await;
    fixture
        .in_database("UPDATE contexts SET command_deadline_ms = 3600000")
        .await;

    relay.stall();
    fixture.reach_database_through(None);
    let next = fixture.start_beside(frozen, soon_noticed()).await.unwrap();
    leader(&store, "orders", |leader| leader.epoch > before.epoch).await;
    let channel = fixture.channel_to(next, "orders").await;
    let _handler = handler_of(&channel, "frozen.handled").await;
    let _waits = start(&channel, command("c-1", "frozen.waits"));
    let held = "SELECT node, hold FROM accepted_commands WHERE id = 'c-1'";
    let handlers = "SELECT node, name FROM request_handlers";
    until_stored(&fixture, "SELECT node FROM accepted_commands", "frozen-0").await;
    let hold = fixture.in_database(held).await;

    relay.enable();
    let ended = tokio::time::timeout(EVENTUALLY, fixture.ended(frozen))
        .await
        .expect("the node ends")
        .unwrap_err();
    assert!(
        matches!(&ended, lamport_server::Error::NameTaken(name) if name == "frozen-0"),
        "{ended}"
    );
    let names: Vec<String> = registered(&store).await.into_iter().map(|(name, _)| name).collect();
    assert_eq!(names, ["frozen-0"]);
    assert_eq!(fixture.in_database(held).await, hold);
    // What the node wrote before it found out is made good by the next refresh.
    until_stored(&fixture, handlers, "frozen-0|frozen.handled").await;
    let ports = "SELECT name, grpc_port FROM nodes";
    until_stored(&fixture, ports, &format!("frozen-0|{}", port(&fixture, next))).await;
    append(channel, "after").await.unwrap();
}

/// Settings under which a node uses its leader session every 40 seconds only, so that it does not
/// learn of its loss before that. It looks for commands to give back every 30.
fn unaware() -> LeaderSettings {
    LeaderSettings {
        election_interval: Duration::from_secs(120),
        session_timeout: Duration::from_secs(120),
        ..Fixture::leader_settings()
    }
}

/// Takes the name of the only node of `fixture` from it, as another process does, and accepts the
/// command `c-1` under it. The node is told nothing. Returns the session that has the name.
async fn replaced(fixture: &Fixture) -> LeaderSession {
    fixture.context("orders").await;
    let store = store(fixture).await;
    any_leader(&store, "orders").await;
    let node = fixture.node(0);
    let ended = format!(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = '{LEADER_SESSION_PREFIX}{node}'"
    );
    assert_eq!(fixture.in_database(&ended).await, "t");
    let session = tokio::time::timeout(EVENTUALLY, async {
        loop {
            if let Ok(session) = store.leader_session(&node, Duration::from_secs(120)).await {
                return session;
            }
        }
    })
    .await
    .expect("the name is free");
    let accepted = format!(
        "INSERT INTO accepted_commands (context_id, id, name, body, node, hold, deadline_at) \
         SELECT id, 'c-1', 'replaced.runs', '', '{node}', nextval('accepted_command_holds'), \
           now() + interval '1 hour' FROM contexts WHERE name = 'orders'"
    );
    fixture.in_database(&accepted).await;
    session
}

/// A node learns that another took its name when it next uses its leader session. Until then it
/// takes what the other accepted for commands of its own that nobody sees through.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_whose_name_another_has_taken_does_not_give_back_the_commands_of_that_one() {
    let mut fixture = Fixture::without_servers("unaware", Access::open()).await;
    let started = tokio::time::Instant::now();
    fixture.add_server_with(unaware(), None).await;
    let _name = replaced(&fixture).await;

    // It has looked for such commands by then, and after that at its session.
    tokio::time::sleep_until(started + Duration::from_secs(43)).await;
    let held = "SELECT node FROM accepted_commands WHERE id = 'c-1'";
    assert_eq!(fixture.in_database(held).await, "unaware-0");
}

/// A process that stood still may be asked to stop before anything else, as when the host it was
/// moved from is back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_whose_name_another_has_taken_removes_nothing_of_that_one_as_it_stops() {
    let mut fixture = Fixture::without_servers("late", Access::open()).await;
    let server = fixture.add_server_with(unaware(), None).await;
    let _name = replaced(&fixture).await;
    let _handler = handler_of(&fixture.channel_to(server, "orders").await, "late.handled").await;
    until_stored(
        &fixture,
        "SELECT node, name FROM request_handlers",
        "late-0|late.handled",
    )
    .await;

    fixture.stop(server).await;

    let kept = "SELECT (SELECT node FROM accepted_commands), (SELECT name FROM nodes), \
         (SELECT node FROM request_handlers)";
    assert_eq!(fixture.in_database(kept).await, "late-0|late-0|late-0");
}

/// The database may keep a session for a while that its node has given up. That one is no
/// other node.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_waits_for_its_own_last_session_to_end() {
    let mut fixture = Fixture::without_servers("lingering", Access::open()).await;
    let server = fixture.add_server_with(soon_noticed(), None).await;
    fixture.context("orders").await;
    let store = store(&fixture).await;
    let before = any_leader(&store, "orders").await;
    let health = format!("{}/health", fixture.http(server));
    let leads = async || {
        let report: serde_json::Value = reqwest::get(&health).await.unwrap().json().await.unwrap();
        let checks = report["checks"].as_array().unwrap().iter();
        checks
            .filter(|check| check["name"] == "leader_session")
            .any(|check| check["status"] == "SERVING")
    };
    assert!(leads().await);

    // The process that serves its session stands still, and has the locks for as long.
    let session = format!("{LEADER_SESSION_PREFIX}lingering-0");
    fixture.signal_session(&session, "STOP").await;
    tokio::time::timeout(EVENTUALLY, async {
        while leads().await {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the node gives its session up");
    // It asks for its name several times meanwhile, and does not take itself for another.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!leads().await, "the database still has the last session");

    fixture.signal_session(&session, "CONT").await;
    leader(&store, "orders", |leader| leader.epoch > before.epoch).await;
    append(fixture.channel_to(server, "orders").await, "after")
        .await
        .unwrap();
}

/// A node that stops takes back what it keeps under its name. If the name were free before that,
/// it could be what the next node of the name just wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_stops_has_its_name_until_it_has_cleaned_up() {
    let mut fixture = Fixture::without_servers("stopping", Access::open()).await;
    fixture.drain_for(Duration::from_secs(4));
    let server = fixture.add_server_with(soon_noticed(), None).await;
    let channel = fixture.context("orders").await;
    let _handler = handler_of(&channel, "stopping.handled").await;
    any_leader(&store(&fixture).await, "orders").await;
    let (mut database, mut lock) = (connection(&fixture).await, connection(&fixture).await);
    // Its handlers cannot be removed for now.
    sqlx::raw_sql("BEGIN; LOCK TABLE request_handlers IN ACCESS EXCLUSIVE MODE")
        .execute(&mut lock)
        .await
        .unwrap();
    let mut sessions = async || -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE application_name = $1")
            .bind(format!("{LEADER_SESSION_PREFIX}stopping-0"))
            .fetch_one(&mut database)
            .await
            .unwrap()
    };
    assert_eq!(sessions().await, 1);

    let ((), ()) = tokio::join!(fixture.stop(server), async {
        // For longer than the database keeps a session that is not used.
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert_eq!(sessions().await, 1, "the name is the node's while it cleans up");
        sqlx::raw_sql("COMMIT").execute(&mut lock).await.unwrap();
    });
    assert_eq!(sessions().await, 0);
    assert_eq!(advisory_locks(&fixture).await, 0);
    assert_eq!(fixture.in_database("SELECT count(*) FROM request_handlers").await, "0");
}

/// A node made anew in a container has a new name, so the names of those before would pile up.
#[tokio::test]
async fn nodes_that_have_long_been_gone_are_forgotten() {
    let mut fixture = cluster("forgets", 1).await;
    fixture
        .in_database(
            "INSERT INTO nodes (name, host_name, grpc_port, http_port, seen_at) VALUES \
             ('minutes-9', 'localhost', 8124, 8024, now() - interval '9 minutes'), \
             ('minutes-11', 'localhost', 8124, 8024, now() - interval '11 minutes')",
        )
        .await;

    // A node looks as it starts, and once a minute.
    fixture.add_server().await;
    let known = "SELECT name FROM nodes ORDER BY name";
    until_stored(&fixture, known, "forgets-0\nforgets-1\nminutes-9").await;
}

// ---- What the database does for a node that is gone ----------------------------------------

/// Counts which of the rows of the context `orders` and of its stream `s` nobody has locked.
const UNLOCKED: &str = "SELECT \
     (SELECT count(*) FROM (SELECT 1 FROM contexts WHERE name = 'orders' FOR UPDATE SKIP LOCKED) c) + \
     (SELECT count(*) FROM (SELECT 1 FROM persistent_streams WHERE stream_id = 's' FOR UPDATE SKIP LOCKED) s)";

/// Has `node` go away, as `vanish` says, in the middle of an append to `orders` and in the
/// middle of dividing the segments of its stream `s`, and waits until neither row is locked.
///
/// Both are held where they are by a lock on a table that each uses once it has its row, until
/// the node is gone.
async fn vanish_holding_locks(fixture: &Fixture, node: &Store, vanish: impl AsyncFnOnce()) {
    let definition = StreamDefinition {
        stream_id: "s".to_owned(),
        name: "s".to_owned(),
        filter: String::new(),
        selection: None,
        policy: String::new(),
        policy_parameters: Vec::new(),
        segments: 1,
    };
    node.create_stream("orders", &definition, -1).await.unwrap();
    node.connect_to_stream("orders", "s", "one", "client", None)
        .await
        .unwrap();
    assert_eq!(fixture.in_database(UNLOCKED).await, "2");

    let hold = fixture.in_database(
        "LOCK TABLE append_receipts, persistent_stream_connections IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(600)",
    );
    let release =
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'LOCK TABLE append_receipts%'";
    let waiting = async |granted: bool| {
        let locks = format!(
            "SELECT count(*) FROM pg_locks WHERE granted = {granted} AND relation IN \
             ('append_receipts'::regclass, 'persistent_stream_connections'::regclass) \
             AND (mode = 'AccessExclusiveLock') = {granted}"
        );
        while fixture.in_database(&locks).await != "2" {}
    };
    let leave = async {
        waiting(true).await;
        let (appending, dividing) = (node.clone(), node.clone());
        tokio::spawn(async move {
            appending
                .append_dcb_events("orders", None, Some("id-1"), None, vec![new_event("e")])
                .await
        });
        tokio::spawn(async move { dividing.rebalance_stream("orders", "s", "one", &[], &[]).await });
        waiting(false).await;
        vanish().await;
        assert_eq!(fixture.in_database(UNLOCKED).await, "0");
        assert_eq!(fixture.in_database(release).await, "t");
    };
    tokio::time::timeout(Duration::from_secs(60), async { tokio::join!(hold, leave) })
        .await
        .expect("the node is held in the middle of both, and goes away");

    let vanished = tokio::time::Instant::now();
    while fixture.in_database(UNLOCKED).await != "2" {
        assert!(
            vanished.elapsed() < Duration::from_secs(20),
            "the database ends the transactions of a node that vanished"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// What a node had locked would otherwise keep its successor out: a change of leader waits
/// for the rows of the group's contexts, and the other connections of a stream for its row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_database_frees_what_a_node_that_vanished_had_locked() {
    let (fixture, _) = sessions("orders").await;
    let node = Store::connect(&fixture.direct_database_url().await).await.unwrap();
    let _changes = node.changes().await.unwrap();

    let vanished = tokio::time::Instant::now();
    vanish_holding_locks(&fixture, &node, async || fixture.isolate_database().await).await;

    // The sessions that stood idle go as well, or a few nodes that vanished would leave the
    // others no connection. They go later than a node notices that it lost its database.
    let sessions = "SELECT count(*) FROM pg_stat_activity WHERE client_addr IS NOT NULL";
    assert_ne!(fixture.in_database(sessions).await, "0");
    while fixture.in_database(sessions).await != "0" {
        assert!(
            vanished.elapsed() < Duration::from_secs(60),
            "the database ends the sessions of a node that vanished"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// The host of a process that froze still answers for its connections, and so does a pooler in
/// session mode, so TCP never gives up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_database_frees_what_a_node_that_froze_had_locked() {
    let (fixture, _) = sessions("orders").await;
    let (user, _) = fixture.database_url().rsplit_once('@').unwrap();
    let relay = Proxy::pooler(&fixture.database_address()).await;
    let node = Store::connect(&format!("{user}@127.0.0.1:{}/postgres", relay.port()))
        .await
        .unwrap();

    vanish_holding_locks(&fixture, &node, async || relay.stall()).await;
}

/// To the database, a transaction stands still until it has received the next statement whole,
/// and one append may hold megabytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_append_reaches_the_database_over_a_slow_network() {
    let (fixture, _) = sessions("orders").await;
    let (user, address) = fixture.database_url().rsplit_once('@').unwrap();
    let relay = Proxy::start(&format!("http://{}", address.split('/').next().unwrap())).await;
    let node = Store::connect(&format!("{user}@127.0.0.1:{}/postgres", relay.port()))
        .await
        .unwrap();
    relay.slow_down();

    let started = tokio::time::Instant::now();
    let large = NewDcbEvent {
        body: vec![7; 14 << 20],
        ..new_event("large")
    };
    // Under an identifier, as every append that another node sent on: written in a transaction.
    node.append_dcb_events("orders", None, Some("id-1"), None, vec![large])
        .await
        .unwrap();

    assert!(
        started.elapsed() > Duration::from_secs(6),
        "the append takes longer than a transaction may stand still: {:?}",
        started.elapsed()
    );
}

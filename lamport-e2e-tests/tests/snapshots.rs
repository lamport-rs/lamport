//! Storing, getting and deleting snapshots, and reads that start from one.

mod support;

use std::collections::HashMap;

use futures_util::future::join_all;
use lamport_frontend::proto::common::value::Kind;
use lamport_frontend::proto::common::{Binary, Value};
use lamport_frontend::proto::events::append_response::Outcome;
use lamport_frontend::proto::events::{ReadRequest, ReadResponse, SnapshotFilter};
use lamport_frontend::proto::snapshots::snapshots_service_client::SnapshotsServiceClient;
use lamport_frontend::proto::snapshots::{DeleteRequest, GetRequest, Snapshot, StoreRequest};
use lamport_server::Database;
use lamport_testing::Postgres;
use prost::Message as _;
use sqlx::Executor as _;
use support::contexts::Contexts;
use support::events::{
    Events, Storage, append, appending, connection, criterion, event, events, on_both_databases, postgres_on, read,
    store, unchanged,
};
use support::snapshots::{KEY, Snapshots, delete, get, keep, snapshots, state};
use support::{Node, channel, reason};
use tonic::{Code, Request};

const MIB: usize = 1024 * 1024;

on_both_databases!(
    a_snapshot_is_read_as_it_was_stored,
    the_newest_snapshot_of_a_key_is_kept,
    get_returns_the_snapshot_that_a_read_starts_from,
    get_without_a_usable_snapshot_returns_none,
    an_invalid_get_is_rejected,
    a_deleted_snapshot_is_gone,
    an_invalid_snapshot_or_key_is_rejected,
    a_read_returns_the_snapshot_and_the_events_after_it,
    a_read_without_a_usable_snapshot_returns_every_event,
    a_read_with_an_invalid_snapshot_filter_is_rejected,
    an_append_is_decided_on_a_read_from_a_snapshot,
    the_largest_snapshot_is_read_with_many_events_after_it,
    a_snapshot_needs_its_context,
);

fn refused(code: Code, reason: &str) -> (Code, String) {
    (code, reason.to_owned())
}

/// A server with `count` events of the order `1`, and its clients.
async fn started(storage: &Storage, count: usize) -> (Node, Events, Snapshots) {
    let node = storage.node().await;
    let (mut events, snapshots) = (events(&node).await, snapshots(&node).await);
    store(&mut events, vec![event("Placed", "1"); count]).await;
    (node, events, snapshots)
}

fn with(key: &[u8], version: &str) -> SnapshotFilter {
    SnapshotFilter {
        key: key.to_vec(),
        version: version.to_owned(),
    }
}

/// Reads the events of the order `1`, from the snapshot of [`KEY`] in the version `1`.
fn reading() -> ReadRequest {
    ReadRequest {
        criteria: vec![criterion(&[], Some("1"))],
        snapshot: Some(with(KEY, "1")),
        ..ReadRequest::default()
    }
}

/// What a read returned: the snapshot, the positions of the events, and `next`.
async fn found(client: &mut Events, request: ReadRequest) -> (Option<Snapshot>, Vec<i64>, i64) {
    let mut responses = read(client, request).await.unwrap();
    let snapshot = responses[0].snapshot.take();
    if snapshot.is_some() {
        assert_eq!(responses.remove(0), ReadResponse::default(), "the snapshot is alone");
    }
    let next = responses
        .last()
        .and_then(|last| last.next)
        .expect("the read is complete");
    assert!(responses.iter().all(|response| response.snapshot.is_none()));
    let events = responses.iter().flat_map(|response| &response.events);
    (snapshot, events.map(|stored| stored.position).collect(), next)
}

/// The snapshot of [`KEY`] in the version `1`.
async fn kept(client: &mut Events) -> Option<Snapshot> {
    found(client, reading()).await.0
}

/// A snapshot at the position 3 with a value in every field.
fn complete() -> Snapshot {
    let value = |kind| Value { kind: Some(kind) };
    let binary = Binary {
        r#type: "Trace".to_owned(),
        version: "3".to_owned(),
        data: vec![9],
    };
    Snapshot {
        next: 3,
        name: "Order".to_owned(),
        version: "1".to_owned(),
        payload: vec![0, 1, 255],
        time_ms: 1_700_000_000_123,
        metadata: HashMap::from([
            ("text".to_owned(), value(Kind::Text("t".to_owned()))),
            ("integer".to_owned(), value(Kind::Integer(-7))),
            ("boolean".to_owned(), value(Kind::Boolean(true))),
            ("real".to_owned(), value(Kind::Real(1.5))),
            ("binary".to_owned(), value(Kind::Binary(binary))),
        ]),
    }
}

async fn a_snapshot_is_read_as_it_was_stored(storage: Storage) {
    let (_node, mut events, mut snapshots) = started(&storage, 3).await;
    let snapshot = complete();
    assert!(keep(&mut snapshots, snapshot.clone()).await.unwrap());
    assert_eq!(kept(&mut events).await, Some(snapshot));
}

async fn get_returns_the_snapshot_that_a_read_starts_from(storage: Storage) {
    let (_node, mut events, mut snapshots) = started(&storage, 5).await;
    // Below the head, and at the head.
    for snapshot in [complete(), state(5, "the head")] {
        keep(&mut snapshots, snapshot.clone()).await.unwrap();
        let got = get(&mut snapshots, KEY, "1").await.unwrap();
        assert_eq!(got, Some(snapshot));
        assert_eq!(got, kept(&mut events).await);
    }
}

async fn get_without_a_usable_snapshot_returns_none(storage: Storage) {
    let (_node, _, mut snapshots) = started(&storage, 3).await;
    assert_eq!(get(&mut snapshots, KEY, "1").await.unwrap(), None, "no snapshot");

    keep(&mut snapshots, state(2, "two")).await.unwrap();
    for (what, key, version, expected) in [
        ("the stored one", KEY, "1", Some(state(2, "two"))),
        ("another version", KEY, "2", None),
        ("another key", b"order-2", "1", None),
    ] {
        assert_eq!(get(&mut snapshots, key, version).await.unwrap(), expected, "{what}");
    }

    delete(&mut snapshots, KEY).await.unwrap();
    assert_eq!(get(&mut snapshots, KEY, "1").await.unwrap(), None, "deleted");
}

async fn an_invalid_get_is_rejected(storage: Storage) {
    let (_node, _, mut snapshots) = started(&storage, 3).await;
    for (key, version) in [(KEY, ""), (KEY, "a\0b"), (b"", "1"), (&[1; 2_049], "1")] {
        let status = get(&mut snapshots, key, version).await.unwrap_err();
        assert_eq!(
            reason(&status),
            refused(Code::InvalidArgument, "REQUEST_INVALID"),
            "{} bytes, version {version:?}",
            key.len()
        );
    }
}

async fn the_newest_snapshot_of_a_key_is_kept(storage: Storage) {
    let (_node, mut events, mut snapshots) = started(&storage, 5).await;
    for (snapshot, stored) in [
        (state(3, "three"), true),
        (state(3, "three again"), true),
        (state(2, "two"), false),
        (state(5, "the head"), true),
    ] {
        assert_eq!(keep(&mut snapshots, snapshot.clone()).await.unwrap(), stored);
        assert_eq!(
            kept(&mut events).await == Some(snapshot.clone()),
            stored,
            "{snapshot:?}"
        );
    }
    let status = keep(&mut snapshots, state(6, "six")).await.unwrap_err();
    assert_eq!(reason(&status), refused(Code::OutOfRange, "POSITION_BEYOND_HEAD"));
    assert_eq!(kept(&mut events).await, Some(state(5, "the head")));
}

async fn a_deleted_snapshot_is_gone(storage: Storage) {
    let (_node, mut events, mut snapshots) = started(&storage, 3).await;
    keep(&mut snapshots, state(3, "three")).await.unwrap();
    delete(&mut snapshots, b"order-2").await.unwrap();
    assert_eq!(kept(&mut events).await, Some(state(3, "three")));
    for _ in 0..2 {
        delete(&mut snapshots, KEY).await.unwrap();
        assert_eq!(found(&mut events, reading()).await, (None, vec![0, 1, 2], 3));
    }
    assert!(keep(&mut snapshots, state(1, "one")).await.unwrap());
    assert_eq!(kept(&mut events).await, Some(state(1, "one")));
}

async fn an_invalid_snapshot_or_key_is_rejected(storage: Storage) {
    let (_node, mut events, mut snapshots) = started(&storage, 3).await;
    let under = |key: usize, snapshot| StoreRequest {
        key: vec![1; key],
        snapshot,
    };
    let version = |version: &str| Snapshot {
        version: version.to_owned(),
        ..state(1, "")
    };
    let without_value = Snapshot {
        metadata: HashMap::from([("key".to_owned(), Value { kind: None })]),
        ..state(1, "")
    };
    let invalid = refused(Code::InvalidArgument, "REQUEST_INVALID");
    for request in [
        under(1, None),
        under(1, Some(state(0, ""))),
        under(1, Some(state(i64::MIN, ""))),
        under(1, Some(version(""))),
        under(1, Some(version("a\0b"))),
        under(1, Some(without_value)),
        under(0, Some(state(1, ""))),
        under(2_049, Some(state(1, ""))),
    ] {
        let status = snapshots.store(request.clone()).await.unwrap_err();
        assert_eq!(reason(&status), invalid, "{request:?}");
    }
    for key in [0, 2_049] {
        let status = delete(&mut snapshots, &vec![1; key]).await.unwrap_err();
        assert_eq!(reason(&status), invalid, "{key} bytes");
    }

    let longest = [1; 2_048];
    let stored = snapshots.store(under(2_048, Some(state(1, "longest")))).await.unwrap();
    assert!(stored.into_inner().stored);
    let request = ReadRequest {
        snapshot: Some(with(&longest, "1")),
        ..reading()
    };
    assert_eq!(found(&mut events, request).await.0, Some(state(1, "longest")));
    let got = get(&mut snapshots, &longest, "1").await.unwrap();
    assert_eq!(got, Some(state(1, "longest")));
    delete(&mut snapshots, &longest).await.unwrap();
}

async fn a_read_returns_the_snapshot_and_the_events_after_it(storage: Storage) {
    let (_node, mut events, mut snapshots) = started(&storage, 3).await;
    store(&mut events, vec![event("Placed", "2"), event("Paid", "1")]).await;
    keep(&mut snapshots, state(2, "two")).await.unwrap();
    let two = || Some(state(2, "two"));
    let limited = |limit| ReadRequest { limit, ..reading() };
    let bounded = |before| ReadRequest {
        before: Some(before),
        ..reading()
    };
    for (what, request, expected) in [
        ("up to the head", reading(), (two(), vec![2, 4], 5)),
        ("one event", limited(1), (two(), vec![2], 3)),
        ("below a position", bounded(3), (two(), vec![2], 3)),
        ("below the one of the snapshot", bounded(2), (two(), vec![], 2)),
    ] {
        assert_eq!(found(&mut events, request).await, expected, "{what}");
    }

    keep(&mut snapshots, state(5, "the head")).await.unwrap();
    assert_eq!(
        found(&mut events, reading()).await,
        (Some(state(5, "the head")), vec![], 5)
    );
}

async fn a_read_without_a_usable_snapshot_returns_every_event(storage: Storage) {
    let (_node, mut events, mut snapshots) = started(&storage, 3).await;
    let every = || (None, vec![0, 1, 2], 3);
    assert_eq!(found(&mut events, reading()).await, every(), "no snapshot");

    keep(&mut snapshots, state(2, "two")).await.unwrap();
    let from = |key, version| ReadRequest {
        snapshot: Some(with(key, version)),
        ..reading()
    };
    assert_eq!(found(&mut events, from(KEY, "2")).await, every(), "another version");
    assert_eq!(found(&mut events, from(b"order-2", "1")).await, every(), "another key");
    let bounded = ReadRequest {
        before: Some(1),
        ..reading()
    };
    assert_eq!(found(&mut events, bounded).await, (None, vec![0], 1), "beyond `before`");
}

async fn a_read_with_an_invalid_snapshot_filter_is_rejected(storage: Storage) {
    let (_node, mut events, mut snapshots) = started(&storage, 3).await;
    keep(&mut snapshots, state(2, "two")).await.unwrap();
    let from = |key: &[u8], version| ReadRequest {
        snapshot: Some(with(key, version)),
        ..reading()
    };
    for request in [
        from(KEY, ""),
        from(KEY, "a\0b"),
        from(b"", "1"),
        from(&[1; 2_049], "1"),
        ReadRequest { from: 1, ..reading() },
        ReadRequest {
            backward: true,
            ..reading()
        },
    ] {
        let status = events.read(request.clone()).await.unwrap_err();
        assert_eq!(
            reason(&status),
            refused(Code::InvalidArgument, "REQUEST_INVALID"),
            "{request:?}"
        );
    }
}

async fn an_append_is_decided_on_a_read_from_a_snapshot(storage: Storage) {
    let (_node, mut events, mut snapshots) = started(&storage, 3).await;
    keep(&mut snapshots, state(3, "three")).await.unwrap();
    let (snapshot, _, next) = found(&mut events, reading()).await;
    assert!(snapshot.is_some());
    let decided = || appending(vec![event("Paid", "1")], unchanged(next, reading().criteria));

    let Outcome::Appended(appended) = append(&mut events, decided()).await.unwrap() else {
        panic!("the condition holds");
    };
    let Outcome::Conflict(conflict) = append(&mut events, decided()).await.unwrap() else {
        panic!("the first append violates the condition");
    };
    assert_eq!(conflict.event.map(|event| event.position), Some(3));

    // The state with the event of the append is a snapshot at the `next` of the append.
    assert!(keep(&mut snapshots, state(appended.next, "four")).await.unwrap());
    assert_eq!(found(&mut events, reading()).await, (Some(state(4, "four")), vec![], 4));
}

async fn the_largest_snapshot_is_read_with_many_events_after_it(storage: Storage) {
    let (node, _, mut snapshots) = started(&storage, 600).await;
    // It accepts 4 MiB, as client libraries do by default.
    let mut events = Events::new(support::in_default(channel(node.address).await));
    let request = |payload: usize| StoreRequest {
        key: KEY.to_vec(),
        snapshot: Some(Snapshot {
            payload: vec![7; payload],
            ..state(1, "")
        }),
    };
    let payload = 4 * MIB - (request(3 * MIB).encoded_len() - 3 * MIB);
    let largest = request(payload);
    assert_eq!(largest.encoded_len(), 4 * MIB);

    let status = snapshots.store(request(payload + 1)).await.unwrap_err();
    assert_eq!(reason(&status), refused(Code::ResourceExhausted, "REQUEST_TOO_LARGE"));
    assert!(snapshots.store(largest.clone()).await.unwrap().into_inner().stored);

    let (snapshot, positions, next) = found(&mut events, reading()).await;
    assert!(snapshot == largest.snapshot, "the snapshot is complete");
    assert_eq!((positions, next), ((1..600).collect(), 600));
    let got = get(&mut snapshots, KEY, "1").await.unwrap();
    assert!(got == largest.snapshot, "the snapshot without events is complete");
}

/// Turso in memory answers at once, so nothing waits for it.
#[tokio::test]
async fn postgres_snapshots_are_rejected_while_too_many_wait() {
    let storage = Storage::postgres().await;
    let node = storage.node_with(|config| config.appends.waiting_bytes = 1).await;
    let (mut events, client) = (events(&node).await, snapshots(&node).await);
    store(&mut events, vec![event("Placed", "1")]).await;
    // One is accepted at any size while nothing else waits.
    let large = Snapshot {
        payload: vec![7; 100_000],
        ..state(1, "")
    };
    let calls = (0..50).map(|_| {
        let (mut client, large) = (client.clone(), large.clone());
        async move { keep(&mut client, large).await }
    });
    let (stored, rejected): (Vec<_>, Vec<_>) = join_all(calls).await.into_iter().partition(Result::is_ok);
    assert!(!stored.is_empty() && !rejected.is_empty(), "{} stored", stored.len());
    for status in rejected {
        let busy = refused(Code::ResourceExhausted, "NODE_BUSY");
        assert_eq!(reason(&status.unwrap_err()), busy);
    }
    assert_eq!(kept(&mut events).await, Some(large));
}

async fn a_snapshot_needs_its_context(storage: Storage) {
    let (node, mut events, mut snapshots) = started(&storage, 3).await;
    let mut contexts = Contexts::of(&node).await;
    keep(&mut snapshots, state(3, "three")).await.unwrap();
    contexts.delete("default").await.unwrap();
    for status in [
        keep(&mut snapshots, state(3, "three")).await.unwrap_err(),
        get(&mut snapshots, KEY, "1").await.unwrap_err(),
        delete(&mut snapshots, KEY).await.unwrap_err(),
        events.read(reading()).await.unwrap_err(),
    ] {
        assert_eq!(reason(&status), refused(Code::NotFound, "CONTEXT_MISSING"));
    }
    contexts.create("default").await.unwrap();
    assert_eq!(found(&mut events, reading()).await, (None, vec![], 0));
}

#[tokio::test]
async fn a_call_about_snapshots_has_to_name_its_context() {
    let node = Node::start().await;
    let mut client = SnapshotsServiceClient::new(channel(node.address).await);
    for status in [
        client.store(Request::new(StoreRequest::default())).await.unwrap_err(),
        client.get(Request::new(GetRequest::default())).await.unwrap_err(),
        client.delete(Request::new(DeleteRequest::default())).await.unwrap_err(),
    ] {
        assert_eq!(reason(&status), refused(Code::InvalidArgument, "REQUEST_INVALID"));
        assert!(status.message().contains("lamport-context"), "{}", status.message());
    }
}

/// The test sets the head back, as if the database had lost commits after the node found the snapshot.
#[tokio::test]
async fn postgres_a_snapshot_beyond_the_head_is_not_returned() {
    let postgres = Postgres::start().await;
    let node = Node::with(|config| config.database = postgres_on(postgres.port())).await;
    let (mut events, mut snapshots) = (events(&node).await, snapshots(&node).await);
    store(&mut events, vec![event("Placed", "1"); 3]).await;
    keep(&mut snapshots, state(3, "three")).await.unwrap();
    assert_eq!(get(&mut snapshots, KEY, "1").await.unwrap(), Some(state(3, "three")));
    let mut database = connection(postgres.port()).await;
    let lose = "DELETE FROM events WHERE position = 2; DELETE FROM event_tags WHERE position = 2; \
                UPDATE contexts SET next_position = 2";
    database.execute(lose).await.unwrap();
    assert_eq!(found(&mut events, reading()).await, (None, vec![0, 1], 2));
    assert_eq!(get(&mut snapshots, KEY, "1").await.unwrap(), None);
}

/// As on PostgreSQL. Only the server can open the file while it runs, so the test sets the head back in between.
#[tokio::test]
async fn turso_a_snapshot_beyond_the_head_is_not_returned() {
    let directory =
        std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("snapshots-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let file = directory.join("lamport.db");
    let database = Database::Embedded {
        path: Some(file.clone()),
    };
    let node = Node::with(|config| config.database = database.clone()).await;
    let (mut client, mut snapshots_client) = (events(&node).await, snapshots(&node).await);
    store(&mut client, vec![event("Placed", "1"); 3]).await;
    keep(&mut snapshots_client, state(3, "three")).await.unwrap();
    let got = get(&mut snapshots_client, KEY, "1").await.unwrap();
    assert_eq!(got, Some(state(3, "three")));
    drop((client, snapshots_client));
    node.stop().await.unwrap().unwrap();

    let file = ::turso::Builder::new_local(file.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let connection = file.connect().unwrap();
    let lose = "DELETE FROM events WHERE position = 2; DELETE FROM event_tags WHERE position = 2; \
                UPDATE contexts SET next_position = 2";
    connection.execute_batch(lose).await.unwrap();
    drop((connection, file));

    let node = Node::without_contexts(|config| config.database = database).await;
    let (mut events, mut snapshots) = (events(&node).await, snapshots(&node).await);
    assert_eq!(found(&mut events, reading()).await, (None, vec![0, 1], 2));
    assert_eq!(get(&mut snapshots, KEY, "1").await.unwrap(), None);
    drop((events, snapshots));
    node.stop().await.unwrap().unwrap();
    std::fs::remove_dir_all(&directory).unwrap();
}

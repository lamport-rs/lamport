//! The scenarios of the connector's `DcbSnapshotChannelTest`, one to one.
//!
//! Each test names the connector scenario it stands for.

use lamport_frontend::proto::grpc::event::dcb::dcb_snapshot_store_client::DcbSnapshotStoreClient;
use lamport_frontend::proto::grpc::event::dcb::{
    AddSnapshotRequest, DeleteSnapshotsRequest, GetLastSnapshotRequest, GetLastSnapshotResponse, ListSnapshotsRequest,
    ListSnapshotsResponse, Snapshot,
};
use lamport_tests::{ContextChannel, Target, subscribe};
use tonic::{Code, Status};

type Snapshots = DcbSnapshotStoreClient<ContextChannel>;

async fn snapshots() -> (Target, Snapshots) {
    let target = Target::start().await;
    let client = DcbSnapshotStoreClient::new(target.channel().await);
    (target, client)
}

fn request(key: &str, sequence: i64, prune: bool, name: &str, payload: &str) -> AddSnapshotRequest {
    AddSnapshotRequest {
        key: key.as_bytes().to_vec(),
        sequence,
        prune,
        snapshot: Some(Snapshot {
            name: name.to_owned(),
            version: "1.0".to_owned(),
            payload: payload.as_bytes().to_vec(),
            ..Snapshot::default()
        }),
    }
}

/// Adds a snapshot named after its sequence, as the connector's helper does.
async fn add(snapshots: &mut Snapshots, key: &str, sequence: i64, prune: bool, payload: &str) {
    snapshots
        .add(request(key, sequence, prune, &format!("snapshot-{sequence}"), payload))
        .await
        .expect("the snapshot is added");
}

async fn last(snapshots: &mut Snapshots, key: &str) -> Result<GetLastSnapshotResponse, Status> {
    snapshots
        .get_last(GetLastSnapshotRequest {
            key: key.as_bytes().to_vec(),
        })
        .await
        .map(tonic::Response::into_inner)
}

async fn list(snapshots: &Snapshots, key: &str, from: i64, to: i64) -> Vec<ListSnapshotsResponse> {
    let mut snapshots = snapshots.clone();
    let request = ListSnapshotsRequest {
        key: key.as_bytes().to_vec(),
        from_sequence: from,
        to_sequence: to,
    };
    subscribe(async move { snapshots.list(request).await }).drain().await
}

async fn sequences(snapshots: &Snapshots, key: &str, from: i64, to: i64) -> Vec<i64> {
    let mut sequences: Vec<i64> = list(snapshots, key, from, to)
        .await
        .iter()
        .map(|listed| listed.sequence)
        .collect();
    sequences.sort_unstable();
    sequences
}

async fn delete_below(snapshots: &mut Snapshots, key: &str, to: i64) {
    snapshots
        .delete(DeleteSnapshotsRequest {
            key: key.as_bytes().to_vec(),
            to_sequence: to,
        })
        .await
        .expect("the snapshots are deleted");
}

fn payload(response: &GetLastSnapshotResponse) -> &[u8] {
    &response.snapshot.as_ref().expect("a snapshot").payload
}

/// Connector scenario: `DcbSnapshotChannelTest#addSnapshotWithSameSequenceReplacesExisting`.
#[tokio::test]
async fn add_snapshot_with_same_sequence_replaces_existing() {
    let (_target, mut snapshots) = snapshots().await;
    let key = "replace-test";

    snapshots
        .add(request(key, 1, false, "snapshot1", "first"))
        .await
        .unwrap();
    snapshots
        .add(request(key, 1, false, "snapshot2", "second"))
        .await
        .unwrap();

    let last = last(&mut snapshots, key).await.unwrap();
    assert_eq!((last.sequence, payload(&last)), (1, b"second".as_slice()));
    let listed = list(&snapshots, key, 0, 2).await;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].snapshot.as_ref().unwrap().payload, b"second");
}

/// Connector scenario: `DcbSnapshotChannelTest#addNewSnapshotToEmptyStoreIsRetrievable`.
#[tokio::test]
async fn add_new_snapshot_to_empty_store_is_retrievable() {
    let (_target, mut snapshots) = snapshots().await;
    let key = "new-snapshot";

    snapshots
        .add(request(key, 42, false, "test-snapshot", "test-value"))
        .await
        .unwrap();

    let last = last(&mut snapshots, key).await.unwrap();
    assert_eq!((last.sequence, payload(&last)), (42, b"test-value".as_slice()));
}

/// Connector scenario:
/// `DcbSnapshotChannelTest#addingSnapshotWithPruneEnabledKeepsOnlySnapshotsGreaterOrEqualToAddedSequence`.
#[tokio::test]
async fn adding_snapshot_with_prune_enabled_keeps_only_snapshots_greater_or_equal_to_added_sequence() {
    let (_target, mut snapshots) = snapshots().await;
    let key = "prune-test";
    for sequence in [50, 100, 150] {
        add(&mut snapshots, key, sequence, false, "data").await;
    }

    add(&mut snapshots, key, 75, true, "data").await;

    assert_eq!(sequences(&snapshots, key, 0, 200).await, [75, 100, 150]);
}

/// Connector scenario: `DcbSnapshotChannelTest#pruningOnlyAffectsSnapshotsWithSameKey`.
#[tokio::test]
async fn pruning_only_affects_snapshots_with_same_key() {
    let (_target, mut snapshots) = snapshots().await;
    for (key, sequence) in [("key1", 50), ("key1", 100), ("key2", 25), ("key2", 75)] {
        add(&mut snapshots, key, sequence, false, "data").await;
    }

    add(&mut snapshots, "key1", 80, true, "data").await;

    assert_eq!(sequences(&snapshots, "key1", 0, 200).await, [80, 100]);
    assert_eq!(sequences(&snapshots, "key2", 0, 200).await, [25, 75]);
}

/// Connector scenario:
/// `DcbSnapshotChannelTest#addingSubsequentSnapshotsWithPruneDisabledKeepsAllSnapshots`.
#[tokio::test]
async fn adding_subsequent_snapshots_with_prune_disabled_keeps_all_snapshots() {
    let (_target, mut snapshots) = snapshots().await;
    let key = "no-prune";
    let limit = 3;

    let mut adding = tokio::task::JoinSet::new();
    for sequence in 0..limit {
        let mut snapshots = snapshots.clone();
        adding.spawn(async move { add(&mut snapshots, key, sequence, false, "world").await });
    }
    while let Some(added) = adding.join_next().await {
        added.expect("the snapshot is added");
    }

    assert_eq!(last(&mut snapshots, key).await.unwrap().sequence, limit - 1);
    assert_eq!(list(&snapshots, key, 0, limit).await.len(), 3);
}

/// Connector scenario: `DcbSnapshotChannelTest#deleteRangeRemovesSnapshotsWithinExclusiveBounds`.
#[tokio::test]
async fn delete_range_removes_snapshots_within_exclusive_bounds() {
    let (_target, mut snapshots) = snapshots().await;
    let key = "delete-range";
    for sequence in [50, 100, 150, 200] {
        add(&mut snapshots, key, sequence, false, "data").await;
    }

    delete_below(&mut snapshots, key, 200).await;

    assert_eq!(sequences(&snapshots, key, 0, 250).await, [200]);
}

/// Connector scenario: `DcbSnapshotChannelTest#deletingAllSnapshotsMakesGetLastThrowException`.
#[tokio::test]
async fn deleting_all_snapshots_makes_get_last_throw_exception() {
    let (_target, mut snapshots) = snapshots().await;
    let key = "delete-all";
    add(&mut snapshots, key, 50, false, "data").await;
    add(&mut snapshots, key, 100, false, "data").await;

    delete_below(&mut snapshots, key, 1000).await;

    let missing = last(&mut snapshots, key).await.expect_err("no snapshot is left");
    assert_eq!(missing.code(), Code::NotFound);
}

/// Adds a snapshot, deletes it, and adds another at the same sequence.
async fn reuse_a_sequence(key: &str, sequence: i64, first: &str, second: &str) {
    let (_target, mut snapshots) = snapshots().await;
    add(&mut snapshots, key, sequence, false, first).await;
    assert_eq!(payload(&last(&mut snapshots, key).await.unwrap()), first.as_bytes());

    delete_below(&mut snapshots, key, sequence + 1).await;
    last(&mut snapshots, key).await.expect_err("the snapshot is deleted");

    add(&mut snapshots, key, sequence, false, second).await;
    let reused = last(&mut snapshots, key).await.unwrap();
    assert_eq!((reused.sequence, payload(&reused)), (sequence, second.as_bytes()));
}

/// Connector scenario: `DcbSnapshotChannelTest#sequenceBecomesImmediatelyReusableAfterDeletion`.
#[tokio::test]
async fn sequence_becomes_immediately_reusable_after_deletion() {
    reuse_a_sequence("reuse-sequence", 100, "original", "reused").await;
}

/// Connector scenario: `DcbSnapshotChannelTest#listReturnsEmptyWhenNoSnapshotsExistInRange`.
#[tokio::test]
async fn list_returns_empty_when_no_snapshots_exist_in_range() {
    let (_target, snapshots) = snapshots().await;

    assert_eq!(list(&snapshots, "empty-range", 100, 200).await, []);
}

/// Connector scenario: `DcbSnapshotChannelTest#listReturnsSnapshotsOrderedBySequence`.
#[tokio::test]
async fn list_returns_snapshots_ordered_by_sequence() {
    let (_target, mut snapshots) = snapshots().await;
    let key = "order-test";
    for sequence in [150, 50, 200, 100, 75] {
        add(&mut snapshots, key, sequence, false, "val").await;
    }

    let returned: Vec<i64> = list(&snapshots, key, 0, 300)
        .await
        .iter()
        .map(|listed| listed.sequence)
        .collect();

    // Newest first.
    assert_eq!(returned, [200, 150, 100, 75, 50]);
}

/// Connector scenario: `DcbSnapshotChannelTest#listRespectsInclusiveLowerAndExclusiveUpperBounds`.
#[tokio::test]
async fn list_respects_inclusive_lower_and_exclusive_upper_bounds() {
    let (_target, mut snapshots) = snapshots().await;
    let key = "bounds-test";
    for sequence in [25, 50, 75, 100, 125] {
        add(&mut snapshots, key, sequence, false, "data").await;
    }

    assert_eq!(sequences(&snapshots, key, 50, 100).await, [50, 75]);
}

/// Connector scenario: `DcbSnapshotChannelTest#getLastReturnsNullWhenNoSnapshotExistsForKey`.
#[tokio::test]
async fn get_last_returns_null_when_no_snapshot_exists_for_key() {
    let (_target, mut snapshots) = snapshots().await;

    let missing = last(&mut snapshots, "unknown-key")
        .await
        .expect_err("the key has no snapshot");

    assert_eq!(missing.code(), Code::NotFound);
}

/// Connector scenario:
/// `DcbSnapshotChannelTest#switchingFromNonPruningToPruningStrategyCleansUpOldSnapshots`.
#[tokio::test]
async fn switching_from_non_pruning_to_pruning_strategy_cleans_up_old_snapshots() {
    let (_target, mut snapshots) = snapshots().await;
    let key = "strategy-switch";
    for sequence in 0..100 {
        add(&mut snapshots, key, sequence, false, "data").await;
    }
    assert_eq!(list(&snapshots, key, 0, 100).await.len(), 100);

    add(&mut snapshots, key, 95, true, "data").await;

    assert_eq!(sequences(&snapshots, key, 0, 100).await, [95, 96, 97, 98, 99]);
}

/// Connector scenario: `DcbSnapshotChannelTest#addDeleteAddSameSequenceDemonstratesSequenceReusability`.
#[tokio::test]
async fn add_delete_add_same_sequence_demonstrates_sequence_reusability() {
    reuse_a_sequence("add-delete-add", 50, "first", "second").await;
}

/// Connector scenario:
/// `DcbSnapshotChannelTest#appendingTwoMillionSnapshotsWithPruneEnabledCompletesInReasonableTime`
/// (disabled in the connector as a manual performance test).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "performance test, to run by hand, as in the connector"]
async fn appending_two_million_snapshots_with_prune_enabled_completes_in_reasonable_time() {
    let (_target, mut snapshots) = snapshots().await;
    let key = "perf-prune";
    let total = 2_000_000;

    let mut adding = tokio::task::JoinSet::new();
    for writer in 0..16 {
        let mut snapshots = snapshots.clone();
        adding.spawn(async move {
            for sequence in (writer..total).step_by(16) {
                snapshots
                    .add(request(key, sequence, true, "snapshot", "payload"))
                    .await
                    .expect("the snapshot is added");
            }
        });
    }
    while let Some(added) = adding.join_next().await {
        added.expect("a writer does not panic");
    }

    assert_eq!(last(&mut snapshots, key).await.unwrap().sequence, total - 1);
}

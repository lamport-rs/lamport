//! The DCB event store and its snapshot store against PostgreSQL.

use lamport_tests as common;

use common::{ContextChannel, Fixture, drain, next, subscribe};
use lamport_frontend::proto::compat::{CONSISTENCY_CONDITION_NOT_MET, ERROR_CODE_METADATA_KEY, OTHER_ERROR_CODE};
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::dcb_snapshot_store_client::DcbSnapshotStoreClient;
use lamport_frontend::proto::grpc::event::dcb::snapshotted_dcb_event_store_client::SnapshottedDcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::snapshotted_source_events_response::Result as Snapshotted;
use lamport_frontend::proto::grpc::event::dcb::source_events_response::Result as Sourced;
use lamport_frontend::proto::grpc::event::dcb::{
    AddSnapshotRequest, AddTagsRequest, AppendEventsRequest, AppendEventsResponse, ConsistencyCondition, Criterion,
    DeleteSnapshotsRequest, Event, GetHeadRequest, GetLastSnapshotRequest, GetSequenceAtRequest, GetTagsRequest,
    GetTailRequest, ListSnapshotsRequest, RemoveTagsRequest, Snapshot, SnapshottedSourceRequest, SourceEventsRequest,
    StreamEventsRequest, Tag, TaggedEvent, TagsAndNamesCriterion,
};
use tonic::{Code, Status};

type Store = DcbEventStoreClient<ContextChannel>;
type Snapshots = DcbSnapshotStoreClient<ContextChannel>;

fn tag(key: &str, value: &str) -> Tag {
    Tag {
        key: key.as_bytes().to_vec(),
        value: value.as_bytes().to_vec(),
    }
}

fn tagged(id: &str, name: &str, timestamp: i64, tags: &[Tag]) -> TaggedEvent {
    TaggedEvent {
        event: Some(Event {
            identifier: id.to_owned(),
            timestamp,
            name: name.to_owned(),
            ..Event::default()
        }),
        tag: tags.to_vec(),
    }
}

fn criterion(names: &[&str], tags: &[Tag]) -> Criterion {
    Criterion {
        tags_and_names: Some(TagsAndNamesCriterion {
            name: names.iter().map(|name| (*name).to_owned()).collect(),
            tag: tags.to_vec(),
        }),
    }
}

async fn append(
    store: &mut Store,
    condition: Option<ConsistencyCondition>,
    events: Vec<TaggedEvent>,
) -> Result<AppendEventsResponse, Status> {
    let request = AppendEventsRequest {
        condition,
        event: events,
    };
    store
        .append(tokio_stream::iter(vec![request]))
        .await
        .map(tonic::Response::into_inner)
}

/// Sources events and returns their identifiers followed by the consistency marker.
async fn source(store: &mut Store, from: i64, criteria: Vec<Criterion>) -> (Vec<String>, i64) {
    let request = SourceEventsRequest {
        from_sequence: from,
        criterion: criteria,
    };
    let replies = drain(&mut store.source(request).await.expect("source opens").into_inner()).await;
    let mut ids = Vec::new();
    let mut marker = None;
    for reply in replies {
        match reply.result.expect("a reply carries a result") {
            Sourced::Event(event) => {
                assert!(marker.is_none(), "the marker is the last reply");
                ids.push(event.event.expect("event body").identifier);
            }
            Sourced::ConsistencyMarker(value) => marker = Some(value),
        }
    }
    (ids, marker.expect("a source call ends with a marker"))
}

#[tokio::test]
async fn sourcing_selects_by_tags_and_names_and_ends_with_the_head() {
    let fixture = Fixture::start().await;
    let mut store = DcbEventStoreClient::new(fixture.context("courses").await);
    let (a, b) = (tag("course", "a"), tag("course", "b"));

    assert_eq!(
        store.get_head(GetHeadRequest {}).await.unwrap().into_inner().sequence,
        0
    );
    assert_eq!(
        store.get_tail(GetTailRequest {}).await.unwrap().into_inner().sequence,
        0
    );
    assert_eq!(source(&mut store, 0, Vec::new()).await, (Vec::new(), 0));

    let first = append(
        &mut store,
        None,
        vec![tagged("e0", "created", 1, std::slice::from_ref(&a))],
    )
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
    let batch = vec![
        tagged("e1", "renamed", 2, std::slice::from_ref(&b)),
        tagged("e2", "created", 3, &[]),
        tagged("e3", "created", 4, &[a.clone(), b.clone()]),
    ];
    let second = append(&mut store, None, batch).await.unwrap();
    assert_eq!(
        (
            second.sequence_of_the_first_event,
            second.transaction_size,
            second.consistency_marker
        ),
        (1, 3, 4)
    );
    assert_eq!(
        store.get_head(GetHeadRequest {}).await.unwrap().into_inner().sequence,
        4
    );

    let ids = |ids: &[&str]| ids.iter().map(|id| (*id).to_owned()).collect::<Vec<_>>();
    assert_eq!(
        source(&mut store, 0, Vec::new()).await,
        (ids(&["e0", "e1", "e2", "e3"]), 4)
    );
    assert_eq!(source(&mut store, 2, Vec::new()).await, (ids(&["e2", "e3"]), 4));
    assert_eq!(source(&mut store, 99, Vec::new()).await, (Vec::new(), 99));
    let by_tag = vec![criterion(&[], std::slice::from_ref(&a))];
    assert_eq!(source(&mut store, 0, by_tag).await, (ids(&["e0", "e3"]), 4));
    let by_name = vec![criterion(&["created"], &[])];
    assert_eq!(source(&mut store, 0, by_name).await, (ids(&["e0", "e2", "e3"]), 4));
    let both_tags = vec![criterion(&[], &[a.clone(), b.clone()])];
    assert_eq!(source(&mut store, 0, both_tags).await, (ids(&["e3"]), 4));
    let name_and_tag = vec![criterion(&["renamed"], std::slice::from_ref(&a))];
    assert_eq!(source(&mut store, 0, name_and_tag).await, (Vec::new(), 4));
    let either = vec![criterion(&["renamed"], &[]), criterion(&[], std::slice::from_ref(&a))];
    assert_eq!(source(&mut store, 0, either).await, (ids(&["e0", "e1", "e3"]), 4));
    let any_name = vec![criterion(&["renamed", "created"], std::slice::from_ref(&b))];
    assert_eq!(source(&mut store, 0, any_name).await, (ids(&["e1", "e3"]), 4));
}

#[tokio::test]
async fn sourcing_many_matches_of_overlapping_criteria_yields_each_once_in_order() {
    let fixture = Fixture::start().await;
    let mut store = DcbEventStoreClient::new(fixture.context("courses").await);
    let (a, b) = (tag("course", "a"), tag("course", "b"));

    // More matches than the server reads in one go, a third of them matching both criteria.
    let events = (0..900)
        .map(|index| match index % 3 {
            0 => tagged(&format!("e{index}"), "created", index, &[a.clone(), b.clone()]),
            1 => tagged(&format!("e{index}"), "renamed", index, std::slice::from_ref(&b)),
            _ => tagged(&format!("e{index}"), "created", index, &[]),
        })
        .collect();
    append(&mut store, None, events).await.unwrap();

    let overlapping = vec![
        criterion(&[], std::slice::from_ref(&a)),
        criterion(&["created", "renamed"], std::slice::from_ref(&b)),
    ];
    let expected: Vec<String> = (0..900)
        .filter(|index| index % 3 != 2)
        .map(|index| format!("e{index}"))
        .collect();
    assert_eq!(
        source(&mut store, 0, overlapping.clone()).await,
        (expected.clone(), 900)
    );
    assert_eq!(
        source(&mut store, 301, overlapping).await,
        (expected[201..].to_vec(), 900)
    );
}

#[tokio::test]
async fn an_append_is_rejected_when_matching_events_exist_at_or_after_its_marker() {
    let fixture = Fixture::start().await;
    let mut store = DcbEventStoreClient::new(fixture.context("courses").await);
    let (a, b) = (tag("course", "a"), tag("course", "b"));
    let condition = |marker, tag: &Tag| {
        Some(ConsistencyCondition {
            consistency_marker: marker,
            criterion: vec![criterion(&[], std::slice::from_ref(tag))],
        })
    };

    append(
        &mut store,
        condition(0, &a),
        vec![tagged("e0", "n", 1, std::slice::from_ref(&a))],
    )
    .await
    .unwrap();

    let conflict = append(
        &mut store,
        condition(0, &a),
        vec![tagged("e1", "n", 2, std::slice::from_ref(&a))],
    )
    .await
    .expect_err("an event tagged a exists at or after marker 0");
    assert_eq!(conflict.code(), Code::Cancelled);
    assert_eq!(conflict.message(), CONSISTENCY_CONDITION_NOT_MET);
    assert!(conflict.metadata().get(ERROR_CODE_METADATA_KEY).is_some());
    assert_eq!(
        store.get_head(GetHeadRequest {}).await.unwrap().into_inner().sequence,
        1
    );

    // The same marker does not conflict for other tags, a later marker does not conflict at
    // all, and a condition without criteria never conflicts.
    append(
        &mut store,
        condition(0, &b),
        vec![tagged("e2", "n", 3, std::slice::from_ref(&b))],
    )
    .await
    .unwrap();
    append(
        &mut store,
        condition(1, &a),
        vec![tagged("e3", "n", 4, std::slice::from_ref(&a))],
    )
    .await
    .unwrap();
    let unconditional = Some(ConsistencyCondition {
        consistency_marker: 0,
        criterion: Vec::new(),
    });
    append(&mut store, unconditional, vec![tagged("e4", "n", 5, &[])])
        .await
        .unwrap();
    assert_eq!(
        store.get_head(GetHeadRequest {}).await.unwrap().into_inner().sequence,
        4
    );
}

#[tokio::test]
async fn an_append_without_events_is_answered_by_its_condition() {
    let fixture = Fixture::start().await;
    let mut store = DcbEventStoreClient::new(fixture.context("courses").await);
    let course = tag("course", "a");
    let event = tagged("e0", "created", 1, std::slice::from_ref(&course));
    append(&mut store, None, vec![event]).await.unwrap();
    let unchanged_since = |marker| {
        Some(ConsistencyCondition {
            consistency_marker: marker,
            criterion: vec![criterion(&[], std::slice::from_ref(&course))],
        })
    };

    let met = append(&mut store, unchanged_since(1), Vec::new()).await.unwrap();
    assert_eq!((met.transaction_size, met.consistency_marker), (0, 1));
    let refused = append(&mut store, unchanged_since(0), Vec::new()).await.unwrap_err();
    assert_eq!(refused.code(), Code::Cancelled);
    assert_eq!(refused.message(), CONSISTENCY_CONDITION_NOT_MET);
}

#[tokio::test]
async fn concurrent_conditional_appends_admit_exactly_one_writer_per_marker() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("courses").await;
    let seat = tag("seat", "1");

    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..24 {
        let mut store = DcbEventStoreClient::new(channel.clone());
        let seat = seat.clone();
        writers.spawn(async move {
            let condition = Some(ConsistencyCondition {
                consistency_marker: 0,
                criterion: vec![criterion(&[], std::slice::from_ref(&seat))],
            });
            append(
                &mut store,
                condition,
                vec![tagged(&format!("w{writer}"), "booked", 1, &[seat])],
            )
            .await
            .is_ok()
        });
    }
    let admitted = writers
        .join_all()
        .await
        .into_iter()
        .filter(|admitted| *admitted)
        .count();
    assert_eq!(admitted, 1);

    let mut store = DcbEventStoreClient::new(channel);
    assert_eq!(source(&mut store, 0, Vec::new()).await.1, 1);
}

/// Pages end by their size too, and every read goes on where the page before it ended.
#[tokio::test]
async fn large_events_between_small_ones_are_sourced_and_streamed_once_and_in_order() {
    const COUNT: usize = 40;
    let fixture = Fixture::start().await;
    let mut store = DcbEventStoreClient::new(fixture.context("courses").await);
    let course = tag("course", "a");
    let mut requests = Vec::new();
    for index in 0..COUNT {
        let mut event = tagged(&index.to_string(), "renamed", 1, std::slice::from_ref(&course));
        if index % 2 == 1 {
            event.event.as_mut().unwrap().payload = vec![7; 1024 * 1024];
        }
        requests.push(AppendEventsRequest {
            condition: None,
            event: vec![event],
        });
    }
    store.append(tokio_stream::iter(requests)).await.unwrap();
    let ids: Vec<String> = (0..COUNT).map(|index| index.to_string()).collect();
    let head = i64::try_from(COUNT).unwrap();

    for criteria in [Vec::new(), vec![criterion(&[], &[course])]] {
        // Twice: the second may find what the node kept of the first.
        for _ in 0..2 {
            assert_eq!(
                source(&mut store, 0, criteria.clone()).await,
                (ids.clone(), head),
                "{criteria:?}"
            );
        }
        let request = StreamEventsRequest {
            from_sequence: 0,
            criterion: criteria.clone(),
        };
        let mut store = store.clone();
        let streamed: Vec<String> = subscribe(async move { store.stream(request).await })
            .take(COUNT)
            .await
            .into_iter()
            .map(|reply| reply.event.unwrap().event.unwrap().identifier)
            .collect();
        assert_eq!(streamed, ids, "{criteria:?}");
    }
}

#[tokio::test]
async fn a_stream_delivers_every_matching_event_in_order_while_writers_append() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("courses").await;
    let mut store = DcbEventStoreClient::new(channel.clone());
    let wanted = tag("kind", "wanted");

    let mut all = subscribe({
        let mut store = store.clone();
        async move { store.stream(StreamEventsRequest::default()).await }
    });
    let filter = StreamEventsRequest {
        from_sequence: 0,
        criterion: vec![criterion(&[], std::slice::from_ref(&wanted))],
    };
    let mut filtered = subscribe(async move { store.stream(filter).await });
    all.assert_quiet().await;

    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..8 {
        let mut store = DcbEventStoreClient::new(channel.clone());
        let wanted = wanted.clone();
        writers.spawn(async move {
            for index in 0..25 {
                let tags = if index % 5 == 0 {
                    vec![wanted.clone()]
                } else {
                    Vec::new()
                };
                append(
                    &mut store,
                    None,
                    vec![tagged(&format!("w{writer}-{index}"), "n", 1, &tags)],
                )
                .await
                .unwrap();
            }
        });
    }

    let sequences: Vec<i64> = all
        .take(200)
        .await
        .iter()
        .map(|reply| reply.event.as_ref().unwrap().sequence)
        .collect();
    assert_eq!(sequences, (0..200).collect::<Vec<_>>());
    writers.join_all().await;

    let matching: Vec<i64> = filtered
        .take(40)
        .await
        .iter()
        .map(|reply| reply.event.as_ref().unwrap().sequence)
        .collect();
    assert!(matching.is_sorted());
    filtered.assert_quiet().await;
    all.assert_quiet().await;
}

#[tokio::test]
async fn tags_can_be_added_and_removed_after_the_fact() {
    let fixture = Fixture::start().await;
    let mut store = DcbEventStoreClient::new(fixture.context("courses").await);
    let (a, b) = (tag("k", "a"), tag("k", "b"));
    append(&mut store, None, vec![tagged("e0", "n", 1, std::slice::from_ref(&a))])
        .await
        .unwrap();

    let tags_of = async |store: &mut Store, sequence| {
        let mut tags = store
            .get_tags(GetTagsRequest { sequence })
            .await
            .unwrap()
            .into_inner()
            .tag;
        tags.sort_by(|left, right| left.value.cmp(&right.value));
        tags
    };
    assert_eq!(tags_of(&mut store, 0).await, std::slice::from_ref(&a));
    assert_eq!(
        tags_of(&mut store, 42).await,
        [] as [lamport_frontend::proto::grpc::event::dcb::Tag; 0]
    );

    store
        .add_tags(AddTagsRequest {
            sequence: 0,
            tag: vec![b.clone(), a.clone()],
        })
        .await
        .unwrap();
    assert_eq!(tags_of(&mut store, 0).await, [a.clone(), b.clone()]);
    let by_b = vec![criterion(&[], std::slice::from_ref(&b))];
    assert_eq!(source(&mut store, 0, by_b).await.0, ["e0"]);

    store
        .remove_tags(RemoveTagsRequest {
            sequence: 0,
            tag: vec![a.clone(), tag("missing", "tag")],
        })
        .await
        .unwrap();
    assert_eq!(tags_of(&mut store, 0).await, [b]);
    let by_a = vec![criterion(&[], std::slice::from_ref(&a))];
    assert_eq!(source(&mut store, 0, by_a).await.0, [] as [std::string::String; 0]);
}

#[tokio::test]
async fn sequence_at_finds_the_event_in_effect_at_a_time() {
    let fixture = Fixture::start().await;
    let mut store = DcbEventStoreClient::new(fixture.context("courses").await);
    let at = async |store: &mut Store, timestamp| {
        store
            .get_sequence_at(GetSequenceAtRequest { timestamp })
            .await
            .unwrap()
            .into_inner()
            .sequence
    };
    assert_eq!(at(&mut store, 500).await, 0);

    for (index, timestamp) in [1_000, 1_500, 2_000].into_iter().enumerate() {
        append(
            &mut store,
            None,
            vec![tagged(&format!("e{index}"), "n", timestamp, &[])],
        )
        .await
        .unwrap();
    }
    // An instant at or after the newest event is the head; before that, the last event at
    // or before the instant.
    for (timestamp, expected) in [(1, 0), (1_000, 0), (1_500, 1), (1_750, 1), (2_000, 3), (9_999, 3)] {
        assert_eq!(at(&mut store, timestamp).await, expected, "sequence at {timestamp}");
    }
}

fn snapshot(payload: &str) -> Snapshot {
    Snapshot {
        name: "state".to_owned(),
        version: "1".to_owned(),
        payload: payload.as_bytes().to_vec(),
        ..Snapshot::default()
    }
}

async fn add(snapshots: &mut Snapshots, key: &str, sequence: i64, prune: bool, payload: &str) {
    let request = AddSnapshotRequest {
        key: key.as_bytes().to_vec(),
        sequence,
        prune,
        snapshot: Some(snapshot(payload)),
    };
    snapshots.add(request).await.expect("snapshot is stored");
}

async fn sequences(snapshots: &mut Snapshots, key: &str, from: i64, to: i64) -> Vec<i64> {
    let request = ListSnapshotsRequest {
        key: key.as_bytes().to_vec(),
        from_sequence: from,
        to_sequence: to,
    };
    let listed = drain(&mut snapshots.list(request).await.expect("list opens").into_inner()).await;
    listed.iter().map(|listed| listed.sequence).collect()
}

#[tokio::test]
async fn keyed_snapshots_are_replaced_listed_pruned_and_deleted_by_sequence() {
    let fixture = Fixture::start().await;
    let mut snapshots = DcbSnapshotStoreClient::new(fixture.context("courses").await);
    let last = |key: &str| GetLastSnapshotRequest {
        key: key.as_bytes().to_vec(),
    };

    let missing = snapshots.get_last(last("k")).await.expect_err("nothing is stored yet");
    assert_eq!(missing.code(), Code::NotFound);
    assert_eq!(
        missing.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(),
        OTHER_ERROR_CODE
    );
    assert_eq!(
        missing.message(),
        "no snapshot under the key \"k\" in the context courses"
    );

    for sequence in [50, 25, 75, 100] {
        add(&mut snapshots, "k", sequence, false, "v1").await;
    }
    add(&mut snapshots, "k", 75, false, "v2").await;
    add(&mut snapshots, "other", 10, false, "x").await;

    let newest = snapshots.get_last(last("k")).await.unwrap().into_inner();
    assert_eq!(
        (newest.sequence, newest.snapshot.unwrap().payload),
        (100, b"v1".to_vec())
    );
    assert_eq!(sequences(&mut snapshots, "k", 0, i64::MAX).await, [100, 75, 50, 25]);
    assert_eq!(sequences(&mut snapshots, "k", 50, 100).await, [75, 50]);
    assert_eq!(sequences(&mut snapshots, "k", 60, 70).await, [] as [i64; 0]);
    assert_eq!(sequences(&mut snapshots, "unknown", 0, i64::MAX).await, [] as [i64; 0]);

    let replaced = ListSnapshotsRequest {
        key: b"k".to_vec(),
        from_sequence: 75,
        to_sequence: 76,
    };
    let listed = drain(&mut snapshots.list(replaced).await.unwrap().into_inner()).await;
    assert_eq!(listed[0].snapshot.as_ref().unwrap().payload, b"v2");

    let empty_range = ListSnapshotsRequest {
        key: b"k".to_vec(),
        from_sequence: 5,
        to_sequence: 5,
    };
    assert_eq!(
        snapshots
            .list(empty_range)
            .await
            .expect_err("an empty range is rejected")
            .code(),
        Code::Cancelled
    );

    snapshots
        .delete(DeleteSnapshotsRequest {
            key: b"k".to_vec(),
            to_sequence: 50,
        })
        .await
        .unwrap();
    assert_eq!(sequences(&mut snapshots, "k", 0, i64::MAX).await, [100, 75, 50]);

    add(&mut snapshots, "k", 90, true, "v3").await;
    assert_eq!(sequences(&mut snapshots, "k", 0, i64::MAX).await, [100, 90]);
    assert_eq!(sequences(&mut snapshots, "other", 0, i64::MAX).await, [10]);

    snapshots
        .delete(DeleteSnapshotsRequest {
            key: b"k".to_vec(),
            to_sequence: i64::MAX,
        })
        .await
        .unwrap();
    assert_eq!(
        snapshots
            .get_last(last("k"))
            .await
            .expect_err("everything was deleted")
            .code(),
        Code::NotFound
    );
}

#[tokio::test]
async fn snapshotted_sourcing_starts_after_the_newest_snapshot() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("courses").await;
    let mut store = DcbEventStoreClient::new(channel.clone());
    let mut snapshots = DcbSnapshotStoreClient::new(channel.clone());
    let mut snapshotted = SnapshottedDcbEventStoreClient::new(channel);
    for index in 0..4 {
        append(&mut store, None, vec![tagged(&format!("e{index}"), "n", 1, &[])])
            .await
            .unwrap();
    }

    let mut describe = async |key: &str| {
        let request = SnapshottedSourceRequest {
            snapshot_key: key.as_bytes().to_vec(),
            criterion: vec![criterion(&["n"], &[])],
        };
        let replies = drain(&mut snapshotted.source(request).await.unwrap().into_inner()).await;
        replies
            .into_iter()
            .map(|reply| match reply.result.unwrap() {
                Snapshotted::Snapshot(snapshot) => format!("snapshot:{}", String::from_utf8_lossy(&snapshot.payload)),
                Snapshotted::Event(event) => format!("event:{}", event.sequence),
                Snapshotted::ConsistencyMarker(marker) => format!("marker:{marker}"),
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        describe("state").await,
        ["event:0", "event:1", "event:2", "event:3", "marker:4"]
    );

    add(&mut snapshots, "state", 1, false, "at-1").await;
    assert_eq!(
        describe("state").await,
        ["snapshot:at-1", "event:2", "event:3", "marker:4"]
    );
    assert_eq!(
        next(
            &mut store
                .stream(StreamEventsRequest {
                    from_sequence: 3,
                    criterion: Vec::new()
                })
                .await
                .unwrap()
                .into_inner()
        )
        .await
        .event
        .unwrap()
        .sequence,
        3
    );
}

#[tokio::test]
async fn an_append_the_client_cancels_writes_nothing_however_soon_it_cancels() {
    let fixture = Fixture::start().await;
    let mut store = DcbEventStoreClient::new(fixture.context("cancelled").await);

    for delay in [0, 0, 0, 1, 2, 5, 10, 25, 50, 100] {
        let request = AppendEventsRequest {
            condition: None,
            event: vec![tagged(
                &format!("cancelled-after-{delay}ms"),
                "Cancelled",
                1,
                &[tag("delay", &delay.to_string())],
            )],
        };
        let (requests, outbound) = tokio::sync::mpsc::channel(1);
        requests.send(request).await.expect("the request is queued");
        let call = tokio::spawn({
            let mut store = store.clone();
            async move {
                store
                    .append(tokio_stream::wrappers::ReceiverStream::new(outbound))
                    .await
            }
        });
        tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
        call.abort();
        let _cancelled = call.await;
        drop(requests);
    }
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    assert_eq!(
        store.get_head(GetHeadRequest {}).await.unwrap().into_inner().sequence,
        0,
        "no cancelled append was written"
    );
}

//! The scenarios of the connector's `DcbEndToEndTest`, one to one.
//!
//! Each test names the connector scenario it stands for. The connector drives the server
//! through its client API; these tests make the same calls directly.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use lamport_frontend::proto::compat::CONSISTENCY_CONDITION_NOT_MET;
use lamport_frontend::proto::grpc::event::dcb::dcb_event_scheduler_client::DcbEventSchedulerClient;
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::dcb_snapshot_store_client::DcbSnapshotStoreClient;
use lamport_frontend::proto::grpc::event::dcb::snapshotted_dcb_event_store_client::SnapshottedDcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::snapshotted_source_events_response::Result as Snapshotted;
use lamport_frontend::proto::grpc::event::dcb::source_events_response::Result as Sourced;
use lamport_frontend::proto::grpc::event::dcb::{
    AddSnapshotRequest, AddTagsRequest, AppendEventsRequest, AppendEventsResponse, ConsistencyCondition, Criterion,
    Event, GetHeadRequest, GetSequenceAtRequest, GetTagsRequest, GetTailRequest, RemoveTagsRequest,
    ScheduleEventRequest, SequencedEvent, Snapshot, SnapshottedSourceRequest, SourceEventsRequest,
    SourceEventsResponse, StreamEventsRequest, Tag, TaggedEvent, TagsAndNamesCriterion,
};
use lamport_tests::{ContextChannel, Target, subscribe};
use tokio_stream::StreamExt as _;
use tonic::{Code, Status};
use uuid::Uuid;

type Store = DcbEventStoreClient<ContextChannel>;

fn a_string() -> String {
    Uuid::new_v4().to_string()
}

fn a_tag() -> Tag {
    Tag {
        key: a_string().into_bytes(),
        value: a_string().into_bytes(),
    }
}

fn now() -> i64 {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("the clock is past the epoch");
    i64::try_from(elapsed.as_millis()).expect("the time fits")
}

fn an_event(id: &str, name: &str) -> Event {
    Event {
        identifier: id.to_owned(),
        name: name.to_owned(),
        payload: Vec::new(),
        timestamp: now(),
        version: "0.0.1".to_owned(),
        ..Event::default()
    }
}

fn tagged(event: Event, tags: &[Tag]) -> TaggedEvent {
    TaggedEvent {
        event: Some(event),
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

async fn head(store: &mut Store) -> i64 {
    store
        .get_head(GetHeadRequest {})
        .await
        .expect("the head is read")
        .into_inner()
        .sequence
}

async fn append(
    store: &mut Store,
    condition: Option<ConsistencyCondition>,
    event: TaggedEvent,
) -> Result<AppendEventsResponse, Status> {
    let request = AppendEventsRequest {
        condition,
        event: vec![event],
    };
    store
        .append(tokio_stream::iter(vec![request]))
        .await
        .map(tonic::Response::into_inner)
}

/// Sources to the end and returns the events and the consistency marker that ends the reply.
async fn source(store: &mut Store, request: SourceEventsRequest) -> (Vec<SequencedEvent>, i64) {
    let replies: Vec<SourceEventsResponse> = subscribe({
        let mut store = store.clone();
        async move { store.source(request).await }
    })
    .drain()
    .await;
    let mut events = Vec::new();
    let mut marker = None;
    for reply in replies {
        match reply.result.expect("a reply carries a result") {
            Sourced::Event(event) => {
                assert!(marker.is_none(), "the marker is the last reply");
                events.push(event);
            }
            Sourced::ConsistencyMarker(value) => marker = Some(value),
        }
    }
    (events, marker.expect("a source call ends with a marker"))
}

fn source_from(from: i64) -> SourceEventsRequest {
    SourceEventsRequest {
        from_sequence: from,
        criterion: Vec::new(),
    }
}

/// Appends `count` events from 16 writers at once, each tagged by `tags_of(index)`.
async fn append_concurrently(store: &Store, count: usize, tags_of: impl Fn(usize) -> Vec<Tag>) {
    let work: Vec<TaggedEvent> = (0..count)
        .map(|index| tagged(an_event(&a_string(), "event-to-be-streamed"), &tags_of(index)))
        .collect();
    let work = Arc::new(tokio::sync::Mutex::new(work));
    let mut writers = tokio::task::JoinSet::new();
    for _ in 0..16 {
        let (mut store, work) = (store.clone(), Arc::clone(&work));
        writers.spawn(async move {
            loop {
                let Some(event) = work.lock().await.pop() else { return };
                append(&mut store, None, event).await.expect("the append succeeds");
            }
        });
    }
    while let Some(writer) = writers.join_next().await {
        writer.expect("a writer does not panic");
    }
}

/// Opens a stream from `from` with `criteria` and returns the sequences of its first `count` events.
async fn streamed_sequences(store: &Store, from: i64, criteria: Vec<Criterion>, count: usize) -> Vec<i64> {
    let mut store = store.clone();
    let request = StreamEventsRequest {
        from_sequence: from,
        criterion: criteria,
    };
    subscribe(async move { store.stream(request).await })
        .take(count)
        .await
        .into_iter()
        .map(|reply| reply.event.expect("a stream reply carries an event").sequence)
        .collect()
}

fn range(from: i64, count: usize) -> Vec<i64> {
    (from..from + i64::try_from(count).expect("count fits")).collect()
}

/// Connector scenario: `DcbEndToEndTest#streamWhileAppendingWithASingleTagCriterion`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stream_while_appending_with_a_single_tag_criterion() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let head = head(&mut store).await;
    let tag = a_tag();
    let num = 1_000;

    let appending = tokio::spawn({
        let (store, tag) = (store.clone(), tag.clone());
        async move { append_concurrently(&store, num, |_| vec![tag.clone()]).await }
    });
    let sequences = streamed_sequences(&store, head, vec![criterion(&[], &[tag])], num).await;

    assert_eq!(sequences, range(head, num));
    appending.await.expect("the appends finish");
}

/// Connector scenario: `DcbEndToEndTest#streamWhileAppendingWithTwoCriterionsWithTwoTags`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stream_while_appending_with_two_criterions_with_two_tags() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let head = head(&mut store).await;
    let (first, second) = ([a_tag(), a_tag()], [a_tag(), a_tag()]);
    let num = 1_000;

    let appending = tokio::spawn({
        let (store, first, second) = (store.clone(), first.clone(), second.clone());
        async move {
            let tags_of = |index: usize| {
                if index.is_multiple_of(2) {
                    first.to_vec()
                } else {
                    second.to_vec()
                }
            };
            append_concurrently(&store, num, tags_of).await;
        }
    });
    let criteria = vec![criterion(&[], &first), criterion(&[], &second)];
    let sequences = streamed_sequences(&store, head, criteria, num).await;

    assert_eq!(sequences, range(head, num));
    appending.await.expect("the appends finish");
}

/// Connector scenario: `DcbEndToEndTest#streamWhileAppendingWithNoCriteria`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stream_while_appending_with_no_criteria() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let head = head(&mut store).await;
    let tag = a_tag();
    let num = 1_000;

    let appending = tokio::spawn({
        let store = store.clone();
        async move { append_concurrently(&store, num, |_| vec![tag.clone()]).await }
    });
    let sequences = streamed_sequences(&store, head, Vec::new(), num).await;

    assert_eq!(sequences, range(head, num));
    appending.await.expect("the appends finish");
}

/// Connector scenario: `DcbEndToEndTest#streamBeforeAppends`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stream_before_appends() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let head = head(&mut store).await;
    let tag = a_tag();
    let num = 1_000;

    let streaming = tokio::spawn({
        let store = store.clone();
        async move { streamed_sequences(&store, head, Vec::new(), num).await }
    });
    // The stream is open, and silent, before the first event exists.
    tokio::time::sleep(Duration::from_millis(200)).await;
    append_concurrently(&store, num, |_| vec![tag.clone()]).await;

    assert_eq!(streaming.await.expect("the stream delivers"), range(head, num));
}

/// Connector scenario: `DcbEndToEndTest#streamAfterAppends`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stream_after_appends() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let head = head(&mut store).await;
    let tag = a_tag();
    let num = 1_000;

    append_concurrently(&store, num, |_| vec![tag.clone()]).await;
    let sequences = streamed_sequences(&store, head, Vec::new(), num).await;

    assert_eq!(sequences, range(head, num));
}

/// Connector scenario: `DcbEndToEndTest#source`.
#[tokio::test]
async fn source_selects_by_tag_and_name() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let head = head(&mut store).await;
    let tag = a_tag();
    let name = a_string();
    let mut events = Vec::new();
    for index in 0..6_u32 {
        let tags = if index.is_multiple_of(2) {
            vec![tag.clone()]
        } else {
            Vec::new()
        };
        let event = an_event(&a_string(), &name);
        events.push(event.clone());
        append(&mut store, None, tagged(event, &tags)).await.unwrap();
    }

    let request = SourceEventsRequest {
        from_sequence: 0,
        criterion: vec![criterion(&[&name], &[tag])],
    };
    let (sourced, marker) = source(&mut store, request).await;

    let expected: Vec<SequencedEvent> = [0, 2, 4]
        .into_iter()
        .map(|index: usize| SequencedEvent {
            sequence: head + i64::try_from(index).unwrap(),
            event: Some(events[index].clone()),
        })
        .collect();
    assert_eq!(sourced, expected);
    assert_eq!(marker, head + 6);
}

/// Connector scenario: `DcbEndToEndTest#sourceAnEmptyEventStore`.
#[tokio::test]
async fn source_an_empty_event_store() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let head = head(&mut store).await;

    let request = SourceEventsRequest {
        from_sequence: 0,
        criterion: vec![criterion(&[&a_string()], &[a_tag()])],
    };

    assert_eq!(source(&mut store, request).await, (Vec::new(), head));
}

/// Connector scenario: `DcbEndToEndTest#sourceSingleTagAndEventName`.
#[tokio::test]
async fn source_single_tag_and_event_name() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let name = a_string();
    let tag = a_tag();
    let head = head(&mut store).await;
    let event = an_event(&a_string(), &name);
    append(&mut store, None, tagged(event.clone(), std::slice::from_ref(&tag)))
        .await
        .unwrap();

    let request = SourceEventsRequest {
        from_sequence: 0,
        criterion: vec![criterion(&[&name], &[tag])],
    };
    let (sourced, marker) = source(&mut store, request).await;

    assert_eq!(
        sourced,
        [SequencedEvent {
            sequence: head,
            event: Some(event)
        }]
    );
    assert_eq!(marker, head + 1);
}

/// Sources with a snapshot key and returns the snapshot, the events, and the marker.
async fn snapshotted_source(
    target: &Target,
    request: SnapshottedSourceRequest,
) -> (Option<Snapshot>, Vec<SequencedEvent>, i64) {
    let mut store = SnapshottedDcbEventStoreClient::new(target.channel().await);
    let replies = subscribe(async move { store.source(request).await }).drain().await;
    let (mut snapshot, mut events, mut marker) = (None, Vec::new(), None);
    for reply in replies {
        match reply.result.expect("a reply carries a result") {
            Snapshotted::Snapshot(found) => {
                assert!(events.is_empty(), "the snapshot comes before the events");
                snapshot = Some(found);
            }
            Snapshotted::Event(event) => events.push(event),
            Snapshotted::ConsistencyMarker(value) => marker = Some(value),
        }
    }
    (snapshot, events, marker.expect("a source call ends with a marker"))
}

/// Connector scenario: `DcbEndToEndTest#sourceWithSnapshotWhenNoneStored`.
#[tokio::test]
async fn source_with_snapshot_when_none_stored() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let tag = a_tag();
    let name = a_string();
    let head = head(&mut store).await;
    let event = an_event(&a_string(), &name);
    append(&mut store, None, tagged(event.clone(), std::slice::from_ref(&tag)))
        .await
        .unwrap();

    let request = SnapshottedSourceRequest {
        snapshot_key: a_string().into_bytes(),
        criterion: vec![criterion(&[&name], &[tag])],
    };
    let (snapshot, events, marker) = snapshotted_source(&target, request).await;

    assert_eq!(snapshot, None);
    assert_eq!(
        events,
        [SequencedEvent {
            sequence: head,
            event: Some(event)
        }]
    );
    assert_eq!(marker, head + 1);
}

/// Connector scenario: `DcbEndToEndTest#sourceWithSnapshotWhenPresent`.
#[tokio::test]
async fn source_with_snapshot_when_present() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let tag = a_tag();
    let name = a_string();
    let key = a_string().into_bytes();
    let head = head(&mut store).await;
    let before = tagged(an_event(&a_string(), &name), std::slice::from_ref(&tag));
    let snapshot_sequence = append(&mut store, None, before)
        .await
        .unwrap()
        .sequence_of_the_first_event;
    let snapshot = Snapshot {
        name: "snapshot-name".to_owned(),
        version: "0.0.1".to_owned(),
        payload: b"snapshot-payload".to_vec(),
        timestamp: now(),
        ..Snapshot::default()
    };
    DcbSnapshotStoreClient::new(target.channel().await)
        .add(AddSnapshotRequest {
            key: key.clone(),
            sequence: snapshot_sequence,
            prune: false,
            snapshot: Some(snapshot.clone()),
        })
        .await
        .unwrap();
    let after = an_event(&a_string(), &name);
    append(&mut store, None, tagged(after.clone(), std::slice::from_ref(&tag)))
        .await
        .unwrap();

    let request = SnapshottedSourceRequest {
        snapshot_key: key,
        criterion: vec![criterion(&[&name], &[tag])],
    };
    let (found, events, marker) = snapshotted_source(&target, request).await;

    assert_eq!(found, Some(snapshot));
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event, Some(after));
    assert!(events[0].sequence > snapshot_sequence);
    assert_eq!(marker, head + 2);
}

/// Connector scenario: `DcbEndToEndTest#noConditionAppend`.
#[tokio::test]
async fn no_condition_append() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let head = head(&mut store).await;
    let name = a_string();
    let event = an_event(&a_string(), &name);
    append(&mut store, None, tagged(event.clone(), &[])).await.unwrap();

    let request = SourceEventsRequest {
        from_sequence: 0,
        criterion: vec![criterion(&[&name], &[])],
    };
    let (sourced, marker) = source(&mut store, request).await;

    assert_eq!(sourced.len(), 1);
    assert_eq!(sourced[0].event, Some(event));
    assert_eq!(marker, head + 1);
}

async fn tags_of(store: &mut Store, sequence: i64) -> Vec<Tag> {
    store
        .get_tags(GetTagsRequest { sequence })
        .await
        .expect("the tags are read")
        .into_inner()
        .tag
}

async fn append_named(store: &mut Store, tags: &[Tag]) -> i64 {
    append(store, None, tagged(an_event(&a_string(), "myName"), tags))
        .await
        .unwrap()
        .sequence_of_the_first_event
}

/// Connector scenario: `DcbEndToEndTest#tagsFor`.
#[tokio::test]
async fn tags_for() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let tag = a_tag();

    let sequence = append_named(&mut store, std::slice::from_ref(&tag)).await;

    assert_eq!(tags_of(&mut store, sequence).await, [tag]);
}

/// Connector scenario: `DcbEndToEndTest#addTags`.
#[tokio::test]
async fn add_tags() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let initial = a_tag();
    let sequence = append_named(&mut store, std::slice::from_ref(&initial)).await;
    assert_eq!(tags_of(&mut store, sequence).await, std::slice::from_ref(&initial));

    let added = a_tag();
    store
        .add_tags(AddTagsRequest {
            sequence,
            tag: vec![added.clone()],
        })
        .await
        .unwrap();

    let tags = tags_of(&mut store, sequence).await;
    assert_eq!(tags.len(), 2);
    assert!(tags.contains(&initial) && tags.contains(&added), "{tags:?}");
}

/// Connector scenario: `DcbEndToEndTest#removeTags`.
#[tokio::test]
async fn remove_tags() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let (first, second) = (a_tag(), a_tag());
    let sequence = append_named(&mut store, &[first.clone(), second.clone()]).await;
    let tags = tags_of(&mut store, sequence).await;
    assert_eq!(tags.len(), 2);
    assert!(tags.contains(&first) && tags.contains(&second), "{tags:?}");

    store
        .remove_tags(RemoveTagsRequest {
            sequence,
            tag: vec![first],
        })
        .await
        .unwrap();

    assert_eq!(tags_of(&mut store, sequence).await, [second]);
}

/// Connector scenario: `DcbEndToEndTest#addExistingTag`.
#[tokio::test]
async fn add_existing_tag() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let existing = a_tag();
    let sequence = append_named(&mut store, std::slice::from_ref(&existing)).await;
    assert_eq!(tags_of(&mut store, sequence).await, std::slice::from_ref(&existing));

    store
        .add_tags(AddTagsRequest {
            sequence,
            tag: vec![existing.clone()],
        })
        .await
        .unwrap();

    assert_eq!(tags_of(&mut store, sequence).await, [existing]);
}

/// Connector scenario: `DcbEndToEndTest#removeNonExistingTag`.
#[tokio::test]
async fn remove_non_existing_tag() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let existing = a_tag();
    let sequence = append_named(&mut store, std::slice::from_ref(&existing)).await;
    assert_eq!(tags_of(&mut store, sequence).await, std::slice::from_ref(&existing));

    store
        .remove_tags(RemoveTagsRequest {
            sequence,
            tag: vec![a_tag()],
        })
        .await
        .unwrap();

    assert_eq!(tags_of(&mut store, sequence).await, [existing]);
}

/// Connector scenario: `DcbEndToEndTest#head`.
#[tokio::test]
async fn head_of_an_empty_store_is_zero() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);

    assert_eq!(head(&mut store).await, 0);
}

/// Connector scenario: `DcbEndToEndTest#tail`.
#[tokio::test]
async fn tail_of_an_empty_store_is_zero() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);

    let tail = store.get_tail(GetTailRequest {}).await.unwrap().into_inner();

    assert_eq!(tail.sequence, 0);
}

fn condition(marker: i64, criteria: Vec<Criterion>) -> ConsistencyCondition {
    ConsistencyCondition {
        consistency_marker: marker,
        criterion: criteria,
    }
}

/// Connector scenario: `DcbEndToEndTest#twoNonClashingAppends`.
#[tokio::test]
async fn two_non_clashing_appends() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let head = head(&mut store).await;
    let (first_tag, second_tag) = (a_tag(), a_tag());
    let first = an_event(&a_string(), &a_string());
    let second = an_event(&a_string(), &a_string());

    let first_reply = append(
        &mut store,
        Some(condition(0, vec![criterion(&[], std::slice::from_ref(&first_tag))])),
        tagged(first.clone(), std::slice::from_ref(&first_tag)),
    )
    .await
    .unwrap();
    let second_reply = append(
        &mut store,
        Some(condition(0, vec![criterion(&[], std::slice::from_ref(&second_tag))])),
        tagged(second.clone(), std::slice::from_ref(&second_tag)),
    )
    .await
    .unwrap();

    assert_eq!(
        first_reply,
        AppendEventsResponse {
            sequence_of_the_first_event: head,
            transaction_size: 1,
            consistency_marker: head + 1
        }
    );
    assert_eq!(
        second_reply,
        AppendEventsResponse {
            sequence_of_the_first_event: head + 1,
            transaction_size: 1,
            consistency_marker: head + 2
        }
    );
    let (sourced, marker) = source(&mut store, source_from(head)).await;
    let events: Vec<Option<Event>> = sourced.into_iter().map(|sequenced| sequenced.event).collect();
    assert_eq!(events, [Some(first), Some(second)]);
    assert_eq!(marker, head + 2);
}

/// Connector scenario: `DcbEndToEndTest#twoClashingAppendsWithTheSameCondition`.
#[tokio::test]
async fn two_clashing_appends_with_the_same_condition() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let head = head(&mut store).await;
    let tag = a_tag();
    let event = tagged(an_event(&a_string(), &a_string()), std::slice::from_ref(&tag));
    let same = || Some(condition(head, vec![criterion(&[], std::slice::from_ref(&tag))]));

    append(&mut store, same(), event.clone()).await.unwrap();
    let clash = append(&mut store, same(), event)
        .await
        .expect_err("the first append is at or after the marker");

    // The connector reports this as "CANCELLED: " followed by the message.
    assert_eq!(clash.code(), Code::Cancelled);
    assert_eq!(clash.message(), CONSISTENCY_CONDITION_NOT_MET);
}

/// Connector scenario: `DcbEndToEndTest#concurrentAppends`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_appends() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let head = head(&mut store).await;
    let tag = a_tag();
    let name = a_string();
    let work: Vec<(String, i64)> = (0..1_000).map(|index| (a_string(), head + index % 100)).collect();
    let work = Arc::new(tokio::sync::Mutex::new(work));

    let mut writers = tokio::task::JoinSet::new();
    for _ in 0..16 {
        let (mut store, work, tag, name) = (store.clone(), Arc::clone(&work), tag.clone(), name.clone());
        writers.spawn(async move {
            let mut succeeded = Vec::new();
            loop {
                let Some((id, marker)) = work.lock().await.pop() else {
                    return succeeded;
                };
                let event = tagged(an_event(&id, &name), std::slice::from_ref(&tag));
                let unchanged = condition(marker, vec![criterion(&[&name], std::slice::from_ref(&tag))]);
                if append(&mut store, Some(unchanged), event).await.is_ok() {
                    succeeded.push(id);
                }
            }
        });
    }
    let mut succeeded = BTreeSet::new();
    while let Some(writer) = writers.join_next().await {
        succeeded.extend(writer.expect("a writer does not panic"));
    }

    let (sourced, _marker) = source(&mut store, source_from(head)).await;
    let received: BTreeSet<String> = sourced
        .into_iter()
        .map(|sequenced| sequenced.event.expect("an event").identifier)
        .collect();
    assert_eq!(received, succeeded);
    assert!(!received.is_empty(), "the first append at each marker succeeds");
}

/// Connector scenario: `DcbEndToEndTest#transactionRollback`.
///
/// The connector's rollback cancels the append call before completing it.
#[tokio::test]
async fn transaction_rollback() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let head = head(&mut store).await;
    let request = AppendEventsRequest {
        condition: None,
        event: vec![tagged(an_event(&a_string(), &a_string()), &[])],
    };

    let call = tokio::spawn({
        let mut store = store.clone();
        async move {
            let unfinished = tokio_stream::iter(vec![request]).chain(tokio_stream::pending());
            store.append(unfinished).await
        }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    call.abort();
    let _cancelled = call.await;

    assert_eq!(source(&mut store, source_from(head)).await, (Vec::new(), head));
}

/// Connector scenario: `DcbEndToEndTest#sourceAtTheHead`.
#[tokio::test]
async fn source_at_the_head() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let head = head(&mut store).await;

    assert_eq!(source(&mut store, source_from(head)).await, (Vec::new(), head));
}

/// Connector scenario: `DcbEndToEndTest#streamAtTheHead`.
#[tokio::test]
async fn stream_at_the_head() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let head = head(&mut store).await;
    let request = StreamEventsRequest {
        from_sequence: head,
        criterion: Vec::new(),
    };

    let mut stream = subscribe(async move { store.stream(request).await });

    assert_eq!(stream.next_within(Duration::from_secs(5)).await, None);
}

async fn sequence_at(store: &mut Store, timestamp: i64) -> i64 {
    store
        .get_sequence_at(GetSequenceAtRequest { timestamp })
        .await
        .expect("the sequence is found")
        .into_inner()
        .sequence
}

/// Appends three events half a second apart in event time and returns their timestamps and sequences.
async fn three_events(store: &mut Store) -> (Vec<i64>, Vec<i64>) {
    let (mut timestamps, mut sequences) = (Vec::new(), Vec::new());
    for index in 0..3 {
        let timestamp = now() + index * 500;
        let event = Event {
            timestamp,
            ..an_event(&a_string(), &format!("event-{index}"))
        };
        timestamps.push(timestamp);
        sequences.push(
            append(store, None, tagged(event, &[]))
                .await
                .unwrap()
                .sequence_of_the_first_event,
        );
    }
    (timestamps, sequences)
}

/// Connector scenario: `DcbEndToEndTest#getSequenceAtEmptyStore`.
#[tokio::test]
async fn get_sequence_at_empty_store() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);

    assert_eq!(sequence_at(&mut store, now()).await, 0);
}

/// Connector scenario: `DcbEndToEndTest#getSequenceAtBeforeAllEvents`.
#[tokio::test]
async fn get_sequence_at_before_all_events() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let tail = store.get_tail(GetTailRequest {}).await.unwrap().into_inner().sequence;
    let (timestamps, _sequences) = three_events(&mut store).await;

    assert_eq!(sequence_at(&mut store, timestamps[0] - 100_000_000).await, tail);
}

/// Connector scenario: `DcbEndToEndTest#getSequenceAtAfterAllEvents`.
#[tokio::test]
async fn get_sequence_at_after_all_events() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let (timestamps, _sequences) = three_events(&mut store).await;
    let head = head(&mut store).await;

    assert_eq!(sequence_at(&mut store, timestamps[2] + 1000).await, head);
}

/// Connector scenario: `DcbEndToEndTest#getSequenceAtExactMatch`.
#[tokio::test]
async fn get_sequence_at_exact_match() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let (timestamps, sequences) = three_events(&mut store).await;

    assert_eq!(sequence_at(&mut store, timestamps[1]).await, sequences[1]);
}

/// Connector scenario: `DcbEndToEndTest#getSequenceAtBetweenEvents`.
#[tokio::test]
async fn get_sequence_at_between_events() {
    let target = Target::start().await;
    let mut store = DcbEventStoreClient::new(target.channel().await);
    let (timestamps, sequences) = three_events(&mut store).await;

    assert_eq!(sequence_at(&mut store, timestamps[1] + 250).await, sequences[1]);
}

/// Asserts that Lamport offers no event scheduling: the scheduler service is not there.
///
/// The connector's scheduling scenarios are disabled in the connector itself, and Lamport
/// does not schedule events at all, so the four of them come down to this.
async fn assert_scheduling_is_not_offered() {
    let target = Target::start().await;
    if !target.in_process() {
        // Another server may schedule events; that is not what Lamport replicates.
        return;
    }
    let mut scheduler = DcbEventSchedulerClient::new(target.channel().await);

    let refused = scheduler
        .schedule_event(ScheduleEventRequest {
            instant: now() + 5_000,
            event: Some(an_event(&a_string(), "scheduledEvent")),
        })
        .await
        .expect_err("Lamport does not schedule events");

    assert_eq!(refused.code(), Code::Unimplemented);
}

/// Connector scenario: `DcbEndToEndTest#scheduleEvent` (disabled in the connector).
#[tokio::test]
async fn schedule_event_is_not_offered() {
    assert_scheduling_is_not_offered().await;
}

/// Connector scenario: `DcbEndToEndTest#cancelScheduledEvent` (disabled in the connector).
#[tokio::test]
async fn cancel_scheduled_event_is_not_offered() {
    assert_scheduling_is_not_offered().await;
}

/// Connector scenario: `DcbEndToEndTest#rescheduleEvent` (disabled in the connector).
#[tokio::test]
async fn reschedule_event_is_not_offered() {
    assert_scheduling_is_not_offered().await;
}

/// Connector scenario: `DcbEndToEndTest#rescheduleAndReplaceEvent` (disabled in the connector).
#[tokio::test]
async fn reschedule_and_replace_event_is_not_offered() {
    assert_scheduling_is_not_offered().await;
}

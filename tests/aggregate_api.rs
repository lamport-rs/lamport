//! The aggregate API on a DCB context: what a client of `EventStore` observes beyond the
//! connector's scenarios.
//!
//! Every context is a DCB context, and the aggregate API is a view on its tagged events. An
//! aggregate event carries the tags `<type>=<id>` and `AGGREGATE_ID=<id>`, its sequence
//! number is its global sequence, and appending it is conditional on that tag.

use std::collections::HashMap;

use lamport_frontend::proto::compat::{
    AGGREGATE_ID_TAG_KEY, CONSISTENCY_CONDITION_NOT_MET, ERROR_CODE_METADATA_KEY, NOT_SUPPORTED_IN_DCB,
    OTHER_ERROR_CODE,
};
use lamport_frontend::proto::grpc::event::dcb;
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::dcb_snapshot_store_client::DcbSnapshotStoreClient;
use lamport_frontend::proto::grpc::event::dcb::source_events_response::Result as Sourced;
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::query_events_response::Data;
use lamport_frontend::proto::grpc::event::query_value::Data as Value;
use lamport_frontend::proto::grpc::event::{
    Event, EventWithToken, GetAggregateEventsRequest, GetAggregateSnapshotsRequest, GetEventsRequest,
    GetFirstTokenRequest, GetLastTokenRequest, GetTokenAtRequest, QueryEventsRequest, QueryEventsResponse,
    ReadHighestSequenceNrRequest,
};
use lamport_frontend::proto::grpc::meta_data_value::Data as MetaData;
use lamport_frontend::proto::grpc::{MetaDataValue, SerializedObject};
use lamport_tests::{ContextChannel, Fixture, Subscription, domain_event, event, payload, subscribe};
use tokio_stream::StreamExt as _;
use tonic::{Code, Status};

type Store = EventStoreClient<ContextChannel>;

async fn append(store: &mut Store, events: Vec<Event>) -> Result<Option<i64>, Status> {
    store
        .append_event(tokio_stream::iter(events))
        .await
        .map(|confirmation| {
            let confirmation = confirmation.into_inner();
            assert!(confirmation.success);
            confirmation.consistency_marker.map(|marker| marker.token)
        })
}

/// Opens an event stream from `token` with `permits` permits.
fn open(store: &Store, token: i64, permits: i64) -> Subscription<EventWithToken> {
    let mut store = store.clone();
    let request = GetEventsRequest {
        tracking_token: token,
        number_of_permits: permits,
        ..GetEventsRequest::default()
    };
    subscribe(async move {
        store
            .list_events(tokio_stream::iter(vec![request]).chain(tokio_stream::pending()))
            .await
    })
}

async fn aggregate_events(store: &Store, request: GetAggregateEventsRequest) -> Vec<Event> {
    let mut store = store.clone();
    subscribe(async move { store.list_aggregate_events(request).await })
        .drain()
        .await
}

fn of(aggregate: &str) -> GetAggregateEventsRequest {
    GetAggregateEventsRequest {
        aggregate_id: aggregate.to_owned(),
        ..GetAggregateEventsRequest::default()
    }
}

fn payloads(events: &[Event]) -> Vec<String> {
    events.iter().map(payload).collect()
}

fn value(data: MetaData) -> MetaDataValue {
    MetaDataValue { data: Some(data) }
}

#[tokio::test]
async fn an_aggregate_event_is_a_tagged_event_and_reads_back_as_it_was_appended() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut store = EventStoreClient::new(channel.clone());
    let mut tagged = DcbEventStoreClient::new(channel);
    let appended = Event {
        meta_data: HashMap::from([
            ("text".to_owned(), value(MetaData::TextValue("t".to_owned()))),
            ("number".to_owned(), value(MetaData::NumberValue(42))),
            ("flag".to_owned(), value(MetaData::BooleanValue(true))),
            ("ratio".to_owned(), value(MetaData::DoubleValue(1.5))),
            (
                "blob".to_owned(),
                value(MetaData::BytesValue(SerializedObject {
                    r#type: "bin".to_owned(),
                    revision: "r".to_owned(),
                    data: vec![1, 2, 3],
                })),
            ),
        ]),
        ..domain_event("placed", "order-1", 0)
    };

    let marker = append(&mut store, vec![event("loose", 1), appended.clone()])
        .await
        .unwrap();
    assert_eq!(marker, Some(2), "the reply carries the head after the append");
    assert_eq!(append(&mut store, Vec::new()).await.unwrap(), None);

    // Through the aggregate API the event is what was appended, numbered by its sequence.
    let read = aggregate_events(&store, of("order-1")).await;
    assert_eq!(
        read,
        [Event {
            aggregate_sequence_number: 1,
            ..appended.clone()
        }]
    );

    // Through the tagged API it is a tagged event with text metadata.
    let tags = tagged
        .get_tags(dcb::GetTagsRequest { sequence: 1 })
        .await
        .unwrap()
        .into_inner()
        .tag;
    let readable: Vec<(String, String)> = tags
        .iter()
        .map(|tag| {
            (
                String::from_utf8_lossy(&tag.key).into_owned(),
                String::from_utf8_lossy(&tag.value).into_owned(),
            )
        })
        .collect();
    assert!(
        readable.contains(&("Aggregate".to_owned(), "order-1".to_owned())),
        "{readable:?}"
    );
    assert!(
        readable.contains(&(AGGREGATE_ID_TAG_KEY.to_owned(), "order-1".to_owned())),
        "{readable:?}"
    );
    assert_eq!(
        tagged
            .get_tags(dcb::GetTagsRequest { sequence: 0 })
            .await
            .unwrap()
            .into_inner()
            .tag,
        []
    );
    let sourced = subscribe(async move {
        tagged
            .source(dcb::SourceEventsRequest {
                from_sequence: 1,
                criterion: Vec::new(),
            })
            .await
    })
    .drain()
    .await;
    let Some(Sourced::Event(first)) = sourced[0].result.clone() else {
        panic!("expected an event, got {:?}", sourced[0]);
    };
    let body = first.event.unwrap();
    assert_eq!((body.identifier.as_str(), body.name.as_str()), ("id-placed", "string"));
    assert_eq!(body.payload, b"placed");
    let expected: HashMap<String, String> = [
        ("text", "t"),
        ("number", "42"),
        ("flag", "true"),
        ("ratio", "1.5"),
        ("blob", "CgNiaW4SAXIaAwECAw=="),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_owned(), value.to_owned()))
    .collect();
    assert_eq!(body.metadata, expected, "the types of the values are not shown");
}

#[tokio::test]
async fn a_tagged_event_reads_through_the_aggregate_api_by_its_tags() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let store = EventStoreClient::new(channel.clone());
    let mut tagged = DcbEventStoreClient::new(channel);
    let tag = |key: &str, value: &str| dcb::Tag {
        key: key.as_bytes().to_vec(),
        value: value.as_bytes().to_vec(),
    };
    let with = |id: &str, tags: Vec<dcb::Tag>| dcb::TaggedEvent {
        event: Some(dcb::Event {
            identifier: id.to_owned(),
            name: "Shipped".to_owned(),
            version: "7".to_owned(),
            payload: id.as_bytes().to_vec(),
            ..dcb::Event::default()
        }),
        tag: tags,
    };
    let request = dcb::AppendEventsRequest {
        condition: None,
        event: vec![
            with("only-id", vec![tag(AGGREGATE_ID_TAG_KEY, "order-1")]),
            with(
                "typed",
                vec![tag(AGGREGATE_ID_TAG_KEY, "order-1"), tag("Order", "order-1")],
            ),
            with("other", vec![tag("Customer", "c-1")]),
            with("bare", Vec::new()),
        ],
    };
    tagged.append(tokio_stream::iter(vec![request])).await.unwrap();

    // The aggregate is whatever carries its identifier tag; its type and identifier come
    // from the first other tag.
    let read = aggregate_events(&store, of("order-1")).await;
    let seen: Vec<(&str, &str, &str, i64)> = read
        .iter()
        .map(|event| {
            (
                event.message_identifier.as_str(),
                event.aggregate_type.as_str(),
                event.aggregate_identifier.as_str(),
                event.aggregate_sequence_number,
            )
        })
        .collect();
    assert_eq!(seen, [("only-id", "", "", 0), ("typed", "Order", "order-1", 1)]);
    assert_eq!(read[1].payload.as_ref().unwrap().r#type, "Shipped");
    assert_eq!(read[1].payload.as_ref().unwrap().revision, "7");

    let all = open(&store, 0, 10).take(4).await;
    let aggregates: Vec<(&str, &str, i64)> = all
        .iter()
        .map(|stored| {
            let event = stored.event.as_ref().unwrap();
            (
                event.aggregate_type.as_str(),
                event.aggregate_identifier.as_str(),
                event.aggregate_sequence_number,
            )
        })
        .collect();
    assert_eq!(
        aggregates,
        [
            ("", "", 0),
            ("Order", "order-1", 1),
            ("Customer", "c-1", 2),
            ("", "", 3)
        ],
        "in an event stream every event is numbered by its sequence"
    );
}

fn assert_refused(refusal: &Status, message: &str) {
    assert_eq!(refusal.code(), Code::Cancelled, "{refusal:?}");
    assert_eq!(refusal.message(), message);
    assert_eq!(
        refusal.metadata().get(ERROR_CODE_METADATA_KEY).expect("an error code"),
        OTHER_ERROR_CODE
    );
}

#[tokio::test]
async fn an_aggregate_append_expects_no_event_of_the_aggregate_at_or_after_its_sequence() {
    let fixture = Fixture::start().await;
    let mut store = EventStoreClient::new(fixture.context("orders").await);
    let next = |aggregate: &str, sequence: i64| domain_event("e", aggregate, sequence);
    append(&mut store, vec![next("x", 0), event("pad", 1), event("pad", 1)])
        .await
        .unwrap();

    // x has an event at 0, and the head is 3.
    let stale = append(&mut store, vec![next("x", 0)])
        .await
        .expect_err("x has an event at 0");
    assert_refused(&stale, CONSISTENCY_CONDITION_NOT_MET);
    let ahead = append(&mut store, vec![next("y", 99)])
        .await
        .expect_err("99 is beyond the head");
    assert_eq!(ahead.code(), Code::Cancelled);
    assert!(
        ahead
            .message()
            .ends_with("the consistency marker 99 is ahead of the head of the context, 3."),
        "{}",
        ahead.message()
    );
    assert_eq!(
        store
            .get_last_token(GetLastTokenRequest {})
            .await
            .unwrap()
            .into_inner()
            .token,
        2,
        "a refused append stores nothing"
    );

    // Any sequence after the aggregate's last event and up to the head is accepted, and only
    // the first event of an aggregate in an append says where it is expected.
    append(&mut store, vec![next("x", 1)]).await.unwrap();
    append(&mut store, vec![next("x", 4), next("x", 0)]).await.unwrap();
    let first_is_stale = append(&mut store, vec![next("x", 0), next("x", 6)]).await;
    assert_refused(
        &first_is_stale.expect_err("the first event of x is stale"),
        CONSISTENCY_CONDITION_NOT_MET,
    );

    // With several aggregates, none may have an event at or after the highest expectation.
    append(&mut store, vec![next("y", 0), next("x", 6)]).await.unwrap();
    let one_stale = append(&mut store, vec![next("z", 0), next("x", 0)]).await;
    assert_refused(
        &one_stale.expect_err("x has events after 0"),
        CONSISTENCY_CONDITION_NOT_MET,
    );

    // An event without an aggregate type belongs to no aggregate and is not checked.
    let untyped = Event {
        aggregate_type: String::new(),
        ..next("x", 0)
    };
    append(&mut store, vec![untyped, event("free", 77)]).await.unwrap();
}

#[tokio::test]
async fn an_aggregate_is_read_by_global_sequence_and_has_no_highest_sequence_number() {
    let fixture = Fixture::start().await;
    let mut store = EventStoreClient::new(fixture.context("orders").await);
    for (index, name) in ["a", "b", "c", "d"].into_iter().enumerate() {
        let head = i64::try_from(index).unwrap() * 2;
        append(&mut store, vec![domain_event(name, "order-1", head), event("pad", 1)])
            .await
            .unwrap();
    }

    // The events of order-1 are at 0, 2, 4, 6.
    assert_eq!(
        payloads(&aggregate_events(&store, of("order-1")).await),
        ["a", "b", "c", "d"]
    );
    let from = |initial, max| GetAggregateEventsRequest {
        initial_sequence: initial,
        max_sequence: max,
        // Neither of these changes what is read.
        allow_snapshots: true,
        min_token: 5,
        ..of("order-1")
    };
    assert_eq!(payloads(&aggregate_events(&store, from(2, 0)).await), ["b", "c", "d"]);
    assert_eq!(
        payloads(&aggregate_events(&store, from(1, 6)).await),
        ["b", "c"],
        "the end is excluded"
    );
    assert_eq!(aggregate_events(&store, of("unknown")).await, []);

    let refused = store
        .read_highest_sequence_nr(ReadHighestSequenceNrRequest {
            aggregate_id: "order-1".to_owned(),
            from_sequence_nr: 0,
        })
        .await
        .expect_err("a tagged store keeps no sequence numbers per aggregate");
    assert_refused(&refused, NOT_SUPPORTED_IN_DCB);
}

#[tokio::test]
async fn aggregate_snapshots_are_keyed_snapshots_listed_newest_first() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut store = EventStoreClient::new(channel.clone());
    let snapshot = |data: &str, sequence: i64| Event {
        payload: Some(SerializedObject {
            r#type: "com.example.OrderState".to_owned(),
            revision: "3".to_owned(),
            data: data.as_bytes().to_vec(),
        }),
        ..domain_event(data, "order-1", sequence)
    };
    for (data, sequence) in [("at-5", 5), ("at-9", 9), ("at-5-again", 5)] {
        assert!(
            store
                .append_snapshot(snapshot(data, sequence))
                .await
                .unwrap()
                .into_inner()
                .success
        );
    }

    let list = async |initial, max, results| {
        let mut store = store.clone();
        let request = GetAggregateSnapshotsRequest {
            aggregate_id: "order-1".to_owned(),
            initial_sequence: initial,
            max_sequence: max,
            max_results: results,
        };
        subscribe(async move { store.list_aggregate_snapshots(request).await })
            .drain()
            .await
    };
    let all = list(0, i64::MAX, 10).await;
    assert_eq!(
        payloads(&all),
        ["at-9", "at-5-again"],
        "a snapshot replaces the one at its sequence"
    );
    assert_eq!(
        (all[0].aggregate_identifier.as_str(), all[0].aggregate_type.as_str()),
        ("order-1", "OrderState"),
        "the type is the last segment of the snapshot's name"
    );
    assert_eq!(
        (all[0].aggregate_sequence_number, all[0].message_identifier.as_str()),
        (9, "")
    );
    assert_eq!(payloads(&list(0, i64::MAX, 1).await), ["at-9"]);
    assert_eq!(list(6, 9, 10).await, [], "the end of the range is excluded");
    assert_eq!(payloads(&list(6, 10, 10).await), ["at-9"]);
    assert_eq!(list(0, 0, 0).await, [], "a request that asks for none gets none");

    // The same snapshots, through the tagged API, under the aggregate's snapshot key.
    let mut keyed = DcbSnapshotStoreClient::new(channel);
    let request = dcb::ListSnapshotsRequest {
        key: b"sn-order-1".to_vec(),
        from_sequence: 0,
        to_sequence: i64::MAX,
    };
    let listed = subscribe(async move { keyed.list(request).await }).drain().await;
    let sequences: Vec<i64> = listed.iter().map(|listed| listed.sequence).collect();
    assert_eq!(sequences, [9, 5]);
    assert_eq!(listed[0].snapshot.as_ref().unwrap().name, "com.example.OrderState");
}

#[tokio::test]
async fn tokens_are_sequences_and_a_stream_sends_what_it_has_permits_for() {
    let fixture = Fixture::start().await;
    let mut store = EventStoreClient::new(fixture.context("orders").await);
    let first = async |store: &mut Store| {
        store
            .get_first_token(GetFirstTokenRequest {})
            .await
            .unwrap()
            .into_inner()
            .token
    };
    let last = async |store: &mut Store| {
        store
            .get_last_token(GetLastTokenRequest {})
            .await
            .unwrap()
            .into_inner()
            .token
    };
    assert_eq!((first(&mut store).await, last(&mut store).await), (0, -1));

    append(
        &mut store,
        vec![
            event("a", 1_000),
            event("b", 2_000),
            event("c", 2_000),
            event("d", 3_000),
        ],
    )
    .await
    .unwrap();
    assert_eq!((first(&mut store).await, last(&mut store).await), (0, 3));

    // The token at an instant is the last event at or before it, or the head from the
    // newest event on.
    for (instant, expected) in [
        (500, 0),
        (1_000, 0),
        (1_500, 0),
        (2_000, 2),
        (2_500, 2),
        (3_000, 4),
        (9_000, 4),
    ] {
        let token = store
            .get_token_at(GetTokenAtRequest { instant })
            .await
            .unwrap()
            .into_inner()
            .token;
        assert_eq!(token, expected, "token at {instant}");
    }

    let mut limited = open(&store, 1, 2);
    let tokens: Vec<i64> = limited.take(2).await.iter().map(|stored| stored.token).collect();
    assert_eq!(tokens, [1, 2]);
    limited.assert_quiet().await;

    // A token below zero starts at the first event, and a stream follows new events.
    let mut following = open(&store, -1, 10);
    assert_eq!(following.take(4).await.len(), 4);
    following.assert_quiet().await;
    append(&mut store, vec![event("e", 4_000)]).await.unwrap();
    let live = following.next().await;
    assert_eq!((live.token, payload(live.event.as_ref().unwrap())), (4, "e".to_owned()));
}

/// Runs an ad-hoc query to its end and returns the replies, or the refusal.
async fn query(store: &Store, expression: &str, snapshots: bool) -> Result<Vec<QueryEventsResponse>, Status> {
    let mut store = store.clone();
    let request = QueryEventsRequest {
        query: expression.to_owned(),
        number_of_permits: 100,
        query_snapshots: snapshots,
        ..QueryEventsRequest::default()
    };
    let opened = store
        .query_events(tokio_stream::iter(vec![request]).chain(tokio_stream::pending()))
        .await?;
    let mut stream = opened.into_inner();
    let mut replies = Vec::new();
    while let Some(reply) = stream.next().await {
        replies.push(reply?);
    }
    Ok(replies)
}

fn columns(replies: &[QueryEventsResponse]) -> Vec<String> {
    match &replies[0].data {
        Some(Data::Columns(columns)) => columns.column.clone(),
        other => panic!("expected the columns first, got {other:?}"),
    }
}

/// Returns the value of `column` in every row, as text.
fn column(replies: &[QueryEventsResponse], column: &str) -> Vec<String> {
    replies
        .iter()
        .filter_map(|reply| match &reply.data {
            Some(Data::Row(row)) => match row.values.get(column)?.data.as_ref()? {
                Value::TextValue(text) => Some(text.clone()),
                Value::NumberValue(number) => Some(number.to_string()),
                other => Some(format!("{other:?}")),
            },
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn ad_hoc_queries_see_tagged_events_and_keyed_snapshots() {
    let fixture = Fixture::start().await;
    let mut store = EventStoreClient::new(fixture.context("orders").await);
    let noted = Event {
        meta_data: HashMap::from([("who".to_owned(), value(MetaData::TextValue("ann".to_owned())))]),
        ..domain_event("b", "order-1", 0)
    };
    append(
        &mut store,
        vec![event("a", 1_000), noted, event("c", 3_000), event("d", 4_000)],
    )
    .await
    .unwrap();
    store
        .append_snapshot(domain_event("state", "order-1", 1))
        .await
        .unwrap();

    let all = query(&store, "", false).await.unwrap();
    assert_eq!(
        columns(&all),
        [
            "token",
            "eventIdentifier",
            "type",
            "version",
            "data",
            "timestamp",
            "metaData",
            "tags"
        ]
    );
    assert_eq!(column(&all, "data"), ["d", "c", "b", "a"], "newest first");
    assert_eq!(column(&all, "tags")[2], "{AGGREGATE_ID=order-1, Aggregate=order-1}");
    assert_eq!(column(&all, "metaData")[2], "{who=ann}");
    assert_eq!(column(&all, "timestamp")[3], "1970-01-01T00:00:01Z");
    assert!(matches!(all.last().unwrap().data, Some(Data::FilesCompleted(_))));

    let data = async |expression: &str| column(&query(&store, expression, false).await.unwrap(), "data");
    assert_eq!(data("tags.AGGREGATE_ID = \"order-1\"").await, ["b"]);
    assert_eq!(data("metaData.who = \"ann\"").await, ["b"]);
    assert_eq!(data("type = \"string\" and token >= 2").await, ["d", "c"]);
    assert_eq!(
        data("token >= 1 | limit(2)").await,
        ["c", "b"],
        "a limit keeps the oldest matches"
    );

    let selected = query(&store, "select(token, type)", false).await.unwrap();
    assert_eq!(columns(&selected), ["token", "type"]);
    assert_eq!(column(&selected, "token"), ["3", "2", "1", "0"]);
    assert_eq!(column(&selected, "data"), [] as [&str; 0]);
    let counted = query(&store, "count()", false).await.unwrap();
    assert_eq!(
        (columns(&counted), column(&counted, "count")),
        (vec!["count".to_owned()], vec!["4".to_owned()])
    );

    // The columns of a context that stores aggregate events do not exist here.
    let refused = query(&store, "aggregateIdentifier = \"order-1\"", false)
        .await
        .expect_err("the column does not exist");
    assert_eq!(refused.code(), Code::Cancelled);
    assert_eq!(refused.message(), "CANCELLED: unknown field: aggregateIdentifier");

    let snapshots = query(&store, "", true).await.unwrap();
    assert_eq!(
        columns(&snapshots),
        ["key", "sequence", "type", "version", "timestamp", "data", "metaData"]
    );
    assert_eq!(column(&snapshots, "key"), ["sn-order-1"]);
    assert_eq!(column(&snapshots, "data"), ["state"]);
}

/// What is longer than the server reads at once reaches the client whole and in order.
#[tokio::test]
async fn long_histories_snapshots_and_queries_are_answered_whole() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut store = EventStoreClient::new(channel.clone());
    // Every third event is another aggregate's.
    let events = (0..1_800)
        .map(|index| match index % 3 {
            0 => domain_event(&index.to_string(), "order-2", 0),
            _ => domain_event(&index.to_string(), "order-1", 0),
        })
        .collect();
    append(&mut store, events).await.unwrap();
    let of_first: Vec<String> = (0..1_800)
        .filter(|index| index % 3 != 0)
        .map(|index| index.to_string())
        .collect();

    let read = |initial, max| GetAggregateEventsRequest {
        aggregate_id: "order-1".to_owned(),
        initial_sequence: initial,
        max_sequence: max,
        ..GetAggregateEventsRequest::default()
    };
    assert_eq!(payloads(&aggregate_events(&store, read(0, 0)).await), of_first);
    assert_eq!(
        payloads(&aggregate_events(&store, read(4, 1_699)).await),
        of_first[2..1_132],
        "the end of the range is excluded"
    );

    for sequence in 0..100 {
        store
            .append_snapshot(domain_event(&sequence.to_string(), "order-1", sequence))
            .await
            .unwrap();
    }
    let newest_first: Vec<String> = (0..100).rev().map(|sequence| sequence.to_string()).collect();
    for wanted in [1, 15, 16, 17, 32, 99, 100, 101] {
        let mut store = store.clone();
        let request = GetAggregateSnapshotsRequest {
            aggregate_id: "order-1".to_owned(),
            initial_sequence: 0,
            max_sequence: i64::MAX,
            max_results: wanted,
        };
        let listed = subscribe(async move { store.list_aggregate_snapshots(request).await })
            .drain()
            .await;
        let expected = &newest_first[..usize::try_from(wanted).unwrap().min(100)];
        assert_eq!(payloads(&listed), expected, "{wanted} snapshots");
    }
    let mut keyed = DcbSnapshotStoreClient::new(channel);
    let request = dcb::ListSnapshotsRequest {
        key: b"sn-order-1".to_vec(),
        from_sequence: 3,
        to_sequence: 97,
    };
    let listed = subscribe(async move { keyed.list(request).await }).drain().await;
    let sequences: Vec<i64> = listed.iter().map(|listed| listed.sequence).collect();
    assert_eq!(sequences, (3..97).rev().collect::<Vec<_>>());

    // A limit keeps the oldest matches, shown newest first, however many it lets through.
    for limit in [255, 256, 257, 700, 1_199, 1_200, 5_000] {
        let request = QueryEventsRequest {
            query: format!("tags.AGGREGATE_ID = \"order-1\" | limit({limit})"),
            number_of_permits: 10_000,
            ..QueryEventsRequest::default()
        };
        let mut store = store.clone();
        let requests = tokio_stream::iter([request]).chain(tokio_stream::pending());
        let rows = subscribe(async move { store.query_events(requests).await })
            .drain()
            .await;
        let mut expected = of_first[..of_first.len().min(limit)].to_vec();
        expected.reverse();
        assert_eq!(column(&rows, "data"), expected, "limit({limit})");
    }
}

/// Pages end by their size too, and every read goes on where the page before it ended.
#[tokio::test]
async fn large_events_between_small_ones_are_read_once_and_in_order_by_every_read() {
    const COUNT: usize = 40;
    let fixture = Fixture::start().await;
    let mut store = EventStoreClient::new(fixture.context("orders").await);
    let text = |index: usize| match index % 2 {
        0 => index.to_string(),
        _ => format!("{index} {}", "x".repeat(1024 * 1024)),
    };
    let events = (0..COUNT)
        .map(|index| {
            let mut event = domain_event(&index.to_string(), "order-1", 0);
            event.payload.as_mut().unwrap().data = text(index).into_bytes();
            event
        })
        .collect();
    append(&mut store, events).await.unwrap();
    // Compared without printing them: they are 20 MiB.
    let all: Vec<String> = (0..COUNT).map(text).collect();

    assert!(
        payloads(&aggregate_events(&store, of("order-1")).await) == all,
        "the events of an aggregate"
    );

    let tracked: Vec<Event> = open(&store, 0, 1_000)
        .take(COUNT)
        .await
        .into_iter()
        .map(|tracked| tracked.event.unwrap())
        .collect();
    assert!(payloads(&tracked) == all, "the tracking stream");

    let query = async |expression: &str| {
        let rows = query(&store, expression, false).await.unwrap();
        let mut found = column(&rows, "data");
        found.reverse();
        found
    };
    assert!(query("").await == all, "a query without a limit");
    // More than a page holds, and all there are.
    for limit in [3, 30, COUNT, COUNT + 1] {
        assert!(
            query(&format!("limit({limit})")).await == all[..limit.min(COUNT)],
            "limit({limit})"
        );
    }
}

/// Appends made at the same time share transactions. Each must still be stored whole, in
/// order, and be accepted or refused for its own aggregate alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_appends_keep_sequences_gap_free_and_are_refused_one_by_one() {
    const WRITERS: usize = 24;
    const ROUNDS: usize = 15;
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;

    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..WRITERS {
        let mut store = EventStoreClient::new(channel.clone());
        writers.spawn(async move {
            let mut won = 0;
            for round in 0..ROUNDS {
                // Two events of no aggregate: always accepted, and stored side by side.
                let pair = vec![
                    event(&format!("own-{writer}:{}", 2 * round), 1),
                    event(&format!("own-{writer}:{}", 2 * round + 1), 1),
                ];
                append(&mut store, pair)
                    .await
                    .expect("an unconditional append succeeds");

                // An event of an aggregate every writer writes to, expected where this writer
                // last saw the head: accepted unless another writer got there first.
                let head = store
                    .get_last_token(GetLastTokenRequest {})
                    .await
                    .unwrap()
                    .into_inner()
                    .token
                    + 1;
                match append(&mut store, vec![domain_event("shared", "shared", head)]).await {
                    Ok(_) => won += 1,
                    Err(refusal) => assert_eq!(refusal.code(), Code::Cancelled, "{refusal:?}"),
                }
            }
            won
        });
    }
    let mut won = 0;
    while let Some(writer) = writers.join_next().await {
        won += writer.expect("a writer does not panic");
    }
    assert!(won > 0, "some writer must have appended to the shared aggregate");

    let total = WRITERS * 2 * ROUNDS + won;
    let store = EventStoreClient::new(channel);
    let mut stream = open(&store, 0, i64::try_from(total).unwrap() + 10);
    let stored = stream.take(total).await;
    stream.assert_quiet().await;

    let tokens: Vec<i64> = stored.iter().map(|stored| stored.token).collect();
    assert_eq!(tokens, (0..i64::try_from(total).unwrap()).collect::<Vec<_>>());
    let payloads: Vec<String> = stored
        .iter()
        .map(|stored| payload(stored.event.as_ref().unwrap()))
        .collect();
    assert_eq!(payloads.iter().filter(|payload| *payload == "shared").count(), won);
    for writer in 0..WRITERS {
        let own = format!("own-{writer}:");
        let positions: Vec<usize> = (0..payloads.len())
            .filter(|position| payloads[*position].starts_with(&own))
            .collect();
        let in_order: Vec<String> = (0..2 * ROUNDS).map(|index| format!("{own}{index}")).collect();
        assert_eq!(
            positions
                .iter()
                .map(|position| &payloads[*position])
                .collect::<Vec<_>>(),
            in_order.iter().collect::<Vec<_>>()
        );
        for pair in positions.chunks(2) {
            assert_eq!(
                pair[1],
                pair[0] + 1,
                "the two events of an append are stored side by side"
            );
        }
    }
}

/// The conditions of appends that share a transaction are checked together. Each append
/// must still get the answer for its own aggregate, whatever is around it in the batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_appends_to_aggregates_are_each_answered_for_their_own_aggregate() {
    const WRITERS: usize = 16;
    const ROUNDS: usize = 10;
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;

    // Every writer has an aggregate that already has an event, so that an append expecting
    // that aggregate's first event is refused.
    let mut store = EventStoreClient::new(channel.clone());
    for writer in 0..WRITERS {
        append(&mut store, vec![domain_event("taken", &format!("taken-{writer}"), 0)])
            .await
            .expect("the first event of an aggregate is accepted");
    }

    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..WRITERS {
        let channel = channel.clone();
        writers.spawn(async move {
            let (mut plain, mut taken, mut free) = (
                EventStoreClient::new(channel.clone()),
                EventStoreClient::new(channel.clone()),
                EventStoreClient::new(channel),
            );
            for round in 0..ROUNDS {
                // Sent at once, so that they meet the other writers' in shared transactions.
                let (plain, taken, free) = tokio::join!(
                    append(&mut plain, vec![event(&format!("plain-{writer}-{round}"), 1)]),
                    append(&mut taken, vec![domain_event("again", &format!("taken-{writer}"), 0)]),
                    append(
                        &mut free,
                        vec![domain_event(
                            &format!("free-{writer}-{round}"),
                            &format!("free-{writer}-{round}"),
                            0
                        )]
                    ),
                );
                plain.expect("an append to no aggregate is accepted");
                assert_eq!(
                    taken
                        .expect_err("an aggregate that has an event refuses its first again")
                        .code(),
                    Code::Cancelled
                );
                free.expect("the first event of a new aggregate is accepted");
            }
        });
    }
    while let Some(writer) = writers.join_next().await {
        writer.expect("a writer does not panic");
    }

    let total = WRITERS + WRITERS * ROUNDS * 2;
    let mut stream = open(&EventStoreClient::new(channel), 0, i64::try_from(total).unwrap() + 10);
    let stored = stream.take(total).await;
    stream.assert_quiet().await;
    let payloads: Vec<String> = stored
        .iter()
        .map(|stored| payload(stored.event.as_ref().unwrap()))
        .collect();
    assert!(!payloads.iter().any(|payload| payload == "again"));
    assert_eq!(
        payloads.iter().filter(|payload| payload.starts_with("free-")).count(),
        WRITERS * ROUNDS
    );
}

/// An append the database refuses must not take down the appends it shares a transaction with.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_the_database_refuses_fails_alone_among_concurrent_appends() {
    const WRITERS: usize = 16;
    const ROUNDS: i64 = 20;
    let fixture = Fixture::start().await;
    // What the database refuses here, only PostgreSQL refuses.
    fixture.require_postgres();
    let channel = fixture.context("orders").await;

    let mut writers = tokio::task::JoinSet::new();
    for writer in 0..WRITERS {
        let mut store = EventStoreClient::new(channel.clone());
        writers.spawn(async move {
            for _ in 0..ROUNDS {
                if writer == 0 {
                    // PostgreSQL text cannot hold a zero byte, so this event name cannot be stored.
                    let mut refused = event("refused", 1);
                    refused.payload.as_mut().unwrap().r#type = "zero\0byte".to_owned();
                    let status = append(&mut store, vec![refused])
                        .await
                        .expect_err("the database refuses the event name");
                    assert_eq!(status.code(), Code::Internal, "{status:?}");
                } else {
                    append(&mut store, vec![event("stored", 1)]).await.unwrap();
                }
            }
        });
    }
    while let Some(writer) = writers.join_next().await {
        writer.expect("every other append succeeds");
    }

    let mut store = EventStoreClient::new(channel);
    let last = store.get_last_token(GetLastTokenRequest {}).await.unwrap().into_inner();
    assert_eq!(last.token, i64::try_from(WRITERS - 1).unwrap() * ROUNDS - 1);
}

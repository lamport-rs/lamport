//! What a client may send before the server refuses it, each limit just reached and just passed.

use lamport_tests as common;

use common::{ContextChannel, Fixture, drain, event};
use lamport_frontend::proto::compat::{ERROR_CODE_METADATA_KEY, OTHER_ERROR_CODE};
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::{QueryEventsRequest, QueryEventsResponse};
use lamport_frontend::proto::grpc::streams::persistent_stream_service_client::PersistentStreamServiceClient;
use lamport_frontend::proto::grpc::streams::stream_request::Request as Action;
use lamport_frontend::proto::grpc::streams::{
    CreateResult, CreateStreamRequest, InitializationProperties, ListStreamsRequest, Open, SequencingPolicy,
    StreamRequest, UpdateStreamRequest,
};
use lamport_server::{Access, Limits};
use tokio_stream::StreamExt as _;
use tonic::{Code, Status};

/// The status and the error code of a refusal.
fn refusal(status: &Status) -> (Code, Option<&str>) {
    let code = status.metadata().get(ERROR_CODE_METADATA_KEY);
    (status.code(), code.and_then(|code| code.to_str().ok()))
}

fn properties(segments: i32, filter: &str) -> InitializationProperties {
    InitializationProperties {
        segments,
        sequencing_policy: Some(SequencingPolicy {
            policy_name: "SequentialPerAggregatePolicy".to_owned(),
            parameter: Vec::new(),
        }),
        filter: filter.to_owned(),
        ..InitializationProperties::default()
    }
}

async fn create(channel: &ContextChannel, id: &str, properties: InitializationProperties) -> Result<(), Status> {
    let request = CreateStreamRequest {
        stream_id: id.to_owned(),
        initialization_properties: Some(properties),
    };
    let created = PersistentStreamServiceClient::new(channel.clone())
        .create_stream(request)
        .await?;
    assert_eq!(created.into_inner().result(), CreateResult::Created);
    Ok(())
}

/// Opens a stream with `properties`, and returns the refusal if there is one.
async fn open(channel: &ContextChannel, id: &str, properties: InitializationProperties) -> Result<(), Status> {
    let open = StreamRequest {
        request: Some(Action::Open(Open {
            stream_id: id.to_owned(),
            client_id: "client".to_owned(),
            initialization_properties: Some(properties),
        })),
    };
    let requests = tokio_stream::iter([open]).chain(tokio_stream::pending());
    let opened = PersistentStreamServiceClient::new(channel.clone())
        .open_stream(requests)
        .await?;
    let first = opened.into_inner().message().await?;
    assert!(first.is_some(), "a stream that opens sends its first segment");
    Ok(())
}

/// Returns how many segments a stream has, or `None` if there is no such stream.
async fn segments(channel: &ContextChannel, id: &str) -> Option<usize> {
    let mut client = PersistentStreamServiceClient::new(channel.clone());
    let listed = client.list_streams(ListStreamsRequest {}).await.unwrap();
    let listed = drain(&mut listed.into_inner()).await;
    let stream = listed.into_iter().find(|stream| stream.stream_id == id)?;
    Some(stream.segments.len())
}

/// Runs an ad-hoc query to its end.
async fn query(channel: &ContextChannel, text: &str) -> Result<Vec<QueryEventsResponse>, Status> {
    let request = QueryEventsRequest {
        query: text.to_owned(),
        number_of_permits: 100,
        ..QueryEventsRequest::default()
    };
    let requests = tokio_stream::iter([request]).chain(tokio_stream::pending());
    let opened = EventStoreClient::new(channel.clone()).query_events(requests).await?;
    opened.into_inner().collect().await
}

fn nested(depth: usize) -> String {
    format!("{}token >= 0{}", "(".repeat(depth), ")".repeat(depth))
}

fn chained(terms: usize, operator: &str) -> String {
    vec!["token >= 0"; terms].join(operator)
}

#[tokio::test]
async fn a_persistent_stream_has_no_more_segments_than_the_limit() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;

    create(&channel, "largest", properties(1_024, "")).await.unwrap();
    let refused = [
        create(&channel, "larger", properties(1_025, "")).await,
        create(&channel, "larger", properties(i32::MAX, "")).await,
        open(&channel, "larger", properties(1_025, "")).await,
        open(&channel, "larger", properties(i32::MAX, "")).await,
    ];
    for refused in refused {
        let refused = refused.expect_err("the stream has too many segments");
        assert_eq!(
            refusal(&refused),
            (Code::Cancelled, Some(OTHER_ERROR_CODE)),
            "{refused:?}"
        );
    }
    assert_eq!(segments(&channel, "larger").await, None, "no refused stream is stored");

    let mut client = PersistentStreamServiceClient::new(channel.clone());
    let update = |segments| UpdateStreamRequest {
        stream_id: "largest".to_owned(),
        segments,
        ..UpdateStreamRequest::default()
    };
    let refused = client
        .update_stream(update(1_025))
        .await
        .expect_err("the stream would have too many segments");
    assert_eq!(
        refusal(&refused),
        (Code::Cancelled, Some(OTHER_ERROR_CODE)),
        "{refused:?}"
    );
    assert_eq!(segments(&channel, "largest").await, Some(1_024));
    client.update_stream(update(2)).await.unwrap();
    assert_eq!(segments(&channel, "largest").await, Some(2));
}

#[tokio::test]
async fn a_filter_is_no_longer_and_no_deeper_than_the_limits() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut store = EventStoreClient::new(channel.clone());
    store.append_event(tokio_stream::iter([event("a", 1)])).await.unwrap();

    let long = |bytes: usize| {
        let start = "token >= 0 and eventIdentifier != ";
        format!("{start}\"{}\"", "x".repeat(bytes - start.len() - 2))
    };
    let allowed = [
        nested(64),
        format!("{}token < 0", "not ".repeat(63)),
        chained(1_024, " and "),
        chained(1_024, " or "),
        long(16 * 1_024),
    ];
    for (number, filter) in allowed.iter().enumerate() {
        let shown = &filter[..filter.len().min(40)];
        // The columns, the event, and the end.
        let replies = query(&channel, filter).await.expect(shown);
        assert_eq!(replies.len(), 3, "{shown}: {replies:?}");
        create(&channel, &format!("allowed-{number}"), properties(1, filter))
            .await
            .expect(shown);
    }

    let refused = [
        nested(65),
        nested(4_000),
        "not ".repeat(65) + "token < 0",
        chained(1_025, " and "),
        chained(1_025, " or "),
        format!("token in [{}]", vec!["1"; 1_025].join(",")),
        long(16 * 1_024 + 1),
        // As much as a message holds: enough to exhaust the stack of a parser without a limit.
        nested(1 << 20),
        "not ".repeat(900_000) + "token < 0",
        chained(250_000, " and "),
    ];
    for filter in &refused {
        let shown = format!("{} ({} bytes)", &filter[..filter.len().min(40)], filter.len());
        let answers = [
            query(&channel, filter).await.map(drop),
            create(&channel, "refused", properties(1, filter)).await,
            open(&channel, "refused", properties(1, filter)).await,
        ];
        for answer in answers {
            let answer = answer.expect_err(&shown);
            assert_eq!(
                refusal(&answer),
                (Code::Cancelled, Some(OTHER_ERROR_CODE)),
                "{shown}: {answer:?}"
            );
        }
    }
    assert_eq!(segments(&channel, "refused").await, None, "no refused stream is stored");
}

#[tokio::test]
async fn a_node_applies_the_limits_it_is_given_and_keeps_the_streams_there_are() {
    let mut fixture = Fixture::without_servers("node", Access::open()).await;
    fixture.limit_clients(Limits {
        filter_terms: 3_000,
        filter_bytes: 100_000,
        stream_segments: 2_000,
        ..Limits::default()
    });
    fixture.add_server().await;
    let channel = fixture.context("orders").await;
    let large = properties(1_500, &chained(3_000, " or "));
    create(&channel, "large", large.clone()).await.unwrap();
    if common::embedded() {
        return;
    }

    // Another node with lower limits serves the stream as it is, and takes no other like it.
    fixture.limit_clients(Limits::default());
    let strict = fixture.add_server().await;
    let channel = fixture.channel_to(strict, "orders").await;
    open(&channel, "large", large.clone())
        .await
        .expect("the stream is there");
    let refused = open(&channel, "other", large)
        .await
        .expect_err("the stream is not there");
    assert_eq!(
        refusal(&refused),
        (Code::Cancelled, Some(OTHER_ERROR_CODE)),
        "{refused:?}"
    );
}

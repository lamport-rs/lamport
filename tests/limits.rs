//! What a client may send before the server refuses it, each limit just reached and just passed.

use std::time::Duration;

use lamport_tests as common;

use common::log::Log;
use common::{ContextChannel, Fixture, QUIET, commands, drain, event, native, queries};
use lamport_frontend::proto::compat::{APPEND_TOO_LARGE_CODE, ERROR_CODE_METADATA_KEY, OTHER_ERROR_CODE};
use lamport_frontend::proto::grpc::FlowControl;
use lamport_frontend::proto::grpc::command::command_provider_outbound::Request as FromCommandHandler;
use lamport_frontend::proto::grpc::control::platform_inbound_instruction::Request as FromApplication;
use lamport_frontend::proto::grpc::control::platform_outbound_instruction::Request as ToApplication;
use lamport_frontend::proto::grpc::control::platform_service_client::PlatformServiceClient;
use lamport_frontend::proto::grpc::control::{
    ClientIdentification, EventProcessorInfo, PlatformInboundInstruction, PlatformOutboundInstruction,
};
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::snapshotted_dcb_event_store_client::SnapshottedDcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::{
    self, AppendEventsRequest, ConsistencyCondition, GetHeadRequest, TaggedEvent,
};
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::{GetEventsRequest, QueryEventsRequest, QueryEventsResponse};
use lamport_frontend::proto::grpc::query::query_provider_outbound::Request as FromQueryHandler;
use lamport_frontend::proto::grpc::query::query_service_client::QueryServiceClient;
use lamport_frontend::proto::grpc::query::subscription_query_request::Request as FromSubscriber;
use lamport_frontend::proto::grpc::query::{SubscriptionQuery, SubscriptionQueryRequest};
use lamport_frontend::proto::grpc::streams::persistent_stream_service_client::PersistentStreamServiceClient;
use lamport_frontend::proto::grpc::streams::stream_request::Request as Action;
use lamport_frontend::proto::grpc::streams::{
    CreateResult, CreateStreamRequest, InitializationProperties, ListStreamsRequest, Open, SequencingPolicy,
    StreamRequest, UpdateStreamRequest,
};
use lamport_frontend_native::proto::{AppendRequest, Event};
use lamport_server::{Access, Limits};
use prost::Message as _;
use sqlx::Connection as _;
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

/// Appends events of the payloads `payloads` through the aggregate API.
async fn append(channel: &ContextChannel, payloads: impl IntoIterator<Item = String>) -> Result<(), Status> {
    let events: Vec<_> = payloads.into_iter().map(|payload| event(&payload, 1)).collect();
    let mut store = EventStoreClient::new(channel.clone());
    store.append_event(tokio_stream::iter(events)).await.map(drop)
}

/// Makes a tagged event of the payload `payload`.
fn tagged(payload: &str) -> TaggedEvent {
    TaggedEvent {
        event: Some(dcb::Event {
            identifier: format!("id-{payload}"),
            name: "placed".to_owned(),
            payload: payload.as_bytes().to_vec(),
            ..dcb::Event::default()
        }),
        tag: Vec::new(),
    }
}

async fn append_tagged(channel: &ContextChannel, parts: Vec<AppendEventsRequest>) -> Result<(), Status> {
    let mut store = DcbEventStoreClient::new(channel.clone());
    store.append(tokio_stream::iter(parts)).await.map(drop)
}

/// Returns how many events the context has.
async fn head(channel: &ContextChannel) -> i64 {
    let mut store = DcbEventStoreClient::new(channel.clone());
    store.get_head(GetHeadRequest {}).await.unwrap().into_inner().sequence
}

fn assert_too_large(answer: Result<(), Status>, shown: &str) {
    let answer = answer.expect_err(shown);
    assert_eq!(
        refusal(&answer),
        (Code::Cancelled, Some(APPEND_TOO_LARGE_CODE)),
        "{shown}: {answer:?}"
    );
}

#[tokio::test]
async fn an_append_has_no_more_events_than_the_limit() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let numbered = |events: usize| (0..events).map(|number| number.to_string());
    // Requests of 100 events each: the events count, not the requests.
    let parts = |events: usize| -> Vec<AppendEventsRequest> {
        let events: Vec<_> = numbered(events).map(|payload| tagged(&payload)).collect();
        events
            .chunks(100)
            .map(|events| AppendEventsRequest {
                condition: None,
                event: events.to_vec(),
            })
            .collect()
    };

    append(&channel, numbered(10_000)).await.unwrap();
    append_tagged(&channel, parts(10_000)).await.unwrap();
    let stored = head(&channel).await;
    assert_eq!(stored, 20_000);

    assert_too_large(append(&channel, numbered(10_001)).await, "aggregate API");
    assert_too_large(append_tagged(&channel, parts(10_001)).await, "tagged API");
    assert_eq!(head(&channel).await, stored, "nothing of a refused append is stored");
}

#[tokio::test]
async fn an_append_is_no_larger_than_the_limit() {
    let mut fixture = Fixture::without_servers("node", Access::open()).await;
    let payload = "x".repeat(1_000);
    let limits = |bytes| Limits {
        append_bytes: bytes,
        ..Limits::default()
    };
    fixture.limit_clients(limits(3 * event(&payload, 1).encoded_len()));
    fixture.add_server().await;
    let channel = fixture.context("orders").await;
    append(&channel, vec![payload.clone(); 3]).await.unwrap();
    assert_too_large(append(&channel, vec![payload.clone(); 4]).await, "aggregate API");
    let longer = vec![payload.clone(), payload.clone(), format!("{payload}x")];
    assert_too_large(append(&channel, longer).await, "aggregate API, one byte more");

    let part = AppendEventsRequest {
        condition: None,
        event: vec![tagged(&payload)],
    };
    assert!(part.encoded_len() < event(&payload, 1).encoded_len() + 100);
    append_tagged(&channel, vec![part.clone(); 2]).await.unwrap();
    assert_too_large(append_tagged(&channel, vec![part; 4]).await, "tagged API");
    assert_eq!(head(&channel).await, 5, "nothing of a refused append is stored");
}

#[tokio::test]
async fn requests_without_events_cost_an_append_nothing() {
    let mut fixture = Fixture::without_servers("node", Access::open()).await;
    fixture.limit_clients(Limits {
        append_events: 2,
        ..Limits::default()
    });
    fixture.add_server().await;
    let channel = fixture.context("orders").await;
    let part = |events: &[&str], marker: Option<i64>| AppendEventsRequest {
        condition: marker.map(|consistency_marker| ConsistencyCondition {
            consistency_marker,
            // Any event at or after the marker.
            criterion: vec![dcb::Criterion::default()],
        }),
        event: events.iter().map(|payload| tagged(payload)).collect(),
    };

    append_tagged(
        &channel,
        vec![
            part(&[], Some(0)),
            part(&[], None),
            part(&["a"], None),
            part(&[], None),
            part(&["b"], None),
        ],
    )
    .await
    .expect("two events and a condition that is met");
    // The first condition decides: it is not met, though the one after it is.
    let refused = append_tagged(&channel, vec![part(&[], Some(0)), part(&["c"], Some(2))])
        .await
        .expect_err("the context has events since the start");
    assert_ne!(refusal(&refused).1, Some(APPEND_TOO_LARGE_CODE), "{refused:?}");
    assert_eq!(head(&channel).await, 2);
}

#[tokio::test]
async fn an_append_too_large_is_refused_by_whichever_node_gets_it() {
    if common::embedded() {
        return;
    }
    let mut fixture = Fixture::without_servers("node", Access::open()).await;
    fixture.limit_clients(Limits {
        append_events: 2,
        ..Limits::default()
    });
    fixture.add_server().await;
    fixture.add_server().await;
    fixture.context("orders").await;
    let payloads = |events: usize| (0..events).map(|number| number.to_string());
    for server in 0..2 {
        let channel = fixture.channel_to(server, "orders").await;
        append(&channel, payloads(2)).await.unwrap();
        assert_too_large(append(&channel, payloads(3)).await, &format!("server {server}"));
    }
    assert_eq!(head(&fixture.channel("orders").await).await, 4);
}

#[tokio::test]
async fn appends_that_wait_for_the_database_take_no_more_than_the_limit() {
    if common::embedded() {
        return;
    }
    let log = Log::collect();
    let mut fixture = Fixture::without_servers("node", Access::open()).await;
    fixture.limit_clients(Limits {
        waiting_append_bytes: 10_000,
        ..Limits::default()
    });
    fixture.add_server().await;
    let (orders, invoices) = (fixture.context("orders").await, fixture.context("invoices").await);
    append(&orders, ["the leader is known".to_owned()]).await.unwrap();
    append(&invoices, ["here too".to_owned()]).await.unwrap();

    // The database does not get to one context, as when it is slow or away.
    let mut holder = sqlx::PgConnection::connect(fixture.database_url()).await.unwrap();
    sqlx::raw_sql("BEGIN; SELECT 1 FROM contexts WHERE name = 'orders' FOR UPDATE")
        .execute(&mut holder)
        .await
        .unwrap();
    // The payload counts twice: it is in the event's identifier as well.
    let waiting = tokio::spawn({
        let orders = orders.clone();
        async move { append(&orders, ["x".repeat(4_000)]).await }
    });
    let mut looking = sqlx::PgConnection::connect(fixture.database_url()).await.unwrap();
    tokio::time::timeout(common::EVENTUALLY, async {
        let blocked = "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'";
        while sqlx::query_scalar::<_, i64>(blocked)
            .fetch_one(&mut looking)
            .await
            .unwrap()
            == 0
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the append waits for the context");

    let refused = tokio::time::timeout(common::EVENTUALLY, append(&orders, ["y".repeat(2_000)]))
        .await
        .expect("the append is refused at once")
        .expect_err("there is no room for the append");
    assert_eq!(
        refusal(&refused),
        (Code::ResourceExhausted, Some(OTHER_ERROR_CODE)),
        "{refused:?}"
    );
    let refused = native::client(&fixture, 0, "orders")
        .await
        .append(AppendRequest {
            events: vec![Event {
                payload: vec![b'z'; 4_000],
                ..native::order_event("OrderPlaced", "1")
            }],
            ..AppendRequest::default()
        })
        .await
        .expect_err("there is no room for the append of Lamport's own protocol either");
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused:?}");
    // The limit is the node's, and one that fits is written.
    append(&invoices, ["y".repeat(2_000)]).await.unwrap_err();
    let full = log.named("persistence.appends.full");
    assert_eq!(full.len(), 1, "one line for all three: {full:?}");
    assert_eq!(full[0].field("limit"), "10000");
    append(&invoices, ["small".to_owned()]).await.unwrap();

    sqlx::raw_sql("ROLLBACK").execute(&mut holder).await.unwrap();
    waiting.await.unwrap().expect("the append that waited is stored");
    append(&orders, ["y".repeat(2_000)]).await.expect("there is room again");
    assert_eq!((head(&orders).await, head(&invoices).await), (3, 2));
}

/// Returns criteria that ask for `tags` tags, one each, and for `names` names in one more.
fn criteria(tags: usize, names: usize) -> Vec<dcb::Criterion> {
    let criterion = |tag, name| dcb::Criterion {
        tags_and_names: Some(dcb::TagsAndNamesCriterion { name, tag }),
    };
    let tag = |number: usize| dcb::Tag {
        key: b"order".to_vec(),
        value: number.to_string().into_bytes(),
    };
    let names: Vec<_> = (0..names).map(|number| format!("name-{number}")).collect();
    let named = (!names.is_empty()).then(|| criterion(Vec::new(), names));
    (0..tags)
        .map(|number| criterion(vec![tag(number)], Vec::new()))
        .chain(named)
        .collect()
}

/// Asks for `criteria` with every call that takes some, and returns the answers.
async fn ask_for(channel: &ContextChannel, criteria: &[dcb::Criterion]) -> [(&'static str, Result<(), Status>); 4] {
    let mut store = DcbEventStoreClient::new(channel.clone());
    let source = dcb::SourceEventsRequest {
        from_sequence: 0,
        criterion: criteria.to_vec(),
    };
    let sourced = match store.source(source).await {
        Ok(replies) => replies.into_inner().message().await.map(drop),
        Err(refusal) => Err(refusal),
    };
    let snapshotted = dcb::SnapshottedSourceRequest {
        snapshot_key: b"order-1".to_vec(),
        criterion: criteria.to_vec(),
    };
    let snapshotted = match SnapshottedDcbEventStoreClient::new(channel.clone())
        .source(snapshotted)
        .await
    {
        Ok(replies) => replies.into_inner().message().await.map(drop),
        Err(refusal) => Err(refusal),
    };
    // A stream that is taken says nothing until there is an event.
    let stream = dcb::StreamEventsRequest {
        from_sequence: 0,
        criterion: criteria.to_vec(),
    };
    let streamed = match tokio::time::timeout(QUIET, store.stream(stream)).await {
        Ok(opened) => opened.map(drop),
        Err(_silent) => Ok(()),
    };
    let condition = AppendEventsRequest {
        condition: Some(ConsistencyCondition {
            consistency_marker: 0,
            criterion: criteria.to_vec(),
        }),
        event: Vec::new(),
    };
    let appended = append_tagged(channel, vec![condition]).await;
    [
        ("source", sourced),
        ("snapshotted source", snapshotted),
        ("stream", streamed),
        ("append", appended),
    ]
}

#[tokio::test]
async fn criteria_ask_for_no_more_tags_and_names_than_the_limit() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let empty = dcb::Criterion::default();
    for allowed in [criteria(1_024, 0), criteria(1_000, 24), vec![empty.clone(); 1_024]] {
        for (call, answer) in ask_for(&channel, &allowed).await {
            answer.expect(call);
        }
    }
    for refused in [criteria(1_025, 0), criteria(1_000, 25), vec![empty; 1_025]] {
        for (call, answer) in ask_for(&channel, &refused).await {
            let answer = answer.expect_err(call);
            assert_eq!(
                refusal(&answer),
                (Code::Cancelled, Some(OTHER_ERROR_CODE)),
                "{call}: {answer:?}"
            );
        }
    }
}

#[tokio::test]
async fn the_database_takes_criteria_as_large_as_the_limit_may_be_set() {
    let mut fixture = Fixture::without_servers("node", Access::open()).await;
    fixture.limit_clients(Limits {
        criteria_terms: Limits::HIGHEST_CRITERIA_TERMS,
        ..Limits::default()
    });
    fixture.add_server().await;
    let channel = fixture.context("orders").await;
    for (call, answer) in ask_for(&channel, &criteria(Limits::HIGHEST_CRITERIA_TERMS, 0)).await {
        answer.expect(call);
    }
}

/// Asserts that a handler was refused `asked`, with the code of an instruction that failed.
fn assert_not_taken(ack: &lamport_frontend::proto::grpc::InstructionAck, asked: &str) {
    let code = ack.error.as_ref().map(|error| error.error_code.as_str());
    assert_eq!((ack.success, code), (false, Some(OTHER_ERROR_CODE)), "{asked}: {ack:?}");
}

/// Names no handler may give, to itself or to what it handles, and what is wrong with them.
fn bad_names() -> [(String, &'static str); 3] {
    [
        ("x".repeat(1_025), "a byte too long"),
        ("x".repeat(100_000), "far too long"),
        ("or\0der".to_owned(), "a name the database does not take"),
    ]
}

#[tokio::test]
async fn a_handler_that_gives_a_bad_name_is_refused_and_harms_no_other() {
    let mut fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut command = commands::Handler::connect(channel.clone(), "bad");
    let mut query = queries::Handler::connect(channel.clone(), "bad", "bad");
    let longest = "x".repeat(1_024);
    command.subscribe(&longest).await;
    query.subscribe(&longest).await;

    for (name, wrong) in bad_names() {
        let mut asked = vec![command.subscription(&name, 100)];
        asked.push(command.subscription("fine", 100));
        asked[1].client_id.clone_from(&name);
        asked.push(command.subscription("fine", 100));
        asked[2].component_name.clone_from(&name);
        for subscription in asked {
            let ack = command
                .acknowledged(Some(FromCommandHandler::Subscribe(subscription)))
                .await;
            assert_not_taken(&ack, wrong);
        }
        let mut asked = vec![query.subscription(&name)];
        asked.push(query.subscription("fine"));
        asked[1].client_id.clone_from(&name);
        asked.push(query.subscription("fine"));
        asked[2].component_name.clone_from(&name);
        for subscription in asked {
            let ack = query
                .acknowledged(Some(FromQueryHandler::Subscribe(subscription)))
                .await;
            assert_not_taken(&ack, wrong);
        }
        let permits = FlowControl {
            client_id: name.clone(),
            permits: 1,
        };
        let ack = command
            .acknowledged(Some(FromCommandHandler::FlowControl(permits.clone())))
            .await;
        assert_not_taken(&ack, wrong);
        let ack = query.acknowledged(Some(FromQueryHandler::FlowControl(permits))).await;
        assert_not_taken(&ack, wrong);
    }
    // The stream goes on.
    command.subscribe("still").await;
    query.subscribe("still").await;

    // The handlers of the node still reach the other nodes, all in one statement.
    if common::embedded() {
        return;
    }
    let mut good = commands::handler_of(&channel, "book").await;
    let other = fixture.add_server().await;
    let channel = fixture.channel_to(other, "orders").await;
    let sent = commands::start_once_known(&channel, commands::command("c-1", "book"));
    let received = good.command().await;
    good.answer(&received).await;
    let answer = sent.await.expect("the dispatch goes well");
    assert_eq!(answer.error_code, "", "{answer:?}");
}

#[tokio::test]
async fn a_handler_that_asks_for_no_acknowledgement_has_its_stream_ended_when_refused() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let [(name, _), ..] = bad_names();

    let mut command = commands::Handler::connect(channel.clone(), "a");
    let subscription = command.subscription(&name, 100);
    command
        .send(Some(FromCommandHandler::Subscribe(subscription)), "")
        .await;
    let refused = command.inbound.failure().await;
    assert_eq!(
        refusal(&refused),
        (Code::Cancelled, Some(OTHER_ERROR_CODE)),
        "{refused:?}"
    );

    let mut query = queries::Handler::connect(channel.clone(), "a", "a");
    let subscription = query.subscription(&name);
    query.send(Some(FromQueryHandler::Subscribe(subscription)), "").await;
    let refused = query.inbound.failure().await;
    assert_eq!(
        refusal(&refused),
        (Code::Cancelled, Some(OTHER_ERROR_CODE)),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_handler_subscribes_to_no_more_names_than_the_limit() {
    let mut fixture = Fixture::without_servers("node", Access::open()).await;
    fixture.limit_clients(Limits {
        subscriptions: 2,
        ..Limits::default()
    });
    fixture.add_server().await;
    let channel = fixture.context("orders").await;

    let mut command = commands::Handler::connect(channel.clone(), "a");
    // The same name again is not another.
    for name in ["one", "two", "one"] {
        command.subscribe(name).await;
    }
    let third = command.subscription("three", 100);
    let ack = command.acknowledged(Some(FromCommandHandler::Subscribe(third))).await;
    assert_not_taken(&ack, "a third command");
    command.unsubscribe("one").await;
    command.subscribe("three").await;

    let mut query = queries::Handler::connect(channel.clone(), "a", "a");
    for name in ["one", "two", "one"] {
        query.subscribe(name).await;
    }
    let third = query.subscription("three");
    let ack = query.acknowledged(Some(FromQueryHandler::Subscribe(third))).await;
    assert_not_taken(&ack, "a third query");
    query.unsubscribe("one").await;
    query.subscribe("three").await;

    // Each connection has its own.
    commands::Handler::connect(channel, "b").subscribe("four").await;
}

#[tokio::test]
async fn a_call_names_no_context_longer_than_a_context_may_be() {
    let fixture = Fixture::start().await;
    let (longest, longer) = ("x".repeat(255), "x".repeat(256));
    fixture.context(&longest).await;
    let channel = fixture.channel(&longest).await;
    append(&channel, ["a".to_owned()]).await.unwrap();
    let channel = fixture.channel(&longer).await;
    let refused = append(&channel, ["a".to_owned()]).await.expect_err("no such name");
    assert_eq!(
        refusal(&refused),
        (Code::InvalidArgument, Some(OTHER_ERROR_CODE)),
        "{refused:?}"
    );
}

/// Sends 100 responses of 64 KiB for a query whose sender reads none, and checks that the
/// handler is told to stop and the sender why.
async fn overrun_a_query(sending: ContextChannel, handling: &ContextChannel) {
    let mut handler = queries::Handler::of(handling, "greedy", "app", "all").await;
    // The other node hears of the handler a moment later.
    let (mut responses, query) = loop {
        let mut client = QueryServiceClient::new(sending.clone());
        let asked = queries::asking_for("q-1", "all", -1);
        let opened = tokio::spawn(async move { client.query(asked).await });
        if let Some(query) = handler.query_soon().await {
            // The sender's call returns with the first response.
            handler.respond(&query, 0).await;
            break (opened.await.unwrap().unwrap().into_inner(), query);
        }
    };
    for number in 1..=100 {
        let mut response = handler.response(&query, number);
        response.payload = Some(queries::payload(&"x".repeat(64 * 1_024)));
        handler.send(Some(FromQueryHandler::QueryResponse(response)), "").await;
    }
    handler.cancelled("q-1").await;

    let responses = drain(&mut responses).await;
    let (last, passed) = responses.split_last().expect("responses");
    assert_eq!(last.error_code, "AXONIQ-5002", "{last:?}");
    assert!((16..100).contains(&passed.len()), "{} responses", passed.len());
    assert!(passed.iter().all(|response| response.error_code.is_empty()));
    // The handler goes on with other queries.
    let mut next = queries::ask(handling, queries::asking_for("q-2", "all", -1));
    let query = handler.query().await;
    handler.answer(&query).await;
    assert_eq!(queries::text_of(&next.next().await), "greedy (1)");
}

/// Does the same with updates to a subscription query.
async fn overrun_a_subscription(sending: ContextChannel, handling: &ContextChannel) {
    let mut handler = queries::Handler::of(handling, "greedy", "app", "changes").await;
    let subscription = SubscriptionQuery {
        subscription_identifier: "s-1".to_owned(),
        query_request: Some(queries::query("q-1", "changes")),
        ..SubscriptionQuery::default()
    };
    let permits = SubscriptionQueryRequest {
        request: Some(FromSubscriber::FlowControl(SubscriptionQuery {
            number_of_permits: 1_000,
            ..subscription.clone()
        })),
    };
    let subscribe = SubscriptionQueryRequest {
        request: Some(FromSubscriber::Subscribe(subscription)),
    };
    let mut updates = loop {
        let requests = tokio_stream::iter([permits.clone(), subscribe.clone()]).chain(tokio_stream::pending());
        let mut client = QueryServiceClient::new(sending.clone());
        let updates = client.subscription(requests).await.unwrap().into_inner();
        if let Some(FromSubscriber::Subscribe(_)) = handler.said_soon().await {
            break updates;
        }
    };
    for number in 0..300 {
        let mut update = handler.update("s-1", number);
        update.message_identifier = "x".repeat(64 * 1_024);
        handler.publish(update).await;
        // Slowly enough for the node to pass on all it would.
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
    }
    assert!(matches!(handler.said().await, FromSubscriber::Unsubscribe(_)));
    let mut passed = 0;
    let refused = loop {
        match updates.message().await {
            Ok(update) => assert!(update.is_some(), "the subscription does not end well"),
            Err(refused) => break refused,
        }
        passed += 1;
    };
    assert_eq!(
        refusal(&refused),
        (Code::Cancelled, Some(OTHER_ERROR_CODE)),
        "{refused:?}"
    );
    // Beside the limit, only what the connection takes in without anyone reading it.
    assert!((16..80).contains(&passed), "{passed} updates");
}

#[tokio::test]
async fn what_a_sender_leaves_unread_is_held_up_to_the_limit() {
    let mut fixture = Fixture::without_servers("node", Access::open()).await;
    fixture.limit_clients(Limits {
        unread_bytes: 1_024 * 1_024,
        ..Limits::default()
    });
    fixture.add_server().await;
    let channel = fixture.context("orders").await;
    overrun_a_query(channel.clone(), &channel).await;
    overrun_a_subscription(channel.clone(), &channel).await;
    if common::embedded() {
        return;
    }
    let other = fixture.add_server().await;
    let sending = fixture.channel_to(other, "orders").await;
    overrun_a_query(sending.clone(), &channel).await;
    overrun_a_subscription(sending, &channel).await;
}

#[tokio::test]
async fn permits_beyond_what_can_be_counted_are_as_good_as_all_there_are() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut store = EventStoreClient::new(channel.clone());
    let append = |payload: &str| tokio_stream::iter([event(payload, 1)]);
    store.append_event(append("a")).await.unwrap();

    let events = |permits| GetEventsRequest {
        number_of_permits: permits,
        ..GetEventsRequest::default()
    };
    let rows = |permits| QueryEventsRequest {
        query: "token >= 0".to_owned(),
        live_events: true,
        number_of_permits: permits,
        ..QueryEventsRequest::default()
    };
    let (more_events, asked) = tokio::sync::mpsc::unbounded_channel();
    more_events.send(events(i64::MAX)).unwrap();
    let asked = tokio_stream::wrappers::UnboundedReceiverStream::new(asked);
    let mut tracked = store.list_events(asked).await.unwrap().into_inner();
    let (more_rows, asked) = tokio::sync::mpsc::unbounded_channel();
    more_rows.send(rows(i64::MAX)).unwrap();
    let asked = tokio_stream::wrappers::UnboundedReceiverStream::new(asked);
    let mut queried = store.query_events(asked).await.unwrap().into_inner();
    assert_eq!(common::next(&mut tracked).await.token, 0);
    // The columns, then the row and the count of rows, in whichever messages they come.
    common::take(&mut queried, 2).await;

    for permits in [i64::MAX, i64::MAX, -1, i64::MIN] {
        more_events.send(events(permits)).unwrap();
        more_rows.send(rows(permits)).unwrap();
    }
    // Permits below zero take nothing from those that follow, the first ones included.
    let mut below = {
        let mut store = store.clone();
        let asked = tokio_stream::iter([events(i64::MIN), events(-10), events(1)]);
        common::subscribe(async move { store.list_events(asked.chain(tokio_stream::pending())).await })
    };
    assert_eq!(below.next().await.token, 0);
    let mut below = {
        let mut store = store.clone();
        let asked = tokio_stream::iter([rows(i64::MIN), rows(-10), rows(1)]);
        common::subscribe(async move { store.query_events(asked.chain(tokio_stream::pending())).await })
    };
    below.take(2).await;

    // The permits arrive apart from the append, so it is made once they have.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    store.append_event(append("b")).await.unwrap();
    assert_eq!(common::next(&mut tracked).await.token, 1);
    common::next(&mut queried).await;
}

/// An application on its platform stream.
struct Application {
    says: tokio::sync::mpsc::UnboundedSender<PlatformInboundInstruction>,
    told: tonic::Streaming<PlatformOutboundInstruction>,
}

impl Application {
    async fn open(channel: &ContextChannel) -> Self {
        let (says, said) = tokio::sync::mpsc::unbounded_channel();
        let said = tokio_stream::wrappers::UnboundedReceiverStream::new(said);
        let mut client = PlatformServiceClient::new(channel.clone());
        let told = client.open_stream(said).await.unwrap().into_inner();
        Self { says, told }
    }

    fn say(&self, request: FromApplication, id: &str) {
        let instruction = PlatformInboundInstruction {
            instruction_id: id.to_owned(),
            request: Some(request),
        };
        self.says.send(instruction).unwrap();
    }

    /// Says something and returns the error code it is refused with, if it is.
    async fn refused(&mut self, request: FromApplication) -> Option<String> {
        self.say(request, "asked");
        loop {
            if let Some(ToApplication::Ack(ack)) = common::next(&mut self.told).await.request {
                assert_eq!(
                    (ack.instruction_id.as_str(), ack.success),
                    ("asked", ack.error.is_none())
                );
                return ack.error.map(|error| error.error_code);
            }
        }
    }
}

fn named(component: &str) -> FromApplication {
    FromApplication::Register(ClientIdentification {
        client_id: "client".to_owned(),
        component_name: component.to_owned(),
        ..ClientIdentification::default()
    })
}

fn reported(processor: &str, mode: usize) -> FromApplication {
    FromApplication::EventProcessorInfo(EventProcessorInfo {
        processor_name: processor.to_owned(),
        mode: "x".repeat(mode),
        ..EventProcessorInfo::default()
    })
}

#[tokio::test]
async fn an_application_reports_no_more_than_the_limits() {
    let mut fixture = Fixture::without_servers("reporting", Access::open()).await;
    fixture.limit_clients(Limits {
        report_bytes: 128 * 1_024,
        ..Limits::default()
    });
    fixture.add_server().await;
    let channel = fixture.context("orders").await;
    let refused = Some(OTHER_ERROR_CODE.to_owned());
    let mut application = Application::open(&channel).await;

    // What it calls itself is a label of metrics that never expire.
    let too_long = "n".repeat(1_025);
    assert_eq!(application.refused(named(&too_long)).await, refused);
    let longest = "n".repeat(1_024);
    assert_eq!(application.refused(named(&longest)).await, None);
    let scraped = reqwest::get(fixture.metrics(0)).await.unwrap().text().await.unwrap();
    assert!(scraped.contains(&longest) && !scraped.contains(&too_long));

    assert_eq!(application.refused(reported(&too_long, 0)).await, refused);
    assert_eq!(application.refused(reported("large", 40 * 1_024)).await, None);
    assert_eq!(application.refused(reported("larger", 40 * 1_024)).await, refused);
    // A report replaces the one before it, and is not counted beside it.
    for _ in 0..5 {
        assert_eq!(application.refused(reported("large", 40 * 1_024)).await, None);
    }
    assert_eq!(application.refused(reported("large", 70 * 1_024)).await, refused);
    assert_eq!(application.refused(reported("large", 1)).await, None);
    assert_eq!(application.refused(reported("larger", 40 * 1_024)).await, None);

    // Many small ones cost the node more than their bytes.
    let mut taken = 0;
    while application.refused(reported(&format!("p-{taken}"), 0)).await.is_none() {
        taken += 1;
        assert!(taken < 1_000, "{taken} reports and no end");
    }

    // Without an identifier to refuse, the stream ends.
    let mut application = Application::open(&channel).await;
    application.say(named(&too_long), "");
    let ended = application.told.message().await.expect_err("the name is too long");
    assert_eq!(refusal(&ended), (Code::Cancelled, Some(OTHER_ERROR_CODE)), "{ended:?}");
}

#[tokio::test]
async fn a_subscriber_is_heard_while_it_leaves_updates_unread() {
    let fixture = Fixture::start().await;
    let channel = fixture.context("orders").await;
    let mut handler = queries::Handler::of(&channel, "handler", "app", "changes").await;
    let subscription = SubscriptionQuery {
        subscription_identifier: "s-1".to_owned(),
        query_request: Some(queries::query("q-1", "changes")),
        ..SubscriptionQuery::default()
    };
    let permits = |permits| SubscriptionQueryRequest {
        request: Some(FromSubscriber::FlowControl(SubscriptionQuery {
            number_of_permits: permits,
            ..SubscriptionQuery::default()
        })),
    };
    let (says, said) = tokio::sync::mpsc::unbounded_channel();
    says.send(permits(32)).unwrap();
    let subscribe = FromSubscriber::Subscribe(subscription);
    says.send(SubscriptionQueryRequest {
        request: Some(subscribe),
    })
    .unwrap();
    let said = tokio_stream::wrappers::UnboundedReceiverStream::new(said);
    let mut client = QueryServiceClient::new(channel.clone());
    let mut updates = client.subscription(said).await.unwrap().into_inner();
    assert!(matches!(handler.said().await, FromSubscriber::Subscribe(_)));

    // More than the connection takes in while nobody reads.
    let large = |number| {
        let mut update = handler.update("s-1", number);
        update.message_identifier = "x".repeat(256 * 1_024);
        update
    };
    for number in 0..32 {
        handler.publish(large(number)).await;
    }
    let pause = std::time::Duration::from_millis(500);
    tokio::time::sleep(pause).await;
    says.send(permits(16)).unwrap();
    tokio::time::sleep(pause).await;
    handler.publish(large(32)).await;
    assert_eq!(common::take(&mut updates, 33).await.len(), 33);

    // It is heard when it leaves, too.
    for number in 33..48 {
        handler.publish(large(number)).await;
    }
    tokio::time::sleep(pause).await;
    drop(says);
    assert!(matches!(handler.said().await, FromSubscriber::Unsubscribe(_)));
}

#[tokio::test]
async fn an_answer_of_another_application_does_not_hide_that_one_was_cut_off_on_its_node() {
    let mut fixture = Fixture::without_servers("node", Access::open()).await;
    if common::embedded() {
        return;
    }
    fixture.add_server().await;
    fixture.limit_clients(Limits {
        unread_bytes: 1,
        ..Limits::default()
    });
    let limited = fixture.add_server().await;
    let sending = fixture.context("orders").await;
    let handling = fixture.channel_to(limited, "orders").await;
    let mut greedy = queries::Handler::of(&handling, "greedy", "greedy", "all").await;
    let mut modest = queries::Handler::of(&sending, "modest", "modest", "all").await;

    // Until the sender's node knows both handlers.
    let mut asked = 0;
    let (mut responses, query, other) = loop {
        asked += 1;
        assert!(asked < 100, "the handlers do not learn of each other");
        let id = format!("q-{asked}");
        let mut responses = queries::ask(&sending, queries::asking_for(&id, "all", -1));
        let query = modest.query().await;
        if let Some(other) = greedy.query_soon().await {
            break (responses, query, other);
        }
        modest.answer(&query).await;
        responses.drain().await;
    };
    // Faster than its node passes them on.
    for number in 0..200 {
        let mut response = greedy.response(&other, number);
        response.payload = Some(queries::payload(&"x".repeat(64 * 1_024)));
        greedy.send(Some(FromQueryHandler::QueryResponse(response)), "").await;
    }
    greedy.cancelled(&other.message_identifier).await;
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    modest.answer(&query).await;
    let responses = responses.drain().await;
    let last = responses.last().expect("responses");
    assert_eq!(last.error_code, "AXONIQ-5002", "{} responses", responses.len());
}

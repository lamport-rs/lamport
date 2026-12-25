//! The scenarios of the connector's `ETChannelTest`, one to one.
//!
//! Each test names the connector scenario it stands for. The connector runs these against a
//! context that stores aggregate events, where events can be deleted and replaced. Lamport
//! has only DCB contexts, and the events of a DCB context cannot be transformed: every
//! scenario comes down to the refusal the connector is given, and to the events being left
//! as they were.

use lamport_frontend::proto::compat::{ERROR_CODE_METADATA_KEY, OTHER_ERROR_CODE};
use lamport_frontend::proto::grpc::SerializedObject;
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::event_transformation_service_client::EventTransformationServiceClient;
use lamport_frontend::proto::grpc::event::{
    ApplyTransformationRequest, Event, EventWithToken, GetEventsRequest, StartTransformationRequest, TransformationId,
};
use lamport_tests::{ContextChannel, Subscription, Target, subscribe};
use tokio_stream::StreamExt as _;
use tonic::{Code, Status};

type Transformer = EventTransformationServiceClient<ContextChannel>;

const COUNT: usize = 400;
const ORIGINAL_EVENT_PREFIX: &str = "event ";

/// The event the connector's test builds: a payload and nothing else.
fn event(payload: &str) -> Event {
    Event {
        payload: Some(SerializedObject {
            data: payload.as_bytes().to_vec(),
            ..SerializedObject::default()
        }),
        ..Event::default()
    }
}

/// Starts the server and appends the events every scenario begins with.
async fn with_events() -> (Target, Transformer) {
    let target = Target::start().await;
    let events: Vec<Event> = (0..COUNT)
        .map(|index| event(&format!("{ORIGINAL_EVENT_PREFIX}{index}")))
        .collect();
    EventStoreClient::new(target.channel().await)
        .append_event(tokio_stream::iter(events))
        .await
        .expect("the events are appended");
    let transformer = EventTransformationServiceClient::new(target.channel().await);
    (target, transformer)
}

/// Asserts what a client acts on, the status and the error code. The wording is each server's own.
fn assert_not_supported(refusal: &Status) {
    assert_eq!(refusal.code(), Code::Cancelled);
    assert_eq!(
        refusal.metadata().get(ERROR_CODE_METADATA_KEY).expect("an error code"),
        OTHER_ERROR_CODE
    );
}

/// Starts a transformation the way the connector does, and expects the refusal.
async fn assert_cannot_start(transformer: &mut Transformer, description: &str) {
    let refusal = transformer
        .start_transformation(StartTransformationRequest {
            description: description.to_owned(),
        })
        .await
        .expect_err("a DCB context has no transformations");
    assert_not_supported(&refusal);
}

/// Opens the event stream the way the connector's `openStream(-1, 32)` does.
async fn stream(target: &Target) -> Subscription<EventWithToken> {
    let mut store = EventStoreClient::new(target.channel().await);
    let request = GetEventsRequest {
        tracking_token: 0,
        number_of_permits: i64::try_from(COUNT).expect("the count fits"),
        ..GetEventsRequest::default()
    };
    subscribe(async move {
        store
            .list_events(tokio_stream::iter(vec![request]).chain(tokio_stream::pending()))
            .await
    })
}

/// Asserts that every event still carries its original payload.
async fn assert_no_event_transformed(target: &Target) {
    let events = stream(target).await.take(COUNT).await;
    for stored in events {
        let payload = stored.event.expect("an event").payload.expect("a payload");
        assert_eq!(
            String::from_utf8_lossy(&payload.data),
            format!("{ORIGINAL_EVENT_PREFIX}{}", stored.token)
        );
        assert_ne!(payload.r#type, "empty", "a deleted event would have this payload type");
    }
}

/// Connector scenario: `ETChannelTest#deleteAll`.
///
/// The connector expects every event to be deleted. A DCB context refuses the transformation.
#[tokio::test]
async fn delete_all_is_refused() {
    let (target, mut transformer) = with_events().await;

    assert_cannot_start(&mut transformer, "Transformation test").await;

    assert_no_event_transformed(&target).await;
}

/// Connector scenario: `ETChannelTest#replaceAll`.
///
/// The connector expects every event to be replaced. A DCB context refuses the
/// transformation, and applying one that cannot exist is refused as well.
#[tokio::test]
async fn replace_all_is_refused() {
    let (target, mut transformer) = with_events().await;

    assert_cannot_start(&mut transformer, "Replacement 1").await;
    let refusal = transformer
        .apply_transformation(ApplyTransformationRequest {
            transformation_id: Some(TransformationId {
                id: "replacement-1".to_owned(),
            }),
            last_sequence: i64::try_from(COUNT).expect("the count fits") - 1,
        })
        .await
        .expect_err("there is nothing to apply");
    assert_not_supported(&refusal);

    assert_no_event_transformed(&target).await;
}

/// Connector scenario: `ETChannelTest#cancel`.
///
/// The connector cancels a transformation before applying it and expects the events
/// untouched. On a DCB context there is no transformation to cancel, and the events are
/// untouched all the same.
#[tokio::test]
async fn cancel_leaves_events_untouched() {
    let (target, mut transformer) = with_events().await;

    assert_cannot_start(&mut transformer, "Replacement 1").await;
    let listed = subscribe({
        let mut transformer = transformer.clone();
        async move { transformer.transformations(()).await }
    })
    .drain()
    .await;
    assert_eq!(listed, [], "there is no active transformation to cancel");
    let cancelled = subscribe(async move {
        transformer
            .cancel_transformation(TransformationId {
                id: "replacement-1".to_owned(),
            })
            .await
    })
    .drain()
    .await;
    assert_eq!(cancelled, []);

    assert_no_event_transformed(&target).await;
}

/// Connector scenario: `ETChannelTest#fluentApiTest`.
///
/// The connector reads the events, deletes every other one, and expects those deleted. A
/// DCB context serves the read and refuses the transformation.
#[tokio::test]
async fn fluent_api_transformation_is_refused() {
    let (target, mut transformer) = with_events().await;
    let even: Vec<i64> = stream(&target)
        .await
        .take(COUNT)
        .await
        .iter()
        .map(|stored| stored.token)
        .filter(|token| token % 2 == 0)
        .collect();
    assert_eq!(even.len(), COUNT / 2);

    assert_cannot_start(&mut transformer, "desc").await;

    assert_no_event_transformed(&target).await;
}

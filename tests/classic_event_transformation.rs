//! The scenarios of the connector's `ETChannelTest` on a classic context.
//!
//! The connector runs this class against a classic context, one that stores aggregate
//! events, where events can be deleted and replaced. Each test here names the connector
//! scenario it is the classic version of, asserts what the connector's test asserts, and
//! makes the calls the connector makes, in its order. They pass against Axon Server.
//! `event_transformation.rs` holds the same scenarios as a DCB context answers them: with a
//! refusal.
//!
//! Lamport has neither a classic context nor transformations yet, so every test is ignored
//! until it has. To run them against Axon Server:
//!
//! ```text
//! LAMPORT_TEST_SERVER=http://localhost:8124,http://localhost:8024 \
//!   cargo test -p lamport-tests --test classic_event_transformation -- --ignored
//! ```

use std::time::Duration;

use lamport_frontend::proto::grpc::SerializedObject;
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::event_transformation_service_client::EventTransformationServiceClient;
use lamport_frontend::proto::grpc::event::transform_request::Request as Change;
use lamport_frontend::proto::grpc::event::{
    ApplyTransformationRequest, DeletedEvent, Event, EventWithToken, StartTransformationRequest, TransformRequest,
    TransformRequestAck, TransformationId, TransformationState, TransformedEvent,
};
use lamport_tests::connector::EventStream;
use lamport_tests::{ContextChannel, Subscription, Target, subscribe};
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;

type Transformer = EventTransformationServiceClient<ContextChannel>;
type Store = EventStoreClient<ContextChannel>;

const COUNT: i64 = 400;
const TRANSFORMED_EVENT_PREFIX: &str = "Transformed event ";
const ORIGINAL_EVENT_PREFIX: &str = "event ";

/// The payload type Axon Server gives an event that a transformation deleted.
const DELETED_PAYLOAD_TYPE: &str = "empty";

/// How long the connector's test waits for a transformation to reach a state.
const STATE_REACHED_WITHIN: Duration = Duration::from_secs(60);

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

/// Starts the server and appends the events every scenario begins with. The target is the
/// scenario's turn on the server, so a test keeps it to its end.
async fn with_events() -> (Target, Store, Transformer) {
    let target = Target::start_classic().await;
    let events: Vec<Event> = (0..COUNT)
        .map(|index| event(&format!("{ORIGINAL_EVENT_PREFIX}{index}")))
        .collect();
    let mut store = EventStoreClient::new(target.channel().await);
    let appended = store
        .append_event(tokio_stream::iter(events))
        .await
        .expect("the events are appended")
        .into_inner();
    assert!(appended.success);
    let transformer = EventTransformationServiceClient::new(target.channel().await);
    (target, store, transformer)
}

/// Starts a transformation the way the connector's `newTransformation(description)` does,
/// and returns its identifier.
async fn new_transformation(transformer: &mut Transformer, description: &str) -> String {
    transformer
        .start_transformation(StartTransformationRequest {
            description: description.to_owned(),
        })
        .await
        .expect("the transformation starts")
        .into_inner()
        .id
}

/// The changes of a transformation as the connector's `ActiveTransformation.transform` sends
/// them: on one stream, numbered on from the last change the transformation holds.
struct Appender {
    id: String,
    /// The sequence of the last change the transformation held when the stream was opened.
    held: i64,
    /// The sequence of the last change sent.
    sequence: i64,
    requests: mpsc::UnboundedSender<TransformRequest>,
    acknowledgements: Subscription<TransformRequestAck>,
}

impl Appender {
    /// Opens the stream of changes for the transformation `id`, which holds changes up to
    /// the sequence `held`: -1 for a new one.
    fn open(transformer: &Transformer, id: &str, held: i64) -> Self {
        let mut transformer = transformer.clone();
        let (requests, outbound) = mpsc::unbounded_channel();
        let acknowledgements = subscribe(async move {
            transformer
                .transform_events(UnboundedReceiverStream::new(outbound))
                .await
        });
        Self {
            id: id.to_owned(),
            held,
            sequence: held,
            requests,
            acknowledgements,
        }
    }

    fn send(&mut self, change: Change) {
        self.sequence += 1;
        let request = TransformRequest {
            transformation_id: Some(TransformationId { id: self.id.clone() }),
            sequence: self.sequence,
            request: Some(change),
        };
        self.requests.send(request).expect("the stream of changes is open");
    }

    /// Asks for the event at `token` to be deleted.
    fn delete_event(&mut self, token: i64) {
        self.send(Change::DeleteEvent(DeletedEvent { token }));
    }

    /// Asks for the event at `token` to be replaced by `replacement`.
    fn replace_event(&mut self, token: i64, replacement: Event) {
        let event = Some(replacement);
        self.send(Change::ReplaceEvent(TransformedEvent { token, event }));
    }

    /// Waits until every change is acknowledged, then completes the stream, as the connector
    /// does. Returns the sequence of the last change.
    async fn complete(mut self) -> i64 {
        let sent = usize::try_from(self.sequence - self.held).expect("changes are numbered upward");
        let acknowledged: Vec<i64> = self
            .acknowledgements
            .take(sent)
            .await
            .iter()
            .map(|acknowledgement| acknowledgement.sequence)
            .collect();
        assert_eq!(
            acknowledged,
            (self.held + 1..=self.sequence).collect::<Vec<i64>>(),
            "the server acknowledges each change by its sequence, in order"
        );
        drop(self.requests);
        let failure = self.acknowledgements.ended().await;
        assert!(
            failure.is_none(),
            "the stream of changes ends without a failure: {failure:?}"
        );
        self.sequence
    }
}

/// Lists the transformations of the context, as the connector's `transformations()` does.
async fn transformations(transformer: &Transformer) -> Vec<(String, TransformationState, i64)> {
    let mut transformer = transformer.clone();
    subscribe(async move { transformer.transformations(()).await })
        .drain()
        .await
        .into_iter()
        .map(|listed| {
            let state = listed.state();
            let id = listed.transformation_id.expect("a transformation has an identifier").id;
            (id, state, listed.sequence)
        })
        .collect()
}

/// Asserts that the transformation `id` is listed, which the connector looks up after it
/// applied or cancelled one.
async fn assert_listed(transformer: &Transformer, id: &str) {
    let listed = transformations(transformer).await;
    assert!(
        listed.iter().any(|(listed, _, _)| listed == id),
        "the transformation {id} is listed: {listed:?}"
    );
}

/// Applies a transformation the way the connector's `startApplying()` does: it names the
/// sequence of the last change, and returns once the server took the request.
async fn start_applying(transformer: &Transformer, id: &str, last_sequence: i64) {
    let request = ApplyTransformationRequest {
        transformation_id: Some(TransformationId { id: id.to_owned() }),
        last_sequence,
    };
    let mut applying = transformer.clone();
    let _nothing_is_sent = subscribe(async move { applying.apply_transformation(request).await })
        .drain()
        .await;
    assert_listed(transformer, id).await;
}

/// Cancels a transformation the way the connector's `ActiveTransformation.cancel()` does.
async fn cancel(transformer: &Transformer, id: &str) {
    let request = TransformationId { id: id.to_owned() };
    let mut cancelling = transformer.clone();
    let _nothing_is_sent = subscribe(async move { cancelling.cancel_transformation(request).await })
        .drain()
        .await;
    assert_listed(transformer, id).await;
}

/// Waits until the first transformation listed is in `state`, looking every 10 milliseconds
/// as the connector's `waitForTransformationState` does.
async fn until_state(transformer: &Transformer, state: TransformationState) {
    let deadline = tokio::time::Instant::now() + STATE_REACHED_WITHIN;
    loop {
        let listed = transformations(transformer).await;
        let (_, first, _) = listed.first().expect("a transformation is listed");
        if *first == state {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the transformation reaches {state:?} in time: {listed:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Reads every event the way the connector's `openStream(-1, 32)` does, and asserts that
/// they come in the order of their tokens.
async fn read_all(store: &Store) -> Vec<EventWithToken> {
    let events = EventStream::open(store, -1, 32)
        .take(usize::try_from(COUNT).expect("the count fits"))
        .await;
    let tokens: Vec<i64> = events.iter().map(|stored| stored.token).collect();
    assert_eq!(tokens, (0..COUNT).collect::<Vec<i64>>());
    events
}

fn payload(stored: &EventWithToken) -> &SerializedObject {
    let event = stored.event.as_ref().expect("an event");
    event.payload.as_ref().expect("a payload")
}

fn assert_event_deleted(stored: &EventWithToken) {
    assert_eq!(payload(stored).r#type, DELETED_PAYLOAD_TYPE, "event {}", stored.token);
}

fn assert_event_not_transformed(stored: &EventWithToken) {
    assert_eq!(
        String::from_utf8_lossy(&payload(stored).data),
        format!("{ORIGINAL_EVENT_PREFIX}{}", stored.token)
    );
}

fn assert_event_transformed(stored: &EventWithToken) {
    assert_eq!(
        String::from_utf8_lossy(&payload(stored).data),
        format!("{TRANSFORMED_EVENT_PREFIX}{}", stored.token)
    );
}

/// Connector scenario: `ETChannelTest#deleteAll`.
///
/// The classic version. A transformation deletes every event, and once it is applied a
/// stream reads each event with the payload type of a deleted one. A DCB context refuses the
/// transformation.
#[tokio::test]
#[ignore = "needs event transformations on a classic context: parity step 7"]
async fn delete_all() {
    let (_target, store, mut transformer) = with_events().await;

    let id = new_transformation(&mut transformer, "Transformation test").await;
    let mut appender = Appender::open(&transformer, &id, -1);
    for token in 0..COUNT {
        appender.delete_event(token);
    }
    let last = appender.complete().await;
    start_applying(&transformer, &id, last).await;
    until_state(&transformer, TransformationState::Applied).await;

    for stored in read_all(&store).await {
        assert_event_deleted(&stored);
    }
}

/// Connector scenario: `ETChannelTest#replaceAll`.
///
/// The classic version. A transformation replaces every event, and once it is applied a
/// stream reads each event with its new payload. A DCB context refuses the transformation.
#[tokio::test]
#[ignore = "needs event transformations on a classic context: parity step 7"]
async fn replace_all() {
    let (_target, store, mut transformer) = with_events().await;

    let id = new_transformation(&mut transformer, "Replacement 1").await;
    let mut appender = Appender::open(&transformer, &id, -1);
    for token in 0..COUNT {
        appender.replace_event(token, event(&format!("{TRANSFORMED_EVENT_PREFIX}{token}")));
    }
    let last = appender.complete().await;
    start_applying(&transformer, &id, last).await;
    until_state(&transformer, TransformationState::Applied).await;

    for stored in read_all(&store).await {
        assert_event_transformed(&stored);
    }
}

/// Connector scenario: `ETChannelTest#cancel`.
///
/// The classic version. A transformation that would replace every event is cancelled before
/// it is applied: the connector finds it as the active one, with the sequence of its last
/// change, cancels it, and reads every event as it was. A DCB context has no transformation
/// to cancel.
#[tokio::test]
#[ignore = "needs event transformations on a classic context: parity step 7"]
async fn cancel_leaves_events_untouched() {
    let (_target, store, mut transformer) = with_events().await;

    let id = new_transformation(&mut transformer, "Replacement 1").await;
    let mut appender = Appender::open(&transformer, &id, -1);
    for token in 0..COUNT {
        appender.replace_event(token, event(&format!("{TRANSFORMED_EVENT_PREFIX}{token}")));
    }
    let last = appender.complete().await;

    let active: Vec<(String, TransformationState, i64)> = transformations(&transformer)
        .await
        .into_iter()
        .filter(|(_, state, _)| *state == TransformationState::Active)
        .collect();
    assert_eq!(active, [(id.clone(), TransformationState::Active, last)]);
    cancel(&transformer, &id).await;
    until_state(&transformer, TransformationState::Cancelled).await;

    for stored in read_all(&store).await {
        assert_event_not_transformed(&stored);
    }
}

/// Connector scenario: `ETChannelTest#fluentApiTest`.
///
/// The classic version. The connector starts a transformation, reads the events up to the
/// last token, asks for every other one to be deleted as it reads it, and applies. A stream
/// then reads those as deleted and the others as they were. A DCB context serves the read
/// and refuses the transformation.
#[tokio::test]
#[ignore = "needs event transformations on a classic context: parity step 7"]
async fn fluent_api_transformation() {
    let (_target, store, mut transformer) = with_events().await;

    let id = new_transformation(&mut transformer, "desc").await;
    let mut appender = Appender::open(&transformer, &id, -1);
    // The connector's `EventSources.range(.., -1, COUNT - 1)` reads through `openStream(-1, 10)`.
    let mut range = EventStream::open(&store, -1, 10);
    for _ in 0..COUNT {
        let read = range.next().await;
        if read.token % 2 == 0 {
            appender.delete_event(read.token);
        }
    }
    range.close();
    let last = appender.complete().await;
    assert_eq!(last, COUNT / 2 - 1, "every other event is to be deleted");
    start_applying(&transformer, &id, last).await;
    until_state(&transformer, TransformationState::Applied).await;

    for stored in read_all(&store).await {
        if stored.token % 2 == 0 {
            assert_event_deleted(&stored);
        } else {
            assert_event_not_transformed(&stored);
        }
    }
}

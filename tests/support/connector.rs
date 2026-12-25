//! What the classic scenarios share: a stream of events read the way the connector reads it.

use std::time::Duration;

use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::{EventWithToken, GetEventsRequest};
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::Status;

use crate::{ContextChannel, Subscription, subscribe};

/// The smallest buffer the connector keeps for a stream of events, whatever it is asked for.
const SMALLEST_BUFFER: i64 = 64;

/// The fewest events the connector consumes before it asks for as many again.
const SMALLEST_REFILL: i64 = 16;

/// A stream of events as the connector's `EventChannel.openStream(token, bufferSize)` reads it.
///
/// The connector asks for the events after `token`, so its first request names `token + 1`
/// with as many permits as its buffer holds, and each time it has consumed a refill batch it
/// asks for that many more. A test reads through this to make the same requests.
pub struct EventStream {
    events: Subscription<EventWithToken>,
    requests: mpsc::UnboundedSender<GetEventsRequest>,
    refill: i64,
    consumed: i64,
}

impl EventStream {
    /// Opens the stream of the events after `token`, with a buffer of `buffer` events.
    pub fn open(store: &EventStoreClient<ContextChannel>, token: i64, buffer: i64) -> Self {
        let mut store = store.clone();
        let (requests, outbound) = mpsc::unbounded_channel();
        let first = GetEventsRequest {
            tracking_token: token + 1,
            number_of_permits: buffer.max(SMALLEST_BUFFER),
            client_id: "lamport-tests".to_owned(),
            component_name: "lamport-tests".to_owned(),
            ..GetEventsRequest::default()
        };
        requests.send(first).expect("the receiver is held below");
        let events = subscribe(async move { store.list_events(UnboundedReceiverStream::new(outbound)).await });
        Self {
            events,
            requests,
            // The connector's default: an eighth of the buffer it was asked for.
            refill: buffer.min((buffer >> 3).max(SMALLEST_REFILL)).max(SMALLEST_REFILL),
            consumed: 0,
        }
    }

    /// Counts an event as consumed, and asks for a refill batch more once one was consumed.
    fn consume(&mut self, event: EventWithToken) -> EventWithToken {
        self.consumed += 1;
        if self.consumed == self.refill {
            self.consumed = 0;
            let more = GetEventsRequest {
                number_of_permits: self.refill,
                ..GetEventsRequest::default()
            };
            // A stream that has ended takes no more requests, and the next read says so.
            let _ended = self.requests.send(more);
        }
        event
    }

    /// Reads the next event, failing the test if none arrives in time.
    pub async fn next(&mut self) -> EventWithToken {
        let event = self.events.next().await;
        self.consume(event)
    }

    /// Reads the next event if one arrives within `wait`. `None` also covers a stream that
    /// has ended or failed.
    pub async fn next_within(&mut self, wait: Duration) -> Option<EventWithToken> {
        let event = self.events.next_within(wait).await?;
        Some(self.consume(event))
    }

    /// Reads `count` events.
    pub async fn take(&mut self, count: usize) -> Vec<EventWithToken> {
        let mut events = Vec::with_capacity(count);
        for _ in 0..count {
            events.push(self.next().await);
        }
        events
    }

    /// Asserts that the stream stays open without producing an event.
    pub async fn assert_quiet(&mut self) {
        self.events.assert_quiet().await;
    }

    /// Waits for the stream to end, with a failure or without, and returns the failure.
    pub async fn ended(&mut self) -> Option<Status> {
        self.events.ended().await
    }

    /// Closes the stream from the client's side.
    pub fn close(self) {
        self.events.close();
    }
}

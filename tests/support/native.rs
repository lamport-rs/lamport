//! Clients of Lamport's own protocol.

use lamport_frontend_native::CONTEXT_METADATA_KEY;
use lamport_frontend_native::proto::events_client::EventsClient;
use lamport_frontend_native::proto::{Criterion, Event, Tag};
use tonic::metadata::{Ascii, MetadataValue};
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;
use tonic::{Request, Status};

use crate::Fixture;

/// A client whose calls carry the same metadata.
pub type Events = EventsClient<InterceptedService<Channel, WithMetadata>>;

/// Adds the context of a call and what its caller presents.
#[derive(Debug, Clone)]
pub struct WithMetadata(Vec<(&'static str, MetadataValue<Ascii>)>);

impl Interceptor for WithMetadata {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        for (key, value) in &self.0 {
            request.metadata_mut().insert(*key, value.clone());
        }
        Ok(request)
    }
}

/// Returns a client of `server` whose calls carry `metadata`.
pub async fn client_with(fixture: &Fixture, server: usize, metadata: &[(&'static str, &str)]) -> Events {
    let endpoint = Channel::from_shared(fixture.grpc(server)).expect("valid endpoint");
    let channel = endpoint.connect().await.expect("server accepts");
    let metadata = metadata
        .iter()
        .map(|(key, value)| (*key, MetadataValue::try_from(*value).expect("metadata is ASCII")))
        .collect();
    EventsClient::with_interceptor(channel, WithMetadata(metadata))
}

/// Returns a client of `server` for `context`.
pub async fn client(fixture: &Fixture, server: usize, context: &str) -> Events {
    client_with(fixture, server, &[(CONTEXT_METADATA_KEY, context)]).await
}

/// The tag `order` with the value `order`.
pub fn order_tag(order: &str) -> Tag {
    Tag {
        key: b"order".to_vec(),
        value: order.as_bytes().to_vec(),
    }
}

/// Selects the events of `names` with the tag `order` of `order`, if given.
pub fn criterion(names: &[&str], order: Option<&str>) -> Criterion {
    Criterion {
        tags: order.map(order_tag).into_iter().collect(),
        names: names.iter().map(|name| (*name).to_owned()).collect(),
    }
}

/// An event named `name` of the order `order`.
pub fn order_event(name: &str, order: &str) -> Event {
    Event {
        identifier: format!("{name}-{order}"),
        time: 1_000,
        name: name.to_owned(),
        tags: vec![order_tag(order)],
        ..Event::default()
    }
}

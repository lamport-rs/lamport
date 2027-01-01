//! The client that appends and reads events.

use std::time::Duration;

use lamport_frontend::proto::events::append_response::Outcome;
use lamport_frontend::proto::events::events_service_client::EventsServiceClient;
use lamport_frontend::proto::events::find_request::Of;
use lamport_frontend::proto::events::{
    AppendRequest, Appended, Condition, Criterion, Event, FindRequest, FollowRequest, FollowResponse, ReadRequest,
    ReadResponse, StoredEvent, Tag,
};
use lamport_server::{Database, Password, PostgresServer};
use lamport_testing::{PASSWORD, Postgres};
use sqlx::Connection as _;
use sqlx::postgres::{PgConnectOptions, PgConnection};
use tonic::{Request, Status, Streaming};

use super::{InDefault, Node, channel, in_default, soon};

pub type Events = EventsServiceClient<InDefault>;

/// Runs each test on both databases.
macro_rules! on_both_databases {
    ($($test:ident),* $(,)?) => {
        mod turso {
            $(
                #[tokio::test]
                async fn $test() {
                    super::$test(crate::support::events::Storage::turso()).await;
                }
            )*
        }

        mod postgres {
            $(
                #[tokio::test]
                async fn $test() {
                    super::$test(crate::support::events::Storage::postgres().await).await;
                }
            )*
        }
    };
}
pub(crate) use on_both_databases;

/// A database that no other test uses.
pub struct Storage {
    database: Database,
    /// Removed when this is dropped.
    postgres: Option<Postgres>,
}

impl Storage {
    pub fn turso() -> Self {
        Self {
            database: Database::Embedded { path: None },
            postgres: None,
        }
    }

    pub async fn postgres() -> Self {
        let postgres = Postgres::start().await;
        Self {
            database: postgres_on(postgres.port()),
            postgres: Some(postgres),
        }
    }

    /// The port of PostgreSQL, unless the database is Turso.
    pub fn port(&self) -> Option<u16> {
        self.postgres.as_ref().map(Postgres::port)
    }

    pub async fn node(&self) -> Node {
        self.node_with(|_| {}).await
    }

    /// Starts a server on the database, with the configuration that `change` leaves.
    pub async fn node_with(&self, change: impl FnOnce(&mut lamport_server::Config)) -> Node {
        Node::with(|config| {
            config.database = self.database.clone();
            change(config);
        })
        .await
    }
}

/// PostgreSQL on `port`, which is the one of a container or of a relay to it.
pub fn postgres_on(port: u16) -> Database {
    Database::Postgres(PostgresServer {
        host: "127.0.0.1".to_owned(),
        port,
        password: Password::Fixed(PASSWORD.to_owned()),
        ..PostgresServer::default()
    })
}

/// A connection to PostgreSQL on `port`, beside the one of the server.
pub async fn connection(port: u16) -> PgConnection {
    let options = PgConnectOptions::new_without_pgpass()
        .host("127.0.0.1")
        .port(port)
        .username("lamport")
        .password(PASSWORD)
        .database("lamport");
    PgConnection::connect_with(&options).await.unwrap()
}

/// A client that accepts messages of any size.
pub async fn events(node: &Node) -> Events {
    Events::new(in_default(channel(node.address).await)).max_decoding_message_size(usize::MAX)
}

pub fn tag(key: &str, value: &str) -> Tag {
    Tag {
        key: key.into(),
        value: value.into(),
    }
}

/// An event with the tag `order`.
pub fn event(name: &str, order: &str) -> Event {
    Event {
        name: name.to_owned(),
        version: "1".to_owned(),
        tags: vec![tag("order", order)],
        ..Event::default()
    }
}

/// An event that is found by its identifier.
pub fn identified(identifier: &str) -> Event {
    Event {
        identifier: identifier.to_owned(),
        ..event("Placed", "1")
    }
}

pub fn criterion(names: &[&str], order: Option<&str>) -> Criterion {
    Criterion {
        names: names.iter().map(|name| (*name).to_owned()).collect(),
        tags: order.map(|order| tag("order", order)).into_iter().collect(),
    }
}

/// Holds if nothing that matches one of `criteria` is stored at `next` or after it.
pub fn unchanged(next: i64, criteria: Vec<Criterion>) -> Condition {
    Condition { next, criteria }
}

pub fn appending(events: Vec<Event>, condition: impl Into<Option<Condition>>) -> AppendRequest {
    AppendRequest {
        events,
        condition: condition.into(),
        write_id: String::new(),
    }
}

/// The positions of an append.
pub fn at(first: i64, next: i64) -> Outcome {
    Outcome::Appended(Appended { first, next })
}

pub async fn append(client: &mut Events, request: impl tonic::IntoRequest<AppendRequest>) -> Result<Outcome, Status> {
    let response = client.append(request).await?.into_inner();
    Ok(response.outcome.expect("an outcome is always set"))
}

/// Appends events without a condition.
pub async fn store(client: &mut Events, events: Vec<Event>) {
    let outcome = append(client, appending(events, None)).await.unwrap();
    assert!(matches!(outcome, Outcome::Appended(_)), "{outcome:?}");
}

/// Reads to the end, and returns the responses.
pub async fn read(
    client: &mut Events,
    request: impl tonic::IntoRequest<ReadRequest>,
) -> Result<Vec<ReadResponse>, Status> {
    rest(client.read(request).await?.into_inner()).await
}

/// The responses that are left.
pub async fn rest(mut responses: Streaming<ReadResponse>) -> Result<Vec<ReadResponse>, Status> {
    let mut read = Vec::new();
    while let Some(response) = soon(responses.message()).await? {
        read.push(response);
    }
    Ok(read)
}

/// Every event of the context, with its tags.
pub async fn stored(client: &mut Events) -> Vec<StoredEvent> {
    let request = ReadRequest {
        tags: true,
        ..ReadRequest::default()
    };
    let responses = read(client, request).await.unwrap();
    responses.into_iter().flat_map(|response| response.events).collect()
}

/// The identifier of every event of the context.
pub async fn identifiers(client: &mut Events) -> Vec<String> {
    let stored = stored(client).await.into_iter();
    stored.map(|stored| stored.event.unwrap().identifier).collect()
}

/// Reads to the end, and returns the positions and `next`, which has to be in the right response.
pub async fn positions(client: &mut Events, request: ReadRequest) -> (Vec<i64>, i64) {
    let backward = request.backward;
    let responses = read(client, request).await.unwrap();
    let place = if backward { 0 } else { responses.len() - 1 };
    for (index, response) in responses.iter().enumerate() {
        assert_eq!(response.next.is_some(), index == place, "response {index}");
    }
    let next = responses[place].next.unwrap();
    let events = responses.iter().flat_map(|response| &response.events);
    (events.map(|stored| stored.position).collect(), next)
}

pub fn following(from: i64) -> FollowRequest {
    FollowRequest {
        from,
        ..FollowRequest::default()
    }
}

/// A call that follows events.
pub struct Follower(Streaming<FollowResponse>);

impl Follower {
    /// Starts to follow, which doesn't wait for an event.
    pub async fn start(client: &mut Events, request: FollowRequest) -> Self {
        Self(soon(client.follow(request)).await.unwrap().into_inner())
    }

    pub async fn next(&mut self) -> Result<FollowResponse, Status> {
        let response = soon(self.0.message()).await?;
        Ok(response.expect("a follower never ends by itself"))
    }

    /// The positions in the next response, and where to continue.
    pub async fn positions(&mut self) -> (Vec<i64>, i64) {
        let response = self.next().await.unwrap();
        let events = response.events.iter();
        (events.map(|event| event.position).collect(), response.next)
    }

    /// Checks that no response arrives for a while.
    pub async fn hears_nothing(&mut self) {
        let response = tokio::time::timeout(Duration::from_millis(200), self.0.message()).await;
        assert!(response.is_err(), "{response:?}");
    }

    /// The failure that ends the call, after the responses before it.
    pub async fn failure(&mut self) -> Status {
        loop {
            if let Err(status) = self.next().await {
                return status;
            }
        }
    }
}

pub async fn find(client: &mut Events, of: Of) -> Result<i64, Status> {
    let found = client.find(Request::new(FindRequest { of: Some(of) })).await?;
    Ok(found.into_inner().position)
}

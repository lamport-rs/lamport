//! The sender and the handler of queries, as a test drives them.

use std::time::Duration;

use lamport_frontend::proto::queries::ask_response::Kind as Got;
use lamport_frontend::proto::queries::completed::Outcome as Answered;
use lamport_frontend::proto::queries::ended::Outcome;
use lamport_frontend::proto::queries::handle_request::Kind as Said;
use lamport_frontend::proto::queries::handle_response::Kind as Told;
use lamport_frontend::proto::queries::queries_service_client::QueriesServiceClient;
use lamport_frontend::proto::queries::{
    AskRequest, AskResponse, Completed, Delivery, DeliveryResults, Done, HandleRequest, HandleResponse, Open, Permits,
    Query, QueryResult, Subscribe, Unsubscribe, not_run, unanswered,
};
use tokio::sync::mpsc;
use tonic::transport::Channel;
use tonic::{IntoRequest, Status, Streaming};

use super::{Node, channel, soon};

pub type Queries = QueriesServiceClient<Channel>;

/// Number of results that a handler can send before its sender reads.
pub const ROOM: u32 = 16;

/// How long the server takes at most to do what a client said.
pub const SETTLE: Duration = Duration::from_millis(100);

pub async fn queries(node: &Node) -> Queries {
    QueriesServiceClient::new(channel(node.address).await)
}

pub fn query(id: &str, name: &str) -> Query {
    Query {
        id: id.to_owned(),
        name: name.to_owned(),
        ..Query::default()
    }
}

pub fn question(id: &str, name: &str) -> AskRequest {
    AskRequest {
        query: Some(query(id, name)),
        timeout_ms: None,
    }
}

/// Asks the query `id`, and waits `timeout_ms` for each result.
pub fn within(id: &str, name: &str, timeout_ms: u32) -> AskRequest {
    AskRequest {
        timeout_ms: Some(timeout_ms),
        ..question(id, name)
    }
}

/// A result that says `text`.
pub fn found(text: &str) -> QueryResult {
    QueryResult {
        payload: text.into(),
        ..QueryResult::default()
    }
}

/// A result of `bytes` bytes.
pub fn large(bytes: usize) -> QueryResult {
    found(&"r".repeat(bytes))
}

pub fn done() -> Answered {
    Answered::Done(Done {})
}

pub fn subscribe(names: &[&str]) -> Said {
    let names = names.iter().map(|name| (*name).to_owned()).collect();
    Said::Subscribe(Subscribe { names })
}

pub fn unsubscribe(names: &[&str]) -> Said {
    let names = names.iter().map(|name| (*name).to_owned()).collect();
    Said::Unsubscribe(Unsubscribe { names })
}

pub fn permits(queries: u32) -> Said {
    Said::Permits(Permits { queries })
}

pub fn results(delivery_id: u64, results: &[QueryResult]) -> Said {
    let results = results.to_vec();
    Said::Results(DeliveryResults { delivery_id, results })
}

pub fn completed(delivery_id: u64, outcome: impl Into<Option<Answered>>) -> Said {
    let outcome = outcome.into();
    Said::Completed(Completed { delivery_id, outcome })
}

pub fn open(name: &str) -> Said {
    Said::Open(Open {
        handler: name.to_owned(),
    })
}

/// Why a query was not run, with the message for people.
pub fn not_run(outcome: Outcome) -> (not_run::Reason, String) {
    match outcome {
        Outcome::NotRun(not_run) => (not_run.reason(), not_run.message),
        other => panic!("{other:?}"),
    }
}

/// Why a query is unanswered, with the message for people.
pub fn unanswered(outcome: Outcome) -> (unanswered::Reason, String) {
    match outcome {
        Outcome::Unanswered(unanswered) => (unanswered.reason(), unanswered.message),
        other => panic!("{other:?}"),
    }
}

/// The sender of one query, which reads only when a test has it read.
pub struct Asker(Streaming<AskResponse>);

impl Asker {
    pub async fn ask(client: &Queries, request: impl IntoRequest<AskRequest>) -> Self {
        Self::try_ask(client, request).await.unwrap()
    }

    pub async fn try_ask(client: &Queries, request: impl IntoRequest<AskRequest>) -> Result<Self, Status> {
        Ok(Self(soon(client.clone().ask(request)).await?.into_inner()))
    }

    /// The next result.
    pub async fn result(&mut self) -> QueryResult {
        let message = soon(self.0.message()).await.unwrap().expect("no message");
        match message.kind.unwrap() {
            Got::Results(mut results) => {
                assert_eq!(results.results.len(), 1);
                results.results.remove(0)
            }
            Got::Ended(ended) => panic!("no result: {ended:?}"),
        }
    }

    /// Reads to the end. Returns all results, and how the query ended.
    pub async fn rest(mut self) -> (Vec<QueryResult>, Result<Outcome, Status>) {
        let mut found = Vec::new();
        loop {
            match soon(self.0.message()).await {
                Ok(message) => match message.expect("no end").kind.unwrap() {
                    Got::Results(results) => {
                        assert_ne!(results.results, []);
                        found.extend(results.results);
                    }
                    Got::Ended(ended) => {
                        assert_eq!(soon(self.0.message()).await.unwrap(), None, "a message after the end");
                        return (found, Ok(ended.outcome.unwrap()));
                    }
                },
                Err(status) => return (found, Err(status)),
            }
        }
    }

    /// The outcome of a query without results.
    pub async fn outcome(self) -> Outcome {
        let (found, ended) = self.rest().await;
        assert_eq!(found, []);
        ended.unwrap()
    }

    /// The code and the reason of a query that ends with a status, after any number of results.
    pub async fn failure(self) -> (tonic::Code, String) {
        super::reason(&self.rest().await.1.unwrap_err())
    }
}

/// The stream of a handler.
pub struct Answerer {
    /// Absent once the handler has completed its side.
    said: Option<mpsc::Sender<HandleRequest>>,
    told: Streaming<HandleResponse>,
}

impl Answerer {
    /// Opens a stream without a message.
    pub async fn try_silent(client: &Queries) -> Result<Self, Status> {
        let (said, messages) = mpsc::channel(1);
        let messages =
            futures_util::stream::unfold(messages, async |mut messages| Some((messages.recv().await?, messages)));
        let told = soon(client.clone().handle(messages)).await?.into_inner();
        Ok(Self { said: Some(said), told })
    }

    /// Opens the stream of the handler `name`, subscribed to `query` and with `permits`.
    pub async fn connect(client: &Queries, name: &str, query: &str, permits: u32) -> Self {
        let mut handler = Self::try_silent(client).await.unwrap();
        handler.say(open(name)).await;
        assert!(matches!(handler.told().await, Told::Opened(_)));
        handler.subscribe(&[query]).await;
        if permits > 0 {
            handler.say(self::permits(permits)).await;
        }
        handler
    }

    pub async fn subscribe(&mut self, names: &[&str]) {
        self.say(subscribe(names)).await;
        assert!(matches!(self.told().await, Told::Subscribed(_)));
    }

    pub async fn unsubscribe(&mut self, names: &[&str]) {
        self.say(unsubscribe(names)).await;
        assert!(matches!(self.told().await, Told::Unsubscribed(_)));
    }

    pub async fn say(&mut self, kind: impl Into<Option<Said>>) {
        let said = self.said.as_ref().expect("the handler completed its side");
        let kind = kind.into();
        soon(said.send(HandleRequest { kind }))
            .await
            .expect("the stream has ended");
    }

    pub async fn answer(&mut self, delivery: u64, results: &[QueryResult]) {
        self.say(self::results(delivery, results)).await;
    }

    pub async fn done(&mut self, delivery: u64) {
        self.say(completed(delivery, done())).await;
    }

    /// Completes the side of the handler.
    pub fn complete(&mut self) {
        self.said = None;
    }

    /// The next message.
    pub async fn told(&mut self) -> Told {
        let message = soon(self.told.message()).await.unwrap();
        message.expect("the stream has ended").kind.unwrap()
    }

    /// The next query, with the number of its delivery. New room before it is skipped.
    pub async fn received(&mut self) -> (u64, Query) {
        loop {
            match self.told().await {
                Told::Delivery(Delivery { id, query, room }) => {
                    assert_eq!(room, ROOM);
                    return (id, query.unwrap());
                }
                Told::Room(_) => {}
                other => panic!("not a delivery: {other:?}"),
            }
        }
    }

    /// The identifier of the next query.
    pub async fn received_id(&mut self) -> String {
        self.received().await.1.id
    }

    /// The number of the next delivery that is cancelled. New room before it is skipped.
    pub async fn cancelled(&mut self) -> u64 {
        loop {
            match self.told().await {
                Told::Cancelled(cancelled) => return cancelled.delivery_id,
                Told::Room(_) => {}
                other => panic!("not cancelled: {other:?}"),
            }
        }
    }

    /// Checks that no message arrives for a while.
    pub async fn hears_nothing(&mut self) {
        let message = tokio::time::timeout(SETTLE, self.told.message()).await;
        assert!(message.is_err(), "{message:?}");
    }

    /// The end of the stream, after the messages before it.
    pub async fn end(&mut self) -> Result<(), Status> {
        while let Some(_message) = soon(self.told.message()).await? {}
        Ok(())
    }

    /// The code and the reason that the stream ends with.
    pub async fn failure(&mut self) -> (tonic::Code, String) {
        super::reason(&self.end().await.unwrap_err())
    }
}

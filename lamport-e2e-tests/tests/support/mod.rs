//! A server in the test process, and its clients.

#![allow(dead_code, reason = "each test file uses a part")]

pub mod queries;

use std::net::SocketAddr;
use std::time::Duration;

use lamport_frontend::proto::commands::commands_service_client::CommandsServiceClient;
use lamport_frontend::proto::commands::handle_request::Kind as Said;
use lamport_frontend::proto::commands::handle_response::Kind as Told;
use lamport_frontend::proto::commands::{
    Answer, Command, CommandResult, Done, HandleRequest, HandleResponse, InvokeRequest, Open, Permits, Subscribe,
    Subscription, Unsubscribe, answer, invoke_response::Outcome,
};
use lamport_server::{Config, Error, Server};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status, Streaming};
use tonic_types::StatusExt as _;

pub type Client = CommandsServiceClient<Channel>;

/// How long a test waits for something that should happen at once.
const SOON: Duration = Duration::from_secs(5);

/// Fails the test if `future` takes too long.
pub async fn soon<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(SOON, future).await.expect("it takes too long")
}

/// A running server.
pub struct Node {
    pub address: SocketAddr,
    stop: oneshot::Sender<()>,
    ended: JoinHandle<Result<(), Error>>,
}

impl Node {
    pub async fn start() -> Self {
        Self::with(|_| {}).await
    }

    /// Starts a server on a free port, with the configuration that `change` leaves.
    pub async fn with(change: impl FnOnce(&mut Config)) -> Self {
        let mut config = Config {
            address: ([127, 0, 0, 1], 0).into(),
            ..Config::default()
        };
        change(&mut config);
        let server = Server::bind(config).await.unwrap();
        let address = server.address();
        let (stop, stopped) = oneshot::channel::<()>();
        // A test that ends drops the sender, which stops the server as well.
        let ended = tokio::spawn(server.run(async move { drop(stopped.await) }));
        Self { address, stop, ended }
    }

    /// Asks the server to stop, and returns its end.
    pub fn stop(self) -> JoinHandle<Result<(), Error>> {
        self.stop.send(()).unwrap();
        self.ended
    }

    pub async fn client(&self) -> Client {
        Client::new(channel(self.address).await)
    }
}

pub async fn channel(address: SocketAddr) -> Channel {
    let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
    soon(endpoint.connect()).await.unwrap()
}

/// A connection whose calls receive 64 KiB until they are read.
pub async fn slow_channel(node: &Node) -> Channel {
    let endpoint = Endpoint::from_shared(format!("http://{}", node.address)).unwrap();
    soon(endpoint.initial_stream_window_size(65_535).connect())
        .await
        .unwrap()
}

/// The code and the reason of a failed call.
pub fn reason(status: &Status) -> (Code, String) {
    let info = status.get_details_error_info();
    let info = info.unwrap_or_else(|| panic!("no reason: {status:?}"));
    assert_eq!(info.domain, "lamport");
    (status.code(), info.reason)
}

pub fn command(id: &str, name: &str) -> Command {
    Command {
        id: id.to_owned(),
        name: name.to_owned(),
        ..Command::default()
    }
}

/// Sends `command` in the background, and returns what the sender receives.
pub fn send(client: &Client, command: Command) -> JoinHandle<Result<Outcome, Status>> {
    send_for(client, command, None)
}

/// Sends `command` with a timeout.
pub fn send_for(client: &Client, command: Command, timeout_ms: Option<u32>) -> JoinHandle<Result<Outcome, Status>> {
    let mut client = client.clone();
    let request = InvokeRequest {
        command: Some(command),
        timeout_ms,
    };
    tokio::spawn(async move {
        let response = client.invoke(request).await?;
        Ok(response.into_inner().outcome.expect("an outcome is always set"))
    })
}

/// What a sender receives, which has to be soon.
pub async fn outcome(sent: JoinHandle<Result<Outcome, Status>>) -> Result<Outcome, Status> {
    soon(sent).await.unwrap()
}

pub fn result(payload: &str) -> CommandResult {
    CommandResult {
        payload: payload.into(),
        ..CommandResult::default()
    }
}

pub fn done(payload: &str) -> Done {
    Done {
        result: Some(result(payload)),
    }
}

pub fn permits(commands: u32) -> Said {
    Said::Permits(Permits { commands })
}

pub fn subscribe(names: &[(&str, u32)]) -> Said {
    let subscription = |(name, load_factor): &(&str, u32)| Subscription {
        name: (*name).to_owned(),
        load_factor: *load_factor,
    };
    Said::Subscribe(Subscribe {
        subscriptions: names.iter().map(subscription).collect(),
    })
}

pub fn unsubscribe(name: &str) -> Said {
    Said::Unsubscribe(Unsubscribe {
        names: vec![name.to_owned()],
    })
}

pub fn answer(delivery_id: u64, outcome: impl Into<Option<answer::Outcome>>) -> Said {
    Said::Answer(Answer {
        delivery_id,
        outcome: outcome.into(),
    })
}

pub fn open(name: &str) -> Said {
    Said::Open(Open {
        handler: name.to_owned(),
    })
}

/// The stream of a handler.
pub struct Handler {
    /// Absent once the handler has completed its side.
    said: Option<mpsc::Sender<HandleRequest>>,
    told: Streaming<HandleResponse>,
}

impl Handler {
    /// Opens a stream without a message.
    pub async fn silent(client: &Client) -> Self {
        Self::try_silent(client).await.unwrap()
    }

    pub async fn try_silent(client: &Client) -> Result<Self, Status> {
        let (said, messages) = mpsc::channel(1);
        let messages =
            futures_util::stream::unfold(messages, async |mut messages| Some((messages.recv().await?, messages)));
        let told = soon(client.clone().handle(messages)).await?.into_inner();
        Ok(Self { said: Some(said), told })
    }

    /// Opens the stream of the handler `name`.
    pub async fn opened(client: &Client, name: &str) -> Self {
        let mut handler = Self::silent(client).await;
        handler.say(open(name)).await;
        assert!(matches!(handler.told().await, Told::Opened(_)));
        handler
    }

    /// Opens the stream of the handler `name`, subscribed to `command` and with `permits`.
    pub async fn connect(client: &Client, name: &str, command: &str, permits: u32) -> Self {
        let mut handler = Self::opened(client, name).await;
        handler.subscribe(&[(command, 0)]).await;
        if permits > 0 {
            handler.say(self::permits(permits)).await;
        }
        handler
    }

    pub async fn subscribe(&mut self, names: &[(&str, u32)]) {
        self.say(subscribe(names)).await;
        assert!(matches!(self.told().await, Told::Subscribed(_)));
    }

    pub async fn unsubscribe(&mut self, name: &str) {
        self.say(unsubscribe(name)).await;
        assert!(matches!(self.told().await, Told::Unsubscribed(_)));
    }

    pub async fn say(&mut self, kind: Said) {
        self.try_say(kind).await.expect("the stream has ended");
    }

    /// Sends a message, unless the stream has ended.
    pub async fn try_say(&mut self, kind: Said) -> Result<(), ()> {
        let said = self.said.as_ref().expect("the handler completed its side");
        soon(said.send(HandleRequest { kind: Some(kind) })).await.map_err(drop)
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

    /// The next command, with the number of its delivery.
    pub async fn received(&mut self) -> (u64, Command) {
        match self.told().await {
            Told::Delivery(delivery) => (delivery.id, delivery.command.unwrap()),
            other => panic!("not a delivery: {other:?}"),
        }
    }

    /// The identifier of the next command.
    pub async fn received_id(&mut self) -> String {
        self.received().await.1.id
    }

    /// Checks that no message arrives for a while.
    pub async fn hears_nothing(&mut self) {
        let message = tokio::time::timeout(Duration::from_millis(100), self.told.message()).await;
        assert!(message.is_err(), "{message:?}");
    }

    /// The end of the stream, after the messages before it.
    pub async fn end(&mut self) -> Result<(), Status> {
        while let Some(_message) = soon(self.told.message()).await? {}
        Ok(())
    }

    /// The code and the reason that the stream ends with.
    pub async fn failure(&mut self) -> (Code, String) {
        reason(&self.end().await.unwrap_err())
    }
}

//! A server in the test process, and its clients.

#![allow(dead_code, unused_imports, unused_macros, reason = "each test file uses a part")]

pub mod contexts;
pub mod events;
pub mod queries;
pub mod raw;
pub mod snapshots;
pub mod subscriptions;
pub mod tls;

use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use futures_util::stream;
use lamport_frontend::proto::commands::commands_service_client::CommandsServiceClient;
use lamport_frontend::proto::commands::handle_request::Kind as Said;
use lamport_frontend::proto::commands::handle_response::Kind as Told;
use lamport_frontend::proto::commands::{
    Answer, Command, CommandResult, Done, HandleRequest, HandleResponse, InvokeRequest, Open, Permits, Subscribe,
    Subscription, Unsubscribe, answer, invoke_response::Outcome,
};
use lamport_server::{Config, Database, Error, Schema, Server};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, IntoStreamingRequest as _, Request, Status, Streaming};
use tonic_types::StatusExt as _;

use self::contexts::Contexts;

/// A connection whose calls are in the context `default`, unless a test names another one.
pub type InDefault = InterceptedService<Channel, Caller>;

/// Adds the context and the token to each call.
#[derive(Clone)]
pub struct Caller {
    /// The context of a call that names none.
    pub context: &'static str,
    pub credentials: Option<MetadataValue<Ascii>>,
}

impl Interceptor for Caller {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        if !request.metadata().contains_key("lamport-context") {
            request = in_context(self.context, request);
        }
        if let Some(credentials) = &self.credentials {
            request.metadata_mut().insert("authorization", credentials.clone());
        }
        Ok(request)
    }
}

pub type Client = CommandsServiceClient<InDefault>;

/// How long a test waits for something that should happen at once.
const SOON: Duration = Duration::from_secs(5);

/// Fails the test if `future` takes too long.
pub async fn soon<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(SOON, future).await.expect("it takes too long")
}

/// A running server, whose database has the context `default` unless a function says otherwise.
pub struct Node {
    pub address: SocketAddr,
    pub metrics_address: SocketAddr,
    stop: oneshot::Sender<()>,
    ended: JoinHandle<Result<(), Error>>,
}

impl Node {
    pub async fn start() -> Self {
        Self::with(|_| {}).await
    }

    /// Starts a server on a free port, with the configuration that `change` leaves.
    pub async fn with(change: impl FnOnce(&mut Config)) -> Self {
        let node = Self::without_contexts(change).await;
        Contexts::of(&node).await.create("default").await.unwrap();
        node
    }

    /// Like [`Node::with`], and creates no context.
    pub async fn without_contexts(change: impl FnOnce(&mut Config)) -> Self {
        let mut config = Config {
            address: ([127, 0, 0, 1], 0).into(),
            metrics_address: ([127, 0, 0, 1], 0).into(),
            ..Config::default()
        };
        change(&mut config);
        if let Database::Postgres(server) = &config.database {
            Schema::update(server).await.unwrap();
        }
        let server = Server::bind(config).await.unwrap();
        let (address, metrics_address) = (server.address(), server.metrics_address());
        let (stop, stopped) = oneshot::channel::<()>();
        // A test that ends drops the sender, which stops the server as well.
        let ended = tokio::spawn(server.run(async move { drop(stopped.await) }));
        Self {
            address,
            metrics_address,
            stop,
            ended,
        }
    }

    /// Asks the server to stop, and returns its end.
    pub fn stop(self) -> JoinHandle<Result<(), Error>> {
        self.stop.send(()).unwrap();
        self.ended
    }

    /// Waits until the server ends by itself.
    pub async fn ended(self) -> Result<(), Error> {
        // Kept until then, because dropping it asks the server to stop.
        let _stop = self.stop;
        self.ended.await.unwrap()
    }

    pub async fn client(&self) -> Client {
        Client::new(in_default(channel(self.address).await))
    }
}

/// Returns the status of the response to `request`, such as `GET /health/live`, and its body.
pub async fn ask(address: SocketAddr, request: &str) -> (u16, String) {
    let mut connection = soon(TcpStream::connect(address)).await.unwrap();
    let request = format!("{request} HTTP/1.1\r\nhost: {address}\r\n\r\n");
    connection.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    // Until the server closes the connection.
    soon(connection.read_to_string(&mut response)).await.unwrap();
    let (head, body) = response.split_once("\r\n\r\n").unwrap();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    (status, body.to_owned())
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

pub fn in_default(channel: Channel) -> InDefault {
    let caller = Caller {
        context: "default",
        credentials: None,
    };
    InterceptedService::new(channel, caller)
}

/// Like [`in_default`], and presents `token`.
pub fn with_token(channel: Channel, token: &str) -> InDefault {
    let caller = Caller {
        context: "default",
        credentials: Some(format!("Bearer {token}").parse().unwrap()),
    };
    InterceptedService::new(channel, caller)
}

/// Names the context of a call.
pub fn in_context<T>(context: &'static str, mut request: Request<T>) -> Request<T> {
    let context = MetadataValue::from_static(context);
    request.metadata_mut().insert("lamport-context", context);
    request
}

/// A method in the proto files.
#[derive(Debug)]
pub struct Method {
    /// The path of its calls, such as `/lamport.events.v1.EventsService/Read`.
    pub path: String,
    /// Whether a client sends several messages.
    pub has_requests: bool,
    /// Whether the server sends several messages.
    pub has_responses: bool,
}

/// Every method in the proto files.
pub fn methods() -> Vec<Method> {
    fn files(folder: &Path, found: &mut Vec<String>) {
        for entry in fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                files(&path, found);
            } else {
                found.push(fs::read_to_string(path).unwrap());
            }
        }
    }
    let mut texts = Vec::new();
    files(&Path::new(env!("CARGO_MANIFEST_DIR")).join("../proto"), &mut texts);
    let mut methods = Vec::new();
    for text in texts {
        let (mut package, mut service) = ("", "");
        for line in text.lines() {
            let mut words = line.trim().split([' ', '(', ';']);
            match (words.next(), words.next()) {
                (Some("package"), Some(name)) => package = name,
                (Some("service"), Some(name)) => service = name,
                (Some("rpc"), Some(name)) => methods.push(Method {
                    path: format!("/{package}.{service}/{name}"),
                    has_requests: line.contains(&format!("{name}(stream ")),
                    has_responses: line.contains("returns (stream "),
                }),
                _ => {}
            }
        }
    }
    methods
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
        Self::try_silent_in(client, "default").await
    }

    /// Opens a stream in `context` without a message.
    pub async fn try_silent_in(client: &Client, context: &'static str) -> Result<Self, Status> {
        let (said, messages) = mpsc::channel(1);
        let messages = stream::unfold(messages, async |mut messages| Some((messages.recv().await?, messages)));
        let request = in_context(context, messages.into_streaming_request());
        let told = soon(client.clone().handle(request)).await?.into_inner();
        Ok(Self { said: Some(said), told })
    }

    /// Opens the stream of the handler `name`.
    pub async fn opened(client: &Client, name: &str) -> Self {
        let mut handler = Self::silent(client).await;
        handler.open(name).await;
        handler
    }

    /// Opens the stream under `name`.
    pub async fn open(&mut self, name: &str) {
        self.say(open(name)).await;
        assert!(matches!(self.told().await, Told::Opened(_)));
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

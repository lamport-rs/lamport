//! What the tests of commands share: a command handler and a sender as a test drives them.

use lamport_frontend::proto::COMMAND_ID_METADATA_KEY;
use lamport_frontend::proto::compat::NO_HANDLER_FOR_COMMAND_CODE;
use lamport_frontend::proto::grpc::command::command_provider_inbound::Request as Inbound;
use lamport_frontend::proto::grpc::command::command_provider_outbound::Request as Outbound;
use lamport_frontend::proto::grpc::command::command_service_client::CommandServiceClient;
use lamport_frontend::proto::grpc::command::{
    Command, CommandProviderInbound, CommandProviderOutbound, CommandResponse, CommandSubscription,
};
use lamport_frontend::proto::grpc::event::dcb::dcb_event_store_client::DcbEventStoreClient;
use lamport_frontend::proto::grpc::event::dcb::{
    AppendEventsRequest, AppendEventsResponse, Event as TaggedBody, GetHeadRequest, TaggedEvent,
};
use lamport_frontend::proto::grpc::{FlowControl, InstructionAck, SerializedObject};
use lamport_server::Access;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataValue;
use tonic::{Request, Response, Status};

use crate::{ContextChannel, EVENTUALLY, Fixture, Proxy, QUIET, Subscription, embedded, subscribe};

/// How long the other nodes get to hear of a change that is in the database.
const HEARD: Duration = Duration::from_millis(300);

/// A command handler's stream as a test drives it.
pub struct Handler {
    client: String,
    /// What the server sends the handler.
    pub inbound: Subscription<CommandProviderInbound>,
    requests: Option<mpsc::Sender<CommandProviderOutbound>>,
    instructions: u32,
}

impl Handler {
    /// Opens the command stream of the application instance `client`.
    pub fn connect(channel: ContextChannel, client: &str) -> Self {
        let (requests, outbound) = mpsc::channel(64);
        let inbound = subscribe(async move {
            CommandServiceClient::new(channel)
                .open_stream(ReceiverStream::new(outbound))
                .await
        });
        Self {
            client: client.to_owned(),
            inbound,
            requests: Some(requests),
            instructions: 0,
        }
    }

    pub async fn send(&self, request: Option<Outbound>, instruction_id: &str) {
        let message = CommandProviderOutbound {
            request,
            instruction_id: instruction_id.to_owned(),
        };
        self.requests
            .as_ref()
            .expect("the handler has not hung up")
            .send(message)
            .await
            .expect("the stream is open");
    }

    pub fn subscription(&self, command: &str, load_factor: i32) -> CommandSubscription {
        CommandSubscription {
            message_id: format!("subscription-{}-{command}", self.client),
            command: command.to_owned(),
            component_name: "tests".to_owned(),
            client_id: self.client.clone(),
            load_factor,
        }
    }

    /// Sends `request` under a new instruction identifier and returns its acknowledgement.
    pub async fn acknowledged(&mut self, request: Option<Outbound>) -> InstructionAck {
        self.instructions += 1;
        let instruction_id = format!("{}-instruction-{}", self.client, self.instructions);
        self.send(request, &instruction_id).await;
        loop {
            if let Some(Inbound::Ack(ack)) = self.inbound.next().await.request {
                assert_eq!(ack.instruction_id, instruction_id);
                return ack;
            }
        }
    }

    /// Subscribes to `command` and waits for the acknowledgement.
    pub async fn subscribe(&mut self, command: &str) {
        let subscription = self.subscription(command, 100);
        let ack = self.acknowledged(Some(Outbound::Subscribe(subscription))).await;
        assert!(ack.success, "{ack:?}");
    }

    /// Unsubscribes from `command` and waits for the acknowledgement.
    pub async fn unsubscribe(&mut self, command: &str) {
        let subscription = self.subscription(command, 0);
        let ack = self.acknowledged(Some(Outbound::Unsubscribe(subscription))).await;
        assert!(ack.success, "{ack:?}");
    }

    /// Lets the server send `permits` more commands.
    pub async fn permit(&self, permits: i64) {
        let permits = FlowControl {
            client_id: self.client.clone(),
            permits,
        };
        self.send(Some(Outbound::FlowControl(permits)), "").await;
    }

    /// Returns the next command the server sends.
    pub async fn command(&mut self) -> Command {
        loop {
            if let Some(Inbound::Command(command)) = self.inbound.next().await.request {
                return command;
            }
        }
    }

    /// Returns the next command the server sends, however long it takes.
    pub async fn command_or_wait(&mut self) -> Command {
        loop {
            if let Some(command) = self.command_soon().await {
                return command;
            }
        }
    }

    /// Returns the command the server sends within the quiet period, if it sends one.
    pub async fn command_soon(&mut self) -> Option<Command> {
        loop {
            if let Some(Inbound::Command(command)) = self.inbound.next_within(QUIET).await?.request {
                return Some(command);
            }
        }
    }

    pub async fn respond(&self, response: CommandResponse) {
        self.send(Some(Outbound::CommandResponse(response)), "").await;
    }

    /// Answers `command` with a result that names this handler.
    pub async fn answer(&self, command: &Command) {
        self.respond(CommandResponse {
            message_identifier: format!("answer-to-{}", command.message_identifier),
            payload: Some(payload(&self.client)),
            request_identifier: command.message_identifier.clone(),
            ..CommandResponse::default()
        })
        .await;
    }

    /// Closes the stream from the handler's side.
    pub fn hang_up(&mut self) {
        self.requests = None;
    }
}

pub fn payload(text: &str) -> SerializedObject {
    SerializedObject {
        r#type: "string".to_owned(),
        revision: String::new(),
        data: text.as_bytes().to_vec(),
    }
}

pub fn text_of(payload: Option<&SerializedObject>) -> String {
    String::from_utf8(payload.expect("a payload").data.clone()).expect("text")
}

pub fn command(id: &str, name: &str) -> Command {
    Command {
        message_identifier: id.to_owned(),
        name: name.to_owned(),
        timestamp: 1_700_000_000_000,
        payload: Some(payload(id)),
        client_id: "sender".to_owned(),
        component_name: "tests".to_owned(),
        ..Command::default()
    }
}

/// Dispatches `command` and returns its answer.
pub async fn dispatch(channel: &ContextChannel, command: Command) -> CommandResponse {
    tokio::time::timeout(EVENTUALLY, CommandServiceClient::new(channel.clone()).dispatch(command))
        .await
        .expect("the command is answered in time")
        .expect("a dispatched command is answered, never refused")
        .into_inner()
}

/// Dispatches `command` without waiting for its answer.
pub fn start(channel: &ContextChannel, command: Command) -> JoinHandle<Result<Response<CommandResponse>, Status>> {
    let mut client = CommandServiceClient::new(channel.clone());
    tokio::spawn(async move { client.dispatch(command).await })
}

/// Dispatches `command` without waiting for its answer, again for as long as the node that
/// is asked has not heard of its handler.
pub fn start_once_known(channel: &ContextChannel, command: Command) -> JoinHandle<CommandResponse> {
    let channel = channel.clone();
    tokio::spawn(async move {
        loop {
            let response = CommandServiceClient::new(channel.clone())
                .dispatch(command.clone())
                .await
                .expect("a dispatched command is answered, never refused")
                .into_inner();
            if response.error_code != NO_HANDLER_FOR_COMMAND_CODE {
                return response;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
}

/// Returns the answer of a dispatch that was started earlier.
pub async fn answer_of(dispatch: JoinHandle<Result<Response<CommandResponse>, Status>>) -> CommandResponse {
    tokio::time::timeout(EVENTUALLY, dispatch)
        .await
        .expect("the command is answered in time")
        .expect("the dispatch was not aborted")
        .expect("a dispatched command is answered, never refused")
        .into_inner()
}

/// A handler of `name` on `channel` that takes ten commands.
pub async fn handler_of(channel: &ContextChannel, name: &str) -> Handler {
    let mut handler = Handler::connect(channel.clone(), "handler-1");
    handler.permit(10).await;
    handler.subscribe(name).await;
    handler
}

/// Appends one event named `name`, caused by the message `cause` as Axon Framework says
/// it, and naming the command `header` in Lamport's own request metadata if given.
///
/// # Errors
///
/// Returns the status the append is refused with.
pub async fn append(
    channel: &ContextChannel,
    name: &str,
    cause: Option<&str>,
    header: Option<&str>,
) -> Result<AppendEventsResponse, Status> {
    let event = TaggedEvent {
        event: Some(TaggedBody {
            identifier: format!("event-{name}"),
            timestamp: 1_700_000_000_000,
            name: name.to_owned(),
            version: "1".to_owned(),
            payload: name.as_bytes().to_vec(),
            metadata: cause
                .map(|cause| ("causationId".to_owned(), cause.to_owned()))
                .into_iter()
                .collect(),
        }),
        tag: Vec::new(),
    };
    let part = AppendEventsRequest {
        condition: None,
        event: vec![event],
    };
    let mut call = Request::new(tokio_stream::iter(vec![part]));
    if let Some(command) = header {
        call.metadata_mut().insert(
            COMMAND_ID_METADATA_KEY,
            MetadataValue::try_from(command).expect("a header value"),
        );
    }
    DcbEventStoreClient::new(channel.clone())
        .append(call)
        .await
        .map(Response::into_inner)
}

/// Returns the number of events the context holds.
pub async fn events_stored(channel: &ContextChannel) -> i64 {
    DcbEventStoreClient::new(channel.clone())
        .get_head(GetHeadRequest {})
        .await
        .expect("the head is read")
        .into_inner()
        .sequence
}

/// Asserts that `response` reports the success of the command `id` without a result: what
/// a command is answered with whose events are stored and whose handler never answered.
pub fn assert_done_without_result(response: &CommandResponse, id: &str) {
    assert_eq!(response.error_code, "", "{response:?}");
    assert_eq!(response.request_identifier, id);
    assert!(response.payload.is_none(), "{response:?}");
    assert_ne!(response.message_identifier, "");
}

/// Starts `servers` nodes that share a database, unless the engine serves one node only.
pub async fn nodes(prefix: &str, servers: usize) -> Option<Fixture> {
    if embedded() {
        return None;
    }
    let mut fixture = Fixture::start_as(prefix, Access::open()).await;
    for _ in 1..servers {
        fixture.add_server().await;
    }
    fixture.context("default").await;
    Some(fixture)
}

/// Starts two nodes, the second of which the first reaches through a relay only, and
/// returns the index of the second and the relay.
pub async fn node_behind_a_relay(prefix: &str) -> Option<(Fixture, usize, Proxy)> {
    let mut fixture = nodes(prefix, 1).await?;
    let relay = Proxy::unbound().await;
    let node = fixture
        .add_server_with(Fixture::leader_settings(), Some(relay.port()))
        .await;
    relay.forward_to(&fixture.grpc(node));
    Some((fixture, node, relay))
}

/// Waits until `node` has told the others that it has a handler of `name`, and they have heard.
pub async fn until_known(fixture: &Fixture, node: usize, name: &str) {
    let known = format!(
        "SELECT count(*) FROM request_handlers WHERE node = '{}' AND name = '{name}'",
        fixture.node(node)
    );
    tokio::time::timeout(EVENTUALLY, async {
        while fixture.in_database(&known).await.trim() != "1" {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the node says which handlers it has");
    tokio::time::sleep(HEARD).await;
}

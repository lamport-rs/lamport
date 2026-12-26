//! Access control: calls must present a token when the server is configured with shared
//! tokens, and the roles of a token of the identity provider when it trusts one.

use lamport_tests as common;

use std::sync::{Mutex, Once};
use std::time::Duration;

use common::identity::Issuer;
use common::{EVENTUALLY, Fixture, drain, event};
use lamport_frontend::proto::compat::processor::MODE_TRACKING;
use lamport_frontend::proto::compat::{
    ACCESS_TOKEN_METADATA_KEY, CONTEXT_METADATA_KEY, ERROR_CODE_METADATA_KEY, INVALID_TOKEN_CODE, MISSING_TOKEN_CODE,
    NO_HANDLER_FOR_COMMAND_CODE,
};
use lamport_frontend::proto::grpc::admin::event_processor_admin_service_client::EventProcessorAdminServiceClient;
use lamport_frontend::proto::grpc::admin::{
    EventProcessor, EventProcessorIdentifier, MoveSegment, Result as ActionResult,
};
use lamport_frontend::proto::grpc::command::command_provider_inbound::Request as ToHandler;
use lamport_frontend::proto::grpc::command::command_provider_outbound::Request as FromHandler;
use lamport_frontend::proto::grpc::command::command_service_client::CommandServiceClient;
use lamport_frontend::proto::grpc::command::{Command, CommandProviderOutbound, CommandResponse, CommandSubscription};
use lamport_frontend::proto::grpc::control::event_processor_info::SegmentStatus;
use lamport_frontend::proto::grpc::control::platform_inbound_instruction::Request as FromClient;
use lamport_frontend::proto::grpc::control::platform_service_client::PlatformServiceClient;
use lamport_frontend::proto::grpc::control::{ClientIdentification, EventProcessorInfo, PlatformInboundInstruction};
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_frontend::proto::grpc::event::query_events_response::Data;
use lamport_frontend::proto::grpc::event::{GetLastTokenRequest, QueryEventsRequest};
use lamport_frontend::proto::grpc::streams::persistent_stream_service_client::PersistentStreamServiceClient;
use lamport_frontend::proto::grpc::streams::stream_request::Request as ToStream;
use lamport_frontend::proto::grpc::streams::{
    InitializationProperties, ListStreamsRequest, Open, SequencingPolicy, StreamRequest, StreamSignal,
};
use lamport_frontend::proto::grpc::{Component, FlowControl};
use lamport_server::Access;
use lamport_server::security::audit::TARGET as AUDIT;
use serde_json::json;
use tokio::sync::mpsc;
use tokio_stream::StreamExt as _;
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::{Ascii, MetadataMap, MetadataValue};
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::Channel;
use tonic::{Code, Request, Status};

/// Returns an event store client for the context `orders` that presents `token`, if given.
async fn client(
    fixture: &Fixture,
    token: Option<&'static str>,
) -> EventStoreClient<InterceptedService<Channel, impl FnMut(Request<()>) -> Result<Request<()>, Status> + Clone>> {
    let channel = Channel::from_shared(fixture.grpc(0)).unwrap().connect().await.unwrap();
    EventStoreClient::with_interceptor(channel, move |mut request: Request<()>| {
        request
            .metadata_mut()
            .insert(CONTEXT_METADATA_KEY, MetadataValue::from_static("orders"));
        if let Some(token) = token {
            request
                .metadata_mut()
                .insert(ACCESS_TOKEN_METADATA_KEY, MetadataValue::from_static(token));
        }
        Ok(request)
    })
}

#[tokio::test]
async fn client_calls_need_the_application_or_the_admin_token() {
    let fixture = Fixture::start_with(Access::restricted("app-token", "admin-token")).await;
    let created = reqwest::Client::new()
        .post(format!("{}/api/v1/contexts", fixture.http(0)))
        .bearer_auth("admin-token")
        .json(&json!({ "name": "orders" }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);

    let missing = client(&fixture, None)
        .await
        .get_last_token(GetLastTokenRequest {})
        .await
        .expect_err("no token is presented");
    assert_eq!(missing.code(), Code::PermissionDenied);
    assert!(
        missing.message().ends_with(" needs an access token"),
        "{}",
        missing.message()
    );
    assert!(missing.message().contains("/GetLastToken "), "{}", missing.message());
    assert_eq!(
        missing.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(),
        MISSING_TOKEN_CODE
    );

    let invalid = client(&fixture, Some("guess"))
        .await
        .get_last_token(GetLastTokenRequest {})
        .await
        .expect_err("the token is wrong");
    assert_eq!(invalid.code(), Code::PermissionDenied);
    assert!(
        invalid.message().starts_with("the access token is not accepted for "),
        "{}",
        invalid.message()
    );
    assert_eq!(
        invalid.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(),
        INVALID_TOKEN_CODE
    );

    let rejected = client(&fixture, Some("guess"))
        .await
        .append_event(tokio_stream::iter(vec![event("a", 1)]))
        .await;
    assert_eq!(
        rejected.expect_err("nothing is stored without a valid token").code(),
        Code::PermissionDenied
    );

    let mut application = client(&fixture, Some("app-token")).await;
    application
        .append_event(tokio_stream::iter(vec![event("a", 1)]))
        .await
        .expect("the application token is accepted");
    let mut admin = client(&fixture, Some("admin-token")).await;
    assert_eq!(
        admin
            .get_last_token(GetLastTokenRequest {})
            .await
            .unwrap()
            .into_inner()
            .token,
        0
    );
}

#[tokio::test]
async fn management_calls_need_the_admin_token_and_health_stays_open() {
    let fixture = Fixture::start_with(Access::restricted("app-token", "admin-token")).await;
    let http = reqwest::Client::new();
    let base = fixture.http(0);

    let open = ["/health", "/"].map(|path| format!("{base}{path}"));
    for open in open.into_iter().chain([fixture.metrics(0)]) {
        assert_eq!(http.get(&open).send().await.unwrap().status(), 200, "{open} is open");
    }

    for managed in [
        "/api/v1/contexts",
        "/api/v1/cluster",
        "/api/v1/contexts/orders/processors",
        "/internal/raft/contexts",
        "/v1/public",
    ] {
        let missing = http.get(format!("{base}{managed}")).send().await.unwrap();
        assert_eq!(
            (missing.status().as_u16(), missing.text().await.unwrap().as_str()),
            (403, "No token"),
            "{managed}"
        );
        let application = http
            .get(format!("{base}{managed}"))
            .bearer_auth("app-token")
            .send()
            .await
            .unwrap();
        assert_eq!(
            (
                application.status().as_u16(),
                application.text().await.unwrap().as_str()
            ),
            (403, "Invalid token"),
            "{managed}"
        );
        let bearer = http
            .get(format!("{base}{managed}"))
            .bearer_auth("admin-token")
            .send()
            .await
            .unwrap();
        assert_eq!(bearer.status(), 200, "{managed} accepts a bearer admin token");
        let header = http
            .get(format!("{base}{managed}"))
            .header(ACCESS_TOKEN_METADATA_KEY, "admin-token")
            .send()
            .await
            .unwrap();
        assert_eq!(
            header.status(),
            200,
            "{managed} accepts the client protocol's token header"
        );
    }

    assert_eq!(
        http.post(format!("{base}/v1/context/init"))
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        http.post(format!("{base}/v1/context/init"))
            .bearer_auth("admin-token")
            .send()
            .await
            .unwrap()
            .status(),
        202
    );
    assert_eq!(
        http.delete(format!("{base}/v1/context/default"))
            .bearer_auth("app-token")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );

    // The standalone UI server passes the user's token on to the node.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ui = format!("http://{}", listener.local_addr().unwrap());
    let upstream = fixture.http(0);
    tokio::spawn(async move { axum::serve(listener, lamport_ui::standalone(&upstream)).await });
    assert_eq!(
        http.get(format!("{ui}/api/v1/contexts")).send().await.unwrap().status(),
        403
    );
    assert_eq!(
        http.get(format!("{ui}/api/v1/contexts"))
            .bearer_auth("admin-token")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
}

#[tokio::test]
async fn processor_administration_needs_the_application_or_the_admin_token() {
    let fixture = Fixture::start_with(Access::restricted("app-token", "admin-token")).await;
    let channel = Channel::from_shared(fixture.grpc(0)).unwrap().connect().await.unwrap();
    let presenting = |token: Option<&'static str>| {
        EventProcessorAdminServiceClient::with_interceptor(channel.clone(), move |mut request: Request<()>| {
            if let Some(token) = token {
                request
                    .metadata_mut()
                    .insert(ACCESS_TOKEN_METADATA_KEY, MetadataValue::from_static(token));
            }
            Ok(request)
        })
    };

    let missing = presenting(None)
        .get_all_event_processors(())
        .await
        .expect_err("no token is presented");
    assert_eq!(missing.code(), Code::PermissionDenied);
    assert_eq!(
        missing.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(),
        MISSING_TOKEN_CODE
    );
    for token in ["app-token", "admin-token"] {
        presenting(Some(token))
            .get_balancing_strategies(())
            .await
            .expect("the token is accepted");
    }
}

// ---- Tokens of an identity provider, with roles per context ------------------------------

/// Returns an event store client for `context` on the first server that presents `token`
/// as a bearer `Authorization` header.
async fn bearer_client(
    fixture: &Fixture,
    context: &'static str,
    token: &str,
) -> EventStoreClient<InterceptedService<Channel, impl FnMut(Request<()>) -> Result<Request<()>, Status> + Clone>> {
    let channel = Channel::from_shared(fixture.grpc(0)).unwrap().connect().await.unwrap();
    let authorization = MetadataValue::try_from(format!("Bearer {token}")).unwrap();
    EventStoreClient::with_interceptor(channel, move |mut request: Request<()>| {
        let metadata = request.metadata_mut();
        metadata.insert(CONTEXT_METADATA_KEY, MetadataValue::from_static(context));
        metadata.insert("authorization", authorization.clone());
        Ok(request)
    })
}

/// Creates `name` through the first server as an administrator of the system.
async fn create(fixture: &Fixture, admin: &str, name: &str) {
    let created = reqwest::Client::new()
        .post(format!("{}/api/v1/contexts", fixture.http(0)))
        .bearer_auth(admin)
        .json(&json!({ "name": name }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201, "{name} is created");
}

#[tokio::test]
async fn a_token_of_the_identity_provider_allows_what_its_roles_in_the_context_allow() {
    let issuer = Issuer::new();
    let fixture = Fixture::start_with(issuer.access().await).await;
    let admin = issuer.token("operator", &["lamport-system:admin"]);
    create(&fixture, &admin, "orders").await;
    create(&fixture, &admin, "billing").await;

    let reader = issuer.token("reporting", &["orders:read"]);
    let mut reading = bearer_client(&fixture, "orders", &reader).await;
    reading
        .get_last_token(GetLastTokenRequest {})
        .await
        .expect("a reader reads");
    let refused = reading
        .append_event(tokio_stream::iter(vec![event("a", 1)]))
        .await
        .expect_err("a reader does not write");
    assert_eq!(refused.code(), Code::PermissionDenied);
    assert_eq!(
        refused.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(),
        INVALID_TOKEN_CODE
    );
    let elsewhere = bearer_client(&fixture, "billing", &reader)
        .await
        .get_last_token(GetLastTokenRequest {})
        .await
        .expect_err("a role in one context gives nothing in another");
    assert_eq!(elsewhere.code(), Code::PermissionDenied);

    let writer = issuer.token("orders-service", &["orders:write"]);
    bearer_client(&fixture, "orders", &writer)
        .await
        .append_event(tokio_stream::iter(vec![event("a", 1)]))
        .await
        .expect("a writer writes");
    // Axon Server's clients send the token as it is, in their own header.
    client_presenting(&fixture, "orders", &writer)
        .await
        .append_event(tokio_stream::iter(vec![event("b", 2)]))
        .await
        .expect("the token is read from the client protocol's header too");

    // A role for the whole system holds in every context.
    let auditor = issuer.token("auditor", &["lamport-system:read"]);
    for context in ["orders", "billing"] {
        bearer_client(&fixture, context, &auditor)
            .await
            .get_last_token(GetLastTokenRequest {})
            .await
            .expect("a reader of the system reads every context");
    }
}

#[tokio::test]
async fn a_command_is_sent_to_a_handler_on_another_node_with_the_token_of_its_sender() {
    if common::embedded() {
        return;
    }
    let issuer = Issuer::new();
    let mut fixture = Fixture::start_as("between-access", issuer.access().await).await;
    let second = fixture.add_server().await;
    create(&fixture, &issuer.token("operator", &["lamport-system:admin"]), "orders").await;
    let token = issuer.token("orders-service", &["orders:write"]);
    let connect = async |server| {
        CommandServiceClient::connect(fixture.grpc(server))
            .await
            .expect("the server accepts")
    };
    // The token comes in either header, and goes on in the one it came in.
    let (requests, outbound) = tokio::sync::mpsc::channel(8);
    for request in [
        FromHandler::Subscribe(CommandSubscription {
            command: "place".to_owned(),
            client_id: "handler".to_owned(),
            load_factor: 100,
            ..CommandSubscription::default()
        }),
        FromHandler::FlowControl(FlowControl {
            client_id: "handler".to_owned(),
            permits: 10,
        }),
    ] {
        requests.send(from_handler(request)).await.unwrap();
    }
    let stream = Request::from_parts(
        presenting(ACCESS_TOKEN_METADATA_KEY, token.clone()),
        tonic::Extensions::default(),
        tokio_stream::wrappers::ReceiverStream::new(outbound),
    );
    let mut commands = connect(0).await.open_stream(stream).await.unwrap().into_inner();
    tokio::spawn(async move {
        while let Ok(Some(message)) = commands.message().await {
            if let Some(ToHandler::Command(command)) = message.request {
                let answer = FromHandler::CommandResponse(CommandResponse {
                    request_identifier: command.message_identifier,
                    ..CommandResponse::default()
                });
                requests.send(from_handler(answer)).await.unwrap();
            }
        }
    });

    let mut sender = connect(second).await;
    for (id, metadata) in [
        ("own", presenting(ACCESS_TOKEN_METADATA_KEY, token.clone())),
        ("bearer", presenting("authorization", format!("Bearer {token}"))),
    ] {
        let answered = tokio::time::timeout(common::EVENTUALLY, async {
            loop {
                let command = Command {
                    message_identifier: id.to_owned(),
                    name: "place".to_owned(),
                    ..Command::default()
                };
                let sent = Request::from_parts(metadata.clone(), tonic::Extensions::default(), command);
                let response = sender
                    .dispatch(sent)
                    .await
                    .expect("a writer sends commands")
                    .into_inner();
                // The node has not heard of the handler yet.
                if response.error_code != NO_HANDLER_FOR_COMMAND_CODE {
                    return response;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the node hears of the handler");
        assert_eq!(answered.error_code, "", "{id}: {answered:?}");
    }
}

/// The metadata of a call in the context `orders` that carries `value` under `key`.
fn presenting(key: &'static str, value: String) -> MetadataMap {
    let mut metadata = MetadataMap::new();
    metadata.insert(CONTEXT_METADATA_KEY, MetadataValue::from_static("orders"));
    metadata.insert(key, MetadataValue::try_from(value).unwrap());
    metadata
}

/// Connects the command handler `client` through `connection`, subscribed to `names` with the
/// load factor `load`, with `permits`. It answers each command with its own name. Returns what
/// keeps it connected.
async fn answering(
    mut connection: CommandServiceClient<Channel>,
    token: &str,
    client: &'static str,
    names: &[&str],
    load: i32,
    permits: i64,
) -> tokio::sync::mpsc::Sender<CommandProviderOutbound> {
    let (requests, outbound) = tokio::sync::mpsc::channel(8);
    for name in names {
        let subscription = CommandSubscription {
            command: (*name).to_owned(),
            client_id: client.to_owned(),
            load_factor: load,
            ..CommandSubscription::default()
        };
        let subscribe = from_handler(FromHandler::Subscribe(subscription));
        requests.send(subscribe).await.unwrap();
    }
    let permits = FlowControl {
        client_id: client.to_owned(),
        permits,
    };
    requests
        .send(from_handler(FromHandler::FlowControl(permits)))
        .await
        .unwrap();
    let stream = Request::from_parts(
        presenting(ACCESS_TOKEN_METADATA_KEY, token.to_owned()),
        tonic::Extensions::default(),
        tokio_stream::wrappers::ReceiverStream::new(outbound),
    );
    let mut commands = connection.open_stream(stream).await.unwrap().into_inner();
    let answers = requests.downgrade();
    tokio::spawn(async move {
        while let Ok(Some(message)) = commands.message().await {
            if let Some(ToHandler::Command(command)) = message.request
                && let Some(answers) = answers.upgrade()
            {
                let answer = CommandResponse {
                    message_identifier: client.to_owned(),
                    request_identifier: command.message_identifier,
                    ..CommandResponse::default()
                };
                let answer = from_handler(FromHandler::CommandResponse(answer));
                answers.send(answer).await.unwrap();
            }
        }
    });
    requests
}

#[tokio::test]
async fn a_command_that_waited_past_its_senders_token_is_not_told_that_its_handler_was_lost() {
    if common::embedded() {
        return;
    }
    let issuer = Issuer::new();
    let mut fixture = Fixture::start_as("access-waited", issuer.access().await).await;
    let second = fixture.add_server().await;
    let connect = async |server| {
        CommandServiceClient::connect(fixture.grpc(server))
            .await
            .expect("the server accepts")
    };
    let token = issuer.token("orders-service", &["orders:write"]);
    let both = ["place", "ship"];
    let leaving = answering(connect(0).await, &token, "leaving", &both, 100, 0).await;
    let known = "SELECT count(*) FROM request_handlers";
    tokio::time::timeout(common::EVENTUALLY, async {
        while fixture.in_database(known).await.trim() != "2" {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the first node says which handlers it has");
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Both wait for a permit on the first node until the token they were sent with expired.
    let lifetime = 6;
    let brief = issuer.sign(&json!({
        "sub": "orders-service", "exp": common::identity::now() + lifetime, "permissions": ["orders:write"],
    }));
    let mut waiting = Vec::new();
    for name in both {
        let command = Command {
            message_identifier: format!("c-{name}"),
            name: name.to_owned(),
            ..Command::default()
        };
        let metadata = presenting(ACCESS_TOKEN_METADATA_KEY, brief.clone());
        let sent = Request::from_parts(metadata, tonic::Extensions::default(), command);
        let mut sender = connect(second).await;
        waiting.push(tokio::spawn(async move { sender.dispatch(sent).await }));
    }
    tokio::time::sleep(Duration::from_secs(lifetime + 1)).await;
    // The one that draws nearly every command is on the node that takes the token no longer.
    let _far = answering(connect(0).await, &token, "far", &both, 1_000_000, 10).await;
    let _near = answering(connect(second).await, &token, "near", &["ship"], 1, 10).await;
    tokio::time::sleep(Duration::from_secs(1)).await;

    drop(leaving);

    let mut answers = Vec::new();
    for waiting in waiting {
        let answer = tokio::time::timeout(common::EVENTUALLY, waiting)
            .await
            .expect("the command is answered")
            .expect("the dispatch goes well")
            .expect("a dispatched command is answered, never refused")
            .into_inner();
        answers.push(answer);
    }
    assert_eq!(answers[0].error_code, "AXONIQ-4003", "sent to nobody: {:?}", answers[0]);
    assert_eq!(answers[1].message_identifier, "near", "{:?}", answers[1]);
}

fn from_handler(request: FromHandler) -> CommandProviderOutbound {
    CommandProviderOutbound {
        request: Some(request),
        ..CommandProviderOutbound::default()
    }
}

/// Returns an event store client for `context` on the first server that presents `token`
/// in the client protocol's token header.
async fn client_presenting(
    fixture: &Fixture,
    context: &'static str,
    token: &str,
) -> EventStoreClient<InterceptedService<Channel, impl FnMut(Request<()>) -> Result<Request<()>, Status> + Clone>> {
    let channel = Channel::from_shared(fixture.grpc(0)).unwrap().connect().await.unwrap();
    let token = MetadataValue::try_from(token).unwrap();
    EventStoreClient::with_interceptor(channel, move |mut request: Request<()>| {
        let metadata = request.metadata_mut();
        metadata.insert(CONTEXT_METADATA_KEY, MetadataValue::from_static(context));
        metadata.insert(ACCESS_TOKEN_METADATA_KEY, token.clone());
        Ok(request)
    })
}

#[tokio::test]
async fn a_token_that_is_missing_expired_or_signed_by_another_provider_is_refused() {
    let issuer = Issuer::new();
    let fixture = Fixture::start_with(issuer.access().await).await;
    create(&fixture, &issuer.token("operator", &["lamport-system:admin"]), "orders").await;

    let missing = client(&fixture, None)
        .await
        .get_last_token(GetLastTokenRequest {})
        .await
        .expect_err("no token is presented");
    assert_eq!(missing.code(), Code::PermissionDenied);
    assert_eq!(
        missing.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(),
        MISSING_TOKEN_CODE
    );

    let expired = issuer.sign(&json!({
        "sub": "late", "exp": common::identity::now() - 10, "permissions": ["orders:admin"],
    }));
    let stranger = Issuer::new().token("stranger", &["lamport-system:admin"]);
    for token in [expired, stranger, "not-a-token".to_owned()] {
        let refused = bearer_client(&fixture, "orders", &token)
            .await
            .get_last_token(GetLastTokenRequest {})
            .await
            .expect_err("the token is refused");
        assert_eq!(refused.code(), Code::PermissionDenied);
        assert_eq!(
            refused.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(),
            INVALID_TOKEN_CODE
        );
    }

    // Health stays open.
    let health = reqwest::get(format!("{}/health", fixture.http(0))).await.unwrap();
    assert_eq!(health.status(), 200);
}

#[tokio::test]
async fn management_over_http_needs_the_role_its_context_or_the_cluster_asks_for() {
    let issuer = Issuer::new();
    let fixture = Fixture::start_with(issuer.access().await).await;
    let http = reqwest::Client::new();
    let base = fixture.http(0);
    let admin = issuer.token("operator", &["lamport-system:admin"]);
    create(&fixture, &admin, "orders").await;
    create(&fixture, &admin, "billing").await;

    // A caller sees the contexts it may read, and nothing of the others.
    let reader = issuer.token("reporting", &["orders:read"]);
    let listed: serde_json::Value = http
        .get(format!("{base}/api/v1/contexts"))
        .bearer_auth(&reader)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let names: Vec<&str> = listed
        .as_array()
        .unwrap()
        .iter()
        .map(|context| context["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["orders"]);
    let status = |path: &str, token: &str| {
        let request = http.get(format!("{base}{path}")).bearer_auth(token);
        async move { request.send().await.unwrap().status().as_u16() }
    };
    assert_eq!(status("/api/v1/contexts/orders/events", &reader).await, 200);
    assert_eq!(status("/api/v1/contexts/billing/events", &reader).await, 403);
    assert_eq!(status("/api/v1/cluster", &reader).await, 403);
    assert_eq!(
        status("/api/v1/cluster", &issuer.token("ops", &["lamport-system:read"])).await,
        200
    );
    let missing = http.get(format!("{base}/api/v1/contexts")).send().await.unwrap();
    assert_eq!(missing.status(), 403);

    // Creating a context is the cluster's administration; deleting one, the context's.
    let orders_admin = issuer.token("orders-owner", &["orders:admin", "billing:write"]);
    let created = http
        .post(format!("{base}/api/v1/contexts"))
        .bearer_auth(&orders_admin)
        .json(&json!({ "name": "shipping" }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 403);
    let deleted = |context: &str| {
        let request = http
            .delete(format!("{base}/v1/context/{context}"))
            .bearer_auth(&orders_admin);
        async move { request.send().await.unwrap().status().as_u16() }
    };
    assert_eq!(
        deleted("billing").await,
        403,
        "writing a context is not administering it"
    );
    assert_eq!(deleted("orders").await, 202);

    // So is having a node give up the leadership of a group.
    let released = |token: &str| {
        let request = http
            .post(format!("{base}/api/v1/cluster/groups/billing/release"))
            .bearer_auth(token);
        async move { request.send().await.unwrap().status().as_u16() }
    };
    assert_eq!(released(&orders_admin).await, 403);
    assert_eq!(released(&admin).await, 200);
}

// ---- Contexts that a message names, not the call -----------------------------------------

/// Presents a token of the identity provider on calls that apply to one context.
#[derive(Debug, Clone)]
struct Presenting {
    context: MetadataValue<Ascii>,
    authorization: MetadataValue<Ascii>,
}

impl Interceptor for Presenting {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        let metadata = request.metadata_mut();
        metadata.insert(CONTEXT_METADATA_KEY, self.context.clone());
        metadata.insert("authorization", self.authorization.clone());
        Ok(request)
    }
}

type CallerChannel = InterceptedService<Channel, Presenting>;

/// Returns a channel to the first server for calls that apply to `context` and present `token`.
async fn caller(fixture: &Fixture, context: &str, token: &str) -> CallerChannel {
    let channel = Channel::from_shared(fixture.grpc(0)).unwrap().connect().await.unwrap();
    let presenting = Presenting {
        context: context.parse().unwrap(),
        authorization: format!("Bearer {token}").parse().unwrap(),
    };
    InterceptedService::new(channel, presenting)
}

/// Asserts that a call was turned away for want of a role.
fn assert_refused<T: std::fmt::Debug>(answer: Result<T, Status>, what: &str) {
    let refusal = answer.expect_err(what);
    assert_eq!(refusal.code(), Code::PermissionDenied, "{what}: {refusal:?}");
    assert_eq!(
        refusal.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(),
        INVALID_TOKEN_CODE,
        "{what}"
    );
}

/// One entry of the audit log: the last part of the action, the context, and the outcome.
type Audited = (String, String, String);

/// What the servers of this process wrote to the audit log, by the subject that asked.
static AUDITED: Mutex<Vec<(String, Audited)>> = Mutex::new(Vec::new());

/// Collects the audit log of the servers of this process.
struct Collector;

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Collector {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        #[derive(Default)]
        struct Fields(std::collections::HashMap<&'static str, String>);
        impl tracing::field::Visit for Fields {
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.insert(field.name(), value.to_owned());
            }
            fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
        }
        if event.metadata().target() == AUDIT {
            let mut fields = Fields::default();
            event.record(&mut fields);
            let mut field = |name| fields.0.remove(name).unwrap_or_default();
            let action = field("action").rsplit('/').next().unwrap_or_default().to_owned();
            let entry = (field("subject"), (action, field("context"), field("outcome")));
            AUDITED.lock().unwrap().push(entry);
        }
    }
}

/// Starts to collect the audit log. Call it before the calls that are to be found in it.
fn collect_audit_log() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        use tracing_subscriber::layer::SubscriberExt as _;
        tracing::subscriber::set_global_default(tracing_subscriber::registry().with(Collector))
            .expect("nothing else collects");
    });
}

/// Returns what `subject` is on record for since the last time this was asked.
fn audited(subject: &str) -> Vec<Audited> {
    let mut entries = AUDITED.lock().unwrap();
    let (own, others) = std::mem::take(&mut *entries)
        .into_iter()
        .partition(|(by, _)| by == subject);
    *entries = others;
    let own: Vec<(String, Audited)> = own;
    own.into_iter().map(|(_, entry)| entry).collect()
}

fn entry(action: &str, context: &str, outcome: &str) -> Audited {
    (action.to_owned(), context.to_owned(), outcome.to_owned())
}

/// Starts a server that trusts `issuer`, with the contexts `orders` and `billing`.
async fn with_two_contexts(issuer: &Issuer) -> Fixture {
    let fixture = Fixture::start_with(issuer.access().await).await;
    let operator = issuer.token("operator", &["lamport-system:admin"]);
    create(&fixture, &operator, "orders").await;
    create(&fixture, &operator, "billing").await;
    fixture
}

#[tokio::test]
async fn an_ad_hoc_query_needs_its_role_in_the_context_the_query_names() {
    let issuer = Issuer::new();
    let fixture = with_two_contexts(&issuer).await;
    let writer = issuer.token("billing-service", &["billing:write"]);
    EventStoreClient::new(caller(&fixture, "billing", &writer).await)
        .append_event(tokio_stream::iter(vec![event("invoice", 0)]))
        .await
        .unwrap();
    // The connection is to `orders`; the query names `billing`.
    let query = async |permissions: &[&str]| {
        let request = QueryEventsRequest {
            number_of_permits: 100,
            context_name: "billing".to_owned(),
            ..QueryEventsRequest::default()
        };
        EventStoreClient::new(caller(&fixture, "orders", &issuer.token("analyst", permissions)).await)
            .query_events(tokio_stream::iter(vec![request]).chain(tokio_stream::pending()))
            .await
    };

    assert_refused(
        query(&["orders:admin"]).await,
        "a role in the connection's context gives nothing in another",
    );

    let mut replies = query(&["orders:read", "billing:read"])
        .await
        .expect("a reader of both is served")
        .into_inner();
    let row = tokio::time::timeout(EVENTUALLY, async {
        while let Some(reply) = replies.message().await.unwrap() {
            if let Some(Data::Row(row)) = reply.data {
                return Some(row);
            }
        }
        None
    });
    assert!(row.await.unwrap().is_some(), "the event of `billing` is found");
}

/// Connects an application to `context` that runs the processor `projection`, with its only
/// segment, as the client `<context>-client`. It is connected as long as the sender is kept.
async fn run_processor(fixture: &Fixture, issuer: &Issuer, context: &str) -> mpsc::Sender<PlatformInboundInstruction> {
    let token = issuer.token("operator", &["lamport-system:admin"]);
    let (requests, inbound) = mpsc::channel(8);
    for request in [
        FromClient::Register(ClientIdentification {
            client_id: format!("{context}-client"),
            component_name: "application".to_owned(),
            version: "5.0.0".to_owned(),
            ..ClientIdentification::default()
        }),
        FromClient::EventProcessorInfo(EventProcessorInfo {
            processor_name: "projection".to_owned(),
            mode: MODE_TRACKING.to_owned(),
            running: true,
            segment_status: vec![SegmentStatus {
                segment_id: 0,
                one_part_of: 1,
                ..SegmentStatus::default()
            }],
            token_store_identifier: "store".to_owned(),
            is_streaming_processor: true,
            ..EventProcessorInfo::default()
        }),
    ] {
        requests
            .send(PlatformInboundInstruction {
                request: Some(request),
                ..PlatformInboundInstruction::default()
            })
            .await
            .unwrap();
    }
    let mut instructions = PlatformServiceClient::new(caller(fixture, context, &token).await)
        .open_stream(ReceiverStream::new(inbound))
        .await
        .unwrap()
        .into_inner();
    tokio::spawn(async move { while let Ok(Some(_)) = instructions.message().await {} });

    let mut admin = EventProcessorAdminServiceClient::new(caller(fixture, context, &token).await);
    tokio::time::timeout(EVENTUALLY, async {
        while !listed(&mut admin).await.contains(&context.to_owned()) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the processor is listed");
    requests
}

/// The contexts of the processors in a listing, by the clients that run them: the listing itself
/// doesn't say.
fn contexts_of(processors: &[EventProcessor]) -> Vec<String> {
    let mut contexts: Vec<String> = processors
        .iter()
        .flat_map(|processor| &processor.client_instance)
        .map(|instance| instance.client_id.trim_end_matches("-client").to_owned())
        .collect();
    contexts.sort();
    contexts
}

async fn listed(admin: &mut EventProcessorAdminServiceClient<CallerChannel>) -> Vec<String> {
    let mut processors = admin.get_all_event_processors(()).await.unwrap().into_inner();
    contexts_of(&drain(&mut processors).await)
}

#[tokio::test]
async fn steering_a_processor_needs_the_administration_of_the_context_the_request_names() {
    collect_audit_log();
    let issuer = Issuer::new();
    let fixture = with_two_contexts(&issuer).await;
    let _running = run_processor(&fixture, &issuer, "billing").await;
    // Each caller is connected to `orders`.
    let connected = async |subject: &str, permissions: &[&str]| {
        let token = issuer.token(subject, permissions);
        EventProcessorAdminServiceClient::new(caller(&fixture, "orders", &token).await)
    };
    let named = |context: &str| EventProcessorIdentifier {
        processor_name: "projection".to_owned(),
        token_store_identifier: "store".to_owned(),
        context_name: context.to_owned(),
    };
    let moving = |context: &str| MoveSegment {
        event_processor: Some(named(context)),
        segment: 0,
        target_client_id: "billing-client".to_owned(),
    };

    for (subject, permissions) in [
        ("steering-orders-owner", ["orders:admin", "orders:admin"]),
        ("steering-billing-writer", ["orders:admin", "billing:write"]),
    ] {
        let mut admin = connected(subject, &permissions).await;
        assert_refused(admin.pause_event_processor(named("billing")).await, "pause");
        assert_refused(admin.start_event_processor(named("billing")).await, "start");
        assert_refused(admin.split_event_processor(named("billing")).await, "split");
        assert_refused(admin.merge_event_processor(named("billing")).await, "merge");
        assert_refused(admin.move_event_processor_segment(moving("billing")).await, "move");
        let denied = [
            "PauseEventProcessor",
            "StartEventProcessor",
            "SplitEventProcessor",
            "MergeEventProcessor",
            "MoveEventProcessorSegment",
        ]
        .map(|action| entry(action, "billing", "denied"));
        assert_eq!(audited(subject), denied, "the audit log names the context asked for");
    }

    // The client has the segment already, so the move succeeds without asking it.
    let mut both = connected("steering-both-owner", &["orders:admin", "billing:admin"]).await;
    let moved = both.move_event_processor_segment(moving("billing")).await.unwrap();
    assert_eq!(moved.into_inner().result(), ActionResult::Success);
    assert_eq!(
        audited("steering-both-owner"),
        [entry("MoveEventProcessorSegment", "billing", "allowed")]
    );

    // A request that names no context means the connection's, where no such processor runs.
    let nowhere = both
        .pause_event_processor(named(""))
        .await
        .expect_err("nothing runs in `orders`");
    assert_ne!(nowhere.code(), Code::PermissionDenied);
    assert_eq!(
        audited("steering-both-owner"),
        [entry("PauseEventProcessor", "orders", "allowed")]
    );
}

#[tokio::test]
async fn axon_servers_paths_for_processors_need_the_role_in_the_context_of_their_query() {
    collect_audit_log();
    let issuer = Issuer::new();
    let fixture = with_two_contexts(&issuer).await;
    let _running = run_processor(&fixture, &issuer, "billing").await;
    let http = reqwest::Client::new();
    let base = format!("{}/v1/components/application/processors", fixture.http(0));
    let called = async |method: reqwest::Method, call: &str, token: &str| {
        let request = http.request(method, format!("{base}{call}")).bearer_auth(token);
        request.send().await.unwrap().status().as_u16()
    };
    let listing = async |query: &str, token: &str| called(reqwest::Method::GET, query, token).await;
    let store = "tokenStoreIdentifier=store";
    let moving = |context: &str| format!("/projection/segments/0/move?context={context}&{store}&target=billing-client");

    let subject = "paths-orders-owner";
    let token = issuer.token(subject, &["orders:admin", "billing:write"]);
    assert_eq!(listing("?context=orders", &token).await, 200);
    assert_eq!(
        listing("?context=billing", &issuer.token(subject, &["orders:admin"])).await,
        403
    );
    for query in ["?context=", ""] {
        let expected = if query.is_empty() { 400 } else { 403 };
        assert_eq!(
            listing(query, &token).await,
            expected,
            "an empty name is the default context's"
        );
    }
    for call in [
        format!("/projection/pause?context=billing&{store}"),
        format!("/projection/start?context=billing&{store}"),
        format!("/projection/segments/split?context=billing&{store}"),
        format!("/projection/segments/merge?context=billing&{store}"),
        moving("billing"),
        // Whichever of the two counts, it counts for the check as well.
        moving("orders&context=billing"),
    ] {
        assert_eq!(called(reqwest::Method::PATCH, &call, &token).await, 403, "{call}");
    }
    let refused = audited(subject);
    assert_eq!(refused.len(), 6, "{refused:?}");
    assert!(
        refused
            .iter()
            .all(|(_, context, outcome)| context == "billing" && outcome == "denied"),
        "{refused:?}"
    );

    // The client has the segment already, so the move succeeds without asking it.
    let owner = issuer.token("paths-billing-owner", &["billing:admin"]);
    assert_eq!(called(reqwest::Method::PATCH, &moving("billing"), &owner).await, 200);
    assert_eq!(audited("paths-billing-owner"), [entry("move", "billing", "200")]);
}

#[tokio::test]
async fn a_listing_of_processors_shows_the_contexts_the_caller_may_read() {
    let issuer = Issuer::new();
    let fixture = with_two_contexts(&issuer).await;
    let _orders = run_processor(&fixture, &issuer, "orders").await;
    let _billing = run_processor(&fixture, &issuer, "billing").await;

    for (permissions, visible) in [
        (&["orders:read"][..], &["orders"][..]),
        (&["orders:read", "billing:read"], &["billing", "orders"]),
        (&["lamport-system:read"], &["billing", "orders"]),
    ] {
        let token = issuer.token("viewer", permissions);
        let mut admin = EventProcessorAdminServiceClient::new(caller(&fixture, "orders", &token).await);
        assert_eq!(listed(&mut admin).await, visible, "{permissions:?}");
        let component = Component {
            component: "application".to_owned(),
        };
        let by_component = admin.get_event_processors_by_component(component).await.unwrap();
        assert_eq!(
            contexts_of(&drain(&mut by_component.into_inner()).await),
            visible,
            "{permissions:?}, by component"
        );
    }
}

/// Opens the persistent stream `projection` with the properties to create it with, and returns
/// the first signal, or the refusal. The connection ends with that, and leaves its segment to
/// the next.
async fn open_stream(
    client: &mut PersistentStreamServiceClient<CallerChannel>,
    policy: &str,
) -> Result<Option<StreamSignal>, Status> {
    let open = Open {
        stream_id: "projection".to_owned(),
        client_id: "client".to_owned(),
        initialization_properties: Some(InitializationProperties {
            segments: 1,
            sequencing_policy: Some(SequencingPolicy {
                policy_name: policy.to_owned(),
                ..SequencingPolicy::default()
            }),
            stream_name: "projection".to_owned(),
            ..InitializationProperties::default()
        }),
    };
    let request = StreamRequest {
        request: Some(ToStream::Open(open)),
    };
    // Ends the requests when it is dropped, which is how the server learns that the client left.
    let (requests, inbound) = mpsc::channel(1);
    requests.send(request).await.unwrap();
    let mut signals = client.open_stream(ReceiverStream::new(inbound)).await?.into_inner();
    tokio::time::timeout(EVENTUALLY, signals.message())
        .await
        .expect("the stream is answered")
}

#[tokio::test]
async fn opening_a_stream_that_does_not_exist_needs_the_role_that_creates_one() {
    const POLICY: &str = "SequentialPolicy";
    collect_audit_log();
    let issuer = Issuer::new();
    let fixture = with_two_contexts(&issuer).await;
    let connected = async |subject: &str, permission: &str| {
        let token = issuer.token(subject, &[permission]);
        PersistentStreamServiceClient::new(caller(&fixture, "orders", &token).await)
    };
    let mut reader = connected("stream-reader", "orders:read").await;
    let mut writer = connected("stream-writer", "orders:write").await;

    assert_refused(open_stream(&mut reader, POLICY).await, "a reader creates no stream");
    let mut streams = reader.list_streams(ListStreamsRequest {}).await.unwrap().into_inner();
    assert!(drain(&mut streams).await.is_empty(), "nothing was created");
    assert_eq!(audited("stream-reader"), [entry("OpenStream", "orders", "denied")]);

    let opened = open_stream(&mut writer, POLICY).await.expect("a writer creates it");
    assert!(opened.is_some(), "and is given its segment");
    assert_eq!(audited("stream-writer"), [entry("OpenStream", "orders", "allowed")]);

    // The stream exists now: opening it is reading, whatever the request would create.
    let opened = open_stream(&mut reader, POLICY).await.expect("a reader opens it");
    assert!(opened.is_some(), "and is given its segment");
    let conflict = open_stream(&mut reader, "FullConcurrencyPolicy")
        .await
        .expect_err("the stream has another policy");
    assert_eq!(conflict.code(), Code::Cancelled);
    open_stream(&mut writer, POLICY).await.expect("a writer opens it again");
    for subject in ["stream-reader", "stream-writer"] {
        assert_eq!(audited(subject), [], "nothing was created for {subject}");
    }
}

#[tokio::test]
async fn a_context_whose_name_is_not_text_is_refused_and_not_taken_for_the_default_one() {
    let fixture = Fixture::start().await;
    let _default = fixture.context("default").await;
    let channel = Channel::from_shared(fixture.grpc(0)).unwrap().connect().await.unwrap();
    let mut store = EventStoreClient::with_interceptor(channel, |mut request: Request<()>| {
        let name = MetadataValue::try_from("caf\u{e9}".as_bytes()).expect("HTTP takes the bytes");
        request.metadata_mut().insert(CONTEXT_METADATA_KEY, name);
        Ok(request)
    });
    let refused = store
        .append_event(tokio_stream::iter(vec![event("a", 0)]))
        .await
        .expect_err("no context has that name");
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
}

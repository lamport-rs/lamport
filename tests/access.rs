//! Access control: calls must present a token when the server is configured with shared
//! tokens, and the roles of a token of the identity provider when it trusts one.

use lamport_tests as common;

use std::time::Duration;

use common::identity::Issuer;
use common::{Fixture, event};
use lamport_frontend::proto::compat::{
    ACCESS_TOKEN_METADATA_KEY, CONTEXT_METADATA_KEY, ERROR_CODE_METADATA_KEY, INVALID_TOKEN_CODE, MISSING_TOKEN_CODE,
    NO_HANDLER_FOR_COMMAND_CODE,
};
use lamport_frontend::proto::grpc::FlowControl;
use lamport_frontend::proto::grpc::admin::event_processor_admin_service_client::EventProcessorAdminServiceClient;
use lamport_frontend::proto::grpc::command::command_provider_inbound::Request as ToHandler;
use lamport_frontend::proto::grpc::command::command_provider_outbound::Request as FromHandler;
use lamport_frontend::proto::grpc::command::command_service_client::CommandServiceClient;
use lamport_frontend::proto::grpc::command::{Command, CommandProviderOutbound, CommandResponse, CommandSubscription};
use lamport_frontend::proto::grpc::event::GetLastTokenRequest;
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_server::Access;
use serde_json::json;
use tonic::metadata::MetadataValue;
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
    let presenting = |header: &'static str, value: String| {
        let mut metadata = tonic::metadata::MetadataMap::new();
        metadata.insert(CONTEXT_METADATA_KEY, MetadataValue::from_static("orders"));
        metadata.insert(header, MetadataValue::try_from(value).unwrap());
        metadata
    };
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

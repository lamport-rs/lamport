//! Which calls a caller can make with its token.

mod support;

use std::fs;
use std::path::Path;

use futures_util::stream;
use lamport_frontend::proto::admin::contexts_service_client::ContextsServiceClient;
use lamport_frontend::proto::admin::{CreateContextRequest, DeleteContextRequest, ListContextsRequest};
use lamport_server::AccessControl;
use support::raw::Raw;
use support::{Node, channel, in_context, reason, soon};
use tonic::client::Grpc;
use tonic::transport::Channel;
use tonic::{Code, Request, Status};

const APPLICATION: &str = "Bearer app-secret";
const ADMIN: &str = "Bearer admin-secret";

/// Calls that the application token doesn't open.
const ADMINISTRATION: [&str; 2] = [
    "/lamport.admin.v1.ContextsService/CreateContext",
    "/lamport.admin.v1.ContextsService/DeleteContext",
];

/// Starts a server with an application token and an admin token, and the context `orders`.
async fn restricted() -> Node {
    let node = Node::without_contexts(|config| {
        config.access = AccessControl::SharedTokens {
            application: "app-secret".to_owned(),
            admin: Some("admin-secret".to_owned()),
        };
    })
    .await;
    let mut contexts = ContextsServiceClient::new(channel(node.address).await);
    let orders = CreateContextRequest {
        name: "orders".to_owned(),
    };
    contexts.create_context(with(Some(ADMIN), orders)).await.unwrap();
    node
}

/// Presents `credentials`.
fn with<T>(credentials: Option<&'static str>, message: T) -> Request<T> {
    let mut request = Request::new(message);
    if let Some(credentials) = credentials {
        let credentials = credentials.parse().unwrap();
        request.metadata_mut().insert("authorization", credentials);
    }
    request
}

/// The path of every method in the proto files.
fn methods() -> Vec<String> {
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
                (Some("rpc"), Some(name)) => methods.push(format!("/{package}.{service}/{name}")),
                _ => {}
            }
        }
    }
    methods
}

/// Begins a call of `method` in the context `orders`, and returns the code and the reason if it fails at once.
async fn begin(channel: &Channel, method: &str, credentials: Option<&'static str>) -> Option<(Code, String)> {
    let mut client = Grpc::new(channel.clone());
    client.ready().await.unwrap();
    // The name `missing` in the requests about a context.
    let message = if ADMINISTRATION.contains(&method) {
        b"\x0a\x07missing".to_vec()
    } else {
        Vec::new()
    };
    let request = in_context("orders", with(credentials, stream::iter([message])));
    let begun = client.streaming(request, method.parse().unwrap(), Raw::default());
    soon(begun).await.err().map(|status| reason(&status))
}

fn failure(code: Code, reason: &str) -> (Code, String) {
    (code, reason.to_owned())
}

#[tokio::test]
async fn every_call_needs_a_token_and_its_role() {
    let node = restricted().await;
    let channel = channel(node.address).await;
    let methods = methods();
    assert!(methods.len() > 20, "{methods:?}");
    for method in &methods {
        let missing = begin(&channel, method, None).await;
        assert_eq!(
            missing,
            Some(failure(Code::Unauthenticated, "TOKEN_MISSING")),
            "{method}"
        );
        for wrong in ["Bearer other", "Basic app-secret", "app-secret"] {
            let invalid = begin(&channel, method, Some(wrong)).await;
            assert_eq!(
                invalid,
                Some(failure(Code::Unauthenticated, "TOKEN_INVALID")),
                "{method}"
            );
        }
        let refused = Some(failure(Code::PermissionDenied, "ROLE_MISSING"));
        let by_application = begin(&channel, method, Some(APPLICATION)).await;
        let is_administration = ADMINISTRATION.contains(&method.as_str());
        assert_eq!(
            by_application == refused,
            is_administration,
            "{method}: {by_application:?}"
        );
        let by_admin = begin(&channel, method, Some(ADMIN)).await;
        for begun in [by_application, by_admin] {
            let code = begun.as_ref().map(|(code, _)| *code);
            assert_ne!(code, Some(Code::Unauthenticated), "{method}: {begun:?}");
            assert!(begun != refused || is_administration, "{method}");
        }
    }
    // Only a caller that is known learns which methods there are.
    let unknown = "/lamport.events.v1.EventsService/Erase";
    let by_unknown = begin(&channel, unknown, None).await;
    assert_eq!(by_unknown, Some(failure(Code::Unauthenticated, "TOKEN_MISSING")));
    let by_known = begin(&channel, unknown, Some(APPLICATION)).await;
    assert_eq!(by_known, Some(failure(Code::Unimplemented, "METHOD_UNKNOWN")));
}

#[tokio::test]
async fn only_an_administrator_creates_and_deletes_contexts() {
    let node = restricted().await;
    let mut contexts = ContextsServiceClient::new(channel(node.address).await);
    let list = async |contexts: &mut ContextsServiceClient<Channel>| {
        let listed = contexts.list_contexts(with(Some(APPLICATION), ListContextsRequest {}));
        let listed = listed.await.unwrap().into_inner().contexts;
        listed.into_iter().map(|context| context.name).collect::<Vec<_>>()
    };
    let named = |name: &str| name.to_owned();
    let refused = |status: Status| {
        assert_eq!(reason(&status), failure(Code::PermissionDenied, "ROLE_MISSING"));
        status.message().to_owned()
    };

    let billing = CreateContextRequest { name: named("billing") };
    let created = contexts.create_context(with(Some(APPLICATION), billing.clone())).await;
    let message = refused(created.unwrap_err());
    assert_eq!(message, "the call requires the role admin for the whole system");
    let orders = DeleteContextRequest { name: named("orders") };
    let deleted = contexts.delete_context(with(Some(APPLICATION), orders.clone())).await;
    let message = refused(deleted.unwrap_err());
    assert_eq!(message, "the call requires the role admin in its context");
    assert_eq!(list(&mut contexts).await, ["orders"]);

    contexts.create_context(with(Some(ADMIN), billing)).await.unwrap();
    contexts.delete_context(with(Some(ADMIN), orders)).await.unwrap();
    assert_eq!(list(&mut contexts).await, ["billing"]);
}

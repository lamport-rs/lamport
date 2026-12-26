//! HTTP endpoints: context management and the web UI's API; and the metrics endpoint,
//! which the server serves on a listener of its own. The node's health is the server's.

use std::sync::Arc;

use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use lamport_eventstore::{EventStore, Leaders, Node};

use crate::access::{Access, Caller};
use crate::commands::Commands;
use crate::control::Control;
use crate::gateway::Gateway;
use crate::metrics::{SegmentProgress, Snapshot};
use crate::queries::Queries;
use lamport_persistence::Error;
use lamport_security::SYSTEM_SCOPE;
use serde_json::{Value, json};

/// Context that holds administrative state. It is created with the first regular context.
const ADMIN_CONTEXT: &str = "_admin";

/// Context created when the server is initialized.
const INITIAL_CONTEXT: &str = "default";

/// Most bytes in the name of a context or a replication group.
pub(crate) const LONGEST_NAME: usize = 255;

/// What a refused name is answered with.
pub(crate) const NAME_RULE: &str = "the name of a context or a replication group consists of 1 to 255 letters, \
     digits, '-', '_', '.' and '@', and is not lamport-system";

/// Whether a context or a replication group may be created under `name`.
///
/// [`SYSTEM_SCOPE`] is not a name: a permission that names it gives a role in every context.
pub(crate) fn is_name(name: &str) -> bool {
    (1..=LONGEST_NAME).contains(&name.len())
        && name != SYSTEM_SCOPE
        && name
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || "-_.@".contains(character))
}

/// Builds the HTTP endpoints: context management, and the JSON API under `/api/v1` that the
/// web UI calls. Every one is subject to `access`.
///
/// `leaders` is this node's part in the leadership of contexts:
/// `POST /api/v1/cluster/groups/{name}/release` has it give up a replication group.
pub fn http_router(store: Arc<EventStore>, control: &Arc<Control>, leaders: &Arc<Leaders>, access: Access) -> Router {
    let stepping = Arc::clone(leaders);
    let managed = Router::new()
        .route("/v1/context/init", post(init))
        .route("/v1/context", post(create))
        .route("/v1/context/{name}", delete(remove))
        .route("/internal/raft/contexts", get(list))
        .route(
            "/api/v1/cluster/groups/{name}/release",
            post(move |Path(name): Path<String>| step_down(Arc::clone(&stepping), name)),
        )
        .route("/v1/public", get(nodes))
        .nest(
            "/api/v1",
            crate::api::router().merge(crate::processor_api::router(Arc::clone(control))),
        )
        .merge(crate::processor_paths::router(Arc::clone(control)))
        .layer(axum::middleware::from_fn_with_state(access, crate::access::check_http));
    managed.with_state(store)
}

/// A storage failure reported as an HTTP 500 with the reason in the body.
struct Failure(Error);

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        Self(error)
    }
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        tracing::error!(name: "http.storage.failed", error = %self.0, "storage operation failed");
        let body = json!({ "message": "storage operation failed", "success": false });
        (StatusCode::INTERNAL_SERVER_ERROR, Json(body)).into_response()
    }
}

fn accepted(message: &str) -> (StatusCode, Json<Value>) {
    (
        StatusCode::ACCEPTED,
        Json(json!({ "message": message, "success": true })),
    )
}

/// Builds the metrics endpoint: `GET /metrics`, the node's metrics in the Prometheus text
/// format. It is open, and meant for a listener of its own.
///
/// `leaders` is this node's part in the leadership of contexts, and `gateway` its buses,
/// whose numbers are among the metrics.
pub fn metrics_router(store: Arc<EventStore>, leaders: &Arc<Leaders>, gateway: &Gateway, node: &Node) -> Router {
    let (leaders, name) = (Arc::clone(leaders), node.name.clone());
    let (commands, queries) = (Arc::clone(&gateway.commands), Arc::clone(&gateway.queries));
    Router::new()
        .route(
            "/metrics",
            get(move |State(store): State<Arc<EventStore>>| {
                prometheus(
                    store,
                    Arc::clone(&leaders),
                    (Arc::clone(&commands), Arc::clone(&queries)),
                    name.clone(),
                )
            }),
        )
        .with_state(store)
}

/// Renders the node's metrics in the Prometheus text format.
async fn prometheus(
    store: Arc<EventStore>,
    leaders: Arc<Leaders>,
    (commands, queries): (Arc<Commands>, Arc<Queries>),
    node: String,
) -> Result<impl IntoResponse, Failure> {
    let contexts = store.store().context_summaries().await?;
    let mut segments = Vec::new();
    for context in &contexts {
        for (definition, statuses) in store.store().streams(&context.name).await? {
            for status in statuses {
                segments.push(SegmentProgress {
                    context: context.name.clone(),
                    stream: definition.stream_id.clone(),
                    segment: status.segment,
                    position: status.position,
                    lag: (context.events - 1 - status.position).max(0),
                    claimed: !status.client_id.is_empty(),
                });
            }
        }
    }
    let snapshot = Snapshot {
        positions: contexts
            .into_iter()
            .map(|context| (context.name, context.events, context.snapshots))
            .collect(),
        segments,
        pool: store.store().pool_usage(),
        event_cache: store.store().event_cache_usage(),
        append_paths: store.store().append_paths(),
        follower_reads: store.store().follower_reads(),
        interruptions: store.subscription_interruptions(),
        leadership: (
            leaders.led(),
            leaders.groups_led(),
            leaders.elections(),
            leaders.losses(),
            leaders.handovers(),
        ),
        commands: commands.bus().queues(),
        queries: queries.bus().queues(),
        accepted: store.store().accepted_command_counts().await?,
    };
    let body = crate::metrics::render(&node, &snapshot);
    Ok((
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    ))
}

async fn init(State(store): State<Arc<EventStore>>) -> Result<impl IntoResponse, Failure> {
    store.store().create_context(ADMIN_CONTEXT).await?;
    store.store().create_context(INITIAL_CONTEXT).await?;
    Ok(accepted("Accepted init cluster request"))
}

async fn create(State(store): State<Arc<EventStore>>, Json(request): Json<Value>) -> Result<Response, Failure> {
    let Some(name) = request.get("context").and_then(Value::as_str) else {
        let body = json!({ "message": "a context name is required", "success": false });
        return Ok((StatusCode::BAD_REQUEST, Json(body)).into_response());
    };
    // Without a replication group the context gets one of its own name, to be led on its
    // own; with one it is led together with the group's other contexts.
    let group = request
        .get("replicationGroup")
        .and_then(Value::as_str)
        .filter(|group| !group.is_empty())
        .unwrap_or(name);
    if !is_name(name) || !is_name(group) {
        let body = json!({ "message": NAME_RULE, "success": false });
        return Ok((StatusCode::BAD_REQUEST, Json(body)).into_response());
    }
    // Whatever kind of context the request asks for, the context is a DCB context.
    store.store().create_context_in(name, group).await?;
    Ok(accepted("Accepted add context request").into_response())
}

async fn remove(State(store): State<Arc<EventStore>>, Path(name): Path<String>) -> Result<impl IntoResponse, Failure> {
    store.delete_context(&name).await?;
    Ok(accepted("Accepted delete context request"))
}

/// Has this node give up the leadership of a replication group, if it has it, so that
/// another node takes over. The name in the path is that of the group, which is also the
/// name of a context that was created without one. Answers the same either way, so that
/// a script can release a group without first asking which node leads it.
async fn step_down(leaders: Arc<Leaders>, group: String) -> StatusCode {
    leaders.step_down(&group).await;
    StatusCode::OK
}

/// Lists the contexts the caller may read.
async fn list(
    State(store): State<Arc<EventStore>>,
    Extension(caller): Extension<Caller>,
) -> Result<Json<Value>, Failure> {
    let contexts = store.store().context_summaries().await?;
    let contexts: Vec<Value> = contexts
        .into_iter()
        .filter(|context| caller.may_read(&context.name))
        .map(|context| {
            json!({
                "context": context.name,
                "dcbContext": true,
                "metaData": {},
                "purgeCount": 0,
                "replicationGroup": context.group,
                "roles": null,
            })
        })
        .collect();
    Ok(Json(Value::Array(contexts)))
}

/// Seconds without a refreshed registration after which a node is reported as not connected.
const NODE_STALE_AFTER_SECONDS: i64 = 10;

async fn nodes(State(store): State<Arc<EventStore>>) -> Result<Json<Value>, Failure> {
    let nodes = store.store().nodes().await?;
    let nodes: Vec<Value> = nodes
        .into_iter()
        .map(|node| {
            json!({
                "name": node.name,
                "hostName": node.host_name,
                "grpcPort": node.grpc_port,
                "httpPort": node.http_port,
                "connected": node.seconds_since_seen < NODE_STALE_AFTER_SECONDS,
            })
        })
        .collect();
    Ok(Json(Value::Array(nodes)))
}

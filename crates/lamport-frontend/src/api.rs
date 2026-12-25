//! JSON API behind the web UI: contexts, events, aggregates, streams, the handlers of commands
//! and queries, accepted commands, and nodes. The event
//! processors are in [`crate::processor_api`].
//!
//! Every context is a DCB context; the `dcb` field of the replies is always `true` and is
//! kept for the UI.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use crate::proto::compat::REPORTED_VERSION;
use axum::extract::{Extension, Path, Query as Parameters, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use lamport_eventstore::EventStore;
use lamport_eventstore::record;
use lamport_persistence::{Error, HandlerElsewhere, HandlerKind};
use serde_json::{Value, json};

use crate::access::Caller;
use crate::aggregate;
use crate::decode;
use crate::events::{is_full, load};
use crate::http::{NAME_RULE, is_name};
use crate::streams::check_own;

/// Rows a page of the event browser holds unless the caller asks for fewer.
const DEFAULT_PAGE: i64 = 50;

/// Most rows a page of the event browser may hold.
const MAX_PAGE: i64 = 500;

/// Most accepted commands a listing shows one by one.
const OPEN_COMMANDS_SHOWN: i64 = 100;

/// Longest deadline the accepted commands of a context may have: a year.
const LONGEST_DEADLINE: Duration = Duration::from_hours(365 * 24);

/// Seconds without a refreshed registration after which a node is shown as disconnected.
const NODE_STALE_AFTER_SECONDS: i64 = 10;

type Store = State<Arc<EventStore>>;

/// Builds the JSON API the web UI calls.
pub(crate) fn router() -> Router<Arc<EventStore>> {
    Router::new()
        .route("/cluster", get(cluster))
        .route("/contexts", get(contexts).post(create_context))
        .route("/contexts/{context}", delete(delete_context))
        .route("/contexts/{context}/commands", get(open_commands).put(accept_commands))
        .route("/contexts/{context}/handlers", get(handlers))
        .route("/contexts/{context}/events", get(events))
        .route("/contexts/{context}/aggregates/{aggregate}", get(aggregate))
        .route("/contexts/{context}/streams", get(streams))
        .route("/contexts/{context}/streams/{stream}", delete(delete_stream))
        .route("/contexts/{context}/streams/{stream}/reset", post(reset_stream))
}

/// A failed API call: a status and a message shown to the user.
pub(crate) struct Failure(StatusCode, String);

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        match error {
            Error::UnknownContext(_) | Error::UnknownStream(_) => Self(StatusCode::NOT_FOUND, error.to_string()),
            other => {
                tracing::error!(name: "api.storage.failed", error = %other, "storage operation failed");
                Self(StatusCode::INTERNAL_SERVER_ERROR, "storage operation failed".to_owned())
            }
        }
    }
}

impl From<tonic::Status> for Failure {
    fn from(status: tonic::Status) -> Self {
        let code = match status.code() {
            tonic::Code::NotFound => StatusCode::NOT_FOUND,
            tonic::Code::InvalidArgument => StatusCode::BAD_REQUEST,
            // What the caller asked for cannot work on things as they are.
            tonic::Code::Cancelled => StatusCode::CONFLICT,
            tonic::Code::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self(code, status.message().to_owned())
    }
}

impl IntoResponse for Failure {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "message": self.1 }))).into_response()
    }
}

pub(crate) fn bad_request(message: impl Into<String>) -> Failure {
    Failure(StatusCode::BAD_REQUEST, message.into())
}

async fn cluster(State(store): Store) -> Result<Json<Value>, Failure> {
    let nodes: Vec<Value> = store
        .store()
        .nodes()
        .await?
        .into_iter()
        .map(|node| {
            json!({
                "name": node.name,
                "hostName": node.host_name,
                "grpcPort": node.grpc_port,
                "httpPort": node.http_port,
                "connected": node.seconds_since_seen < NODE_STALE_AFTER_SECONDS,
                "secondsSinceSeen": node.seconds_since_seen,
            })
        })
        .collect();
    Ok(Json(
        json!({ "version": env!("CARGO_PKG_VERSION"), "protocolVersion": REPORTED_VERSION, "nodes": nodes }),
    ))
}

/// Lists the contexts the caller may read.
async fn contexts(State(store): Store, Extension(caller): Extension<Caller>) -> Result<Json<Value>, Failure> {
    let mut leaders: HashMap<String, _> = store
        .store()
        .context_leaders()
        .await?
        .into_iter()
        .map(|leader| (leader.context.clone(), leader))
        .collect();
    let contexts: Vec<Value> = store
        .store()
        .context_summaries()
        .await?
        .into_iter()
        .filter(|context| caller.may_read(&context.name))
        .map(|context| {
            let leader = leaders.remove(&context.name);
            json!({
                "name": context.name,
                "replicationGroup": context.group,
                "dcb": true,
                "events": context.events,
                "snapshots": context.snapshots,
                "commandDeadlineMs": context.command_deadline.map(millis),
                "leader": leader.as_ref().and_then(|leader| leader.node.clone()),
                "leaderEndpoint": leader.as_ref().and_then(|leader| leader.endpoint.clone()),
                "leaderEpoch": leader.map_or(0, |leader| leader.epoch),
            })
        })
        .collect();
    Ok(Json(Value::Array(contexts)))
}

async fn create_context(State(store): Store, Json(request): Json<Value>) -> Result<Response, Failure> {
    let name = request
        .get("name")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or_default();
    // Without a replication group the context gets one of its own name.
    let group = request
        .get("replicationGroup")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|group| !group.is_empty())
        .unwrap_or(name);
    if !is_name(name) || !is_name(group) {
        return Err(bad_request(NAME_RULE));
    }
    if !store.store().create_context_in(name, group).await? {
        return Err(Failure(StatusCode::CONFLICT, format!("context {name} already exists")));
    }
    Ok(StatusCode::CREATED.into_response())
}

async fn delete_context(State(store): Store, Path(context): Path<String>) -> Result<StatusCode, Failure> {
    store.delete_context(&context).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Has the context accept commands before they are handled, and give each to handlers for
/// `deadlineMs`, or accept no more commands if that is null.
async fn accept_commands(
    State(store): Store,
    Path(context): Path<String>,
    Json(request): Json<Value>,
) -> Result<StatusCode, Failure> {
    let deadline = match request.get("deadlineMs") {
        Some(Value::Null) => None,
        given => Some(
            given
                .and_then(Value::as_u64)
                .map(Duration::from_millis)
                .filter(|deadline| !deadline.is_zero() && *deadline <= LONGEST_DEADLINE)
                .ok_or_else(|| {
                    bad_request("deadlineMs is the time a command is given to handlers for: null, or 1 to 31536000000")
                })?,
        ),
    };
    if !store.store().set_command_deadline(&context, deadline).await? {
        return Err(Error::UnknownContext(context).into());
    }
    Ok(StatusCode::NO_CONTENT)
}

/// Lists the accepted commands of a context that have not ended: how many there are of each
/// name, and the oldest of them.
async fn open_commands(State(store): Store, Path(context): Path<String>) -> Result<Json<Value>, Failure> {
    let open = store.store().open_commands(&context, OPEN_COMMANDS_SHOWN).await?;
    let names: Vec<Value> = open
        .names
        .into_iter()
        .map(|counted| json!({ "name": counted.name, "commands": counted.commands }))
        .collect();
    let oldest: Vec<Value> = open
        .oldest
        .into_iter()
        .map(|command| {
            json!({
                "id": command.id,
                "name": command.name,
                "node": command.node,
                "ageMs": millis(command.age),
                "remainingMs": millis(command.remaining),
            })
        })
        .collect();
    Ok(Json(json!({
        "deadlineMs": open.deadline.map(millis),
        "names": names,
        "oldest": oldest,
    })))
}

/// Lists the handlers of the commands and the queries of a context, on every node.
async fn handlers(State(store): Store, Path(context): Path<String>) -> Result<Json<Value>, Failure> {
    let store = store.store();
    // Reading the head first reports a context that does not exist as such.
    store.next_position(&context).await?;
    let (mut commands, mut queries) = (Vec::new(), Vec::new());
    for HandlerElsewhere { node, handler, .. } in store.handlers(&context).await? {
        match handler.kind {
            HandlerKind::Command => commands.push(json!({
                "name": handler.name,
                "client": handler.client_id,
                "node": node,
                "loadFactor": handler.load,
            })),
            HandlerKind::Query => queries.push(json!({
                "name": handler.name,
                "client": handler.client_id,
                "component": handler.component,
                "node": node,
            })),
        }
    }
    Ok(Json(json!({ "commands": commands, "queries": queries })))
}

/// Returns `duration` in milliseconds.
fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Renders a payload as text when it is text, and says how large it is when it is not.
fn payload_text(data: &[u8]) -> Value {
    match std::str::from_utf8(data) {
        Ok(text) => Value::from(text),
        Err(_) => Value::from(format!("<{} bytes of binary data>", data.len())),
    }
}

/// Renders a stored event with its tags.
fn event_json(sequence: i64, event: &record::Event, tags: &[lamport_persistence::Tag]) -> Value {
    let tags: Vec<Value> = tags
        .iter()
        .map(|tag| json!({ "key": payload_text(&tag.key), "value": payload_text(&tag.value) }))
        .collect();
    let metadata = crate::record::shown_metadata(event.metadata.clone(), &event.typed_metadata);
    json!({
        "sequence": sequence,
        "identifier": event.identifier,
        "name": event.name,
        "version": event.version,
        "timestamp": event.timestamp,
        "payload": payload_text(&event.payload),
        "metaData": metadata,
        "tags": tags,
    })
}

/// Lists a page of events, newest first.
///
/// Parameters: `before` (only events below this sequence) and `limit`. The reply carries
/// `next`, the cursor for the following page, or `null` at the end.
async fn events(
    State(store): Store,
    Path(context): Path<String>,
    Parameters(parameters): Parameters<HashMap<String, String>>,
) -> Result<Json<Value>, Failure> {
    let number = |name: &str| parameters.get(name).and_then(|text| text.parse::<i64>().ok());
    let limit = number("limit").unwrap_or(DEFAULT_PAGE).clamp(1, MAX_PAGE);
    let before = number("before").unwrap_or(i64::MAX);
    // Reading the head first reports a context that does not exist as such.
    store.store().next_position(&context).await?;

    let stored = store.store().read_dcb_newest(&context, before, limit).await?;
    let next = stored.last().map(|last| last.position).filter(|position| *position > 0);
    let rows: Vec<Value> = load(store.store(), &context, stored)
        .await?
        .iter()
        .map(|loaded| event_json(loaded.sequence, &loaded.event, &loaded.tags))
        .collect();
    Ok(Json(json!({ "dcb": true, "rows": rows, "next": next })))
}

/// Returns a page of the history of one aggregate: the events tagged with it, in order, and
/// the snapshots stored under its snapshot key, newest first.
///
/// Parameters: `from` (only events from this sequence on) and `limit`, the most events, and the
/// most snapshots, in the reply. The reply carries `next`, the `from` of the following page, or
/// `null` at the end; the snapshots are the newest on every page.
async fn aggregate(
    State(store): Store,
    Path((context, aggregate)): Path<(String, String)>,
    Parameters(parameters): Parameters<HashMap<String, String>>,
) -> Result<Json<Value>, Failure> {
    let number = |name: &str| parameters.get(name).and_then(|text| text.parse::<i64>().ok());
    let limit = number("limit").unwrap_or(DEFAULT_PAGE).clamp(1, MAX_PAGE);
    let from = number("from").unwrap_or(0).max(0);
    let head = store.store().next_position(&context).await?;
    let criteria = [aggregate::of(&aggregate)];
    // One more than the page holds says whether another follows.
    let mut stored = store
        .store()
        .read_dcb_events_tagged(&context, from, head, &criteria, limit + 1)
        .await?;
    let next = if is_full(&stored, limit + 1) {
        stored.pop().map(|following| following.position)
    } else {
        None
    };
    let events: Vec<Value> = load(store.store(), &context, stored)
        .await?
        .iter()
        .map(|loaded| event_json(loaded.sequence, &loaded.event, &loaded.tags))
        .collect();
    let mut snapshots = Vec::new();
    for stored in store
        .store()
        .dcb_snapshots(&context, &aggregate::snapshot_key(&aggregate), 0, i64::MAX, limit)
        .await?
    {
        let snapshot: record::Snapshot = decode(&stored.body)?;
        snapshots.push(json!({
            "sequence": stored.position,
            "name": snapshot.name,
            "version": snapshot.version,
            "timestamp": snapshot.timestamp,
            "payload": payload_text(&snapshot.payload),
        }));
    }
    Ok(Json(
        json!({ "aggregateIdentifier": aggregate, "events": events, "next": next, "snapshots": snapshots }),
    ))
}

async fn streams(State(store): Store, Path(context): Path<String>) -> Result<Json<Value>, Failure> {
    let head = store.store().next_position(&context).await? - 1;
    let streams: Vec<Value> = store
        .store()
        .streams(&context)
        .await?
        .into_iter()
        .map(|(definition, segments)| {
            let segments: Vec<Value> = segments
                .into_iter()
                .map(|segment| {
                    json!({
                        "segment": segment.segment,
                        "position": segment.position,
                        "behind": (head - segment.position).max(0),
                        "clientId": segment.client_id,
                        "error": segment.error,
                    })
                })
                .collect();
            json!({
                "streamId": definition.stream_id,
                "name": definition.name,
                "policy": definition.policy,
                "policyParameters": definition.policy_parameters,
                "filter": definition.filter,
                "segments": segments,
            })
        })
        .collect();
    Ok(Json(json!({ "head": head, "streams": streams })))
}

async fn delete_stream(
    State(store): Store,
    Path((context, stream)): Path<(String, String)>,
) -> Result<StatusCode, Failure> {
    check_own(&store, &context, &stream).await?;
    store.store().delete_stream(&context, &stream).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Resets a stream to `"head"`, `"tail"`, or a numeric `position`, given as `{"to": ..}`.
async fn reset_stream(
    State(store): Store,
    Path((context, stream)): Path<(String, String)>,
    Json(request): Json<Value>,
) -> Result<StatusCode, Failure> {
    let start = match request.get("to") {
        Some(Value::String(to)) if to == "head" => store.store().next_position(&context).await?,
        Some(Value::String(to)) if to == "tail" => 0,
        Some(Value::Number(position)) => position.as_i64().unwrap_or(0).max(0),
        _ => return Err(bad_request("\"to\" must be \"head\", \"tail\", or a position")),
    };
    check_own(&store, &context, &stream).await?;
    store.store().reset_stream(&context, &stream, start - 1).await?;
    Ok(StatusCode::NO_CONTENT)
}

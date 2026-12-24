//! The part of the JSON API behind the web UI that shows and steers event processors.
//!
//! It does what event processor administration over gRPC does, through the same control
//! plane, for one context at a time.

use std::collections::HashMap;
use std::sync::Arc;

use crate::proto::compat::processor::{STRATEGY_DISABLED, STRATEGY_THREAD_NUMBER};
use crate::proto::grpc::admin;
use axum::extract::{Path, Query as Parameters, State};
use axum::http::StatusCode;
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde_json::{Value, json};

use crate::api::{Failure, bad_request};
use crate::control::{Control, Operation};
use crate::processors::{Instance, ProcessorId};

/// Name of the query parameter that tells processors of one name apart by their token store.
const TOKEN_STORE_PARAMETER: &str = "tokenStore";

type Plane = State<Arc<Control>>;

/// Builds the event processor part of the JSON API, to sit under any other state.
pub(crate) fn router<S>(control: Arc<Control>) -> Router<S> {
    Router::new()
        .route("/contexts/{context}/processors", get(processors))
        .route("/contexts/{context}/processors/{processor}/pause", post(pause))
        .route("/contexts/{context}/processors/{processor}/start", post(start))
        .route("/contexts/{context}/processors/{processor}/split", post(split))
        .route("/contexts/{context}/processors/{processor}/merge", post(merge))
        .route(
            "/contexts/{context}/processors/{processor}/segments/{segment}/move",
            post(move_segment),
        )
        .route("/contexts/{context}/processors/{processor}/balance", post(balance))
        .route("/contexts/{context}/processors/{processor}/strategy", put(set_strategy))
        .with_state(control)
}

/// Lists the event processors of a context with their instances and segments, and the load
/// balancing strategies a processor can be given.
async fn processors(State(control): Plane, Path(context): Path<String>) -> Result<Json<Value>, Failure> {
    let strategies = control.strategies(Some(&context)).await?;
    let processors: Vec<Value> = control
        .processors(Some(&context))
        .await?
        .iter()
        .map(|processor| {
            let strategy = strategies
                .iter()
                .find(|(id, _)| *id == processor.id)
                .map_or(STRATEGY_DISABLED.0, |(_, strategy)| strategy.as_str());
            json!({
                "name": processor.id.name,
                "tokenStoreIdentifier": processor.id.token_store,
                "mode": processor.mode(),
                "streaming": processor.is_streaming(),
                "strategy": strategy,
                "warnings": processor.warnings(),
                "instances": processor.instances.iter().map(instance).collect::<Vec<_>>(),
            })
        })
        .collect();
    let strategies: Vec<Value> = [STRATEGY_DISABLED, STRATEGY_THREAD_NUMBER]
        .iter()
        .map(|(name, label)| json!({ "name": name, "label": label }))
        .collect();
    Ok(Json(json!({ "processors": processors, "strategies": strategies })))
}

fn instance(instance: &Instance) -> Value {
    let segments: Vec<Value> = instance
        .info
        .segment_status
        .iter()
        .map(|segment| {
            json!({
                "id": segment.segment_id,
                "onePartOf": segment.one_part_of,
                "caughtUp": segment.caught_up,
                "replaying": segment.replaying,
                "position": segment.token_position,
                "error": segment.error_state,
            })
        })
        .collect();
    json!({
        "clientId": instance.client_id,
        "component": instance.component,
        "running": instance.info.running,
        "error": instance.info.error,
        "activeThreads": instance.info.active_threads,
        "availableThreads": instance.info.available_threads,
        "segments": segments,
    })
}

/// Returns the processor a call names by its path and its token store parameter.
fn named(context: String, name: String, parameters: &HashMap<String, String>) -> ProcessorId {
    ProcessorId {
        context,
        name,
        token_store: parameters.get(TOKEN_STORE_PARAMETER).cloned().unwrap_or_default(),
    }
}

/// Returns the failure to show for a status of the control plane: the same, without the
/// error code a status message starts with.
#[allow(clippy::needless_pass_by_value, reason = "used as a map_err adapter")]
fn plain(status: tonic::Status) -> Failure {
    let message = status.message();
    let reason = message
        .strip_prefix('[')
        .and_then(|coded| coded.split_once("] "))
        .map_or(message, |(_, reason)| reason);
    tonic::Status::new(status.code(), reason).into()
}

/// Carries out an operation. Answers 204 once every client did it, or 202 if a client only
/// took note of it.
async fn operate(control: &Control, id: &ProcessorId, operation: &Operation) -> Result<StatusCode, Failure> {
    Ok(match control.operate(id, operation).await.map_err(plain)? {
        admin::Result::Success => StatusCode::NO_CONTENT,
        admin::Result::Accepted => StatusCode::ACCEPTED,
    })
}

type Named = (Path<(String, String)>, Parameters<HashMap<String, String>>);

async fn pause(
    State(control): Plane,
    (Path((context, name)), Parameters(parameters)): Named,
) -> Result<StatusCode, Failure> {
    operate(&control, &named(context, name, &parameters), &Operation::Pause).await
}

async fn start(
    State(control): Plane,
    (Path((context, name)), Parameters(parameters)): Named,
) -> Result<StatusCode, Failure> {
    operate(&control, &named(context, name, &parameters), &Operation::Start).await
}

async fn split(
    State(control): Plane,
    (Path((context, name)), Parameters(parameters)): Named,
) -> Result<StatusCode, Failure> {
    operate(&control, &named(context, name, &parameters), &Operation::Split).await
}

async fn merge(
    State(control): Plane,
    (Path((context, name)), Parameters(parameters)): Named,
) -> Result<StatusCode, Failure> {
    operate(&control, &named(context, name, &parameters), &Operation::Merge).await
}

/// Moves a segment to the client given as `{"target": ..}`.
async fn move_segment(
    State(control): Plane,
    Path((context, name, segment)): Path<(String, String, i32)>,
    Parameters(parameters): Parameters<HashMap<String, String>>,
    Json(request): Json<Value>,
) -> Result<StatusCode, Failure> {
    let Some(target) = request.get("target").and_then(Value::as_str) else {
        return Err(bad_request("\"target\" must name the client to move the segment to"));
    };
    let operation = Operation::Move {
        segment,
        target: target.to_owned(),
    };
    operate(&control, &named(context, name, &parameters), &operation).await
}

/// Returns the strategy a request names as `{"strategy": ..}`.
fn strategy(request: &Value) -> Result<&str, Failure> {
    request
        .get("strategy")
        .and_then(Value::as_str)
        .ok_or_else(|| bad_request("\"strategy\" must name a load balancing strategy"))
}

/// Balances a processor once with the strategy given as `{"strategy": ..}`.
async fn balance(
    State(control): Plane,
    (Path((context, name)), Parameters(parameters)): Named,
    Json(request): Json<Value>,
) -> Result<StatusCode, Failure> {
    control
        .balance(&named(context, name, &parameters), strategy(&request)?)
        .await
        .map_err(plain)?;
    Ok(StatusCode::NO_CONTENT)
}

/// Gives a processor the strategy, given as `{"strategy": ..}`, it is rebalanced with on its
/// own.
async fn set_strategy(
    State(control): Plane,
    (Path((context, name)), Parameters(parameters)): Named,
    Json(request): Json<Value>,
) -> Result<StatusCode, Failure> {
    control
        .set_strategy(&named(context, name, &parameters), strategy(&request)?)
        .await
        .map_err(plain)?;
    Ok(StatusCode::NO_CONTENT)
}

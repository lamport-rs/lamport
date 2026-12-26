//! Axon Server's own HTTP paths for event processors, `/v1/components/{component}/processors`.
//!
//! They do what event processor administration over gRPC does, through the same control plane.
//! The context of a call is a query parameter, which the access check reads the same way
//! ([`queried_context`]). The component in the path narrows the listing to one application; an
//! operation reaches every instance of the processor, whichever application it belongs to.

use std::collections::HashMap;
use std::sync::Arc;

use crate::proto::grpc::admin;
use axum::extract::{Path, Query as Parameters, State};
use axum::http::{StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch};
use axum::{Json, Router};
use serde_json::{Value, json};

use crate::DEFAULT_CONTEXT;
use crate::control::{Control, Operation};
use crate::processors::{Processor, ProcessorId, group};

/// Name of the query parameter with the context of a call.
const CONTEXT_PARAMETER: &str = "context";

/// Name of the query parameter that tells processors of one name apart by their token store.
const TOKEN_STORE_PARAMETER: &str = "tokenStoreIdentifier";

/// Name of the query parameter with the client a segment is to move to.
const TARGET_PARAMETER: &str = "target";

type Plane = State<Arc<Control>>;
type Query = Parameters<HashMap<String, String>>;
type Named = (Path<(String, String)>, Query);

/// Builds the paths, to sit beside any other state.
pub(crate) fn router<S>(control: Arc<Control>) -> Router<S> {
    Router::new()
        .route("/v1/components/{component}/processors", get(processors))
        .route("/v1/components/{component}/processors/{processor}/pause", patch(pause))
        .route("/v1/components/{component}/processors/{processor}/start", patch(start))
        .route(
            "/v1/components/{component}/processors/{processor}/segments/split",
            patch(split),
        )
        .route(
            "/v1/components/{component}/processors/{processor}/segments/merge",
            patch(merge),
        )
        .route(
            "/v1/components/{component}/processors/{processor}/segments/{segment}/move",
            patch(move_segment),
        )
        .with_state(control)
}

/// Returns the context that the query of `uri` names, as the calls above take it, or `None` if
/// it names none and they refuse it.
pub(crate) fn queried_context(uri: &Uri) -> Option<String> {
    let Parameters(parameters) = Query::try_from_uri(uri).ok()?;
    context(&parameters).ok().map(str::to_owned)
}

/// Returns the context a call names. An empty name stands for the default context.
fn context(parameters: &HashMap<String, String>) -> Result<&str, Refused> {
    Ok(match required(parameters, CONTEXT_PARAMETER)? {
        "" => DEFAULT_CONTEXT,
        named => named,
    })
}

fn required<'a>(parameters: &'a HashMap<String, String>, name: &str) -> Result<&'a str, Refused> {
    parameters.get(name).map(String::as_str).ok_or_else(|| {
        let message = format!("the call has to have the query parameter \"{name}\"");
        Refused(StatusCode::BAD_REQUEST, message)
    })
}

/// A call that did not work: its status, and the reason with the error code in front, if there
/// is one.
struct Refused(StatusCode, String);

impl From<tonic::Status> for Refused {
    fn from(status: tonic::Status) -> Self {
        let code = match status.code() {
            tonic::Code::NotFound => StatusCode::NOT_FOUND,
            tonic::Code::DeadlineExceeded => StatusCode::GATEWAY_TIMEOUT,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        };
        Self(code, status.message().to_owned())
    }
}

impl IntoResponse for Refused {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "message": self.1, "success": false }))).into_response()
    }
}

/// Lists the event processors that the instances of an application run in a context.
async fn processors(
    State(control): Plane,
    Path(component): Path<String>,
    Parameters(parameters): Query,
) -> Result<Json<Value>, Refused> {
    let mut instances = control.instances(Some(context(&parameters)?)).await?;
    instances.retain(|instance| instance.component == component);
    Ok(Json(group(instances).iter().map(shown).collect()))
}

/// Returns a processor as the listing shows it: its segments, in their order, and what can be
/// done to it.
///
/// A processor that runs somewhere can be paused, and one that is paused somewhere started.
/// Segments are split and merged by instances that run, and a segment that is the whole has no
/// counterpart to merge with.
fn shown(processor: &Processor) -> Value {
    let id = &processor.id;
    let running = processor.instances.iter().any(|instance| instance.info.running);
    let paused = processor.instances.iter().any(|instance| !instance.info.running);
    let divisible = running && processor.is_streaming();
    let mut segments: Vec<_> = processor
        .instances
        .iter()
        .flat_map(|instance| {
            instance
                .info
                .segment_status
                .iter()
                .map(move |segment| (instance, segment))
        })
        .collect();
    segments.sort_by_key(|(_, segment)| segment.segment_id);
    let whole = segments.iter().any(|(_, segment)| segment.one_part_of == 1);
    let trackers: Vec<Value> = segments
        .iter()
        .map(|(instance, segment)| {
            json!({
                "clientId": instance.client_id,
                "segmentId": segment.segment_id,
                "onePartOf": segment.one_part_of,
                "caughtUp": segment.caught_up,
                "replaying": segment.replaying,
                "tokenPosition": segment.token_position,
                "errorState": segment.error_state,
            })
        })
        .collect();
    let active: i64 = processor
        .instances
        .iter()
        .map(|instance| i64::from(instance.info.active_threads))
        .sum();
    let free: Vec<&str> = processor
        .instances
        .iter()
        .filter(|instance| instance.info.available_threads > 0)
        .map(|instance| instance.client_id.as_str())
        .collect();
    let warnings: Vec<Value> = processor
        .warnings()
        .iter()
        .map(|warning| json!({ "message": warning }))
        .collect();
    json!({
        "name": id.name,
        "context": id.context,
        "tokenStoreIdentifier": id.token_store,
        "fullName": format!("{}@{}", id.name, id.token_store),
        "mode": processor.mode(),
        "isStreaming": processor.is_streaming(),
        "activeThreads": active,
        "freeThreadInstances": free,
        "warnings": warnings,
        "canPause": running,
        "canPlay": paused,
        "canSplit": divisible,
        "canMerge": divisible && !whole,
        "trackers": trackers,
    })
}

/// Carries out an operation on the processor `name`. Answers 200 once every client did it, or
/// 202 if a client only took note of it.
async fn operate(
    control: &Control,
    name: String,
    parameters: &HashMap<String, String>,
    operation: &Operation,
) -> Result<Response, Refused> {
    let id = ProcessorId {
        context: context(parameters)?.to_owned(),
        name,
        token_store: required(parameters, TOKEN_STORE_PARAMETER)?.to_owned(),
    };
    let status = match control.operate(&id, operation).await? {
        admin::Result::Success => StatusCode::OK,
        admin::Result::Accepted => StatusCode::ACCEPTED,
    };
    let name = &id.name;
    let message = match operation {
        Operation::Pause => format!("{name}: paused"),
        Operation::Start => format!("{name}: started"),
        Operation::Split => format!("{name}: segment split"),
        Operation::Merge => format!("{name}: segments merged"),
        Operation::Move { segment, target } => format!("{name}: segment {segment} moved to {target}"),
    };
    Ok((status, Json(json!({ "message": message, "success": true }))).into_response())
}

async fn pause(State(control): Plane, (Path((_, name)), Parameters(parameters)): Named) -> Result<Response, Refused> {
    operate(&control, name, &parameters, &Operation::Pause).await
}

async fn start(State(control): Plane, (Path((_, name)), Parameters(parameters)): Named) -> Result<Response, Refused> {
    operate(&control, name, &parameters, &Operation::Start).await
}

async fn split(State(control): Plane, (Path((_, name)), Parameters(parameters)): Named) -> Result<Response, Refused> {
    operate(&control, name, &parameters, &Operation::Split).await
}

async fn merge(State(control): Plane, (Path((_, name)), Parameters(parameters)): Named) -> Result<Response, Refused> {
    operate(&control, name, &parameters, &Operation::Merge).await
}

async fn move_segment(
    State(control): Plane,
    Path((_, name, segment)): Path<(String, String, i32)>,
    Parameters(parameters): Query,
) -> Result<Response, Refused> {
    let target = required(&parameters, TARGET_PARAMETER)?.to_owned();
    operate(&control, name, &parameters, &Operation::Move { segment, target }).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::processors::Instance;
    use crate::processors::tests::instance;

    fn paused(mut instance: Instance) -> Instance {
        instance.info.running = false;
        instance
    }

    #[test]
    fn a_processor_says_what_can_be_done_to_it() {
        let holding = |client: &str, segments: &[(i32, i32)]| instance(client, "invoices", segments);
        let mut subscribing = holding("a", &[]);
        subscribing.info.is_streaming_processor = false;
        subscribing.info.mode = "Subscribing".to_owned();
        for (what, instances, can) in [
            (
                "every segment held",
                vec![holding("a", &[(0, 2), (1, 2)])],
                [true, false, true, true],
            ),
            (
                "one segment, the whole",
                vec![holding("a", &[(0, 1)])],
                [true, false, true, false],
            ),
            (
                "one of two held",
                vec![holding("a", &[(0, 2)])],
                [true, false, true, true],
            ),
            ("none held", vec![holding("a", &[])], [true, false, true, true]),
            ("paused", vec![paused(holding("a", &[]))], [false, true, false, false]),
            (
                "paused on one of two",
                vec![holding("a", &[(0, 2)]), paused(holding("b", &[(1, 2)]))],
                [true, true, true, true],
            ),
            ("without segments", vec![subscribing], [true, false, false, false]),
        ] {
            let shown = shown(&group(instances)[0]);
            assert_eq!(
                ["canPause", "canPlay", "canSplit", "canMerge"].map(|key| shown[key] == json!(true)),
                can,
                "{what}: {shown}"
            );
        }
    }

    #[test]
    fn the_context_is_read_from_the_query() {
        let queried = |uri: &str| queried_context(&uri.parse().unwrap());
        assert_eq!(queried("/v1/x?context=orders").as_deref(), Some("orders"));
        assert_eq!(queried("/v1/x?target=a&context=or%2Dders").as_deref(), Some("or-ders"));
        assert_eq!(queried("/v1/x?context=").as_deref(), Some(DEFAULT_CONTEXT));
        assert_eq!(queried("/v1/x?tokenStoreIdentifier=store"), None);
        assert_eq!(queried("/v1/x"), None);
    }
}

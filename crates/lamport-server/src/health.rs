//! How a node tells whether it serves: `GET /health` on the HTTP endpoints, and the gRPC
//! health service (`grpc.health.v1.Health`) on the gRPC port, as Temporal's services do.
//!
//! Both report the same [`Health`]. The HTTP endpoint checks anew on every call and
//! answers with every check, for load balancers, orchestrators, and people. The gRPC
//! service reports the overall state (the service named `""`), refreshed every
//! [`CHECK_INTERVAL`], for clients and probes that speak gRPC.
//!
//! `GET /health` is on the metrics port too, which never speaks TLS, for probes that have no
//! certificate or no TLS at all, such as the health check of the container image.

use std::sync::Arc;
use std::time::Duration;

use axum::Json;
use axum::Router;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use lamport_eventstore::health::{Health, State};
use serde_json::json;
use tokio::sync::watch;
use tonic_health::ServingStatus;
use tonic_health::server::HealthReporter;

/// How often the gRPC health service's state is refreshed.
const CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// The service name under which the gRPC health service reports the whole node.
const WHOLE_NODE: &str = "";

/// Builds `GET /health`: the node's health with every check, as JSON.
///
/// It answers with status 200 if the node serves and 503 if it does not, and is open.
pub(crate) fn report_router(health: Arc<Health>, node: &str) -> Router {
    let node: Arc<str> = Arc::from(node);
    Router::new().route("/health", get(move || report(Arc::clone(&health), Arc::clone(&node))))
}

/// Builds the health endpoints of the HTTP port, all of them open.
///
/// They are `GET /health` ([`report_router`]), and `GET /actuator/health` and
/// `GET /actuator/info`, the endpoints clients and their test harnesses wait on before they
/// connect: the overall state as `UP` or `DOWN`, and the server's version.
pub(crate) fn router(health: Arc<Health>, node: &str) -> Router {
    let overall = Arc::clone(&health);
    report_router(health, node)
        .route("/actuator/health", get(move || actuator_health(Arc::clone(&overall))))
        .route("/actuator/info", get(actuator_info))
}

/// The overall state alone, as `UP` (status 200) or `DOWN` (status 503).
async fn actuator_health(health: Arc<Health>) -> Response {
    match health.check().await.state {
        State::Serving => (StatusCode::OK, Json(json!({ "status": "UP" }))).into_response(),
        State::NotServing => (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "status": "DOWN" }))).into_response(),
    }
}

/// The server's own version.
async fn actuator_info() -> Json<serde_json::Value> {
    Json(json!({ "app": { "name": env!("CARGO_PKG_NAME"), "version": env!("CARGO_PKG_VERSION") } }))
}

async fn report(health: Arc<Health>, node: Arc<str>) -> Response {
    let report = health.check().await;
    let checks: Vec<_> = report
        .checks
        .iter()
        .map(|check| {
            json!({
                "name": check.name,
                "status": check.state.name(),
                "enforced": check.enforced,
                "detail": check.detail,
            })
        })
        .collect();
    let status = match report.state {
        State::Serving => StatusCode::OK,
        State::NotServing => StatusCode::SERVICE_UNAVAILABLE,
    };
    let body = json!({
        "status": report.state.name(),
        "node": node.as_ref(),
        "version": env!("CARGO_PKG_VERSION"),
        "checks": checks,
    });
    (status, Json(body)).into_response()
}

fn serving(state: State) -> ServingStatus {
    match state {
        State::Serving => ServingStatus::Serving,
        State::NotServing => ServingStatus::NotServing,
    }
}

/// Keeps the gRPC health service's state current until the node is asked to stop; then
/// reports that it does not serve, and waits `delay` before returning, so that those who
/// route to the node turn elsewhere before it stops taking calls. Not once `replaced` completes:
/// another node has the name of this one then, and is harmed by all this one still does.
pub(crate) async fn report_until_stopped(
    health: &Health,
    reporter: &HealthReporter,
    mut stopping: watch::Receiver<bool>,
    delay: Duration,
    replaced: impl Future<Output = ()>,
) {
    let mut tick = tokio::time::interval(CHECK_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let asked = async move {
        let _ignored = stopping.wait_for(|stop| *stop).await;
    };
    let report = async {
        loop {
            tick.tick().await;
            let state = health.check().await.state;
            reporter.set_service_status(WHOLE_NODE, serving(state)).await;
        }
    };
    // A check that is under way is left. While the database is silent each takes seconds, and
    // the next is due when it ends.
    tokio::select! {
        biased;
        () = asked => {}
        () = report => {}
    }
    health.stop();
    reporter.set_service_status(WHOLE_NODE, ServingStatus::NotServing).await;
    if !delay.is_zero() {
        tracing::info!(
            name: "server.stopping",
            delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
            "reporting that the node does not serve for {{delay_ms}} ms before it stops taking calls",
        );
        tokio::select! {
            () = tokio::time::sleep(delay) => {}
            () = replaced => {}
        }
    }
}

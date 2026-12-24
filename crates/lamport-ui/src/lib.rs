//! The Lamport web UI.
//!
//! The UI is a single-page app compiled into this crate. It talks to an Lamport node only
//! through that node's JSON API under `/api/v1`, so it can be served two ways:
//!
//! - [`assets`] is a router that serves the app. An Lamport server merges it into its own
//!   HTTP endpoints, where the API already lives, so one process serves both.
//! - [`standalone`] adds a proxy for `/api/v1` to Lamport nodes elsewhere. The
//!   `lamport-ui` binary serves that router, which lets the UI run apart from the nodes.
//!
//! Every node of a cluster serves the same API over the same database, so the standalone
//! server can be given all of them: it talks to one, and to the next when that one cannot
//! be reached.
//!
//! Either way the UI can sign its users in with an OIDC identity provider ([`sso`]); the
//! nodes check the tokens. Without it, a node that requires a token has the user type one.

pub mod sso;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::header::{AUTHORIZATION, CACHE_CONTROL, CONTENT_TYPE};
use axum::http::{HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use lamport_security::tls::{ClientTls, TlsError};

pub use crate::sso::{Sso, SsoSettings};

const INDEX: &str = include_str!("../assets/index.html");
const STYLE: &str = include_str!("../assets/app.css");
const SCRIPT: &str = include_str!("../assets/app.js");

/// How long the standalone server tries to connect to a node before it turns to the next.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// Largest request body the standalone server forwards. API requests are small JSON documents.
const MAX_FORWARDED_BODY: usize = 1024 * 1024;

fn asset(content_type: &'static str, body: &'static str) -> impl IntoResponse {
    ([(CONTENT_TYPE, content_type), (CACHE_CONTROL, "no-cache")], body)
}

/// Returns a router that serves the app at `/` and its assets under `/ui/`, without single
/// sign-on.
///
/// The app calls `/api/v1` on the origin it was loaded from, so whatever serves this router
/// must also serve, or forward to, an Lamport node's API. The router works with any state.
pub fn assets<S: Clone + Send + Sync + 'static>() -> Router<S> {
    assets_with(None)
}

/// Returns a router that serves the app, and signs its users in with `sso` under `/auth/`
/// if given.
pub fn assets_with<S: Clone + Send + Sync + 'static>(sso: Option<Arc<Sso>>) -> Router<S> {
    Router::new()
        .route("/", get(|| async { asset("text/html; charset=utf-8", INDEX) }))
        .route("/ui/app.css", get(|| async { asset("text/css; charset=utf-8", STYLE) }))
        .route(
            "/ui/app.js",
            get(|| async { asset("text/javascript; charset=utf-8", SCRIPT) }),
        )
        .route("/auth/config", get(sso::config))
        .route("/auth/sso", get(sso::start))
        .route("/auth/sso/callback", get(sso::callback))
        .with_state(sso)
}

/// Where the standalone server forwards API calls.
#[derive(Debug, Clone)]
struct Upstream {
    client: reqwest::Client,
    /// Base URLs of the HTTP endpoints of the Lamport nodes, without a trailing slash.
    bases: Arc<[String]>,
    /// Index of the node that answered last: the one the next call goes to first.
    preferred: Arc<AtomicUsize>,
}

/// Returns a router that serves the app and forwards its API calls to the nodes of
/// `upstreams`.
///
/// `upstreams` is the base URL of an Lamport node's HTTP endpoints, such as
/// `http://localhost:9024`, or several of them separated by commas: the nodes of one
/// cluster. A call goes to the node that answered last, and to the others in turn while
/// that one cannot be reached.
pub fn standalone(upstreams: &str) -> Router {
    standalone_with(upstreams, None, &ClientTls::default())
        .unwrap_or_else(|error| unreachable!("the public authorities are usable: {error}"))
}

/// Returns a router that serves the app, signs its users in with `sso` if given, and
/// forwards its API calls to the nodes of `upstreams` with TLS as `upstream_tls` says,
/// wherever a node's URL is `https`.
///
/// # Errors
///
/// Returns an error if the TLS settings cannot be used.
pub fn standalone_with(upstreams: &str, sso: Option<Arc<Sso>>, upstream_tls: &ClientTls) -> Result<Router, TlsError> {
    lamport_security::tls::install_default_provider();
    let bases: Vec<String> = upstreams
        .split(',')
        .map(|base| base.trim().trim_end_matches('/').to_owned())
        .filter(|base| !base.is_empty())
        .collect();
    let upstream = Upstream {
        client: reqwest::Client::builder()
            .use_preconfigured_tls(upstream_tls.config()?)
            .connect_timeout(CONNECT_TIMEOUT)
            .build()
            .map_err(|error| TlsError::Config(error.to_string()))?,
        bases: bases.into(),
        preferred: Arc::new(AtomicUsize::new(0)),
    };
    Ok(assets_with(sso)
        .route("/api/v1/{*path}", any(forward))
        .route("/healthz", get(|| async { "ok" }))
        .with_state(upstream))
}

/// Forwards one API call to a node and relays its answer.
///
/// A node that cannot be reached is passed over for the next. A call is given to another
/// node only when it cannot have been carried out: no connection was made, or the call
/// changes nothing however often it is made.
async fn forward(State(upstream): State<Upstream>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let path_and_query = parts.uri.path_and_query().map_or("", |target| target.as_str());
    let Ok(body) = axum::body::to_bytes(body, MAX_FORWARDED_BODY).await else {
        return (StatusCode::PAYLOAD_TOO_LARGE, "the request body is too large").into_response();
    };
    let repeatable = parts.method == Method::GET || parts.method == Method::HEAD;
    let first = upstream.preferred.load(Ordering::Relaxed);
    for attempt in 0..upstream.bases.len() {
        let index = (first + attempt) % upstream.bases.len();
        let Some(base) = upstream.bases.get(index) else { break };
        let mut forwarded = upstream
            .client
            .request(parts.method.clone(), format!("{base}{path_and_query}"))
            .body(body.clone());
        // The content type describes the body; the authorization carries the user's token to
        // a node that requires one. Nothing else of the browser's request concerns the node.
        for header in [CONTENT_TYPE, AUTHORIZATION] {
            if let Some(value) = parts.headers.get(&header) {
                forwarded = forwarded.header(header, value);
            }
        }
        match forwarded.send().await {
            Ok(answer) => {
                upstream.preferred.store(index, Ordering::Relaxed);
                let status = answer.status();
                let content_type = answer.headers().get(CONTENT_TYPE).cloned();
                let body: Bytes = answer.bytes().await.unwrap_or_default();
                let mut response = Response::new(Body::from(body));
                *response.status_mut() = status;
                if let Some(content_type) = content_type {
                    response.headers_mut().insert(CONTENT_TYPE, content_type);
                }
                return response;
            }
            Err(error) => {
                tracing::warn!(name: "ui.upstream.unreachable", node = %base, error = %error, "cannot reach the lamport node {{node}}");
                if !(repeatable || error.is_connect()) {
                    break;
                }
            }
        }
    }
    let mut response = Response::new(Body::from(r#"{"message":"the lamport node cannot be reached"}"#));
    *response.status_mut() = StatusCode::BAD_GATEWAY;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

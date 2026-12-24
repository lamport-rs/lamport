//! Single sign-on with an OIDC identity provider, the way Temporal's UI server does it.
//!
//! The UI's server, not the browser, talks to the provider (the authorization code flow,
//! with PKCE):
//!
//! 1. `GET /auth/sso` sends the browser to the provider's authorization endpoint, with a
//!    state and a code challenge whose verifier it keeps in a cookie only the server reads.
//! 2. The provider sends the browser back to `GET /auth/sso/callback` with a code. The
//!    server checks the state, exchanges the code for tokens at the provider's token
//!    endpoint, and hands the access token (or the ID token, if so configured) to the app
//!    in a short-lived cookie the app reads once.
//! 3. The app presents that token as a bearer `Authorization` header on every API call, and
//!    the Lamport node checks it: the UI's server decides nothing about access. When the
//!    node refuses the token, as once it expires, the app signs in again.
//!
//! `GET /auth/config` tells the app whether single sign-on is configured.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use axum::Json;
use axum::extract::{Query, State};
use axum::http::header::{COOKIE, LOCATION, SET_COOKIE};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use lamport_security::tls::{ClientTls, TlsError};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

/// Cookie that carries the state and the code verifier of a sign-in under way.
const FLOW_COOKIE: &str = "lamport_sso";

/// Cookie that hands the token to the app.
pub const TOKEN_COOKIE: &str = "lamport_token";

/// How long a sign-in may take at the provider.
const FLOW_SECONDS: u32 = 600;

/// How long the token waits in its cookie for the app to take it.
const TOKEN_SECONDS: u32 = 60;

/// How long a call to the provider may take.
const PROVIDER_TIMEOUT: Duration = Duration::from_secs(10);

/// Path of the provider's discovery document under its URL.
const DISCOVERY_PATH: &str = "/.well-known/openid-configuration";

/// Scopes asked for unless configured otherwise.
pub const DEFAULT_SCOPES: [&str; 3] = ["openid", "profile", "email"];

/// How the UI signs users in with an identity provider.
#[derive(Clone, PartialEq, Eq)]
pub struct SsoSettings {
    /// The provider's URL, under which its discovery document is.
    pub provider_url: String,
    /// The UI's client identifier at the provider.
    pub client_id: String,
    /// The UI's client secret at the provider, if it is a confidential client.
    pub client_secret: Option<String>,
    /// Where the provider sends the browser back: this server's `/auth/sso/callback`, as
    /// the browser reaches it.
    pub callback_url: String,
    /// The scopes asked for.
    pub scopes: Vec<String>,
    /// Whether the app presents the ID token instead of the access token, for providers
    /// whose access tokens are not JSON Web Tokens.
    pub use_id_token_as_bearer: bool,
    /// How calls to the provider speak TLS: by default, trusting the public authorities.
    pub provider_tls: ClientTls,
}

impl std::fmt::Debug for SsoSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The client secret is a secret.
        f.debug_struct("SsoSettings")
            .field("provider_url", &self.provider_url)
            .field("client_id", &self.client_id)
            .field("callback_url", &self.callback_url)
            .field("scopes", &self.scopes)
            .field("use_id_token_as_bearer", &self.use_id_token_as_bearer)
            .finish_non_exhaustive()
    }
}

impl SsoSettings {
    /// Reads the settings from the environment: `LAMPORT_UI_AUTH_PROVIDER_URL` turns single
    /// sign-on on, and then `LAMPORT_UI_AUTH_CLIENT_ID` and `LAMPORT_UI_AUTH_CALLBACK_URL`
    /// are required; `LAMPORT_UI_AUTH_CLIENT_SECRET`, `LAMPORT_UI_AUTH_SCOPES` (separated
    /// by commas), `LAMPORT_UI_AUTH_USE_ID_TOKEN_AS_BEARER`, and
    /// `LAMPORT_UI_AUTH_PROVIDER_CA_CERT` are optional.
    ///
    /// # Errors
    ///
    /// Returns which setting is missing or not understood.
    pub fn from_env() -> Result<Option<Self>, String> {
        let optional = |variable: &str| std::env::var(variable).ok().filter(|value| !value.trim().is_empty());
        let Some(provider_url) = optional("LAMPORT_UI_AUTH_PROVIDER_URL") else {
            return Ok(None);
        };
        let required = |variable: &str| {
            optional(variable).ok_or_else(|| format!("{variable} is required with LAMPORT_UI_AUTH_PROVIDER_URL"))
        };
        let scopes = optional("LAMPORT_UI_AUTH_SCOPES").map_or_else(
            || DEFAULT_SCOPES.map(str::to_owned).to_vec(),
            |scopes| {
                scopes
                    .split(',')
                    .map(|scope| scope.trim().to_owned())
                    .filter(|scope| !scope.is_empty())
                    .collect()
            },
        );
        let use_id_token_as_bearer = match optional("LAMPORT_UI_AUTH_USE_ID_TOKEN_AS_BEARER") {
            Some(value) => value
                .parse()
                .map_err(|error| format!("LAMPORT_UI_AUTH_USE_ID_TOKEN_AS_BEARER is not true or false: {error}"))?,
            None => false,
        };
        Ok(Some(Self {
            provider_url: provider_url.trim_end_matches('/').to_owned(),
            client_id: required("LAMPORT_UI_AUTH_CLIENT_ID")?,
            client_secret: optional("LAMPORT_UI_AUTH_CLIENT_SECRET"),
            callback_url: required("LAMPORT_UI_AUTH_CALLBACK_URL")?,
            scopes,
            use_id_token_as_bearer,
            provider_tls: ClientTls {
                root_cas: optional("LAMPORT_UI_AUTH_PROVIDER_CA_CERT")
                    .into_iter()
                    .map(Into::into)
                    .collect(),
                ..ClientTls::default()
            },
        }))
    }
}

/// The provider's endpoints, from its discovery document.
#[derive(Debug, Clone)]
struct Endpoints {
    authorization: String,
    token: String,
}

/// Signs users in with an identity provider.
#[derive(Debug)]
pub struct Sso {
    settings: SsoSettings,
    http: reqwest::Client,
    /// The provider's endpoints, once discovered.
    endpoints: Mutex<Option<Endpoints>>,
}

impl Sso {
    /// Returns single sign-on with the provider `settings` name. Nothing is asked of the
    /// provider until the first user signs in.
    ///
    /// # Errors
    ///
    /// Returns an error if the provider's TLS settings cannot be used.
    pub fn new(settings: SsoSettings) -> Result<Self, TlsError> {
        let http = reqwest::Client::builder()
            .use_preconfigured_tls(settings.provider_tls.config()?)
            .timeout(PROVIDER_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| TlsError::Config(error.to_string()))?;
        Ok(Self {
            settings,
            http,
            endpoints: Mutex::new(None),
        })
    }

    /// Returns the provider's endpoints, reading its discovery document the first time.
    async fn endpoints(&self) -> Result<Endpoints, String> {
        let known = self.endpoints.lock().unwrap_or_else(PoisonError::into_inner).clone();
        if let Some(endpoints) = known {
            return Ok(endpoints);
        }
        let url = format!("{}{DISCOVERY_PATH}", self.settings.provider_url);
        let document: Value = self
            .http
            .get(&url)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|error| format!("cannot read {url}: {error}"))?
            .json()
            .await
            .map_err(|error| format!("{url} is not a discovery document: {error}"))?;
        let endpoint = |name: &str| {
            document
                .get(name)
                .and_then(Value::as_str)
                .map(str::to_owned)
                .ok_or_else(|| format!("{url} names no {name}"))
        };
        let endpoints = Endpoints {
            authorization: endpoint("authorization_endpoint")?,
            token: endpoint("token_endpoint")?,
        };
        *self.endpoints.lock().unwrap_or_else(PoisonError::into_inner) = Some(endpoints.clone());
        Ok(endpoints)
    }

    /// Whether the cookies are only sent over TLS: when the browser reaches this server
    /// over TLS.
    fn secure(&self) -> &'static str {
        if self.settings.callback_url.starts_with("https://") {
            "; Secure"
        } else {
            ""
        }
    }
}

/// Answers whether single sign-on is configured.
pub(crate) async fn config(State(sso): State<Option<Arc<Sso>>>) -> Json<Value> {
    Json(json!({ "sso": sso.is_some() }))
}

/// Sends the browser to the provider to sign in.
pub(crate) async fn start(State(sso): State<Option<Arc<Sso>>>) -> Response {
    let Some(sso) = sso else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let endpoints = match sso.endpoints().await {
        Ok(endpoints) => endpoints,
        Err(error) => return unavailable(&error),
    };
    let state = random();
    let verifier = format!("{}{}", random(), random());
    let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    let scopes = sso.settings.scopes.join(" ");
    let parameters = [
        ("response_type", "code"),
        ("client_id", sso.settings.client_id.as_str()),
        ("redirect_uri", sso.settings.callback_url.as_str()),
        ("scope", scopes.as_str()),
        ("state", state.as_str()),
        ("code_challenge", challenge.as_str()),
        ("code_challenge_method", "S256"),
    ];
    let Ok(location) = reqwest::Url::parse_with_params(&endpoints.authorization, parameters) else {
        return unavailable("the provider's authorization endpoint is not a URL");
    };
    let cookie = format!(
        "{FLOW_COOKIE}={state}.{verifier}; Path=/auth/sso; Max-Age={FLOW_SECONDS}; HttpOnly; SameSite=Lax{}",
        sso.secure()
    );
    redirect(location.as_str(), &[cookie])
}

/// What the provider sends the browser back with.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct Callback {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
    error_description: Option<String>,
}

/// Takes the browser back from the provider, exchanges the code for tokens, and hands the
/// token to the app.
pub(crate) async fn callback(
    State(sso): State<Option<Arc<Sso>>>,
    headers: HeaderMap,
    Query(callback): Query<Callback>,
) -> Response {
    let Some(sso) = sso else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if let Some(error) = callback.error {
        let description = callback.error_description.unwrap_or_default();
        return refused(&format!("the identity provider refused: {error} {description}"));
    }
    let flow = cookie(&headers, FLOW_COOKIE).and_then(|flow| {
        let (state, verifier) = flow.split_once('.')?;
        Some((state.to_owned(), verifier.to_owned()))
    });
    let (Some((state, verifier)), Some(code)) = (flow, callback.code) else {
        return refused("no sign-in is under way in this browser");
    };
    if callback.state.as_deref() != Some(state.as_str()) {
        return refused("the sign-in does not match the one under way in this browser");
    }
    let endpoints = match sso.endpoints().await {
        Ok(endpoints) => endpoints,
        Err(error) => return unavailable(&error),
    };
    let form = [
        ("grant_type", "authorization_code"),
        ("code", code.as_str()),
        ("redirect_uri", sso.settings.callback_url.as_str()),
        ("client_id", sso.settings.client_id.as_str()),
        ("code_verifier", verifier.as_str()),
    ];
    let mut request = sso.http.post(&endpoints.token).form(&form);
    if let Some(secret) = &sso.settings.client_secret {
        request = request.basic_auth(&sso.settings.client_id, Some(secret));
    }
    let tokens: Value = match request.send().await.and_then(reqwest::Response::error_for_status) {
        Ok(answer) => match answer.json().await {
            Ok(tokens) => tokens,
            Err(error) => return unavailable(&format!("the provider's tokens cannot be read: {error}")),
        },
        Err(error) => {
            tracing::warn!(name: "ui.sso.exchange.failed", error = %error, "the identity provider did not exchange the code");
            return refused("the identity provider did not exchange the code for tokens");
        }
    };
    let name = if sso.settings.use_id_token_as_bearer {
        "id_token"
    } else {
        "access_token"
    };
    // A token is base64url text in parts separated by dots, which a cookie carries as it is.
    let Some(token) = tokens.get(name).and_then(Value::as_str).filter(|token| {
        token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.~+/=".contains(&byte))
    }) else {
        return unavailable(&format!("the provider answered without an {name}"));
    };
    let secure = sso.secure();
    let cookies = [
        format!("{TOKEN_COOKIE}={token}; Path=/; Max-Age={TOKEN_SECONDS}; SameSite=Strict{secure}"),
        format!("{FLOW_COOKIE}=; Path=/auth/sso; Max-Age=0; HttpOnly; SameSite=Lax{secure}"),
    ];
    redirect("/", &cookies)
}

/// A random value that cannot be guessed: 32 hexadecimal digits.
fn random() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

/// Returns the value of the cookie `name` the browser sent, if it sent one.
fn cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get_all(COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|cookies| cookies.split(';'))
        .find_map(|cookie| {
            let (key, value) = cookie.trim().split_once('=')?;
            (key == name).then(|| value.to_owned())
        })
}

fn redirect(location: &str, cookies: &[String]) -> Response {
    let mut response = StatusCode::SEE_OTHER.into_response();
    let headers = response.headers_mut();
    if let Ok(location) = HeaderValue::from_str(location) {
        headers.insert(LOCATION, location);
    }
    for cookie in cookies {
        if let Ok(cookie) = HeaderValue::from_str(cookie) {
            headers.append(SET_COOKIE, cookie);
        }
    }
    response
}

fn refused(message: &str) -> Response {
    (StatusCode::BAD_REQUEST, message.to_owned()).into_response()
}

fn unavailable(message: &str) -> Response {
    tracing::warn!(name: "ui.sso.unavailable", reason = message, "single sign-on is unavailable");
    (StatusCode::BAD_GATEWAY, "the identity provider cannot be reached").into_response()
}

#[cfg(test)]
mod tests {
    use axum::http::header::COOKIE;
    use axum::http::{HeaderMap, HeaderValue};

    use super::cookie;

    #[test]
    fn a_cookie_is_found_by_name_among_the_others() {
        let mut headers = HeaderMap::new();
        headers.append(COOKIE, HeaderValue::from_static("a=1; lamport_sso=s.v"));
        headers.append(COOKIE, HeaderValue::from_static("b=2"));
        assert_eq!(cookie(&headers, "lamport_sso").as_deref(), Some("s.v"));
        assert_eq!(cookie(&headers, "b").as_deref(), Some("2"));
        assert_eq!(cookie(&headers, "lamport"), None);
    }
}

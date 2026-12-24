//! Claims from JSON Web Tokens issued by an identity provider (OIDC).
//!
//! This is Temporal's default claim mapper and its token key provider:
//!
//! - A caller presents a token signed by the identity provider, with `RS256` or `ES256`.
//!   Its key is found by the token's key identifier (`kid`) among the keys of the JWKS
//!   documents the server is configured with, which are read when the server starts and
//!   again every refresh interval. Keys are not looked up on demand: a token signed with a
//!   key the server has not read yet is refused until the next refresh.
//! - The token must be valid now: not expired (`exp`), not before its time (`nbf`), and
//!   not issued in the future (`iat`), each where the token has it, with no leeway. If an
//!   audience is configured, the token's `aud` must name it.
//! - Its `sub` is the caller's identity, and is required.
//! - Its permissions claim (`permissions` unless configured otherwise) is a list of
//!   `<context>:<role>`, such as `orders:write`, or [`SYSTEM_SCOPE`] in place of the context
//!   for a role in the whole system, such as `lamport-system:admin`. A regular expression
//!   with the named groups `context` (or `namespace`, as Temporal names it) and `role` can
//!   read permissions of another form. A permission that is not a string or does not match
//!   is ignored.
//!
//! [`SYSTEM_SCOPE`]: crate::SYSTEM_SCOPE

use std::collections::HashMap;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use jsonwebtoken::jwk::{AlgorithmParameters, Jwk};
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use regex::Regex;
use serde_json::Value;

use crate::authorization::{Claims, Role};

/// How a caller identified by a token is named in the audit log.
pub const AUTH_TYPE: &str = "jwt";

/// Name of the claim that holds the permissions unless configured otherwise.
pub const DEFAULT_PERMISSIONS_CLAIM: &str = "permissions";

/// How often the keys are read again unless configured otherwise.
pub const DEFAULT_REFRESH_INTERVAL: Duration = Duration::from_secs(60);

/// How long reading a JWKS document over HTTP may take.
const FETCH_TIMEOUT: Duration = Duration::from_secs(10);

/// Scheme of the value of an authorization header that carries a token.
const BEARER: &str = "bearer";

/// How tokens are checked and read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JwtSettings {
    /// Where the identity provider publishes its keys, as JWKS documents: `https://`,
    /// `http://`, or `file://` URIs.
    pub key_sources: Vec<String>,
    /// How often the keys are read again; zero for never.
    pub refresh_interval: Duration,
    /// Name of the claim that holds the permissions.
    pub permissions_claim: String,
    /// A regular expression that reads a permission, with the named groups `context` (or
    /// `namespace`) and `role`; `None` for `<context>:<role>`.
    pub permissions_regex: Option<String>,
    /// The audience a token must name in its `aud`, if any.
    pub audience: Option<String>,
}

impl Default for JwtSettings {
    fn default() -> Self {
        Self {
            key_sources: Vec::new(),
            refresh_interval: DEFAULT_REFRESH_INTERVAL,
            permissions_claim: DEFAULT_PERMISSIONS_CLAIM.to_owned(),
            permissions_regex: None,
            audience: None,
        }
    }
}

/// Settings that cannot be used.
#[derive(Debug, thiserror::Error)]
pub enum SettingsError {
    /// No key source is configured, so no token could be checked.
    #[error("no source of token keys is configured")]
    NoKeySource,
    /// The permissions expression is not a regular expression.
    #[error("the permissions expression is not a regular expression: {0}")]
    Regex(#[from] regex::Error),
    /// The permissions expression lacks a named group it needs.
    #[error("the permissions expression has no group named `context` (or `namespace`) and `role`")]
    Groups,
}

/// Why the keys could not be read.
#[derive(Debug, thiserror::Error)]
pub enum KeyError {
    /// The URI is not one keys can be read from.
    #[error("cannot read keys from {0}")]
    Uri(String),
    /// The document could not be read.
    #[error("cannot read {uri}: {reason}")]
    Read {
        /// Where the document is.
        uri: String,
        /// Why it could not be read.
        reason: String,
    },
    /// The document is not a JWKS document.
    #[error("{uri} is not a JWKS document: {reason}")]
    Document {
        /// Where the document is.
        uri: String,
        /// What is wrong with it.
        reason: String,
    },
}

/// Why a token gives no claims. Callers are told only that they were refused; this is for
/// the log.
#[derive(Debug, thiserror::Error)]
pub enum Refusal {
    /// The authorization header is not a scheme and a token.
    #[error("unexpected authorization token format")]
    Format,
    /// The authorization header's scheme is not `Bearer`.
    #[error("unexpected name in authorization token")]
    Scheme,
    /// The token is not signed with an algorithm that is accepted.
    #[error("unexpected signing algorithm {0}")]
    Algorithm(String),
    /// The token names no key.
    #[error("malformed token: no \"kid\" header")]
    NoKeyId,
    /// The token names a key that is not known.
    #[error("key not found for key ID {0}")]
    UnknownKey(String),
    /// The token is malformed, its signature does not verify, or it is not valid now.
    #[error("invalid token: {0}")]
    Invalid(#[from] jsonwebtoken::errors::Error),
    /// The token was issued in the future.
    #[error("token used before issued")]
    IssuedLater,
    /// The token has no subject.
    #[error("unexpected value type of \"sub\" claim")]
    Subject,
}

/// Which signing algorithms a key serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Family {
    Rsa,
    Ec,
}

impl Family {
    /// The family of the algorithm a token names, if it is one that is accepted.
    fn of(algorithm: Algorithm) -> Option<Self> {
        match algorithm {
            Algorithm::RS256 => Some(Self::Rsa),
            Algorithm::ES256 => Some(Self::Ec),
            _ => None,
        }
    }
}

/// The identity provider's keys, by family and key identifier.
type Keys = HashMap<(Family, String), DecodingKey>;

/// The keys tokens are checked with, read from JWKS documents.
pub struct KeyProvider {
    sources: Vec<String>,
    refresh_interval: Duration,
    keys: RwLock<Keys>,
    http: reqwest::Client,
}

impl std::fmt::Debug for KeyProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let keys = self.keys.read().unwrap_or_else(PoisonError::into_inner).len();
        f.debug_struct("KeyProvider")
            .field("sources", &self.sources)
            .field("keys", &keys)
            .finish_non_exhaustive()
    }
}

impl KeyProvider {
    /// Returns a provider of the keys in the documents at `sources`, read once already.
    ///
    /// A document that cannot be read leaves the provider without keys until the next
    /// refresh, which is logged; it does not keep the server from starting.
    pub async fn load(sources: Vec<String>, refresh_interval: Duration) -> Self {
        let provider = Self {
            sources,
            refresh_interval,
            keys: RwLock::new(HashMap::new()),
            http: http_client(),
        };
        if let Err(error) = provider.refresh().await {
            tracing::error!(name: "security.keys.unreadable", error = %error, "cannot read the token keys");
        }
        provider
    }

    /// Returns a provider of `keys`, a JWKS document, that never reads anything.
    ///
    /// # Errors
    ///
    /// Returns an error if `keys` is not a JWKS document.
    pub fn fixed(keys: &Value) -> Result<Self, KeyError> {
        let mut read = HashMap::new();
        add_keys("(fixed)", keys, &mut read)?;
        Ok(Self {
            sources: Vec::new(),
            refresh_interval: Duration::ZERO,
            keys: RwLock::new(read),
            http: http_client(),
        })
    }

    /// Reads every document again and, if all could be read, replaces the keys with theirs.
    ///
    /// # Errors
    ///
    /// Returns the first document that could not be read; the keys are then left as they
    /// were.
    pub async fn refresh(&self) -> Result<(), KeyError> {
        let mut keys = HashMap::new();
        for uri in self.sources.iter().map(|uri| uri.trim()).filter(|uri| !uri.is_empty()) {
            let document = self.read(uri).await?;
            let document: Value = serde_json::from_slice(&document).map_err(|error| KeyError::Document {
                uri: uri.to_owned(),
                reason: error.to_string(),
            })?;
            add_keys(uri, &document, &mut keys)?;
        }
        *self.keys.write().unwrap_or_else(PoisonError::into_inner) = keys;
        Ok(())
    }

    /// Reads the keys again every refresh interval until `stop` completes.
    pub async fn run(&self, stop: impl Future<Output = ()>) {
        if self.refresh_interval.is_zero() || self.sources.is_empty() {
            stop.await;
            return;
        }
        tokio::pin!(stop);
        let mut ticks = tokio::time::interval(self.refresh_interval);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticks.tick().await;
        loop {
            tokio::select! {
                () = &mut stop => return,
                _ = ticks.tick() => {}
            }
            if let Err(error) = self.refresh().await {
                tracing::error!(name: "security.keys.unreadable", error = %error, "cannot read the token keys");
            }
        }
    }

    /// Reads the document at `uri`.
    async fn read(&self, uri: &str) -> Result<Vec<u8>, KeyError> {
        let failed = |reason: String| KeyError::Read {
            uri: uri.to_owned(),
            reason,
        };
        if let Some(rest) = uri.strip_prefix("file://") {
            // `file:///path` or `file://localhost/path`; a file on another host cannot be read.
            let path = rest.strip_prefix("localhost").unwrap_or(rest);
            if !path.starts_with('/') {
                return Err(KeyError::Uri(uri.to_owned()));
            }
            return tokio::fs::read(path).await.map_err(|error| failed(error.to_string()));
        }
        if !(uri.starts_with("https://") || uri.starts_with("http://")) {
            return Err(KeyError::Uri(uri.to_owned()));
        }
        let answer = self
            .http
            .get(uri)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|error| failed(error.to_string()))?;
        let body = answer.bytes().await.map_err(|error| failed(error.to_string()))?;
        Ok(body.to_vec())
    }

    /// Checks `token` with the key it names and returns its claims.
    fn decode(&self, token: &str, audience: Option<&str>) -> Result<serde_json::Map<String, Value>, Refusal> {
        let header = jsonwebtoken::decode_header(token)?;
        let family = Family::of(header.alg).ok_or_else(|| Refusal::Algorithm(format!("{:?}", header.alg)))?;
        let id = header.kid.ok_or(Refusal::NoKeyId)?;
        let mut validation = Validation::new(header.alg);
        // Each time claim is checked where it is present, none is required, and there is
        // no leeway; the audience is checked if one is configured.
        validation.required_spec_claims.clear();
        validation.leeway = 0;
        validation.validate_exp = true;
        validation.validate_nbf = true;
        match audience {
            Some(audience) => {
                validation.set_audience(&[audience]);
                validation.set_required_spec_claims(&["aud"]);
            }
            None => validation.validate_aud = false,
        }
        let keys = self.keys.read().unwrap_or_else(PoisonError::into_inner);
        let key = keys.get(&(family, id.clone())).ok_or(Refusal::UnknownKey(id))?;
        let claims = jsonwebtoken::decode::<serde_json::Map<String, Value>>(token, key, &validation)?.claims;
        drop(keys);
        if let Some(issued) = claims.get("iat").and_then(Value::as_f64) {
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
            if issued > now.as_secs_f64() {
                return Err(Refusal::IssuedLater);
            }
        }
        Ok(claims)
    }
}

/// Returns the client JWKS documents are read with over HTTP.
fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .use_preconfigured_tls(crate::tls::public_client_config())
        .timeout(FETCH_TIMEOUT)
        .build()
        .unwrap_or_else(|error| unreachable!("a client with a preconfigured TLS configuration builds: {error}"))
}

/// Adds the RSA and EC keys of the JWKS document `document`, read from `uri`, to `keys`.
/// Keys of other types, and keys without an identifier, are passed over.
fn add_keys(uri: &str, document: &Value, keys: &mut Keys) -> Result<(), KeyError> {
    let Some(entries) = document.get("keys").and_then(Value::as_array) else {
        return Err(KeyError::Document {
            uri: uri.to_owned(),
            reason: "no \"keys\" array".to_owned(),
        });
    };
    for entry in entries {
        let parsed = serde_json::from_value::<Jwk>(entry.clone());
        let Ok(jwk) = parsed else {
            tracing::warn!(name: "security.keys.skipped", uri, "passing over a key that cannot be read");
            continue;
        };
        let family = match jwk.algorithm {
            AlgorithmParameters::RSA(_) => Family::Rsa,
            AlgorithmParameters::EllipticCurve(_) => Family::Ec,
            _ => {
                tracing::warn!(name: "security.keys.skipped", uri, "passing over a key of an unexpected type");
                continue;
            }
        };
        let (Some(id), Ok(key)) = (jwk.common.key_id.clone(), DecodingKey::from_jwk(&jwk)) else {
            tracing::warn!(name: "security.keys.skipped", uri, "passing over a key without an identifier");
            continue;
        };
        keys.insert((family, id), key);
    }
    Ok(())
}

/// How a permission is read.
#[derive(Debug)]
struct Pattern {
    regex: Regex,
    context: usize,
    role: usize,
}

/// Reads callers' claims from their tokens.
#[derive(Debug)]
pub struct ClaimMapper {
    keys: Arc<KeyProvider>,
    permissions_claim: String,
    pattern: Option<Pattern>,
    audience: Option<String>,
}

impl ClaimMapper {
    /// Returns a mapper that reads the keys as `settings` say, once before it returns.
    ///
    /// # Errors
    ///
    /// Returns an error if no key source is configured or the permissions expression
    /// cannot be used.
    pub async fn load(settings: &JwtSettings) -> Result<Self, SettingsError> {
        if settings.key_sources.iter().all(|source| source.trim().is_empty()) {
            return Err(SettingsError::NoKeySource);
        }
        let pattern = pattern(settings.permissions_regex.as_deref())?;
        let keys = KeyProvider::load(settings.key_sources.clone(), settings.refresh_interval).await;
        Ok(Self::with_keys(Arc::new(keys), settings, pattern))
    }

    /// Returns a mapper that checks tokens with `keys`.
    ///
    /// # Errors
    ///
    /// Returns an error if the permissions expression cannot be used.
    pub fn new(keys: Arc<KeyProvider>, settings: &JwtSettings) -> Result<Self, SettingsError> {
        let pattern = pattern(settings.permissions_regex.as_deref())?;
        Ok(Self::with_keys(keys, settings, pattern))
    }

    fn with_keys(keys: Arc<KeyProvider>, settings: &JwtSettings, pattern: Option<Pattern>) -> Self {
        Self {
            keys,
            permissions_claim: settings.permissions_claim.clone(),
            pattern,
            audience: settings.audience.clone().filter(|audience| !audience.trim().is_empty()),
        }
    }

    /// The keys tokens are checked with.
    #[must_use]
    pub fn keys(&self) -> &Arc<KeyProvider> {
        &self.keys
    }

    /// Returns the claims of the caller whose authorization header is `header`, which must
    /// be `Bearer` and a token.
    ///
    /// # Errors
    ///
    /// Returns why the header gives no claims.
    pub fn claims_of_header(&self, header: &str) -> Result<Claims, Refusal> {
        let (scheme, token) = header.split_once(' ').ok_or(Refusal::Format)?;
        if !scheme.eq_ignore_ascii_case(BEARER) {
            return Err(Refusal::Scheme);
        }
        self.claims(token)
    }

    /// Returns the claims of the caller that presents `token`.
    ///
    /// # Errors
    ///
    /// Returns why the token gives no claims.
    pub fn claims(&self, token: &str) -> Result<Claims, Refusal> {
        let token = self.keys.decode(token, self.audience.as_deref())?;
        let subject = token.get("sub").and_then(Value::as_str).ok_or(Refusal::Subject)?;
        let mut claims = Claims {
            subject: subject.to_owned(),
            auth_type: AUTH_TYPE,
            ..Claims::default()
        };
        let Some(permissions) = token.get(&self.permissions_claim).and_then(Value::as_array) else {
            return Ok(claims);
        };
        for permission in permissions {
            let Some(permission) = permission.as_str() else {
                tracing::warn!(name: "security.permission.ignored", "ignoring a permission that is not a string");
                continue;
            };
            match self.read_permission(permission) {
                Some((scope, role)) => claims.grant(scope, Role::named(role)),
                None => {
                    tracing::warn!(name: "security.permission.ignored", permission, "ignoring a permission in an unexpected format");
                }
            }
        }
        Ok(claims)
    }

    /// Returns the scope and the role a permission names.
    fn read_permission<'a>(&self, permission: &'a str) -> Option<(&'a str, &'a str)> {
        match &self.pattern {
            None => permission.split_once(':'),
            Some(pattern) => {
                let found = pattern.regex.captures(permission)?;
                Some((found.get(pattern.context)?.as_str(), found.get(pattern.role)?.as_str()))
            }
        }
    }
}

/// Compiles the permissions expression, if there is one.
fn pattern(expression: Option<&str>) -> Result<Option<Pattern>, SettingsError> {
    let Some(expression) = expression.filter(|expression| !expression.is_empty()) else {
        return Ok(None);
    };
    let regex = Regex::new(expression)?;
    let group = |names: &[&str]| {
        regex
            .capture_names()
            .position(|name| name.is_some_and(|name| names.contains(&name)))
    };
    let (Some(context), Some(role)) = (group(&["context", "namespace"]), group(&["role"])) else {
        return Err(SettingsError::Groups);
    };
    Ok(Some(Pattern { regex, context, role }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    use base64::Engine as _;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use jsonwebtoken::{Algorithm, EncodingKey, Header};
    use serde_json::{Value, json};

    use super::{ClaimMapper, JwtSettings, KeyProvider, Refusal, SettingsError};
    use crate::authorization::{Access, Role, SYSTEM_SCOPE, Scope};

    /// An identity provider's signing key, and the JWKS document that publishes it.
    struct Issuer {
        signing: EncodingKey,
        jwks: Value,
    }

    impl Issuer {
        fn new(kid: &str) -> Self {
            let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
            // The uncompressed point: 0x04, then x and y.
            let point = key.public_key_raw();
            let (x, y) = point[1..].split_at(32);
            Self {
                signing: EncodingKey::from_ec_pem(key.serialize_pem().as_bytes()).unwrap(),
                jwks: json!({ "keys": [
                    { "kty": "EC", "crv": "P-256", "kid": kid, "x": URL_SAFE_NO_PAD.encode(x), "y": URL_SAFE_NO_PAD.encode(y), "use": "sig" },
                    { "kty": "oct", "kid": "shared", "k": "c2VjcmV0" },
                ]}),
            }
        }

        fn sign(&self, kid: &str, claims: &Value) -> String {
            let mut header = Header::new(Algorithm::ES256);
            header.kid = Some(kid.to_owned());
            jsonwebtoken::encode(&header, claims, &self.signing).unwrap()
        }
    }

    fn now() -> u64 {
        SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs()
    }

    fn mapper(issuer: &Issuer, settings: &JwtSettings) -> ClaimMapper {
        ClaimMapper::new(Arc::new(KeyProvider::fixed(&issuer.jwks).unwrap()), settings).unwrap()
    }

    #[test]
    fn a_token_gives_its_subject_and_the_roles_of_its_permissions() {
        let issuer = Issuer::new("k1");
        let mapper = mapper(&issuer, &JwtSettings::default());
        let token = issuer.sign(
            "k1",
            &json!({
                "sub": "alice",
                "exp": now() + 60,
                "permissions": ["orders:write", "billing:READ", format!("{SYSTEM_SCOPE}:read"), 7, "malformed"],
            }),
        );

        let claims = mapper.claims_of_header(&format!("Bearer {token}")).unwrap();

        assert_eq!(claims.subject, "alice");
        assert_eq!(claims.auth_type, "jwt");
        assert_eq!(claims.system, Role::READER);
        assert!(claims.allow(Scope::Context("orders"), Access::Write));
        assert!(!claims.allow(Scope::Context("billing"), Access::Write));
        assert!(claims.allow(Scope::Context("shipping"), Access::ReadOnly));
        assert!(!claims.allow(Scope::Cluster, Access::Admin));
        // The scheme is read in any case.
        mapper.claims_of_header(&format!("bearer {token}")).unwrap();
    }

    #[test]
    fn a_token_that_is_not_valid_now_gives_no_claims() {
        let issuer = Issuer::new("k1");
        let mapper = mapper(&issuer, &JwtSettings::default());
        for claims in [
            json!({ "sub": "alice", "exp": now() - 1 }),
            json!({ "sub": "alice", "nbf": now() + 60 }),
            json!({ "sub": "alice", "iat": now() + 60 }),
        ] {
            let refused = mapper.claims(&issuer.sign("k1", &claims)).unwrap_err();
            assert!(
                matches!(refused, Refusal::Invalid(_) | Refusal::IssuedLater),
                "{claims}: {refused}"
            );
        }
        // Without any time claims a token is valid.
        mapper.claims(&issuer.sign("k1", &json!({ "sub": "alice" }))).unwrap();
    }

    #[test]
    fn a_token_is_checked_with_the_key_it_names() {
        let issuer = Issuer::new("k1");
        let mapper = mapper(&issuer, &JwtSettings::default());
        let claims = json!({ "sub": "alice" });

        assert!(matches!(
            mapper.claims(&issuer.sign("k2", &claims)),
            Err(Refusal::UnknownKey(_))
        ));
        // Signed by another provider under the name of a known key.
        let impostor = Issuer::new("k1");
        assert!(matches!(
            mapper.claims(&impostor.sign("k1", &claims)),
            Err(Refusal::Invalid(_))
        ));
        // A token signed with a shared secret is refused, whatever key it names.
        let hmac = jsonwebtoken::encode(
            &Header {
                kid: Some("shared".to_owned()),
                ..Header::new(Algorithm::HS256)
            },
            &claims,
            &EncodingKey::from_secret(b"secret").unwrap(),
        )
        .unwrap();
        assert!(matches!(mapper.claims(&hmac), Err(Refusal::Algorithm(_))));
        assert!(matches!(mapper.claims("not a token"), Err(Refusal::Invalid(_))));
    }

    #[test]
    fn a_token_needs_a_subject_and_the_header_needs_the_bearer_scheme() {
        let issuer = Issuer::new("k1");
        let mapper = mapper(&issuer, &JwtSettings::default());
        let token = issuer.sign("k1", &json!({ "permissions": ["orders:read"] }));
        assert!(matches!(mapper.claims(&token), Err(Refusal::Subject)));

        let token = issuer.sign("k1", &json!({ "sub": "alice" }));
        assert!(matches!(mapper.claims_of_header(&token), Err(Refusal::Format)));
        assert!(matches!(
            mapper.claims_of_header(&format!("Basic {token}")),
            Err(Refusal::Scheme)
        ));
    }

    #[test]
    fn a_configured_audience_must_be_named() {
        let issuer = Issuer::new("k1");
        let settings = JwtSettings {
            audience: Some("lamport".to_owned()),
            ..JwtSettings::default()
        };
        let mapper = mapper(&issuer, &settings);
        mapper
            .claims(&issuer.sign("k1", &json!({ "sub": "a", "aud": "lamport" })))
            .unwrap();
        mapper
            .claims(&issuer.sign("k1", &json!({ "sub": "a", "aud": ["other", "lamport"] })))
            .unwrap();
        mapper
            .claims(&issuer.sign("k1", &json!({ "sub": "a", "aud": "other" })))
            .unwrap_err();
        mapper.claims(&issuer.sign("k1", &json!({ "sub": "a" }))).unwrap_err();
    }

    #[test]
    fn permissions_can_be_read_from_another_claim_with_an_expression() {
        let issuer = Issuer::new("k1");
        let settings = JwtSettings {
            permissions_claim: "roles".to_owned(),
            permissions_regex: Some(r"^lamport-(?P<role>\w+)-(?P<context>[\w-]+)$".to_owned()),
            ..JwtSettings::default()
        };
        let mapper = mapper(&issuer, &settings);
        let token = issuer.sign(
            "k1",
            &json!({ "sub": "a", "roles": ["lamport-admin-orders", "unrelated"], "permissions": ["billing:admin"] }),
        );

        let claims = mapper.claims(&token).unwrap();

        assert!(claims.allow(Scope::Context("orders"), Access::Admin));
        assert!(!claims.allow(Scope::Context("billing"), Access::ReadOnly));
    }

    #[test]
    fn a_permissions_expression_needs_both_groups() {
        let keys = Arc::new(KeyProvider::fixed(&json!({ "keys": [] })).unwrap());
        for (expression, groups) in [
            (r"^(?P<role>\w+)$", true),
            (r"^(?P<namespace>\w+):(?P<role>\w+)$", false),
            (r"(", false),
        ] {
            let settings = JwtSettings {
                permissions_regex: Some(expression.to_owned()),
                ..JwtSettings::default()
            };
            match ClaimMapper::new(Arc::clone(&keys), &settings) {
                Err(SettingsError::Groups) => assert!(groups, "{expression}"),
                Err(SettingsError::Regex(_)) => assert_eq!(expression, "("),
                Err(other) => panic!("{other}"),
                Ok(_) => assert_eq!(expression, r"^(?P<namespace>\w+):(?P<role>\w+)$"),
            }
        }
    }

    #[tokio::test]
    async fn keys_are_read_from_files_and_read_again_on_refresh() {
        let issuer = Issuer::new("k1");
        let directory = std::env::temp_dir().join(format!("lamport-keys-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let file = directory.join("jwks.json");
        std::fs::write(&file, json!({ "keys": [] }).to_string()).unwrap();
        let settings = JwtSettings {
            key_sources: vec![format!("file://{}", file.display())],
            ..JwtSettings::default()
        };
        let mapper = ClaimMapper::load(&settings).await.unwrap();
        let token = issuer.sign("k1", &json!({ "sub": "a" }));
        mapper.claims(&token).unwrap_err();

        std::fs::write(&file, issuer.jwks.to_string()).unwrap();
        mapper.keys().refresh().await.unwrap();
        mapper.claims(&token).unwrap();

        // A document that cannot be read leaves the keys as they were.
        std::fs::write(&file, "not json").unwrap();
        mapper.keys().refresh().await.unwrap_err();
        mapper.claims(&token).unwrap();
        std::fs::remove_dir_all(&directory).unwrap();

        assert!(matches!(
            ClaimMapper::load(&JwtSettings::default()).await,
            Err(SettingsError::NoKeySource)
        ));
    }
}

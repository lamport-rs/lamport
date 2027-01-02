//! Tokens of an identity provider (OIDC), as JSON Web Tokens.
//!
//! - A token is signed with `RS256` or `ES256`, and names its key (`kid`). The key is one of those that the identity
//!   provider published when the server read them last. A token with another key is refused, and not looked up.
//! - It has an expiry (`exp`), a subject (`sub`), and the issuer (`iss`) of the settings. If the settings have an
//!   audience, the token names it (`aud`). It is not used before its time (`nbf`, `iat`).
//! - Each time can be off by [`TOLERANCE`], because the clocks of the identity provider and of a node differ.
//! - Its permissions are a list of texts such as `orders:write`, or `lamport-system:admin` for the whole system. One
//!   that doesn't have this form or names no role is ignored.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use jsonwebtoken::Validation;
use jsonwebtoken::errors::ErrorKind;
use regex::Regex;
use serde_json::{Map, Value};

use crate::authorization::{Claims, Role, now};
use crate::keys::{AuthorityError, Family, KeyReader, Keys};

/// How far the clocks of the identity provider and of the server can differ.
pub const TOLERANCE: Duration = Duration::from_secs(5);

/// An identity provider, and how its tokens are read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentityProvider {
    /// Where the identity provider publishes its keys: addresses that begin with `https://`, `http://` or `file:///`.
    pub key_sources: Vec<String>,
    /// Time between two reads of the keys. Without it, they are read only at the start.
    pub key_refresh_interval: Option<Duration>,
    /// The authorities for the certificates of the key sources, as PEM. Without it, those of the system.
    pub ca_file: Option<PathBuf>,
    /// The issuer that each token names.
    pub issuer: String,
    /// The audience that each token names. Without it, the audience isn't checked.
    pub audience: Option<String>,
    /// The name of the claim with the permissions.
    pub permissions_claim: String,
    /// A regular expression with the groups `context` and `role` that matches a whole permission. Without it, a
    /// permission has the form `<context>:<role>`.
    pub permissions_regex: Option<String>,
}

impl IdentityProvider {
    /// Checks what can be checked without reading a file.
    ///
    /// # Errors
    ///
    /// Fails if the expression for permissions can't be used.
    pub fn check(&self) -> Result<(), SettingsError> {
        Permissions::new(self).map(drop)
    }
}

/// Settings of an identity provider that can't be used.
#[derive(Debug, thiserror::Error)]
pub enum SettingsError {
    /// The expression for permissions is not a regular expression.
    #[error("access.identity_provider.permissions_regex is not a regular expression")]
    Regex(#[from] regex::Error),
    /// The expression for permissions doesn't say what the context and the role are.
    #[error("access.identity_provider.permissions_regex needs the groups `(?<context>...)` and `(?<role>...)`")]
    Groups,
    /// The authorities for the key sources can't be used.
    #[error("cannot use access.identity_provider.ca_file")]
    Authorities(#[from] AuthorityError),
}

/// Why a token is refused. It is for the log: callers learn only that the token isn't valid.
#[derive(Debug, thiserror::Error)]
pub(crate) enum Refusal {
    #[error("it is signed with {0:?}, and not with RS256 or ES256")]
    Algorithm(jsonwebtoken::Algorithm),
    #[error("it names no key")]
    NoKey,
    #[error("the identity provider had no key {0:?} when its keys were read last")]
    UnknownKey(String),
    #[error("it has no subject")]
    NoSubject,
    #[error("it was issued in the future")]
    IssuedLater,
    #[error(transparent)]
    Invalid(#[from] jsonwebtoken::errors::Error),
}

/// Checks tokens, and reads the roles in them.
pub(crate) struct Tokens {
    keys: KeyReader,
    issuer: String,
    audience: Option<String>,
    permissions: Permissions,
}

impl fmt::Debug for Tokens {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tokens")
            .field("keys", &self.keys)
            .field("issuer", &self.issuer)
            .finish_non_exhaustive()
    }
}

impl Tokens {
    /// Returns a check without a key, which refuses every token until the keys are read.
    pub(crate) fn new(provider: IdentityProvider) -> Result<Self, SettingsError> {
        let permissions = Permissions::new(&provider)?;
        let ca_file = provider.ca_file.as_deref();
        Ok(Self {
            keys: KeyReader::new(provider.key_sources, provider.key_refresh_interval, ca_file)?,
            issuer: provider.issuer,
            audience: provider.audience,
            permissions,
        })
    }

    pub(crate) fn keys(&self) -> &KeyReader {
        &self.keys
    }

    /// Returns who sends `token`.
    pub(crate) fn caller(&self, token: &str) -> Result<Arc<Claims>, Refusal> {
        let keys = self.keys.keys();
        if let Some(caller) = keys.recall(token) {
            return Ok(caller);
        }
        let caller = Arc::new(self.claims(token, &keys)?);
        keys.remember(token, Arc::clone(&caller));
        Ok(caller)
    }

    /// Checks `token` with one of `keys`, and returns its claims.
    fn claims(&self, token: &str, keys: &Keys) -> Result<Claims, Refusal> {
        let header = jsonwebtoken::decode_header(token)?;
        let family = Family::of(header.alg).ok_or(Refusal::Algorithm(header.alg))?;
        let id = header.kid.ok_or(Refusal::NoKey)?;
        let Some(key) = keys.find(family, &id) else {
            return Err(Refusal::UnknownKey(id));
        };
        let mut validation = Validation::new(header.alg);
        validation.leeway = TOLERANCE.as_secs();
        validation.validate_nbf = true;
        validation.set_issuer(&[&self.issuer]);
        validation.set_required_spec_claims(&["exp", "iss"]);
        if let Some(audience) = &self.audience {
            validation.set_audience(&[audience]);
            validation.required_spec_claims.insert("aud".to_owned());
        } else {
            validation.validate_aud = false;
        }
        let claims = jsonwebtoken::decode::<Map<String, Value>>(token, key, &validation)?.claims;
        // The library also accepts a list that contains the issuer.
        if claims.get("iss").and_then(Value::as_str) != Some(&self.issuer) {
            return Err(Refusal::Invalid(ErrorKind::InvalidIssuer.into()));
        }
        let time = |name| Some(seconds(claims.get(name)?.as_f64()?));
        if time("iat").is_some_and(|issued| issued > now() + TOLERANCE) {
            return Err(Refusal::IssuedLater);
        }
        let expiry = time("exp").unwrap_or_default();
        let subject = claims.get("sub").and_then(Value::as_str);
        let subject = subject
            .filter(|subject| !subject.is_empty())
            .ok_or(Refusal::NoSubject)?;
        let caller = Claims::new(subject, "identity provider").until(expiry.saturating_add(TOLERANCE));
        Ok(self.permissions.add(&claims, caller))
    }
}

/// Returns a time in a token as the time since 1970.
fn seconds(time: f64) -> Duration {
    Duration::try_from_secs_f64(time.max(0.0)).unwrap_or(Duration::MAX)
}

/// How permissions are read.
struct Permissions {
    claim: String,
    pattern: Option<Regex>,
}

impl Permissions {
    fn new(provider: &IdentityProvider) -> Result<Self, SettingsError> {
        let pattern = provider.permissions_regex.as_deref().map(|expression| {
            let pattern = Regex::new(expression)?;
            let has = |group| pattern.capture_names().flatten().any(|name| name == group);
            if !has("context") || !has("role") {
                return Err(SettingsError::Groups);
            }
            // A part of a permission could be a permission for something else.
            Ok(Regex::new(&format!("^(?:{expression})$"))?)
        });
        Ok(Self {
            claim: provider.permissions_claim.clone(),
            pattern: pattern.transpose()?,
        })
    }

    /// Adds the roles in `claims` to `caller`.
    fn add(&self, claims: &Map<String, Value>, mut caller: Claims) -> Claims {
        let (roles, ignored) = self.roles(claims);
        for (scope, role) in roles {
            caller = caller.with(scope, role);
        }
        if let Some(first) = ignored.first() {
            tracing::warn!(
                name: "access.permission.ignored",
                subject = caller.subject,
                ignored = ignored.len(),
                first = %first,
                "a token has permissions that are not a list of texts with a context and a role",
            );
        }
        caller
    }

    /// Returns the scopes and roles in `claims`, and what is ignored.
    fn roles<'c>(&self, claims: &'c Map<String, Value>) -> (Vec<(&'c str, Role)>, Vec<&'c Value>) {
        let permissions = match claims.get(&self.claim) {
            None | Some(Value::Null) => return Default::default(),
            Some(Value::Array(permissions)) => permissions,
            Some(other) => return (Vec::new(), vec![other]),
        };
        let (mut roles, mut ignored) = (Vec::new(), Vec::new());
        for permission in permissions {
            match permission.as_str().and_then(|permission| self.read(permission)) {
                Some(role) => roles.push(role),
                None => ignored.push(permission),
            }
        }
        (roles, ignored)
    }

    /// Returns the scope and the role that `permission` names.
    fn read<'p>(&self, permission: &'p str) -> Option<(&'p str, Role)> {
        let (scope, role) = match &self.pattern {
            None => permission.split_once(':')?,
            Some(pattern) => {
                let found = pattern.captures(permission)?;
                (found.name("context")?.as_str(), found.name("role")?.as_str())
            }
        };
        Some((scope, Role::named(role)?))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use jsonwebtoken::jwk::{Jwk, KeyAlgorithm};
    use jsonwebtoken::{Algorithm, EncodingKey, Header};
    use lamport_testing::Folder;
    use rcgen::{KeyPair, PKCS_ECDSA_P256_SHA256};
    use serde_json::{Value, json};

    use super::{IdentityProvider, Refusal, SettingsError, Tokens};
    use crate::authorization::{Access, Claims, Role, Scope, now};

    pub(crate) const ISSUER: &str = "https://idp.example/realms/lamport";

    /// A key of an identity provider, with its identifier.
    pub(crate) struct Signer {
        id: &'static str,
        key: EncodingKey,
    }

    impl Signer {
        pub(crate) fn new(id: &'static str) -> Self {
            let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
            let key = EncodingKey::from_ec_pem(key.serialize_pem().as_bytes()).unwrap();
            Self { id, key }
        }

        /// The entry that publishes the key.
        pub(crate) fn published(&self) -> Value {
            let mut key = Jwk::from_encoding_key(&self.key, Algorithm::ES256).unwrap();
            key.common.key_id = Some(self.id.to_owned());
            key.common.key_algorithm = Some(KeyAlgorithm::ES256);
            serde_json::to_value(key).unwrap()
        }

        /// Signs a token with these `claims`, and with an issuer, a subject and an expiry if they have none. A claim
        /// that is null is left out.
        pub(crate) fn sign(&self, claims: &Value) -> String {
            let mut all = json!({ "iss": ISSUER, "sub": "orders-service", "exp": soon() });
            for (name, value) in claims.as_object().unwrap() {
                all[name] = value.clone();
            }
            all.as_object_mut().unwrap().retain(|_, value| !value.is_null());
            let mut header = Header::new(Algorithm::ES256);
            header.kid = Some(self.id.to_owned());
            jsonwebtoken::encode(&header, &all, &self.key).unwrap()
        }
    }

    fn soon() -> u64 {
        now().as_secs() + 60
    }

    /// Writes the document that publishes `keys`, and returns its address.
    pub(crate) fn publish(folder: &Folder, name: &str, keys: &[Value]) -> String {
        let path = folder.write(name, json!({ "keys": keys }).to_string());
        format!("file://{}", path.display())
    }

    pub(crate) fn provider(key_sources: Vec<String>) -> IdentityProvider {
        IdentityProvider {
            key_sources,
            key_refresh_interval: None,
            ca_file: None,
            issuer: ISSUER.to_owned(),
            audience: None,
            permissions_claim: "permissions".to_owned(),
            permissions_regex: None,
        }
    }

    /// Checks tokens of `signer`, with what `change` sets.
    async fn tokens(signer: &Signer, change: impl FnOnce(&mut IdentityProvider)) -> Tokens {
        let folder = Folder::new();
        let mut provider = provider(vec![publish(&folder, "keys.json", &[signer.published()])]);
        change(&mut provider);
        let tokens = Tokens::new(provider).unwrap();
        tokens.keys().read().await;
        tokens
    }

    #[tokio::test]
    async fn a_token_has_its_subject_and_the_roles_of_its_permissions() {
        let signer = Signer::new("k1");
        let tokens = tokens(&signer, |_| {}).await;
        let permissions = json!([
            "orders:write",
            "billing:READ",
            "lamport-system:read_events",
            "orders:owner",
            "malformed",
            "a:b:write",
            7
        ]);
        let token = signer.sign(&json!({ "permissions": permissions }));

        let caller = tokens.caller(&token).unwrap();

        assert_eq!(caller.subject, "orders-service");
        assert_eq!(caller.authentication, "identity provider");
        assert_eq!(caller.roles_in(Scope::System), Role::READ_EVENTS);
        assert_eq!(
            caller.roles_in(Scope::Context("orders")),
            Role::WRITER | Role::READ_EVENTS
        );
        assert_eq!(
            caller.roles_in(Scope::Context("billing")),
            Role::READER | Role::READ_EVENTS
        );
        assert_eq!(caller.roles_in(Scope::Context("a")), Role::READ_EVENTS);
        assert!(!caller.allow(Scope::System, Access::Read));
    }

    #[tokio::test]
    async fn a_token_without_permissions_has_no_role() {
        let signer = Signer::new("k1");
        let tokens = tokens(&signer, |_| {}).await;
        for (permissions, ignored) in [
            (json!(null), 0),
            (json!([]), 0),
            // Mistakes in the configuration of an identity provider, which the log shows.
            (json!("orders:admin"), 1),
            (json!({ "orders": "admin" }), 1),
        ] {
            let claims = json!({ "permissions": permissions });
            let (roles, unread) = tokens.permissions.roles(claims.as_object().unwrap());
            assert_eq!((roles.len(), unread.len()), (0, ignored), "{permissions}");
            let token = signer.sign(&json!({ "permissions": permissions }));
            let caller = tokens.caller(&token).unwrap();
            assert_eq!(caller.roles_in(Scope::Context("orders")), Role::NONE, "{permissions}");
        }
    }

    #[tokio::test]
    async fn the_times_of_a_token_can_be_off_by_five_seconds() {
        let signer = Signer::new("k1");
        let tokens = tokens(&signer, |_| {}).await;
        let now = now().as_secs();
        // The seconds next to the limit are left out, because the clock goes on during the test.
        for claims in [
            json!({ "exp": now - 2 }),
            json!({ "nbf": now + 4 }),
            json!({ "iat": now + 4 }),
            json!({ "nbf": now, "iat": now, "exp": now + 1 }),
        ] {
            let accepted = tokens.caller(&signer.sign(&claims));
            assert!(accepted.is_ok(), "{claims}: {accepted:?}");
        }
        for claims in [
            json!({ "exp": now - 7 }),
            json!({ "nbf": now + 9 }),
            json!({ "iat": now + 9 }),
            json!({ "iat": 1e300 }),
        ] {
            let refused = tokens.caller(&signer.sign(&claims));
            assert!(
                matches!(refused, Err(Refusal::Invalid(_) | Refusal::IssuedLater)),
                "{claims}: {refused:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_caller_is_known_until_five_seconds_after_the_expiry() {
        let signer = Signer::new("k1");
        let tokens = tokens(&signer, |_| {}).await;
        for (expiry, least, most) in [
            (60.0, 63, 65),
            (60.5, 63, 66),
            (1e12, 999_999_999_999, 1_000_000_000_005),
        ] {
            let expiry = now().as_secs_f64() + expiry;
            let caller = tokens.caller(&signer.sign(&json!({ "exp": expiry }))).unwrap();
            let left = caller.left().unwrap().as_secs();
            assert!((least..=most).contains(&left), "{expiry}: {left}");
        }
    }

    /// Without an expiry, a token would be valid for as long as its key. Without a subject, the audit log would have
    /// nobody.
    #[tokio::test]
    async fn a_token_needs_an_expiry_and_a_subject() {
        let signer = Signer::new("k1");
        let tokens = tokens(&signer, |_| {}).await;
        for expiry in [json!(null), json!("soon"), json!(-1)] {
            let refused = tokens.caller(&signer.sign(&json!({ "exp": expiry })));
            assert!(matches!(refused, Err(Refusal::Invalid(_))), "{expiry}: {refused:?}");
        }
        for subject in [json!(null), json!(""), json!(7)] {
            let refused = tokens.caller(&signer.sign(&json!({ "sub": subject })));
            assert!(matches!(refused, Err(Refusal::NoSubject)), "{subject}: {refused:?}");
        }
    }

    /// Two tenants of an identity provider can have the same keys.
    #[tokio::test]
    async fn a_token_names_the_issuer_exactly() {
        let signer = Signer::new("k1");
        let tokens = tokens(&signer, |_| {}).await;
        for issuer in [
            json!("https://idp.example/realms/other"),
            json!("https://idp.example/realms/lamport/"),
            json!(null),
            json!([ISSUER]),
            json!([ISSUER, "https://idp.example/realms/other"]),
        ] {
            let refused = tokens.caller(&signer.sign(&json!({ "iss": issuer })));
            assert!(matches!(refused, Err(Refusal::Invalid(_))), "{issuer}: {refused:?}");
        }
    }

    #[tokio::test]
    async fn a_token_names_the_audience_if_there_is_one() {
        let signer = Signer::new("k1");
        let any = tokens(&signer, |_| {}).await;
        let one = tokens(&signer, |provider| provider.audience = Some("lamport".to_owned())).await;
        for (audience, accepted) in [
            (json!("lamport"), true),
            (json!(["other", "lamport"]), true),
            (json!("other"), false),
            (json!(["other"]), false),
            (json!(null), false),
        ] {
            let token = signer.sign(&json!({ "aud": audience }));
            assert!(any.caller(&token).is_ok(), "{audience}");
            assert_eq!(one.caller(&token).is_ok(), accepted, "{audience}");
        }
    }

    #[tokio::test]
    async fn a_token_is_checked_with_the_key_that_it_names() {
        let signer = Signer::new("k1");
        let tokens = tokens(&signer, |_| {}).await;
        let unknown = tokens.caller(&Signer::new("k2").sign(&json!({})));
        assert!(matches!(unknown, Err(Refusal::UnknownKey(_))), "{unknown:?}");
        let forged = tokens.caller(&Signer::new("k1").sign(&json!({})));
        assert!(matches!(forged, Err(Refusal::Invalid(_))), "{forged:?}");
        let malformed = tokens.caller("not a token");
        assert!(matches!(malformed, Err(Refusal::Invalid(_))), "{malformed:?}");

        let claims = json!({ "iss": ISSUER, "sub": "a", "exp": soon() });
        let nameless = jsonwebtoken::encode(&Header::new(Algorithm::ES256), &claims, &signer.key).unwrap();
        let nameless = tokens.caller(&nameless);
        assert!(matches!(nameless, Err(Refusal::NoKey)), "{nameless:?}");
        // The public key is no secret, so that anyone could sign with it.
        let public = signer.published().to_string();
        let mut header = Header::new(Algorithm::HS256);
        header.kid = Some("k1".to_owned());
        let shared = EncodingKey::from_secret(public.as_bytes()).unwrap();
        let shared = tokens.caller(&jsonwebtoken::encode(&header, &claims, &shared).unwrap());
        assert!(matches!(shared, Err(Refusal::Algorithm(_))), "{shared:?}");
    }

    #[tokio::test]
    async fn an_expression_reads_whole_permissions_from_another_claim() {
        let signer = Signer::new("k1");
        let tokens = tokens(&signer, |provider| {
            provider.permissions_claim = "roles".to_owned();
            provider.permissions_regex = Some(r"lamport-(?<role>\w+)-(?<context>\w+)|(?<other>none)".to_owned());
        })
        .await;
        let token = signer.sign(&json!({
            "roles": ["lamport-admin-orders", "lamport-admin-billing.old", "my-lamport-admin-shipping", "none"],
            "permissions": ["returns:admin"],
        }));

        let caller = tokens.caller(&token).unwrap();

        assert!(caller.allow(Scope::Context("orders"), Access::Admin));
        for other in ["billing", "billing.old", "shipping", "returns"] {
            assert_eq!(caller.roles_in(Scope::Context(other)), Role::NONE, "{other}");
        }
    }

    #[test]
    fn an_expression_needs_a_context_and_a_role() {
        let check = |expression: &str| {
            let permissions_regex = Some(expression.to_owned());
            let provider = IdentityProvider {
                permissions_regex,
                ..provider(Vec::new())
            };
            provider.check()
        };
        check(r"(?<context>\w+)/(?<role>\w+)").unwrap();
        assert!(matches!(check(r"(?<role>\w+)"), Err(SettingsError::Groups)));
        assert!(matches!(check(r"(?<context>\w+)"), Err(SettingsError::Groups)));
        assert!(matches!(check("("), Err(SettingsError::Regex(_))));
    }

    #[tokio::test]
    async fn an_accepted_token_is_remembered_until_it_expires() {
        let signer = Signer::new("k1");
        let tokens = tokens(&signer, |_| {}).await;
        let token = signer.sign(&json!({}));
        let first = tokens.caller(&token).unwrap();
        assert!(Arc::ptr_eq(&first, &tokens.caller(&token).unwrap()), "checked again");

        let keys = tokens.keys().keys();
        keys.remember("expired", Arc::new(Claims::new("a", "test").until(now())));
        assert_eq!(keys.recall("expired"), None);
        let left = now() + Duration::from_secs(60);
        keys.remember("valid", Arc::new(Claims::new("a", "test").until(left)));
        assert!(keys.recall("valid").is_some());
    }

    #[tokio::test]
    async fn the_memory_of_tokens_has_a_limit() {
        let tokens = tokens(&Signer::new("k1"), |_| {}).await;
        let (keys, caller) = (tokens.keys().keys(), Arc::new(Claims::new("a", "test")));
        for number in 0..10_000 {
            keys.remember(&number.to_string(), Arc::clone(&caller));
        }
        assert!(keys.recall("0").is_some());
        keys.remember("one more", caller);
        assert!(keys.recall("0").is_none());
        assert!(keys.recall("one more").is_some());
    }
}

//! Who a caller is, by the token that it sends.

use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use http::HeaderMap;
use http::header::AUTHORIZATION;
use tokio::time::Instant;

use crate::authorization::{Claims, Role, SYSTEM};
use crate::tokens::{IdentityProvider, SettingsError, Tokens};

/// Time between two lines of the log about refused tokens at least.
const BETWEEN_LINES: Duration = Duration::from_secs(1);

/// How a server identifies its callers.
#[derive(Clone, Default, PartialEq, Eq)]
pub enum AccessControl {
    /// Not at all: every caller can do everything.
    #[default]
    Open,
    /// By two tokens that callers share, for development and tests.
    SharedTokens {
        /// The token with the role `write` for the whole system.
        application: String,
        /// The token with the role `admin` for the whole system. Without it, `application` has that role.
        admin: Option<String>,
    },
    /// By the tokens of an identity provider.
    IdentityProvider(IdentityProvider),
}

impl fmt::Debug for AccessControl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Open => f.write_str("Open"),
            // Without the tokens.
            Self::SharedTokens { .. } => f.write_str("SharedTokens(...)"),
            Self::IdentityProvider(provider) => provider.fmt(f),
        }
    }
}

/// Identifies callers.
pub struct Authentication {
    mode: Mode,
    /// When the log last had a line about a refused token.
    logged: Mutex<Option<Instant>>,
}

enum Mode {
    Open(Arc<Claims>),
    /// Each token with the claims of its callers.
    SharedTokens(Vec<(String, Arc<Claims>)>),
    IdentityProvider(Box<Tokens>),
}

impl fmt::Debug for Authentication {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mode = match self.mode {
            Mode::Open(_) => "open",
            Mode::SharedTokens(_) => "shared tokens",
            Mode::IdentityProvider(_) => "identity provider",
        };
        f.debug_struct("Authentication")
            .field("mode", &mode)
            .finish_non_exhaustive()
    }
}

/// Why a caller isn't identified.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unknown {
    /// It sent no token.
    TokenMissing,
    /// Its token isn't valid.
    TokenInvalid,
}

impl Authentication {
    /// Identifies callers as `access` says. Tokens of an identity provider are refused until [`Self::read_keys`].
    ///
    /// # Errors
    ///
    /// Fails if the settings of an identity provider can't be used.
    pub fn new(access: AccessControl) -> Result<Self, SettingsError> {
        let caller = |subject, authentication, role| Arc::new(Claims::new(subject, authentication).with(SYSTEM, role));
        let mode = match access {
            AccessControl::Open => Mode::Open(caller("", "none", Role::ADMIN)),
            AccessControl::SharedTokens { application, admin } => {
                let role = if admin.is_some() { Role::WRITER } else { Role::ADMIN };
                let application = (application, caller("application token", "shared token", role));
                let admin = admin.map(|token| (token, caller("admin token", "shared token", Role::ADMIN)));
                // The first match counts, and the same text can be both tokens.
                Mode::SharedTokens(admin.into_iter().chain([application]).collect())
            }
            AccessControl::IdentityProvider(provider) => Mode::IdentityProvider(Box::new(Tokens::new(provider)?)),
        };
        Ok(Self {
            mode,
            logged: Mutex::new(None),
        })
    }

    /// Reads the keys of the identity provider, if there is one. The log has each source that can't be read.
    pub async fn read_keys(&self) {
        if let Mode::IdentityProvider(tokens) = &self.mode {
            tokens.keys().read().await;
        }
    }

    /// Reads the keys of the identity provider again at their interval. Never returns.
    pub async fn renew_keys(&self) {
        match &self.mode {
            Mode::IdentityProvider(tokens) => tokens.keys().renew().await,
            Mode::Open(_) | Mode::SharedTokens(_) => std::future::pending().await,
        }
    }

    /// Returns who sent `headers`, by the bearer token in `authorization`.
    ///
    /// # Errors
    ///
    /// Fails if the token is missing or not valid, unless the server is open.
    pub fn identify(&self, headers: &HeaderMap) -> Result<Arc<Claims>, Unknown> {
        if let Mode::Open(everyone) = &self.mode {
            return Ok(Arc::clone(everyone));
        }
        let credentials = headers.get(AUTHORIZATION).ok_or(Unknown::TokenMissing)?;
        let Some(token) = bearer(credentials.as_bytes()) else {
            self.log_refused(&"the metadata `authorization` is not `Bearer` and a token");
            return Err(Unknown::TokenInvalid);
        };
        let caller = match &self.mode {
            Mode::Open(everyone) => Ok(Arc::clone(everyone)),
            Mode::SharedTokens(tokens) => {
                let known = tokens.iter().find(|(known, _)| is_same(known.as_bytes(), token));
                let known = known.map(|(_, claims)| Arc::clone(claims));
                known.ok_or_else(|| self.log_refused(&"it is not a token of the server"))
            }
            // A text that isn't UTF-8 has no valid form in any case.
            Mode::IdentityProvider(tokens) => {
                let caller = tokens.caller(&String::from_utf8_lossy(token));
                caller.map_err(|refusal| self.log_refused(&refusal))
            }
        };
        caller.map_err(|()| Unknown::TokenInvalid)
    }

    /// Logs why a token was refused, without the token.
    ///
    /// Writes one line per second at most, because anyone can send wrong tokens.
    fn log_refused(&self, reason: &dyn fmt::Display) {
        let now = Instant::now();
        let mut logged = self.logged.lock().unwrap_or_else(PoisonError::into_inner);
        if logged.is_some_and(|logged| now.duration_since(logged) < BETWEEN_LINES) {
            return;
        }
        *logged = Some(now);
        drop(logged);
        tracing::warn!(
            name: "access.token.refused",
            // As text, so that the log escapes what the token contains.
            reason = reason.to_string(),
            "a token was refused. Further ones within a second are not logged",
        );
    }
}

/// Returns the token in `credentials`, if they have the form `Bearer <token>`.
fn bearer(credentials: &[u8]) -> Option<&[u8]> {
    let (scheme, token) = credentials.split_at_checked("bearer ".len())?;
    (scheme.eq_ignore_ascii_case(b"bearer ") && !token.is_empty()).then_some(token)
}

/// Compares two tokens without a stop at the first difference, so that the time doesn't show how much of a guess is
/// right.
fn is_same(left: &[u8], right: &[u8]) -> bool {
    let difference = left
        .iter()
        .zip(right)
        .fold(0, |found, (left, right)| found | (left ^ right));
    left.len() == right.len() && difference == 0
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use http::header::AUTHORIZATION;
    use http::{HeaderMap, HeaderValue};

    use super::{AccessControl, Authentication, Unknown, is_same};
    use crate::authorization::{Role, Scope};

    fn shared(admin: Option<&str>) -> AccessControl {
        AccessControl::SharedTokens {
            application: "app-secret".to_owned(),
            admin: admin.map(str::to_owned),
        }
    }

    /// The roles that a caller with these `credentials` has for the whole system.
    fn roles(authentication: &Authentication, credentials: Option<&'static str>) -> Result<Role, Unknown> {
        let mut headers = HeaderMap::new();
        if let Some(credentials) = credentials {
            headers.insert(AUTHORIZATION, HeaderValue::from_static(credentials));
        }
        let claims = authentication.identify(&headers)?;
        Ok(claims.roles_in(Scope::System))
    }

    #[tokio::test]
    async fn an_open_server_lets_everyone_do_everything() {
        let open = Authentication::new(AccessControl::Open).unwrap();
        for credentials in [None, Some("Bearer anything"), Some("Basic anything")] {
            assert_eq!(roles(&open, credentials), Ok(Role::ADMIN), "{credentials:?}");
        }
    }

    #[tokio::test]
    async fn each_shared_token_has_its_role() {
        let shared = Authentication::new(shared(Some("admin-secret"))).unwrap();
        assert_eq!(roles(&shared, Some("Bearer app-secret")), Ok(Role::WRITER));
        assert_eq!(roles(&shared, Some("bearer admin-secret")), Ok(Role::ADMIN));
        assert_eq!(roles(&shared, None), Err(Unknown::TokenMissing));
        for wrong in [
            "Bearer other",
            "Bearer app-secret2",
            "Bearer app-secre",
            "Bearer ",
            "Bearer",
            "Basic app-secret",
            "app-secret",
            "",
        ] {
            assert_eq!(roles(&shared, Some(wrong)), Err(Unknown::TokenInvalid), "{wrong:?}");
        }
    }

    #[tokio::test]
    async fn without_an_admin_token_the_application_token_administers() {
        let shared = Authentication::new(shared(None)).unwrap();
        assert_eq!(roles(&shared, Some("Bearer app-secret")), Ok(Role::ADMIN));
    }

    #[test]
    fn debug_output_has_no_token() {
        let access = shared(Some("admin-secret"));
        let shown = format!("{access:?} {:?}", Authentication::new(access.clone()).unwrap());
        assert!(!shown.contains("secret"), "{shown}");
    }

    #[test]
    fn tokens_are_the_same_only_as_a_whole() {
        assert!(is_same(b"secret", b"secret"));
        assert!(!is_same(b"secret", b"secreT"));
        assert!(!is_same(b"secret", b"secrets"));
        assert!(!is_same(b"", b"s"));
    }

    #[tokio::test(start_paused = true)]
    async fn refused_tokens_are_logged_once_a_second() {
        let shared = Authentication::new(shared(None)).unwrap();
        let logged = || *shared.logged.lock().unwrap();
        let _first = roles(&shared, Some("Bearer other"));
        let first = logged().unwrap();
        tokio::time::advance(Duration::from_millis(900)).await;
        let _second = roles(&shared, Some("Bearer other"));
        assert_eq!(logged(), Some(first));
        tokio::time::advance(Duration::from_millis(100)).await;
        let _third = roles(&shared, Some("Bearer other"));
        assert_ne!(logged(), Some(first));
    }
}

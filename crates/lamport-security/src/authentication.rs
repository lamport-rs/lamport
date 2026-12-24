//! Who a caller is: how the server identifies callers, whatever protocol they speak.
//!
//! A server runs in one of three modes, and every frontend identifies its callers by the
//! one in force:
//!
//! - **Open**: every caller, presenting a token or not, is an administrator of everything.
//! - **Shared tokens**, for development and tests: a caller presents the application token,
//!   which allows writing (and so reading) in every context, or the admin token, which
//!   allows everything.
//! - **OIDC**, the way Temporal identifies callers: a caller presents a JSON Web Token of
//!   the identity provider, from which [`crate::jwt`] reads its roles, for the whole system
//!   and per context.
//!
//! Where a protocol carries the token, and what each of its operations needs, the frontend
//! of that protocol decides; [`crate::authorization`] decides whether the roles allow it.

use std::sync::Arc;

use crate::authorization::{Claims, Role};
use crate::jwt::{ClaimMapper, JwtSettings, KeyProvider, SettingsError};

/// How a caller identified by a shared token is named in the audit log.
const TOKEN_AUTH_TYPE: &str = "token";

/// How a caller of an open server is named in the audit log.
const OPEN_AUTH_TYPE: &str = "none";

/// How the server identifies its callers.
#[derive(Clone, Default)]
pub struct Authentication {
    mode: Mode,
}

#[derive(Clone, Default)]
enum Mode {
    #[default]
    Open,
    Tokens(Arc<Tokens>),
    Oidc(Arc<ClaimMapper>),
}

struct Tokens {
    application: String,
    admin: String,
}

impl std::fmt::Debug for Authentication {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The tokens are secrets; only say which mode is in force.
        f.debug_struct("Authentication")
            .field("restricted", &!self.is_open())
            .field("mode", &self.mode_name())
            .finish()
    }
}

/// What a presented token amounts to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Identified {
    /// No token.
    Missing,
    /// A token that identifies nobody.
    Invalid,
    /// A token of a caller with these claims.
    Valid(Claims),
}

impl Authentication {
    /// Returns authentication that lets every caller do everything.
    #[must_use]
    pub fn open() -> Self {
        Self::default()
    }

    /// Returns authentication by shared tokens: `application` for client calls and `admin`
    /// for everything.
    ///
    /// Meant for development and tests: whoever has a token may do everything it allows,
    /// in every context.
    #[must_use]
    pub fn restricted(application: impl Into<String>, admin: impl Into<String>) -> Self {
        Self {
            mode: Mode::Tokens(Arc::new(Tokens {
                application: application.into(),
                admin: admin.into(),
            })),
        }
    }

    /// Returns authentication by the roles in tokens issued by an identity provider, whose
    /// keys are read as `settings` say, once before this returns.
    ///
    /// # Errors
    ///
    /// Returns an error if the settings cannot be used.
    pub async fn oidc(settings: &JwtSettings) -> Result<Self, SettingsError> {
        Ok(Self::with_claims(ClaimMapper::load(settings).await?))
    }

    /// Returns authentication by the roles in the tokens `mapper` reads.
    #[must_use]
    pub fn with_claims(mapper: ClaimMapper) -> Self {
        Self {
            mode: Mode::Oidc(Arc::new(mapper)),
        }
    }

    /// The identity provider's keys, which the server reads again periodically, if callers
    /// are identified by its tokens.
    #[must_use]
    pub fn keys(&self) -> Option<Arc<KeyProvider>> {
        match &self.mode {
            Mode::Oidc(mapper) => Some(Arc::clone(mapper.keys())),
            Mode::Open | Mode::Tokens(_) => None,
        }
    }

    /// Whether every caller may do everything.
    #[must_use]
    pub fn is_open(&self) -> bool {
        matches!(self.mode, Mode::Open)
    }

    /// Whether callers are identified by shared tokens.
    #[must_use]
    pub fn uses_shared_tokens(&self) -> bool {
        matches!(self.mode, Mode::Tokens(_))
    }

    /// Whether callers are identified by tokens of an identity provider.
    #[must_use]
    pub fn uses_identity_provider(&self) -> bool {
        matches!(self.mode, Mode::Oidc(_))
    }

    /// The name of the mode in force: `open`, `tokens`, or `oidc`.
    #[must_use]
    pub fn mode_name(&self) -> &'static str {
        match self.mode {
            Mode::Open => "open",
            Mode::Tokens(_) => "tokens",
            Mode::Oidc(_) => "oidc",
        }
    }

    /// Identifies the caller that presents `token`, or none.
    ///
    /// On an open server every caller is an administrator of everything. With shared
    /// tokens, the admin token is an administrator and the application token a writer, in
    /// every context. With an identity provider, its token gives the roles it grants.
    #[must_use]
    pub fn identify(&self, token: Option<&str>) -> Identified {
        let token = token.filter(|token| !token.is_empty());
        match &self.mode {
            Mode::Open => Identified::Valid(Claims::system("", Role::ADMIN, OPEN_AUTH_TYPE)),
            Mode::Tokens(tokens) => match token {
                None => Identified::Missing,
                Some(token) if constant_time_eq(token, &tokens.admin) => {
                    Identified::Valid(Claims::system("admin token", Role::ADMIN, TOKEN_AUTH_TYPE))
                }
                Some(token) if constant_time_eq(token, &tokens.application) => {
                    Identified::Valid(Claims::system("application token", Role::WRITER, TOKEN_AUTH_TYPE))
                }
                Some(_) => Identified::Invalid,
            },
            Mode::Oidc(mapper) => match token {
                None => Identified::Missing,
                Some(token) => match mapper.claims(token) {
                    Ok(claims) => Identified::Valid(claims),
                    Err(refusal) => {
                        tracing::warn!(name: "access.token.refused", reason = %refusal, "a token was refused");
                        Identified::Invalid
                    }
                },
            },
        }
    }
}

/// Compares two strings without stopping at the first difference, so timing does not reveal
/// how much of a guessed token is right.
fn constant_time_eq(left: &str, right: &str) -> bool {
    left.len() == right.len()
        && left
            .bytes()
            .zip(right.bytes())
            .fold(0, |difference, (l, r)| difference | (l ^ r))
            == 0
}

#[cfg(test)]
mod tests {
    use super::{Authentication, Identified, constant_time_eq};
    use crate::authorization::Role;

    #[test]
    fn tokens_compare_by_content() {
        assert!(constant_time_eq("secret", "secret"));
        assert!(!constant_time_eq("secret", "secreT"));
        assert!(!constant_time_eq("secret", "secrets"));
    }

    #[test]
    fn debug_output_does_not_reveal_tokens() {
        let rendered = format!("{:?}", Authentication::restricted("app-secret", "admin-secret"));
        assert!(!rendered.contains("secret"), "{rendered}");
        assert!(rendered.contains("tokens"), "{rendered}");
    }

    #[test]
    fn shared_tokens_identify_an_administrator_and_a_writer() {
        let tokens = Authentication::restricted("app", "admin");
        let role = |token| match tokens.identify(token) {
            Identified::Valid(claims) => Some(claims.system),
            Identified::Missing | Identified::Invalid => None,
        };
        assert_eq!(role(Some("admin")), Some(Role::ADMIN));
        assert_eq!(role(Some("app")), Some(Role::WRITER));
        assert_eq!(tokens.identify(Some("other")), Identified::Invalid);
        assert_eq!(tokens.identify(None), Identified::Missing);
        assert_eq!(tokens.identify(Some("")), Identified::Missing);
    }

    #[test]
    fn an_open_server_lets_everyone_do_everything() {
        let Identified::Valid(claims) = Authentication::open().identify(None) else {
            panic!("an open server identifies every caller");
        };
        assert_eq!(claims.system, Role::ADMIN);
    }
}

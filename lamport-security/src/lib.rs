//! Who may call a Lamport server, and what each caller may do. Nothing here depends on the protocol of a client.
//!
//! - [`authentication`]: who a caller is, by its token.
//! - [`tokens`]: the tokens of an identity provider.
//! - [`authorization`]: the roles of a caller, and what they allow.
//! - [`audit`]: the record of who asked to change the system.

pub mod audit;
pub mod authentication;
pub mod authorization;
mod keys;
pub mod tokens;

pub use crate::authentication::{AccessControl, Authentication, Unknown};
pub use crate::authorization::{Access, Claims, Role, SYSTEM, Scope};
pub use crate::keys::AuthorityError;
pub use crate::tokens::{IdentityProvider, SettingsError};

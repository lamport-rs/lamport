//! Security for Lamport, apart from any client protocol.
//!
//! - [`authentication`]: who a caller is. The server runs open, with shared tokens for
//!   development and tests, or with tokens of an OIDC identity provider, and every frontend
//!   identifies its callers by the mode in force.
//! - [`authorization`]: who may do what. A caller's [`Claims`] give it a [`Role`] for the
//!   whole system and one per context; an operation needs an [`Access`] in a [`Scope`], and
//!   [`authorize`] decides. This is the model of Temporal's default authorizer, with
//!   contexts where Temporal has namespaces.
//! - [`jwt`]: claims from a JSON Web Token signed by an identity provider (OIDC), whose
//!   keys are read from a JWKS document and refreshed. This is Temporal's default claim
//!   mapper and token key provider, but stricter on the token: it has to say when it expires,
//!   and to name the issuer if one is configured.
//! - [`tls`]: certificates and keys from PEM files, rustls configurations for listeners and
//!   for calls to other servers, and a TLS listener for HTTP.
//! - [`audit`]: the record of who did what to the system.
//!
//! A frontend maps its protocol to these: which of its operations needs which access in
//! which scope, and where a call carries its token. Nothing here knows a wire type.

pub mod audit;
pub mod authentication;
pub mod authorization;
pub mod jwt;
pub mod tls;

pub use crate::authorization::{Access, Claims, Role, SYSTEM_SCOPE, Scope, authorize};

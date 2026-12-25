//! Access control: which caller may make which call.
//!
//! The server identifies callers in one way whatever protocol they speak
//! ([`Authentication`]). Here is where this protocol carries the token, a bearer token in the
//! metadata `authorization`, and what each of its methods needs ([`need`]).
//!
//! A caller that is not known is told nothing but that. A known one is told when the server
//! has no such method, whatever its roles, so that a client can tell an older server from a
//! role it was not given.

use axum::extract::{Request, State};
use axum::http::HeaderValue;
use axum::http::header::AUTHORIZATION;
use axum::middleware::Next;
use axum::response::Response;
use lamport_security::audit::Entry;
use lamport_security::authentication::{Authentication, Identified};
use lamport_security::{Access, Claims, Scope};
use tonic::Status;

use crate::proto::events_server::SERVICE_NAME as EVENTS;
use crate::proto::subscriptions_server::SERVICE_NAME as SUBSCRIPTIONS;
use crate::{CONTEXT_METADATA_KEY, DEFAULT_CONTEXT};

/// The most bytes the name of a context has.
const LONGEST_NAME: usize = 255;

/// The context of a call that access control let through, in the call's extensions.
#[derive(Debug, Clone)]
struct Context(String);

/// Returns what a call of `method` of the service `service` needs in its context, or `None`
/// if this server does not have the method.
///
/// A method of the contract that is not built yet is one it does not have.
fn need(service: &str, method: &str) -> Option<Access> {
    match (service, method) {
        (EVENTS, "Read" | "Find") | (SUBSCRIPTIONS, "List" | "Consume") => Some(Access::ReadOnly),
        (EVENTS, "Append") | (SUBSCRIPTIONS, "Create" | "Change" | "Reset" | "Delete") => Some(Access::Write),
        _ => None,
    }
}

/// Whether a call of `method` of the service `service` is written to the audit log: it changes
/// how the system is set up.
fn audited(service: &str, method: &str) -> bool {
    service == SUBSCRIPTIONS && need(service, method) == Some(Access::Write)
}

/// Whether this server has the method `method` of the service `service`.
#[must_use]
pub fn serves(service: &str, method: &str) -> bool {
    need(service, method).is_some()
}

/// Lets a call through if its caller may make it.
pub(crate) async fn check(State(access): State<Authentication>, mut request: Request, next: Next) -> Response {
    match context_allowed(&access, &request) {
        Ok(context) => {
            request.extensions_mut().insert(Context(context));
            next.run(request).await
        }
        Err(refusal) => refusal.into_http(),
    }
}

/// Returns the context of a call its caller may make.
fn context_allowed(access: &Authentication, request: &Request) -> Result<String, Status> {
    let path = request.uri().path().trim_start_matches('/');
    let (service, method) = path.split_once('/').unwrap_or((path, ""));
    let audit = |caller: Option<&Claims>, context: &str, outcome: &str| {
        if let Some(access) = need(service, method).filter(|_| audited(service, method)) {
            let scope = Scope::Context(context);
            let action = path;
            Entry {
                caller,
                action,
                scope,
                access,
            }
            .record(outcome);
        }
    };
    let unknown = |refusal: &str| {
        audit(None, named_context(request).unwrap_or_default(), "denied");
        Status::unauthenticated(refusal)
    };
    let claims = match presented(access, request) {
        Identified::Valid(claims) => claims,
        Identified::Missing => return Err(unknown("the call needs a bearer token")),
        Identified::Invalid => return Err(unknown("the bearer token is not accepted")),
    };
    let Some(level) = need(service, method) else {
        return Err(Status::unimplemented("this server does not have the method"));
    };
    let context = named_context(request)?;
    if !claims.allow(Scope::Context(context), level) {
        audit(Some(&claims), context, "denied");
        tracing::info!(
            name: "access.denied",
            subject = claims.subject,
            method = path,
            context,
            access = level.name(),
            "{{subject}} may not call {{method}}",
        );
        let level = level.name();
        return Err(Status::permission_denied(format!(
            "the call needs the role {level} in its context"
        )));
    }
    audit(Some(&claims), context, "allowed");
    Ok(context.to_owned())
}

/// What the token a call presents amounts to.
///
/// Where callers need a token, credentials of another kind are a token nobody has.
fn presented(access: &Authentication, request: &Request) -> Identified {
    let Some(credentials) = request.headers().get(AUTHORIZATION) else {
        return access.identify(None);
    };
    let token = credentials
        .to_str()
        .ok()
        .and_then(|credentials| credentials.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        .map(|(_, token)| token);
    match token {
        None if !access.is_open() => Identified::Invalid,
        token => access.identify(token),
    }
}

/// Returns the context a call names, or the default one.
///
/// A name that cannot be one is refused, and not taken for the default context: the call would
/// read or write another than it meant.
fn named_context(request: &Request) -> Result<&str, Status> {
    match request.headers().get(CONTEXT_METADATA_KEY).map(HeaderValue::to_str) {
        None => Ok(DEFAULT_CONTEXT),
        Some(Ok(context)) if context.len() <= LONGEST_NAME => Ok(context),
        Some(Ok(_)) => Err(Status::invalid_argument(format!(
            "the name of a context has at most {LONGEST_NAME} bytes"
        ))),
        Some(Err(_)) => Err(Status::invalid_argument(
            "the name of the call's context is not ASCII text",
        )),
    }
}

/// Returns the context a call applies to.
///
/// # Errors
///
/// Fails if the call did not come through access control, which none does.
pub(crate) fn context_of<T>(request: &tonic::Request<T>) -> Result<String, Status> {
    request
        .extensions()
        .get::<Context>()
        .map(|context| context.0.clone())
        .ok_or_else(|| Status::internal("the call has no context"))
}

#[cfg(test)]
mod tests {
    use lamport_security::Access;

    use super::{audited, need, serves};

    #[test]
    fn reading_events_needs_the_role_to_read_and_appending_them_the_role_to_write() {
        assert_eq!(need("lamport.v1.Events", "Read"), Some(Access::ReadOnly));
        assert_eq!(need("lamport.v1.Events", "Find"), Some(Access::ReadOnly));
        assert_eq!(need("lamport.v1.Events", "Append"), Some(Access::Write));
    }

    #[test]
    fn using_subscriptions_needs_the_role_to_read_and_changing_them_the_role_to_write_and_an_audit() {
        let service = "lamport.v1.Subscriptions";
        for method in ["List", "Consume"] {
            assert_eq!(need(service, method), Some(Access::ReadOnly), "{method}");
            assert!(!audited(service, method), "{method}");
        }
        for method in ["Create", "Change", "Reset", "Delete"] {
            assert_eq!(need(service, method), Some(Access::Write), "{method}");
            assert!(audited(service, method), "{method}");
        }
        assert!(!audited("lamport.v1.Events", "Append"));
        assert!(!audited(service, "MadeUp"));
    }

    #[test]
    fn a_method_that_is_not_built_is_one_the_server_does_not_have() {
        for (service, method) in [
            ("lamport.v1.Events", "IsHandled"),
            ("lamport.v1.Events", "read"),
            ("lamport.v1.Subscriptions", "MadeUp"),
            ("lamport.v1.Other", "Read"),
            ("", ""),
        ] {
            assert!(!serves(service, method), "{service}/{method}");
        }
    }
}

//! Checks before each call whether its caller can make it.
//!
//! A client sends its token in the metadata `authorization`. [`need`] declares what each method requires, and a method
//! without a declaration is rejected.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::HeaderMap;
use axum::middleware::Next;
use axum::response::{IntoResponse as _, Response};
use lamport_security::audit::Entry;
use lamport_security::{Access, Authentication, Claims, Role, Scope, Unknown};
use tonic::Status;

use crate::expiry::Expiry;
use crate::failure::failed;
use crate::proto::admin::contexts_service_server::SERVICE_NAME as CONTEXTS;
use crate::proto::commands::commands_service_server::SERVICE_NAME as COMMANDS;
use crate::proto::common::ErrorReason;
use crate::proto::events::events_service_server::SERVICE_NAME as EVENTS;
use crate::proto::queries::queries_service_server::SERVICE_NAME as QUERIES;
use crate::proto::snapshots::snapshots_service_server::SERVICE_NAME as SNAPSHOTS;
use crate::proto::subscriptions::subscriptions_service_server::SERVICE_NAME as SUBSCRIPTIONS;
use crate::{codec, request};

/// What a call requires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Need {
    /// This access to the context in the metadata, or else this role there. Without a second role, it is
    /// [`Role::NONE`].
    InContext(Access, Role),
    /// This access to the context in the metadata. The service writes the change to the audit log.
    Change(Access),
    /// A caller that is known. The service does the rest, with [`Caller`].
    Known,
}

/// Returns what a call of `method` requires, unless it is not declared.
fn need(service: &str, method: &str) -> Option<Need> {
    use Need::{Change, InContext, Known};

    Some(match (service, method) {
        (EVENTS, "Append") | (SNAPSHOTS, "Store") => InContext(Access::Write, Role::PUBLISH_EVENTS),
        (EVENTS, "Read" | "Follow" | "Find") | (SNAPSHOTS, "Get") => InContext(Access::Read, Role::READ_EVENTS),
        // For `Consume`, because a confirmation moves the position that all consumers of the subscription share.
        (SNAPSHOTS, "Delete") | (SUBSCRIPTIONS, "Consume") => InContext(Access::Write, Role::NONE),
        (SUBSCRIPTIONS, "List") => InContext(Access::Read, Role::NONE),
        (SUBSCRIPTIONS, "Create" | "Change" | "Reset" | "Pause" | "Resume" | "Delete") => Change(Access::Write),
        (COMMANDS, "Invoke") => InContext(Access::Write, Role::DISPATCH_COMMANDS),
        (COMMANDS, "Handle") => InContext(Access::Write, Role::SUBSCRIBE_COMMAND_HANDLER),
        (QUERIES, "Ask" | "Watch") => InContext(Access::Read, Role::DISPATCH_QUERY),
        (QUERIES, "Handle") => InContext(Access::Write, Role::SUBSCRIBE_QUERY_HANDLER),
        (CONTEXTS, "CreateContext" | "ListContexts" | "DeleteContext") => Known,
        _ => return None,
    })
}

/// Passes a call on if its caller can make it.
pub(crate) async fn check(
    State(authentication): State<Arc<Authentication>>,
    mut request: Request,
    next: Next,
) -> Response {
    let caller = identified(&authentication, request.headers()).and_then(|claims| {
        let expiry = Expiry::new(&claims);
        Ok((expiry, permitted(claims, request.uri().path(), request.headers())?))
    });
    let (expiry, caller) = match caller {
        Ok(caller) => caller,
        Err(refused) => return refused.into_http::<Body>().into_response(),
    };
    request.extensions_mut().insert(expiry);
    if let Some(caller) = caller {
        request.extensions_mut().insert(caller);
    }
    next.run(request).await
}

fn identified(authentication: &Authentication, headers: &HeaderMap) -> Result<Arc<Claims>, Status> {
    authentication.identify(headers).map_err(|unknown| match unknown {
        Unknown::TokenMissing => failed(ErrorReason::TokenMissing, "the call requires a token"),
        Unknown::TokenInvalid => failed(ErrorReason::TokenInvalid, "the token isn't valid"),
    })
}

/// Checks that a caller with `claims` can call the method at `path`, and returns the caller if the service needs it.
fn permitted(claims: Arc<Claims>, path: &str, headers: &HeaderMap) -> Result<Option<Caller>, Status> {
    let method = codec::method(path);
    let need = method.and_then(|method| Some((method, need(&method.service, &method.name)?)));
    let Some((method, need)) = need else {
        return Err(failed(
            ErrorReason::MethodUnknown,
            "the server doesn't support the method",
        ));
    };
    let caller = Caller { claims, method };
    let (access, role) = match need {
        Need::Known => return Ok(Some(caller)),
        Need::InContext(access, role) => (access, role),
        Need::Change(access) => (access, Role::NONE),
    };
    let context = request::context_in(headers)?;
    let scope = Scope::Context(&context);
    let roles = caller.claims.roles_in(scope);
    if roles.allows(access) || roles.has_any(role) {
        return Ok(matches!(need, Need::Change(_)).then_some(caller));
    }
    if let Need::Change(_) = need {
        caller.entry(scope, None).denied();
    }
    Err(role_missing(access, role, scope))
}

fn role_missing(access: Access, role: Role, scope: Scope<'_>) -> Status {
    let roles = (access.role() | role).names().collect::<Vec<_>>().join(" or ");
    let place = match scope {
        Scope::System => "for the whole system",
        Scope::Context(_) => "in its context",
    };
    failed(
        ErrorReason::RoleMissing,
        format!("the call requires the role {roles} {place}"),
    )
}

/// Who makes a call that changes the configuration, or that is about several contexts.
#[derive(Debug, Clone)]
pub(crate) struct Caller {
    claims: Arc<Claims>,
    method: &'static codec::Method,
}

impl Caller {
    /// Returns who makes the call of `request`.
    pub(crate) fn of<T>(request: &tonic::Request<T>) -> Result<Self, Status> {
        let caller = request.extensions().get().cloned();
        caller.ok_or_else(|| {
            tracing::error!(name: "access.caller.missing", "a call that needs its caller was not declared");
            failed(ErrorReason::Internal, "the server failed")
        })
    }

    /// Whether the caller has a role in `context`.
    pub(crate) fn is_in(&self, context: &str) -> bool {
        self.claims.roles_in(Scope::Context(context)) != Role::NONE
    }

    /// Writes to the audit log that the call changes `subscription`. Call it before the change.
    pub(crate) fn changes(&self, context: &str, subscription: &str) {
        self.entry(Scope::Context(context), Some(subscription)).allowed();
    }

    /// Checks that the caller administers `scope`, and writes to the audit log that it creates or deletes `context`.
    ///
    /// # Errors
    ///
    /// Fails if it doesn't, which the audit log has as well.
    pub(crate) fn administers(&self, scope: Scope<'_>, context: &str) -> Result<(), Status> {
        let entry = self.entry(Scope::Context(context), None);
        if self.claims.allow(scope, Access::Admin) {
            entry.allowed();
            return Ok(());
        }
        entry.denied();
        Err(role_missing(Access::Admin, Role::NONE, scope))
    }

    fn entry<'e>(&'e self, scope: Scope<'e>, subscription: Option<&'e str>) -> Entry<'e> {
        Entry {
            caller: &self.claims,
            action: &self.method.path,
            scope,
            subscription,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::{Arc, Mutex};

    use axum::http::{HeaderMap, HeaderValue};
    use lamport_security::{Claims, Role};
    use tonic::{Code, Status};

    use super::{Caller, permitted};
    use crate::{codec, request};

    /// Calls the method at `path` in `context`, as a caller with `roles` in the context `orders` only.
    fn call(roles: Role, path: &str, context: &'static str) -> Result<Option<Caller>, Status> {
        let claims = Claims::new("dashboard", "test").with("orders", roles);
        let headers = HeaderMap::from_iter([(request::CONTEXT.parse().unwrap(), HeaderValue::from_static(context))]);
        permitted(Arc::new(claims), path, &headers)
    }

    /// The methods that `roles` open in a context, without the ones about contexts.
    fn opened(roles: Role) -> Vec<String> {
        let mut opened = Vec::new();
        for method in codec::methods() {
            let short = method.service.rsplit('.').next().unwrap().trim_end_matches("Service");
            let name = format!("{short}.{}", method.name);
            if short == "Contexts" {
                // The service checks the role, for the context in the message.
                assert!(call(roles, &method.path, "orders").unwrap().is_some(), "{name}");
                continue;
            }
            let elsewhere = call(roles, &method.path, "billing").unwrap_err();
            assert_eq!(elsewhere.code(), Code::PermissionDenied, "{name}: {elsewhere}");
            match call(roles, &method.path, "orders") {
                Ok(_) => opened.push(name),
                Err(refused) => assert_eq!(refused.code(), Code::PermissionDenied, "{name}: {refused}"),
            }
        }
        opened.sort();
        opened
    }

    #[test]
    fn each_role_opens_the_calls_of_the_docs() {
        assert_eq!(opened(Role::NONE), [""; 0]);
        assert_eq!(opened(Role::DISPATCH_COMMANDS), ["Commands.Invoke"]);
        assert_eq!(opened(Role::SUBSCRIBE_COMMAND_HANDLER), ["Commands.Handle"]);
        assert_eq!(opened(Role::DISPATCH_QUERY), ["Queries.Ask", "Queries.Watch"]);
        assert_eq!(opened(Role::SUBSCRIBE_QUERY_HANDLER), ["Queries.Handle"]);
        assert_eq!(opened(Role::PUBLISH_EVENTS), ["Events.Append", "Snapshots.Store"]);
        let events = ["Events.Find", "Events.Follow", "Events.Read", "Snapshots.Get"];
        assert_eq!(opened(Role::READ_EVENTS), events);
        let read = [
            "Events.Find",
            "Events.Follow",
            "Events.Read",
            "Queries.Ask",
            "Queries.Watch",
            "Snapshots.Get",
            "Subscriptions.List",
        ];
        assert_eq!(opened(Role::READER), read);
        let in_contexts = codec::methods().filter(|method| !method.service.ends_with(".ContextsService"));
        assert_eq!(opened(Role::WRITER).len(), in_contexts.count());
        assert_eq!(opened(Role::ADMIN), opened(Role::WRITER));
    }

    #[test]
    fn a_refusal_names_the_roles_that_open_the_call() {
        let refused = call(Role::READER, "/lamport.events.v1.EventsService/Append", "orders").unwrap_err();
        assert_eq!(
            refused.message(),
            "the call requires the role publish_events or write in its context"
        );
    }

    #[test]
    fn a_caller_is_in_the_contexts_where_it_has_a_role() {
        let list = "/lamport.admin.v1.ContextsService/ListContexts";
        let caller = call(Role::DISPATCH_QUERY, list, "").unwrap().unwrap();
        assert!(caller.is_in("orders"), "{caller:?}");
        assert!(!caller.is_in("billing"), "{caller:?}");
    }

    /// Keeps what is logged.
    #[derive(Clone, Default)]
    struct Lines(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Lines {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(buf)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_refused_change_of_a_subscription_is_in_the_audit_log() {
        let lines = Lines::default();
        let writer = lines.clone();
        let log = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(log, || {
            for method in ["Delete", "Consume"] {
                let path = format!("/lamport.subscriptions.v1.SubscriptionsService/{method}");
                call(Role::READER, &path, "orders").unwrap_err();
            }
        });
        let log = String::from_utf8(lines.0.lock().unwrap().clone()).unwrap();
        assert_eq!(log.lines().count(), 1, "only changes are recorded: {log}");
        for part in [
            "lamport::audit",
            "dashboard",
            "SubscriptionsService/Delete",
            "orders",
            "denied",
        ] {
            assert!(log.contains(part), "{part}: {log}");
        }
    }
}

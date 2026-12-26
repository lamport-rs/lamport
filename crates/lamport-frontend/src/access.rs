//! Access control: who a caller is, and whether it may make the call it makes.
//!
//! A server runs in one of three modes:
//!
//! - **Open**: every call goes through.
//! - **Shared tokens**, for development and tests: every gRPC call must carry the
//!   application token or the admin token, and every management HTTP call the admin token.
//! - **OIDC**, the way Temporal authorizes calls: a call carries a JSON Web Token issued by
//!   the identity provider, from which [`lamport_security::jwt`] reads the caller's roles,
//!   for the whole system and per context. Every gRPC method and every HTTP endpoint needs
//!   an access (read-only, write, or admin) in a scope (the cluster, or the context it
//!   applies to), which [`grpc_need`] and [`http_need`] say, and the caller's roles decide.
//!
//! Some messages name a context themselves, which may be another than the call's: the ad-hoc
//! query and the operations on event processors. The call is let in by the caller's role in
//! the call's context, and its service then asks for the role in the context named, with
//! [`Caller::authorize`]. It does the same before it creates a persistent stream for a call
//! that opens one.
//!
//! A token is read from the client protocol's token header, where Axon Server's clients
//! put it, or from a bearer `Authorization` header. The node's health and metrics, which
//! the server serves, and the UI's static files stay open in every mode.
//!
//! Calls that change how the system is set up (contexts, persistent streams, event
//! processors, leadership) are written to the audit log ([`lamport_security::audit`]) with
//! who made them, whether they were allowed, and, over HTTP, how they ended.

use crate::proto::compat::{
    ACCESS_TOKEN_METADATA_KEY, CONTEXT_METADATA_KEY, INVALID_TOKEN_CODE, MISSING_TOKEN_CODE, OTHER_ERROR_CODE,
};
use crate::proto::grpc::admin::event_processor_admin_service_server::SERVICE_NAME as PROCESSOR_ADMIN;
use crate::proto::grpc::command::command_service_server::SERVICE_NAME as COMMANDS;
use crate::proto::grpc::control::platform_service_server::SERVICE_NAME as PLATFORM;
use crate::proto::grpc::event::dcb::dcb_event_store_server::SERVICE_NAME as DCB_EVENT_STORE;
use crate::proto::grpc::event::dcb::dcb_snapshot_store_server::SERVICE_NAME as DCB_SNAPSHOT_STORE;
use crate::proto::grpc::event::dcb::snapshotted_dcb_event_store_server::SERVICE_NAME as SNAPSHOTTED_DCB_EVENT_STORE;
use crate::proto::grpc::event::event_store_server::SERVICE_NAME as EVENT_STORE;
use crate::proto::grpc::event::event_transformation_service_server::SERVICE_NAME as EVENT_TRANSFORMATION;
use crate::proto::grpc::query::query_service_server::SERVICE_NAME as QUERIES;
use crate::proto::grpc::streams::persistent_stream_service_server::SERVICE_NAME as PERSISTENT_STREAMS;
use axum::extract::{Request, State};
use axum::http::header::AUTHORIZATION;
use axum::http::{HeaderValue, Method, StatusCode, Uri};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use lamport_gateway::proto::command_handlers_server::SERVICE_NAME as COMMAND_HANDLERS;
use lamport_gateway::proto::query_handlers_server::SERVICE_NAME as QUERY_HANDLERS;
use lamport_security::audit::Entry;
pub(crate) use lamport_security::authentication::Authentication as Access;
use lamport_security::authentication::Identified;
use lamport_security::{Access as Level, Claims, Role, Scope};
use tonic::Status;

use crate::http::LONGEST_NAME;
use crate::processor_paths::queried_context;
use crate::{DEFAULT_CONTEXT, coded};

/// Who made a call, as access control found it. Every call that access control let through
/// carries one in its extensions.
#[derive(Debug, Clone)]
pub(crate) struct Caller {
    claims: Claims,
    /// Whether the caller's token allows every call, whatever its roles: a shared token does.
    unrestricted: bool,
    /// The call: the gRPC method, or the HTTP method and path.
    call: String,
}

impl Caller {
    /// Returns who made `request`.
    ///
    /// # Errors
    ///
    /// Fails if the call did not come through access control, which none does.
    pub(crate) fn of<T>(request: &tonic::Request<T>) -> Result<Self, Status> {
        request
            .extensions()
            .get::<Self>()
            .cloned()
            .ok_or_else(|| Status::internal("the call has no caller"))
    }

    fn allows(&self, scope: Scope<'_>, level: Level) -> bool {
        self.unrestricted || self.claims.allow(scope, level)
    }

    /// Whether the caller may read `context`.
    pub(crate) fn may_read(&self, context: &str) -> bool {
        self.allows(Scope::Context(context), Level::ReadOnly)
    }

    /// Lets the call do what needs `need` in `context`, a context its message named, and
    /// writes that to the audit log if `need` is audited.
    ///
    /// # Errors
    ///
    /// Returns the refusal of the call if the caller's roles do not allow it.
    pub(crate) fn authorize(&self, context: &str, need: Need) -> Result<(), Status> {
        let scope = Scope::Context(context);
        if self.allows(scope, need.level) {
            audit(need, &self.call, scope, Some(&self.claims), "allowed");
            return Ok(());
        }
        audit(need, &self.call, scope, Some(&self.claims), "denied");
        self.denied(context, need);
        Err(refusal(&self.call))
    }

    /// Logs that the caller's roles do not allow the call.
    fn denied(&self, context: &str, need: Need) {
        tracing::info!(
            name: "access.denied",
            subject = self.claims.subject,
            method = self.call,
            context,
            access = need.level.name(),
            "{{subject}} may not call {{method}}",
        );
    }
}

/// What the token a request presents amounts to.
///
/// The token is read from the client protocol's token header or from a bearer
/// `Authorization` header: with shared tokens the token header first, with an identity
/// provider the `Authorization` header first, which must then be a bearer token.
fn presented(access: &Access, request: &Request) -> Identified {
    let headers = request.headers();
    let header = |name| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
    };
    let bearer = |value: &'static str| -> Option<Option<&str>> {
        header(value).map(|authorization| {
            authorization
                .split_once(' ')
                .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
                .map(|(_, token)| token)
        })
    };
    if access.uses_identity_provider() {
        let token = match bearer(AUTHORIZATION.as_str()) {
            Some(Some(token)) => Some(token),
            Some(None) => return Identified::Invalid,
            // Axon Server's clients send the token as it is.
            None => header(ACCESS_TOKEN_METADATA_KEY).map(|token| token.strip_prefix("Bearer ").unwrap_or(token)),
        };
        return access.identify(token);
    }
    let token = header(ACCESS_TOKEN_METADATA_KEY).or_else(|| bearer(AUTHORIZATION.as_str()).flatten());
    access.identify(token)
}

/// Which scope a call applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Target {
    /// The cluster.
    Cluster,
    /// The context the call names.
    Context,
    /// The context the call's message names, or the call if that names none. The call itself
    /// is held to its own context; the service holds it to the message's, and has it written
    /// to the audit log ([`Caller::authorize`]).
    Message,
}

/// What a call needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Need {
    target: Target,
    level: Level,
    /// Whether the call is written to the audit log.
    audited: bool,
}

const fn need(target: Target, level: Level, audited: bool) -> Need {
    Need { target, level, audited }
}

pub(crate) const READ: Need = need(Target::Context, Level::ReadOnly, false);
const WRITE: Need = need(Target::Context, Level::Write, false);
pub(crate) const CHANGE: Need = need(Target::Context, Level::Write, true);
const ADMINISTER: Need = need(Target::Context, Level::Admin, true);
/// Steering the event processor a message names.
pub(crate) const STEER: Need = need(Target::Message, Level::Admin, true);
const CLUSTER_READ: Need = need(Target::Cluster, Level::ReadOnly, false);
const CLUSTER_ADMIN: Need = need(Target::Cluster, Level::Admin, true);

/// Returns whether this node serves the method `method` of the gRPC service `service`.
pub(crate) fn serves(service: &str, method: &str) -> bool {
    served_need(service, method).is_some()
}

/// Returns what a call of `method` of the gRPC service `service` needs.
///
/// The platform channel and a persistent stream's connection are what every client opens,
/// readers too, so they need reading; a connection that has to create its stream first needs
/// what creating one needs, which the service asks for. Changing a persistent stream is writing, as on
/// Temporal changing a schedule is; administering event processors is administering the
/// context. A method this does not know needs the administration of the cluster.
pub(crate) fn grpc_need(service: &str, method: &str) -> Need {
    served_need(service, method).unwrap_or(CLUSTER_ADMIN)
}

/// Returns what a call of a method this node serves needs, or `None` for any other method.
fn served_need(service: &str, method: &str) -> Option<Need> {
    let need = match (service, method) {
        (PLATFORM, "GetPlatformServer" | "OpenStream")
        | (
            EVENT_STORE,
            "ListAggregateEvents"
            | "ListAggregateSnapshots"
            | "ListEvents"
            | "ReadHighestSequenceNr"
            | "QueryEvents"
            | "GetFirstToken"
            | "GetLastToken"
            | "GetTokenAt",
        )
        | (DCB_EVENT_STORE, "Source" | "Stream" | "GetHead" | "GetTail" | "GetSequenceAt" | "GetTags")
        | (DCB_SNAPSHOT_STORE, "List" | "GetLast")
        | (SNAPSHOTTED_DCB_EVENT_STORE, "Source")
        | (PERSISTENT_STREAMS, "OpenStream" | "ListStreams")
        // Asking a query changes nothing. Another node sends on a client's query, with the
        // client's token.
        | (QUERIES, "Query" | "Subscription")
        | (QUERY_HANDLERS, "HandleQuery" | "HandleSubscription")
        | (PROCESSOR_ADMIN, "GetAllEventProcessors" | "GetEventProcessorsByComponent" | "GetBalancingStrategies") => {
            READ
        }
        (EVENT_STORE, "AppendEvent" | "AppendSnapshot")
        | (DCB_EVENT_STORE, "Append" | "AddTags" | "RemoveTags")
        | (DCB_SNAPSHOT_STORE, "Add" | "Delete")
        // Sending a command and handling one both change the context's applications, and
        // so does answering its queries.
        | (COMMANDS, "Dispatch" | "OpenStream")
        | (QUERIES, "OpenStream")
        // Another node sends on a client's command, with the client's token.
        | (COMMAND_HANDLERS, "HandleCommand") => WRITE,
        (PERSISTENT_STREAMS, "CreateStream" | "DeleteStream" | "UpdateStream" | "ResetStream") => CHANGE,
        // The balancing calls are about the call's context, whatever their message names.
        (PROCESSOR_ADMIN, "LoadBalanceProcessor" | "SetAutoLoadBalanceStrategy") => ADMINISTER,
        (
            PROCESSOR_ADMIN,
            "PauseEventProcessor"
            | "StartEventProcessor"
            | "SplitEventProcessor"
            | "MergeEventProcessor"
            | "MoveEventProcessorSegment",
        ) => STEER,
        (
            EVENT_TRANSFORMATION,
            "StartTransformation"
            | "CancelTransformation"
            | "ApplyTransformation"
            | "TransformEvents"
            | "Transformations"
            | "Compact",
        ) => CLUSTER_ADMIN,
        _ => return None,
    };
    Some(need)
}

/// What an HTTP call needs: the access of a [`Need`], or only that the caller is known,
/// for a listing that shows each caller what it may read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HttpNeed {
    /// A known caller.
    Known,
    /// An access in the cluster, or in the context named.
    Level(Need, Option<String>),
}

/// Returns what an HTTP call of `method` on `path` needs.
///
/// Creating a context needs the administration of the cluster, as the new context has no
/// roles yet; deleting one, the administration of that context. A call this does not know
/// needs the administration of the cluster. One that has to name its context in the query and
/// does not is refused by its handler, whoever makes it.
pub(crate) fn http_need(method: &Method, uri: &Uri) -> HttpNeed {
    let path = uri.path().trim_start_matches('/');
    let segments: Vec<String> = path.split('/').map(percent_decoded).collect();
    let segments: Vec<&str> = segments.iter().map(String::as_str).collect();
    let on = |need: Need, context: &str| HttpNeed::Level(need, Some(context.to_owned()));
    let cluster = |need: Need| HttpNeed::Level(need, None);
    let queried =
        |need: Need| queried_context(uri).map_or(HttpNeed::Known, |context| HttpNeed::Level(need, Some(context)));
    let (get, post) = (method == Method::GET, method == Method::POST);
    let (delete, patch) = (method == Method::DELETE, method == Method::PATCH);
    match segments.as_slice() {
        ["internal", "raft", "contexts"] | ["api", "v1", "contexts"] if get => HttpNeed::Known,
        ["v1", "public"] | ["api", "v1", "cluster"] if get => cluster(CLUSTER_READ),
        ["v1", "context", name] if delete => on(ADMINISTER, name),
        ["api", "v1", "contexts", context] if delete => on(ADMINISTER, context),
        [
            "api",
            "v1",
            "contexts",
            context,
            "events" | "aggregates" | "streams" | "processors" | "commands" | "handlers",
            ..,
        ] if get => on(READ, context),
        ["api", "v1", "contexts", context, "streams", _] if delete => on(CHANGE, context),
        ["api", "v1", "contexts", context, "streams", _, "reset"] if post => on(CHANGE, context),
        ["api", "v1", "contexts", context, "commands"] | ["api", "v1", "contexts", context, "processors", _, ..] => {
            on(ADMINISTER, context)
        }
        ["v1", "components", _, "processors"] if get => queried(READ),
        ["v1", "components", _, "processors", _, "pause" | "start"]
        | ["v1", "components", _, "processors", _, "segments", "split" | "merge"]
        | ["v1", "components", _, "processors", _, "segments", _, "move"]
            if patch =>
        {
            queried(ADMINISTER)
        }
        _ => cluster(CLUSTER_ADMIN),
    }
}

/// Returns `segment` with its percent escapes decoded; one that does not decode to text
/// stays as it is.
fn percent_decoded(segment: &str) -> String {
    let bytes = segment.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while let Some(&byte) = bytes.get(index) {
        let escaped = (byte == b'%')
            .then(|| bytes.get(index + 1..index + 3))
            .flatten()
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        if let Some(value) = escaped {
            decoded.push(value);
            index += 3;
        } else {
            decoded.push(byte);
            index += 1;
        }
    }
    String::from_utf8(decoded).unwrap_or_else(|_undecodable| segment.to_owned())
}

/// Lets a gRPC call through if its caller may make it.
pub(crate) async fn check_grpc(State(access): State<Access>, mut request: Request, next: Next) -> Response {
    let method = request.uri().path().trim_start_matches('/').to_owned();
    let (service, name) = method.split_once('/').unwrap_or((method.as_str(), ""));
    let need = grpc_need(service, name);
    let context = match request.headers().get(CONTEXT_METADATA_KEY).map(HeaderValue::to_str) {
        None => DEFAULT_CONTEXT.to_owned(),
        // There is no such context, and what is kept by the name a call gives would grow with it.
        Some(Ok(context)) if context.len() > LONGEST_NAME => {
            let refusal = Status::invalid_argument(format!("the name of a context has at most {LONGEST_NAME} bytes"));
            return coded(refusal, OTHER_ERROR_CODE).into_http();
        }
        Some(Ok(context)) => context.to_owned(),
        // Not taken for the default context: the call would read or write another than it named.
        Some(Err(_)) => {
            let refusal = Status::invalid_argument("the name of the call's context is not ASCII text");
            return coded(refusal, OTHER_ERROR_CODE).into_http();
        }
    };
    let scope = match need.target {
        Target::Cluster => Scope::Cluster,
        Target::Context | Target::Message => Scope::Context(&context),
    };
    let claims = match presented(&access, &request) {
        Identified::Valid(claims) => claims,
        Identified::Missing => {
            audit(need, &method, scope, None, "denied");
            return coded(
                Status::permission_denied(format!("{method} needs an access token")),
                MISSING_TOKEN_CODE,
            )
            .into_http();
        }
        Identified::Invalid => {
            audit(need, &method, scope, None, "denied");
            return refusal(&method).into_http();
        }
    };
    let caller = Caller {
        claims,
        // With shared tokens either token allows every client call.
        unrestricted: access.uses_shared_tokens(),
        call: method,
    };
    if !caller.allows(scope, need.level) {
        audit(need, &caller.call, scope, Some(&caller.claims), "denied");
        caller.denied(&context, need);
        return refusal(&caller.call).into_http();
    }
    if need.target != Target::Message {
        audit(need, &caller.call, scope, Some(&caller.claims), "allowed");
    }
    request.extensions_mut().insert(caller);
    next.run(request).await
}

/// The refusal of a gRPC call whose token does not allow it.
fn refusal(method: &str) -> Status {
    coded(
        Status::permission_denied(format!("the access token is not accepted for {method}")),
        INVALID_TOKEN_CODE,
    )
}

/// Writes a call to the audit log if it is one that is audited.
fn audit(need: Need, action: &str, scope: Scope<'_>, caller: Option<&Claims>, outcome: &str) {
    if need.audited {
        Entry {
            caller,
            action,
            scope,
            access: need.level,
        }
        .record(outcome);
    }
}

/// Lets a management HTTP call through if its caller may make it.
pub(crate) async fn check_http(State(access): State<Access>, mut request: Request, next: Next) -> Response {
    let need = http_need(request.method(), request.uri());
    let action = format!("{} {}", request.method(), request.uri().path());
    let (level_need, context) = match &need {
        HttpNeed::Known => (None, None),
        HttpNeed::Level(need, context) => (Some(*need), context.clone()),
    };
    let scope = context.as_deref().map_or(Scope::Cluster, Scope::Context);
    let audited = level_need.unwrap_or(CLUSTER_READ);
    let claims = match presented(&access, &request) {
        Identified::Valid(claims) => claims,
        Identified::Missing => {
            audit(audited, &action, scope, None, "denied");
            return (StatusCode::FORBIDDEN, "No token").into_response();
        }
        Identified::Invalid => {
            audit(audited, &action, scope, None, "denied");
            return (StatusCode::FORBIDDEN, "Invalid token").into_response();
        }
    };
    let allowed = match level_need {
        // With shared tokens every management call needs the admin token.
        _ if access.uses_shared_tokens() => claims.system == Role::ADMIN,
        None => true,
        Some(need) => claims.allow(scope, need.level),
    };
    if !allowed {
        audit(audited, &action, scope, Some(&claims), "denied");
        return (StatusCode::FORBIDDEN, "Invalid token").into_response();
    }
    let entry_claims = audited.audited.then(|| claims.clone());
    request.extensions_mut().insert(Caller {
        claims,
        // With shared tokens only the admin token, an administrator of everything, gets here.
        unrestricted: false,
        call: action.clone(),
    });
    let response = next.run(request).await;
    if let Some(claims) = entry_claims {
        audit(audited, &action, scope, Some(&claims), response.status().as_str());
    }
    response
}

#[cfg(test)]
mod tests {
    use axum::http::Method;
    use lamport_security::Access as Level;

    use super::{
        CHANGE, CLUSTER_ADMIN, CLUSTER_READ, COMMAND_HANDLERS, COMMANDS, EVENT_STORE, HttpNeed, PERSISTENT_STREAMS,
        PLATFORM, PROCESSOR_ADMIN, QUERIES, QUERY_HANDLERS, READ, Target, WRITE, grpc_need, http_need, percent_decoded,
    };
    use crate::proto::grpc::event::dcb::dcb_event_store_server::SERVICE_NAME as DCB_EVENT_STORE;

    #[test]
    fn reading_writing_and_administering_need_what_they_do() {
        assert_eq!(grpc_need(EVENT_STORE, "ListEvents"), READ);
        assert_eq!(grpc_need(EVENT_STORE, "AppendEvent"), WRITE);
        assert_eq!(grpc_need(DCB_EVENT_STORE, "Source"), READ);
        assert_eq!(grpc_need(DCB_EVENT_STORE, "Append"), WRITE);
        assert_eq!(grpc_need(DCB_EVENT_STORE, "RemoveTags"), WRITE);
        assert_eq!(grpc_need(COMMANDS, "Dispatch"), WRITE);
        assert_eq!(grpc_need(COMMANDS, "OpenStream"), WRITE);
        assert_eq!(grpc_need(QUERIES, "Query"), READ);
        assert_eq!(grpc_need(QUERY_HANDLERS, "HandleQuery"), READ);
        assert_eq!(grpc_need(QUERY_HANDLERS, "HandleSubscription"), READ);
        assert_eq!(grpc_need(QUERIES, "Subscription"), READ);
        assert_eq!(grpc_need(QUERIES, "OpenStream"), WRITE);
        assert_eq!(grpc_need(COMMAND_HANDLERS, "HandleCommand"), WRITE);
        assert_eq!(grpc_need(PLATFORM, "OpenStream"), READ);
        assert_eq!(grpc_need(PERSISTENT_STREAMS, "OpenStream"), READ);
        assert_eq!(grpc_need(PERSISTENT_STREAMS, "ResetStream"), CHANGE);
        assert_eq!(grpc_need(PROCESSOR_ADMIN, "GetAllEventProcessors"), READ);
        let pause = grpc_need(PROCESSOR_ADMIN, "PauseEventProcessor");
        assert_eq!(
            (pause.target, pause.level, pause.audited),
            (Target::Message, Level::Admin, true)
        );
        assert_eq!(grpc_need(PROCESSOR_ADMIN, "LoadBalanceProcessor"), super::ADMINISTER);
        assert_eq!(grpc_need(PROCESSOR_ADMIN, "SomethingNew"), CLUSTER_ADMIN);
        assert_eq!(grpc_need(EVENT_STORE, "SomethingNew"), CLUSTER_ADMIN);
        assert_eq!(grpc_need(PLATFORM, "SomethingNew"), CLUSTER_ADMIN);
        assert_eq!(grpc_need("io.example.Unknown", "Call"), CLUSTER_ADMIN);
    }

    #[test]
    fn http_calls_need_what_they_do_in_the_context_they_name() {
        let http_need = |method: &Method, uri: &str| super::http_need(method, &uri.parse().unwrap());
        let on = |need, context: &str| HttpNeed::Level(need, Some(context.to_owned()));
        assert_eq!(http_need(&Method::GET, "/api/v1/contexts"), HttpNeed::Known);
        assert_eq!(
            http_need(&Method::GET, "/api/v1/contexts/orders/events"),
            on(READ, "orders")
        );
        assert_eq!(
            http_need(&Method::GET, "/api/v1/contexts/or%2Dders/processors"),
            on(READ, "or-ders")
        );
        assert_eq!(
            http_need(&Method::POST, "/api/v1/contexts/orders/streams/s/reset"),
            on(CHANGE, "orders")
        );
        let administer = http_need(&Method::POST, "/api/v1/contexts/orders/processors/p/pause");
        let HttpNeed::Level(need, Some(context)) = administer else {
            panic!("pausing a processor applies to its context");
        };
        assert_eq!((need.level, context.as_str()), (Level::Admin, "orders"));
        assert_eq!(
            http_need(&Method::PUT, "/api/v1/contexts/orders/commands"),
            on(super::ADMINISTER, "orders")
        );
        for listed in ["commands", "handlers"] {
            assert_eq!(
                http_need(&Method::GET, &format!("/api/v1/contexts/orders/{listed}")),
                on(READ, "orders")
            );
        }
        assert_eq!(
            http_need(&Method::DELETE, "/v1/context/orders"),
            HttpNeed::Level(super::ADMINISTER, Some("orders".to_owned()))
        );
        assert_eq!(
            http_need(&Method::POST, "/api/v1/contexts"),
            HttpNeed::Level(CLUSTER_ADMIN, None)
        );
        assert_eq!(
            http_need(&Method::POST, "/api/v1/cluster/groups/orders/release"),
            HttpNeed::Level(CLUSTER_ADMIN, None)
        );
        assert_eq!(
            http_need(&Method::GET, "/v1/public"),
            HttpNeed::Level(CLUSTER_READ, None)
        );
        assert_eq!(
            http_need(&Method::PUT, "/api/v1/somewhere"),
            HttpNeed::Level(CLUSTER_ADMIN, None)
        );
    }

    #[test]
    fn axon_servers_paths_for_processors_need_what_they_do_in_the_context_of_their_query() {
        let need = |method: Method, call: &str| {
            let uri = format!("/v1/components/billing/processors{call}").parse().unwrap();
            http_need(&method, &uri)
        };
        let on = |need, context: &str| HttpNeed::Level(need, Some(context.to_owned()));
        assert_eq!(need(Method::GET, "?context=orders"), on(READ, "orders"));
        assert_eq!(need(Method::GET, "?context="), on(READ, "default"));
        assert_eq!(need(Method::GET, ""), HttpNeed::Known, "refused by its handler");
        for call in [
            "/p/pause",
            "/p/start",
            "/p/segments/split",
            "/p/segments/merge",
            "/p/segments/0/move",
        ] {
            let named = format!("{call}?target=a&context=orders");
            assert_eq!(need(Method::PATCH, &named), on(super::ADMINISTER, "orders"), "{call}");
            assert_eq!(
                need(Method::POST, &named),
                HttpNeed::Level(CLUSTER_ADMIN, None),
                "there is no such call"
            );
        }
        assert_eq!(
            need(Method::PATCH, "/p/reset?context=orders"),
            HttpNeed::Level(CLUSTER_ADMIN, None)
        );
    }

    #[test]
    fn path_segments_are_percent_decoded() {
        assert_eq!(percent_decoded("a%20b"), "a b");
        assert_eq!(percent_decoded("100%"), "100%");
        assert_eq!(percent_decoded("%zz"), "%zz");
        assert_eq!(percent_decoded("%ff"), "%ff");
    }
}

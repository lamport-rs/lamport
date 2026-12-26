//! The Lamport server binary.
//!
//! Serves until it receives an interrupt or terminate signal.
//!
//! `lamport` runs a node on PostgreSQL, alone or in a cluster with the other nodes on the
//! same database. `lamport start-dev [--db-file PATH]` runs a development server instead:
//! one process with its data in Turso, in this process, in memory or in the file at `PATH`.
//! A development server is never part of a cluster: it shares its database with no other
//! process, and the settings below that concern other nodes, the replica, and the leader
//! session do not apply to it.
//!
//! Configuration comes from the environment:
//!
//! | Variable | Meaning | Default |
//! | --- | --- | --- |
//! | `LAMPORT_DATABASE_URL` | PostgreSQL connection URL. Connections are encrypted if the database offers TLS, and nothing tells when it does not. End the URL with `?sslmode=require` to refuse an unencrypted connection, which checks no certificate, `sslrootcert` or not; or with `?sslmode=verify-full&sslrootcert=<PEM file>` to check the database's certificate and host name too, against that authority and the system's. `verify-ca` checks the same. A certificate of the node's own goes into `sslcert` and `sslkey`. The same goes for the URL of the replica | required, except by `start-dev` |
//! | `LAMPORT_APPEND_DURABILITY` | When an append of events is confirmed: `flushed`, once its commit is on disk; or `deferred`, once its commit is in the database's write-ahead log, which the database writes to disk within a fraction of a second, as Axon Server does. With `deferred`, a crash of the database can lose the appends of that last fraction of a second, never part of one and never one without those before it. On a development server it holds for every write: a crash of the machine, not of the process, can lose the last ones | `flushed` |
//! | `LAMPORT_DATABASE_MAX_CONNECTIONS` | Most connections to the database (and to the replica) the node reads and writes through at once, besides a few of its own for appends and for the new events of other nodes. Few is faster: a statement that waits for a connection waits in the node, while one more running in the database shares its cores with the others and holds up the appends that every writer waits for. Raise it for a database with many cores | 12 |
//! | `LAMPORT_EVENT_CACHE_MB` | Memory, in MiB, for the bodies of events the node has read. A read of tagged events that was made before with the same criteria then gets those bodies from the node's memory and asks the database only which events match, and for the bodies of the events stored since. What a read returns is the same either way. 0 keeps none | 256 |
//! | `LAMPORT_REPLICA_DATABASE_URL` | PostgreSQL connection URL of a replica of the database (a hot standby) that streams of events read from, so that they do not load the database that takes the writes. One server, not several behind one address; give each node a replica of its own to spread the reads. The node does not start while it is away, or if it is a replica of the database of another Lamport. A replica of a copy is not told apart, so change this setting too when the database is restored from a backup or a dump | none: everything is read from the database |
//! | `LAMPORT_GRPC_PORT` | Port of the gRPC services | 8124 |
//! | `LAMPORT_HTTP_PORT` | Port of the HTTP endpoints: the web UI and its API, and health | 9024 |
//! | `LAMPORT_METRICS_PORT` | Port of the metrics endpoint, `/metrics`, in the Prometheus text format, and of `/health` for probes: never over TLS | 9124 |
//! | `LAMPORT_ACCESS_TOKEN` | Shared token client calls must carry; setting it turns access control by shared tokens on, which is meant for development and tests. An alternative to `LAMPORT_AUTH_AUTHORIZER` | none |
//! | `LAMPORT_ADMIN_TOKEN` | Shared token management calls must carry. Without `LAMPORT_ACCESS_TOKEN` the node does not start | the access token |
//! | `LAMPORT_AUTH_AUTHORIZER` | `default` to authorize every call by the caller's roles, as Temporal's default authorizer does; with `LAMPORT_AUTH_CLAIM_MAPPER=default` this turns access control by tokens of an OIDC identity provider on. The two are set together: with one of them, or with a `LAMPORT_JWT_*` setting and neither, the node does not start | empty: with nothing else set, every call is allowed, and the node warns of it when it starts |
//! | `LAMPORT_AUTH_CLAIM_MAPPER` | `default` to read the caller's roles from the JSON Web Token it presents (bearer `Authorization` header, or the client protocol's token header). Set together with `LAMPORT_AUTH_AUTHORIZER` | empty |
//! | `LAMPORT_JWT_KEY_SOURCE1`, `LAMPORT_JWT_KEY_SOURCE2` | Where the identity provider publishes its signing keys: the URI (`https://`, `http://`, `file://`) of a JWKS document. Tokens signed with `RS256` or `ES256` by one of these keys are accepted. One that cannot be read leaves the keys of the other, and its own as they were last read | none; one is required by the claim mapper |
//! | `LAMPORT_JWT_KEY_SOURCE_CA_CERT` | PEM file of the certificate authorities the key sources' certificates must come from, for an identity provider with a certificate of a private authority. Both key sources are then held to them, and the public authorities are trusted no longer | none: the public authorities |
//! | `LAMPORT_JWT_KEY_REFRESH_MS` | How often the keys are read again; 0 for never | 60000 |
//! | `LAMPORT_JWT_PERMISSIONS_CLAIM` | Claim of the token that lists the caller's permissions, each `<context>:<role>` (`read`, `write`, `worker`, `admin`), or `lamport-system:<role>` for the whole system | `permissions` |
//! | `LAMPORT_JWT_PERMISSIONS_REGEX` | Regular expression that reads a permission of another form, with the named groups `context` (or `namespace`) and `role` | none |
//! | `LAMPORT_JWT_AUDIENCE` | Audience a token must name in its `aud` claim | none: not checked |
//! | `LAMPORT_JWT_ISSUER` | The one issuer a token must name in its `iss` claim, to the letter. Set it where the provider signs tokens of other realms or tenants with the same keys | none: not checked |
//! | `LAMPORT_TLS_FRONTEND_CERT`, `LAMPORT_TLS_FRONTEND_KEY` | PEM files of the certificate (with its chain) and the private key the node presents; setting them turns TLS on for the gRPC and HTTP listeners, and for the calls the node sends on to the other nodes, which must then speak TLS too. The metrics listener stays plain | none: no TLS |
//! | `LAMPORT_TLS_CLIENT1_CA_CERT`, `LAMPORT_TLS_CLIENT2_CA_CERT` | PEM files of the certificate authorities whose certificates clients may present; two, so that one can replace the other | none |
//! | `LAMPORT_TLS_REQUIRE_CLIENT_AUTH` | Whether a gRPC client must present a certificate of one of the client authorities or of the nodes' authority (mutual TLS): `true` or `false`. Without it, a certificate is verified if a client presents one | `false` |
//! | `LAMPORT_TLS_HTTP_REQUIRE_CLIENT_AUTH` | Whether an HTTP client must present a certificate of one of the client authorities: `true` or `false`. Browsers then need one too | `false` |
//! | `LAMPORT_TLS_SERVER_CA_CERT` | PEM file of the certificate authority of the nodes' certificates: a node verifies the leader it sends a call on to against it, and accepts the certificates other nodes present with it | none: the public authorities |
//! | `LAMPORT_TLS_INTERNODE_CERT`, `LAMPORT_TLS_INTERNODE_KEY` | PEM files of the certificate and key the node presents when it sends a call on to another node | the frontend certificate |
//! | `LAMPORT_TLS_INTERNODE_SERVER_NAME` | Name the other nodes' certificates must carry, if not the host they are reached at | the host |
//! | `LAMPORT_UI_AUTH_*` | How the web UI signs its users in with an OIDC identity provider, as for the standalone UI server (`lamport-ui`): `LAMPORT_UI_AUTH_PROVIDER_URL`, `LAMPORT_UI_AUTH_CLIENT_ID`, `LAMPORT_UI_AUTH_CLIENT_SECRET`, `LAMPORT_UI_AUTH_CALLBACK_URL` (this node's `/auth/sso/callback`), `LAMPORT_UI_AUTH_SCOPES`, `LAMPORT_UI_AUTH_USE_ID_TOKEN_AS_BEARER`, `LAMPORT_UI_AUTH_PROVIDER_CA_CERT` | none: users type a token where one is required |
//! | `OTEL_EXPORTER_OTLP_ENDPOINT` | Collector to export metrics, traces, and logs to | none: no export |
//! | `LAMPORT_SHUTDOWN_DELAY_MS` | How long a node that is asked to stop reports that it does not serve (`/health`, the gRPC health service) before it stops taking calls; set it to the time the load balancer takes to notice | 0 |
//! | `LAMPORT_SHUTDOWN_DRAIN_MS` | How long the node then waits for clients to finish and leave before it stops without them. It refuses connections meanwhile and leads no context: another node takes the appends, and a server that runs alone fails them. Axon clients stay connected, so a node with clients takes this long to stop. The handlers of persistent streams and subscriptions have three quarters of it, and 30 seconds at most, to finish their events before another node delivers them; set it to more if they take longer. Keep it and the delay together well under the time the container runtime allows before it kills the node, which `docker stop --timeout` and Kubernetes' `terminationGracePeriodSeconds` set | 1000 |
//! | `LAMPORT_LOG_LEVEL` | Most detailed level logged: `trace`, `debug`, `info`, `warn`, `error`, `off`. The node does not start with another | `info` |
//! | `LAMPORT_NODE_NAME` | Name of this node. No two nodes of a database run under one name: a node whose name is taken waits for as long as `LAMPORT_LEADER_SESSION_TIMEOUT_MS` and a second, and ends | the host name of the machine or container; `lamport` for `start-dev` |
//! | `LAMPORT_HOST_NAME` | Host name clients are told to use | `localhost` |
//! | `LAMPORT_INTERNAL_HOST_NAME` | Host name the other nodes of a cluster reach this node at | the host name |
//! | `LAMPORT_INTERNAL_GRPC_PORT` | Port the other nodes of a cluster reach this node's gRPC services at | the gRPC port |
//! | `LAMPORT_INSTRUCTION_TIMEOUT_MS` | How long an event processor operation waits for the clients to answer | 10000 |
//! | `LAMPORT_ELECTION_INTERVAL_MS` | How often the node stands for the contexts it does not lead. A leader whose process ended is replaced within this time, or twice this time if the nodes share several contexts; one whose host vanished, or whose process stands still, after `LAMPORT_LEADER_SESSION_TIMEOUT_MS` and this time | 1000 |
//! | `LAMPORT_LEADER_WAIT_MS` | How long an append waits for its context to get a leader before it is refused. Replacing a leader whose host vanished, or whose process stands still, takes the session timeout and the election interval; writes that wait less fail then | 8000 |
//! | `LAMPORT_LEADER_SESSION_TIMEOUT_MS` | How long the session holding the context locks may go unanswered; a node that is cut off from the database, or whose process stands still, is replaced this much later | 5000 |
//! | `LAMPORT_LEADER_BALANCING` | Whether the node hands contexts over to nodes that lead fewer: `true` or `false` | `true` |
//! | `LAMPORT_AUTO_BALANCING` | Whether the node sends clients to the node that holds fewest of their application, when they ask where to connect and by asking one to connect again when it holds too many: `true` or `false`. Clients are sent to `LAMPORT_HOST_NAME` and the gRPC port of a node, so turn it off where clients reach the nodes at other addresses | `true` |
//! | `LAMPORT_BALANCING_RATE_MS` | How often the node asks one client of an application it holds too many of to connect again | 15000 |
//! | `LAMPORT_RECLAIM_BATCH_ROWS` | Most rows of a deleted context's events, tags, and snapshots the node removes in one transaction. A deleted context is gone at once; what it stored is removed afterwards, by every node, a batch at a time | 5000 |
//! | `LAMPORT_RECLAIM_PAUSE_MS` | Pause after each such transaction, which sets the pace at which the write-ahead log and a replica take a removal | 20 |
//! | `LAMPORT_RECLAIM_INTERVAL_MS` | How often the node looks for deleted contexts to reclaim, besides when it hears that one was deleted | 10000 |
//! | `LAMPORT_COMMAND_RETENTION_MS` | How long the answer of a command is kept at least. A command that was answered with success and is sent again under its identifier within that time is answered as the first time and not handled again. With `0`, commands are not remembered: each is handled as often as it is sent | 86400000 |
//! | `LAMPORT_COMMAND_TIMEOUT_MS` | How long a command may take from when the node receives it, at least 1. Its sender is answered with `AXONIQ-4002` then. A command that still waits for a permit is taken back, and its handler never gets it. One that is with its handler goes on, and if it succeeds later it is remembered, so that sending it again returns the answer | 300000 |
//! | `LAMPORT_QUERY_TIMEOUT_MS` | How long a query may take from when the node receives it, at least 1. One that has no response by then ends: its sender is answered with `AXONIQ-5006`, and its handler is told. So does one that has responses and is not completed, unless its sender takes streamed responses, as Axon Framework 5 does. The updates of a subscription query have no limit | 300000 |
//! | `LAMPORT_LIMIT_STREAM_SEGMENTS` | Most segments of a persistent stream or a subscription, when it is created or changed. For this limit and the ones below, a client that sends more is refused, and the node does not start with a limit of 0 | 1024 |
//! | `LAMPORT_LIMIT_FILTER_BYTES` | Most bytes in the filter of a persistent stream, when it is created, and in an ad-hoc query | 16384 |
//! | `LAMPORT_LIMIT_FILTER_DEPTH` | Most parentheses and `not`s inside each other in such a filter, 256 at the highest | 64 |
//! | `LAMPORT_LIMIT_FILTER_TERMS` | Most conditions in such a filter; each value in the list of an `in` counts as one | 1024 |
//! | `LAMPORT_LIMIT_CRITERIA_TERMS` | Most tags and event names in the criteria of one read, one stream of tagged events, or the condition of one append, 4096 at the highest | 1024 |
//! | `LAMPORT_LIMIT_APPEND_EVENTS` | Most events in one append | 10000 |
//! | `LAMPORT_LIMIT_APPEND_BYTES` | Most bytes in the events of one append. Over Lamport's own protocol, each tag and entry of metadata counts 128 bytes more | 67108864 |
//! | `LAMPORT_LIMIT_WAITING_APPEND_BYTES` | Most bytes of the appends of all clients that wait to be written, with their conditions, counted as the node holds them. The requests they came in take about as much again. More pile up only while the database is slow or away | 268435456 |
//! | `LAMPORT_LIMIT_SUBSCRIPTIONS` | Most names of commands, or of queries, that one connection of a handler is subscribed to | 10000 |
//! | `LAMPORT_LIMIT_SUBSCRIPTION_NAME_BYTES` | Most bytes in such a name, and in the names of a client, its application, version, event processors and their token stores, 2048 at the highest | 1024 |
//! | `LAMPORT_LIMIT_UNREAD_BYTES` | Most bytes of what handlers sent for one query or subscription query and its sender has not read yet, counted as the node holds them | 67108864 |
//! | `LAMPORT_LIMIT_REPORT_BYTES` | Most bytes of the latest reports of event processors that one connection of a client sent, counted as the node holds them | 16777216 |
//! | `LAMPORT_AUTO_BALANCE_DELAY_MS` | How long after its instances changed a processor with a load balancing strategy is rebalanced | 15000 |
//!
//! A variable that is set to nothing counts as not set. So does a port that is an address such as
//! `tcp://10.96.0.12:8124`: Kubernetes sets `LAMPORT_GRPC_PORT` to one for a Service named
//! `lamport-grpc`, and the other ports likewise.
//!
//! The other standard `OTEL_*` variables apply as well, such as `OTEL_EXPORTER_OTLP_PROTOCOL`
//! (`grpc`, the default, or `http/protobuf`), `OTEL_SERVICE_NAME`, and
//! `OTEL_RESOURCE_ATTRIBUTES`. Metrics are always available for scraping at `/metrics` on
//! the metrics port, whether or not they are exported.

use std::error::Error;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use lamport_server::security::jwt::JwtSettings;
use lamport_server::security::tls::{ClientTls, KeyPairFiles, ServerTls};
use lamport_server::{
    Access, ClientSettings, CommandSettings, Config, Database, Durability, LeaderSettings, Limits, ProcessorSettings,
    QuerySettings, ReclaimSettings, Tls,
};
use lamport_telemetry::Identity;

/// Port the gRPC services listen on unless configured otherwise. Clients default to it.
const DEFAULT_GRPC_PORT: u16 = 8124;

/// Port the HTTP endpoints listen on unless configured otherwise.
const DEFAULT_HTTP_PORT: u16 = 9024;

/// Port the metrics endpoint listens on unless configured otherwise.
const DEFAULT_METRICS_PORT: u16 = 9124;

/// How long a stopping node waits for its clients to leave unless configured otherwise.
///
/// As long as Temporal's frontend waits by default. Calls end within milliseconds and the streams
/// of Axon clients never do, so more only makes a stop slower. Docker may kill a container as
/// little as three seconds after it asks it to stop, and the last telemetry is sent after this.
const DEFAULT_SHUTDOWN_DRAIN: Duration = Duration::from_secs(1);

/// Reads a port from the text of its variable, `text`: none without one.
///
/// Kubernetes gives every container a variable `<NAME>_PORT` for each Service of its namespace, an
/// address such as `tcp://10.96.0.12:8124`. A Service called `lamport-grpc` sets `LAMPORT_GRPC_PORT`
/// that way, and nobody means a port by it.
fn port(variable: &str, text: Option<&str>) -> Result<Option<u16>, String> {
    text.filter(|text| !text.starts_with("tcp://"))
        .map(|text| {
            text.parse()
                .map_err(|error| format!("{variable} is not a port: {error}"))
        })
        .transpose()
}

/// Returns where the node listens: on every address, at the port that `variable` or else
/// `default` says.
fn listens_on(variable: &str, default: u16) -> Result<SocketAddr, String> {
    let port = port(variable, optional(variable).as_deref())?.unwrap_or(default);
    Ok(SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)))
}

/// Reads a setting from `variable`, or returns `default` if it is not set or empty.
fn setting_or(variable: &str, default: &str) -> String {
    optional(variable).unwrap_or_else(|| default.to_owned())
}

/// Name of a node that has no other: of a development server, which is alone.
const DEFAULT_NODE_NAME: &str = "lamport";

/// Returns the name of a node that was `given` one or not, on a machine named `machine`.
fn name_of_node(given: Option<String>, machine: Option<String>) -> String {
    given.or(machine).unwrap_or_else(|| DEFAULT_NODE_NAME.to_owned())
}

/// Returns the name of the machine, which in a container is that of the container.
#[cfg(unix)]
fn machine_name() -> Option<String> {
    let name = rustix::system::uname().nodename().to_str().ok()?.to_owned();
    (!name.is_empty()).then_some(name)
}

/// Returns the name of the machine, if it is known.
#[cfg(not(unix))]
fn machine_name() -> Option<String> {
    optional("COMPUTERNAME")
}

/// Reads a duration in milliseconds from `variable`, or returns `default`.
fn milliseconds(variable: &str, default: Duration) -> Result<Duration, Box<dyn Error>> {
    match optional(variable) {
        Some(value) => {
            Ok(Duration::from_millis(value.parse().map_err(|error| {
                format!("{variable} is not a number of milliseconds: {error}")
            })?))
        }
        None => Ok(default),
    }
}

/// Reads when an append is confirmed from the environment.
fn append_durability() -> Result<Durability, Box<dyn Error>> {
    match std::env::var("LAMPORT_APPEND_DURABILITY").as_deref() {
        Err(_) | Ok("" | "flushed") => Ok(Durability::Flushed),
        Ok("deferred") => Ok(Durability::Deferred),
        Ok(other) => Err(format!("LAMPORT_APPEND_DURABILITY is not flushed or deferred: {other}").into()),
    }
}

/// Reads how event processors are administered from the environment.
fn processors() -> Result<ProcessorSettings, Box<dyn Error>> {
    let defaults = ProcessorSettings::default();
    Ok(ProcessorSettings {
        instruction_timeout: milliseconds("LAMPORT_INSTRUCTION_TIMEOUT_MS", defaults.instruction_timeout)?,
        auto_balance_delay: milliseconds("LAMPORT_AUTO_BALANCE_DELAY_MS", defaults.auto_balance_delay)?,
    })
}

/// Reads how the node spreads clients over the nodes from the environment.
fn clients() -> Result<ClientSettings, Box<dyn Error>> {
    let defaults = ClientSettings::default();
    Ok(ClientSettings {
        auto_balancing: flag("LAMPORT_AUTO_BALANCING", defaults.auto_balancing)?,
        balancing_rate: milliseconds("LAMPORT_BALANCING_RATE_MS", defaults.balancing_rate)?,
    })
}

/// Reads how long commands may take and how they are remembered from the environment.
fn commands() -> Result<CommandSettings, Box<dyn Error>> {
    let defaults = CommandSettings::default();
    Ok(CommandSettings {
        retention: milliseconds("LAMPORT_COMMAND_RETENTION_MS", defaults.retention)?,
        timeout: time_limit("LAMPORT_COMMAND_TIMEOUT_MS", defaults.timeout, "command")?,
    })
}

/// Reads how long queries may take from the environment.
fn queries() -> Result<QuerySettings, Box<dyn Error>> {
    let defaults = QuerySettings::default();
    Ok(QuerySettings {
        timeout: time_limit("LAMPORT_QUERY_TIMEOUT_MS", defaults.timeout, "query")?,
    })
}

/// Reads how long each `message` may take from `variable`, or returns `default` without it.
fn time_limit(variable: &str, default: Duration, message: &str) -> Result<Duration, Box<dyn Error>> {
    let timeout = milliseconds(variable, default)?;
    if timeout.is_zero() {
        return Err(format!("{variable} is not at least 1: every {message} would end before it is handled").into());
    }
    Ok(timeout)
}

/// Reads a limit from the text of its variable, `text`, or returns `default` without one. It is
/// at least 1 and at most `highest`.
fn limit(variable: &str, text: Option<&str>, default: usize, highest: usize) -> Result<usize, String> {
    let Some(text) = text else { return Ok(default) };
    text.parse()
        .ok()
        .filter(|limit| (1..=highest).contains(limit))
        .ok_or_else(|| format!("{variable} is not a number from 1 to {highest}: {text}"))
}

/// Reads how much a client may send from the environment.
fn limits() -> Result<Limits, Box<dyn Error>> {
    let defaults = Limits::default();
    let read = |variable: &str, default, highest| limit(variable, optional(variable).as_deref(), default, highest);
    // Sizes and counts of the protocol and the database are whole numbers of 32 bits.
    let highest = i32::MAX as usize;
    Ok(Limits {
        stream_segments: read("LAMPORT_LIMIT_STREAM_SEGMENTS", defaults.stream_segments, highest)?,
        filter_bytes: read("LAMPORT_LIMIT_FILTER_BYTES", defaults.filter_bytes, highest)?,
        filter_depth: read(
            "LAMPORT_LIMIT_FILTER_DEPTH",
            defaults.filter_depth,
            Limits::HIGHEST_FILTER_DEPTH,
        )?,
        filter_terms: read("LAMPORT_LIMIT_FILTER_TERMS", defaults.filter_terms, highest)?,
        criteria_terms: read(
            "LAMPORT_LIMIT_CRITERIA_TERMS",
            defaults.criteria_terms,
            Limits::HIGHEST_CRITERIA_TERMS,
        )?,
        append_events: read("LAMPORT_LIMIT_APPEND_EVENTS", defaults.append_events, highest)?,
        append_bytes: read("LAMPORT_LIMIT_APPEND_BYTES", defaults.append_bytes, highest)?,
        waiting_append_bytes: read(
            "LAMPORT_LIMIT_WAITING_APPEND_BYTES",
            defaults.waiting_append_bytes,
            highest,
        )?,
        subscriptions: read("LAMPORT_LIMIT_SUBSCRIPTIONS", defaults.subscriptions, highest)?,
        subscription_name_bytes: read(
            "LAMPORT_LIMIT_SUBSCRIPTION_NAME_BYTES",
            defaults.subscription_name_bytes,
            Limits::HIGHEST_SUBSCRIPTION_NAME_BYTES,
        )?,
        unread_bytes: read("LAMPORT_LIMIT_UNREAD_BYTES", defaults.unread_bytes, highest)?,
        report_bytes: read("LAMPORT_LIMIT_REPORT_BYTES", defaults.report_bytes, highest)?,
    })
}

/// Reads how the node removes what deleted contexts stored from the environment.
fn reclaim() -> Result<ReclaimSettings, Box<dyn Error>> {
    let defaults = ReclaimSettings::default();
    Ok(ReclaimSettings {
        batch_rows: match optional("LAMPORT_RECLAIM_BATCH_ROWS") {
            Some(value) => value
                .parse()
                .ok()
                .filter(|rows| *rows > 0)
                .ok_or_else(|| format!("LAMPORT_RECLAIM_BATCH_ROWS is not a positive number: {value}"))?,
            None => defaults.batch_rows,
        },
        pause: milliseconds("LAMPORT_RECLAIM_PAUSE_MS", defaults.pause)?,
        interval: milliseconds("LAMPORT_RECLAIM_INTERVAL_MS", defaults.interval)?,
    })
}

/// Reads how the node takes part in the leadership of contexts from the environment.
fn leaders() -> Result<LeaderSettings, Box<dyn Error>> {
    let defaults = LeaderSettings::default();
    Ok(LeaderSettings {
        election_interval: milliseconds("LAMPORT_ELECTION_INTERVAL_MS", defaults.election_interval)?,
        leader_wait: milliseconds("LAMPORT_LEADER_WAIT_MS", defaults.leader_wait)?,
        session_timeout: milliseconds("LAMPORT_LEADER_SESSION_TIMEOUT_MS", defaults.session_timeout)?,
        balance: flag("LAMPORT_LEADER_BALANCING", defaults.balance)?,
    })
}

/// Reads an optional setting from `variable`: `None` if it is not set or empty.
fn optional(variable: &str) -> Option<String> {
    std::env::var(variable).ok().filter(|value| !value.is_empty())
}

/// Reads how tokens of the identity provider are checked from the environment.
fn jwt() -> Result<JwtSettings, Box<dyn Error>> {
    let defaults = JwtSettings::default();
    Ok(JwtSettings {
        key_sources: ["LAMPORT_JWT_KEY_SOURCE1", "LAMPORT_JWT_KEY_SOURCE2"]
            .into_iter()
            .filter_map(optional)
            .collect(),
        refresh_interval: milliseconds("LAMPORT_JWT_KEY_REFRESH_MS", defaults.refresh_interval)?,
        permissions_claim: optional("LAMPORT_JWT_PERMISSIONS_CLAIM").unwrap_or(defaults.permissions_claim),
        permissions_regex: optional("LAMPORT_JWT_PERMISSIONS_REGEX"),
        audience: optional("LAMPORT_JWT_AUDIENCE"),
        issuer: optional("LAMPORT_JWT_ISSUER"),
        key_source_tls: ClientTls {
            root_cas: optional("LAMPORT_JWT_KEY_SOURCE_CA_CERT")
                .map(PathBuf::from)
                .into_iter()
                .collect(),
            ..ClientTls::default()
        },
    })
}

/// Says whether the setting `variable` names the default implementation (`default`) or none
/// (unset or empty), as Temporal's authorizer and claim mapper settings do.
fn chosen(variable: &str, value: Option<String>) -> Result<bool, String> {
    match value.map(|value| value.to_ascii_lowercase()).as_deref() {
        None => Ok(false),
        Some("default") => Ok(true),
        Some(other) => Err(format!("{variable} is not empty or default: {other}")),
    }
}

/// How the settings say callers are identified.
#[derive(Debug, PartialEq, Eq)]
enum Identified {
    /// Not at all: every call is allowed.
    Open,
    /// By the shared tokens, of client calls and of management calls.
    BySharedTokens { application: String, admin: String },
    /// By the tokens of an identity provider.
    ByIdentityProvider,
}

/// The settings that say how tokens of an identity provider are checked.
const TOKEN_SETTINGS: [&str; 8] = [
    "LAMPORT_JWT_KEY_SOURCE1",
    "LAMPORT_JWT_KEY_SOURCE2",
    "LAMPORT_JWT_KEY_SOURCE_CA_CERT",
    "LAMPORT_JWT_KEY_REFRESH_MS",
    "LAMPORT_JWT_PERMISSIONS_CLAIM",
    "LAMPORT_JWT_PERMISSIONS_REGEX",
    "LAMPORT_JWT_AUDIENCE",
    "LAMPORT_JWT_ISSUER",
];

/// Says how callers are identified, from what `setting` gives for a variable.
///
/// By the identity provider's tokens when both the authorizer and the claim mapper are
/// `default`; by shared tokens when an access token is set; and not at all when nothing of
/// either is set. The two are alternatives.
///
/// # Errors
///
/// Returns what is missing if one of the two is set by half, because whoever set that half
/// meant callers to be checked, and without the rest none would be. Also if both are set.
fn identified(setting: impl Fn(&str) -> Option<String>) -> Result<Identified, String> {
    let authorizer = chosen("LAMPORT_AUTH_AUTHORIZER", setting("LAMPORT_AUTH_AUTHORIZER"))?;
    let claim_mapper = chosen("LAMPORT_AUTH_CLAIM_MAPPER", setting("LAMPORT_AUTH_CLAIM_MAPPER"))?;
    let application = setting("LAMPORT_ACCESS_TOKEN");
    let admin = setting("LAMPORT_ADMIN_TOKEN");
    if authorizer || claim_mapper {
        let token = [(&application, "LAMPORT_ACCESS_TOKEN"), (&admin, "LAMPORT_ADMIN_TOKEN")]
            .into_iter()
            .find_map(|(token, variable)| token.is_some().then_some(variable));
        if let Some(token) = token {
            return Err(format!(
                "{token} and LAMPORT_AUTH_AUTHORIZER or LAMPORT_AUTH_CLAIM_MAPPER are alternatives: set the \
                 shared tokens or those two"
            ));
        }
    }
    match (authorizer, claim_mapper) {
        (true, true) => return Ok(Identified::ByIdentityProvider),
        (true, false) => {
            return Err(
                "LAMPORT_AUTH_AUTHORIZER is default and LAMPORT_AUTH_CLAIM_MAPPER is not: \
                 without a claim mapper every caller may do everything. Set both to default"
                    .to_owned(),
            );
        }
        (false, true) => {
            return Err(
                "LAMPORT_AUTH_CLAIM_MAPPER is default and LAMPORT_AUTH_AUTHORIZER is not: \
                 without an authorizer no call is refused. Set both to default"
                    .to_owned(),
            );
        }
        (false, false) => {}
    }
    if let Some(variable) = TOKEN_SETTINGS.into_iter().find(|variable| setting(variable).is_some()) {
        return Err(format!(
            "{variable} is set, and tokens of an identity provider are not checked: set LAMPORT_AUTH_AUTHORIZER \
             and LAMPORT_AUTH_CLAIM_MAPPER to default, in place of the shared tokens if those are set, or remove \
             {variable}"
        ));
    }
    match (application, admin) {
        (Some(application), admin) => Ok(Identified::BySharedTokens {
            admin: admin.unwrap_or_else(|| application.clone()),
            application,
        }),
        (None, Some(_)) => Err("LAMPORT_ADMIN_TOKEN is set and LAMPORT_ACCESS_TOKEN is not: \
             without the access token no caller is checked. Set both"
            .to_owned()),
        (None, None) => Ok(Identified::Open),
    }
}

/// Reads who may call the server from the environment, and warns if that is anyone.
async fn access() -> Result<Access, Box<dyn Error>> {
    let identified = identified(optional)?;
    if identified == Identified::Open {
        tracing::warn!(
            name: "server.access.open",
            "access is open: every caller may do everything, in every context. To check callers, set \
             LAMPORT_AUTH_AUTHORIZER and LAMPORT_AUTH_CLAIM_MAPPER to default, with the keys of an identity provider",
        );
    }
    Ok(match identified {
        Identified::Open => Access::open(),
        Identified::BySharedTokens { application, admin } => Access::restricted(application, admin),
        Identified::ByIdentityProvider => Access::oidc(&jwt()?).await?,
    })
}

/// Reads a flag from `variable`: `true` or `false`, or `default` if it is not set.
fn flag(variable: &str, default: bool) -> Result<bool, Box<dyn Error>> {
    match optional(variable) {
        Some(value) => Ok(value
            .parse()
            .map_err(|error| format!("{variable} is not true or false: {error}"))?),
        None => Ok(default),
    }
}

/// Reads the files of a certificate and its key from `cert` and `key`, which are set
/// together or not at all.
fn key_pair(cert: &str, key: &str) -> Result<Option<KeyPairFiles>, Box<dyn Error>> {
    match (optional(cert), optional(key)) {
        (Some(certificate), Some(private)) => Ok(Some(KeyPairFiles {
            cert: certificate.into(),
            key: private.into(),
        })),
        (None, None) => Ok(None),
        _ => Err(format!("{cert} and {key} are set together or not at all").into()),
    }
}

/// The TLS settings that apply only once the node has a certificate.
const TLS_SETTINGS: [&str; 8] = [
    "LAMPORT_TLS_CLIENT1_CA_CERT",
    "LAMPORT_TLS_CLIENT2_CA_CERT",
    "LAMPORT_TLS_REQUIRE_CLIENT_AUTH",
    "LAMPORT_TLS_HTTP_REQUIRE_CLIENT_AUTH",
    "LAMPORT_TLS_SERVER_CA_CERT",
    "LAMPORT_TLS_INTERNODE_CERT",
    "LAMPORT_TLS_INTERNODE_KEY",
    "LAMPORT_TLS_INTERNODE_SERVER_NAME",
];

/// Reads how the node speaks TLS from the environment.
///
/// With a certificate, the gRPC and HTTP listeners speak TLS, and so do the calls the node
/// sends on to the other nodes, which then must too.
fn tls() -> Result<Tls, Box<dyn Error>> {
    let Some(certificate) = key_pair("LAMPORT_TLS_FRONTEND_CERT", "LAMPORT_TLS_FRONTEND_KEY")? else {
        if let Some(variable) = TLS_SETTINGS.into_iter().find(|variable| optional(variable).is_some()) {
            return Err(format!("{variable} needs LAMPORT_TLS_FRONTEND_CERT and LAMPORT_TLS_FRONTEND_KEY").into());
        }
        return Ok(Tls::default());
    };
    let clients: Vec<PathBuf> = ["LAMPORT_TLS_CLIENT1_CA_CERT", "LAMPORT_TLS_CLIENT2_CA_CERT"]
        .into_iter()
        .filter_map(optional)
        .map(PathBuf::from)
        .collect();
    let nodes = optional("LAMPORT_TLS_SERVER_CA_CERT").map(PathBuf::from);
    // The other nodes present certificates of the nodes' authority when they send calls on.
    let grpc = ServerTls {
        identity: certificate.clone(),
        client_cas: clients.iter().cloned().chain(nodes.clone()).collect(),
        require_client_auth: flag("LAMPORT_TLS_REQUIRE_CLIENT_AUTH", false)?,
    };
    // A browser that is asked for a certificate asks its user, so the HTTP listener asks
    // only where it requires one.
    let http_requires = flag("LAMPORT_TLS_HTTP_REQUIRE_CLIENT_AUTH", false)?;
    let http = ServerTls {
        identity: certificate.clone(),
        client_cas: if http_requires { clients } else { Vec::new() },
        require_client_auth: http_requires,
    };
    let internode = ClientTls {
        root_cas: nodes.into_iter().collect(),
        identity: Some(key_pair("LAMPORT_TLS_INTERNODE_CERT", "LAMPORT_TLS_INTERNODE_KEY")?.unwrap_or(certificate)),
        server_name: optional("LAMPORT_TLS_INTERNODE_SERVER_NAME"),
    };
    Ok(Tls {
        grpc: Some(grpc),
        http: Some(http),
        internode: Some(internode),
    })
}

/// Lets the process have as many files open as it may. Every connection takes one.
///
/// Docker and systemd start it with 1024, and leave it to the process to ask for more.
#[cfg(unix)]
fn raise_open_files() {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

    /// The most files a process may have open on macOS, whatever its limit says.
    const OPEN_MAX: u64 = 10_240;

    let limit = getrlimit(Resource::Nofile);
    let most = if cfg!(target_vendor = "apple") {
        Some(limit.maximum.map_or(OPEN_MAX, |maximum| maximum.min(OPEN_MAX)))
    } else {
        limit.maximum
    };
    // Without a number there is no limit.
    let (before, after) = (limit.current.unwrap_or(u64::MAX), most.unwrap_or(u64::MAX));
    if before >= after {
        return;
    }
    let raised = Rlimit { current: most, ..limit };
    match setrlimit(Resource::Nofile, raised) {
        Ok(()) => tracing::info!(
            name: "server.open_files.raised",
            before,
            after,
            "raised the limit of open files from {{before}} to {{after}}",
        ),
        Err(error) => tracing::warn!(
            name: "server.open_files.kept",
            before,
            error = %error,
            "cannot raise the limit of open files; there can be fewer than {{before}} connections",
        ),
    }
}

/// Completes when the process is asked to stop.
async fn stop_signal() {
    let interrupt = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let terminate = async {
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(mut signal) => {
                    signal.recv().await;
                }
                Err(_) => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = interrupt => {}
            () = terminate => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ignored = interrupt.await;
    }
}

/// How to use the binary, for `--help` and for arguments it does not understand.
const USAGE: &str = "usage: lamport                           a node on PostgreSQL (LAMPORT_DATABASE_URL)\n       \
                     lamport start-dev [--db-file PATH]  a development server: one process, its data in \
                     memory or in PATH";

/// What the command line asks for.
#[derive(Debug, PartialEq, Eq)]
enum Mode {
    /// A node on PostgreSQL.
    Node,
    /// A development server with its data in the file, or in memory.
    Development(Option<PathBuf>),
    /// The usage, and nothing else.
    Help,
}

/// Reads what the command line asks for.
fn mode(mut arguments: impl Iterator<Item = String>) -> Result<Mode, String> {
    let Some(command) = arguments.next() else {
        return Ok(Mode::Node);
    };
    match command.as_str() {
        "-h" | "--help" | "help" => Ok(Mode::Help),
        "start-dev" => {
            let mut file = None;
            while let Some(argument) = arguments.next() {
                match argument.as_str() {
                    "--db-file" => {
                        let path = arguments.next().ok_or("--db-file needs a path")?;
                        file = Some(PathBuf::from(path));
                    }
                    other => return Err(format!("start-dev does not take {other}")),
                }
            }
            Ok(Mode::Development(file))
        }
        other => Err(format!("unknown command {other}")),
    }
}

/// Builds the configuration of a node on PostgreSQL.
fn node() -> Result<Config, Box<dyn Error>> {
    let database_url = optional("LAMPORT_DATABASE_URL").ok_or("LAMPORT_DATABASE_URL is not set")?;
    let host_name = setting_or("LAMPORT_HOST_NAME", "localhost");
    Ok(Config {
        database: Database::Postgres {
            url: database_url,
            replica_url: optional("LAMPORT_REPLICA_DATABASE_URL"),
            connections: match optional("LAMPORT_DATABASE_MAX_CONNECTIONS") {
                Some(value) => Some(
                    value
                        .parse()
                        .ok()
                        .filter(|connections| *connections > 0)
                        .ok_or_else(|| format!("LAMPORT_DATABASE_MAX_CONNECTIONS is not a positive number: {value}"))?,
                ),
                None => None,
            },
            event_cache: match optional("LAMPORT_EVENT_CACHE_MB") {
                Some(value) => Some(
                    value
                        .parse::<usize>()
                        .ok()
                        .and_then(|megabytes| megabytes.checked_mul(1 << 20))
                        .ok_or_else(|| format!("LAMPORT_EVENT_CACHE_MB is not a number of MiB: {value}"))?,
                ),
                None => None,
            },
        },
        grpc_addr: listens_on("LAMPORT_GRPC_PORT", DEFAULT_GRPC_PORT)?,
        http_addr: listens_on("LAMPORT_HTTP_PORT", DEFAULT_HTTP_PORT)?,
        metrics_addr: listens_on("LAMPORT_METRICS_PORT", DEFAULT_METRICS_PORT)?,
        node_name: name_of_node(optional("LAMPORT_NODE_NAME"), machine_name()),
        internal_grpc_port: port(
            "LAMPORT_INTERNAL_GRPC_PORT",
            optional("LAMPORT_INTERNAL_GRPC_PORT").as_deref(),
        )?,
        internal_host_name: setting_or("LAMPORT_INTERNAL_HOST_NAME", &host_name),
        // Read once telemetry is up, so that reading the identity provider's keys is logged.
        access: Access::open(),
        tls: tls()?,
        #[cfg(feature = "ui")]
        sso: lamport_server::SsoSettings::from_env()?,
        processors: processors()?,
        leaders: leaders()?,
        clients: clients()?,
        commands: commands()?,
        queries: queries()?,
        limits: limits()?,
        append_durability: append_durability()?,
        reclaim: reclaim()?,
        shutdown_delay: milliseconds("LAMPORT_SHUTDOWN_DELAY_MS", Duration::ZERO)?,
        shutdown_drain: milliseconds("LAMPORT_SHUTDOWN_DRAIN_MS", DEFAULT_SHUTDOWN_DRAIN)?,
        host_name,
    })
}

/// Builds the configuration of a development server with its data in `file`, or in memory.
///
/// It is a node of its own: it tells clients to stay where they are, keeps whatever it leads,
/// and has no address for other nodes, because there are none.
fn development(file: Option<PathBuf>) -> Result<Config, Box<dyn Error>> {
    let host_name = setting_or("LAMPORT_HOST_NAME", "localhost");
    Ok(Config {
        database: Database::Embedded { path: file },
        grpc_addr: listens_on("LAMPORT_GRPC_PORT", DEFAULT_GRPC_PORT)?,
        http_addr: listens_on("LAMPORT_HTTP_PORT", DEFAULT_HTTP_PORT)?,
        metrics_addr: listens_on("LAMPORT_METRICS_PORT", DEFAULT_METRICS_PORT)?,
        node_name: setting_or("LAMPORT_NODE_NAME", DEFAULT_NODE_NAME),
        internal_grpc_port: None,
        internal_host_name: host_name.clone(),
        // Read once telemetry is up, so that reading the identity provider's keys is logged.
        access: Access::open(),
        tls: tls()?,
        #[cfg(feature = "ui")]
        sso: lamport_server::SsoSettings::from_env()?,
        processors: processors()?,
        leaders: LeaderSettings {
            balance: false,
            ..LeaderSettings::default()
        },
        clients: ClientSettings {
            auto_balancing: false,
            ..ClientSettings::default()
        },
        commands: commands()?,
        queries: queries()?,
        limits: limits()?,
        append_durability: append_durability()?,
        reclaim: reclaim()?,
        shutdown_delay: milliseconds("LAMPORT_SHUTDOWN_DELAY_MS", Duration::ZERO)?,
        shutdown_drain: milliseconds("LAMPORT_SHUTDOWN_DRAIN_MS", DEFAULT_SHUTDOWN_DRAIN)?,
        host_name,
    })
}

/// The allocator of the whole process.
///
/// A node allocates on every thread at once, for every event it reads and sends, and the
/// system's allocator made those threads wait for each other: with it, reads of tagged
/// events ran out of the node's CPU well before they ran out of the database's.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> ExitCode {
    let ended = tokio::runtime::Runtime::new().map_err(Box::from).and_then(|runtime| {
        let ended = runtime.block_on(run());
        // Dropped, it would wait for every thread that is blocked, as looking up the name of
        // the database blocks one for as long as the resolver takes.
        runtime.shutdown_background();
        ended
    });
    match ended {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            // Returned from here, it would be printed as it is written in the source.
            eprintln!("Error: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Runs what the command line asks for until it ends or is asked to stop.
async fn run() -> Result<(), Box<dyn Error>> {
    lamport_server::security::tls::install_default_provider();
    let config = match mode(std::env::args().skip(1)).map_err(|error| format!("{error}\n{USAGE}"))? {
        Mode::Help => {
            println!("{USAGE}");
            return Ok(());
        }
        Mode::Node => node()?,
        Mode::Development(file) => development(file)?,
    };

    let telemetry = lamport_telemetry::init(&Identity {
        service_name: "lamport",
        instance: config.node_name.clone(),
        version: env!("CARGO_PKG_VERSION"),
    })?;
    if telemetry.exporting() {
        tracing::info!(name: "server.telemetry.exporting", "exporting metrics, traces, and logs over OTLP");
    }
    #[cfg(unix)]
    raise_open_files();

    if let Database::Embedded { path } = &config.database {
        let kept = path.as_ref().map_or_else(
            || "in memory; nothing is kept".to_owned(),
            |path| format!("in {}", path.display()),
        );
        tracing::info!(
            name: "server.development",
            kept,
            "development server: one process, its data {{kept}}; not for production, never part of a cluster",
        );
    }
    let starting = async {
        let access = access().await?;
        Ok::<_, Box<dyn Error>>(lamport_server::start(Config { access, ..config }).await?)
    };
    let stop = stop_signal();
    tokio::pin!(stop);
    let running = tokio::select! {
        // First, so that it listens for the signal from here on. As the first process of a
        // container, the server gets none that it does not listen for, and the start waits for
        // as long as the database or another node's migration takes.
        biased;
        () = &mut stop => {
            tracing::info!(name: "server.stopping", "stop requested before the server had started");
            telemetry.shutdown();
            return Ok(());
        }
        running = starting => running?,
    };
    let stopped = running.run_until(stop).await;
    telemetry.shutdown();
    stopped?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{Identified, Mode, identified, limit, machine_name, mode, name_of_node, port};

    /// How callers are identified with `settings`, each a variable and its value.
    fn identified_with(settings: &[(&str, &str)]) -> Result<Identified, String> {
        identified(|variable| {
            let value = settings.iter().find(|(name, _)| *name == variable)?.1;
            // As the environment is read: an empty value is none.
            (!value.is_empty()).then(|| value.to_owned())
        })
    }

    /// The message with which `settings` keep a server from starting.
    fn refused(settings: &[(&str, &str)]) -> String {
        identified_with(settings).expect_err("the server does not start")
    }

    const AUTHORIZER: (&str, &str) = ("LAMPORT_AUTH_AUTHORIZER", "default");
    const CLAIM_MAPPER: (&str, &str) = ("LAMPORT_AUTH_CLAIM_MAPPER", "default");
    const KEYS: (&str, &str) = ("LAMPORT_JWT_KEY_SOURCE1", "file:///keys.json");

    #[test]
    fn callers_are_identified_by_one_complete_set_of_settings() {
        assert_eq!(identified_with(&[]), Ok(Identified::Open));
        assert_eq!(
            identified_with(&[("LAMPORT_AUTH_AUTHORIZER", ""), ("LAMPORT_ADMIN_TOKEN", "")]),
            Ok(Identified::Open),
            "an empty setting is none"
        );
        assert_eq!(
            identified_with(&[("LAMPORT_ACCESS_TOKEN", "a")]),
            Ok(Identified::BySharedTokens {
                application: "a".to_owned(),
                admin: "a".to_owned()
            })
        );
        assert_eq!(
            identified_with(&[("LAMPORT_ACCESS_TOKEN", "a"), ("LAMPORT_ADMIN_TOKEN", "b")]),
            Ok(Identified::BySharedTokens {
                application: "a".to_owned(),
                admin: "b".to_owned()
            })
        );
        assert_eq!(
            identified_with(&[AUTHORIZER, CLAIM_MAPPER, KEYS, ("LAMPORT_JWT_ISSUER", "https://idp")]),
            Ok(Identified::ByIdentityProvider)
        );
        assert_eq!(
            identified_with(&[("LAMPORT_AUTH_AUTHORIZER", "Default"), CLAIM_MAPPER]),
            Ok(Identified::ByIdentityProvider)
        );
        assert!(refused(&[("LAMPORT_AUTH_AUTHORIZER", "custom"), CLAIM_MAPPER]).contains("LAMPORT_AUTH_AUTHORIZER"));
    }

    #[test]
    fn settings_of_an_identity_provider_set_by_half_name_what_is_missing() {
        let message = refused(&[AUTHORIZER, KEYS]);
        assert!(message.contains("LAMPORT_AUTH_CLAIM_MAPPER is not"), "{message}");
        let message = refused(&[CLAIM_MAPPER, KEYS]);
        assert!(message.contains("LAMPORT_AUTH_AUTHORIZER is not"), "{message}");
        // What says how tokens are checked says nothing without the two that turn the check on.
        for variable in [
            "LAMPORT_JWT_KEY_SOURCE1",
            "LAMPORT_JWT_KEY_SOURCE2",
            "LAMPORT_JWT_KEY_SOURCE_CA_CERT",
            "LAMPORT_JWT_KEY_REFRESH_MS",
            "LAMPORT_JWT_PERMISSIONS_CLAIM",
            "LAMPORT_JWT_PERMISSIONS_REGEX",
            "LAMPORT_JWT_AUDIENCE",
            "LAMPORT_JWT_ISSUER",
        ] {
            for others in [&[][..], &[("LAMPORT_ACCESS_TOKEN", "a")]] {
                let message = refused(&[&[(variable, "set")], others].concat());
                assert!(message.starts_with(&format!("{variable} is set")), "{message}");
                assert!(message.contains("LAMPORT_AUTH_AUTHORIZER"), "{message}");
                assert!(message.contains("LAMPORT_AUTH_CLAIM_MAPPER"), "{message}");
                // True beside shared tokens as well, which are checked, and with a way out.
                assert!(message.contains("of an identity provider are not checked"), "{message}");
                assert!(message.contains(&format!("or remove {variable}")), "{message}");
            }
        }
    }

    #[test]
    fn shared_tokens_set_by_half_name_what_is_missing() {
        let message = refused(&[("LAMPORT_ADMIN_TOKEN", "b")]);
        assert!(message.contains("LAMPORT_ACCESS_TOKEN is not"), "{message}");
    }

    #[test]
    fn shared_tokens_and_an_identity_provider_are_alternatives() {
        for token in ["LAMPORT_ACCESS_TOKEN", "LAMPORT_ADMIN_TOKEN"] {
            for provider in [&[AUTHORIZER, CLAIM_MAPPER][..], &[AUTHORIZER], &[CLAIM_MAPPER]] {
                let message = refused(&[&[(token, "a")], provider].concat());
                assert!(message.contains("alternatives"), "{message}");
                assert!(message.contains(token), "{message}");
            }
        }
    }

    fn parsed(arguments: &[&str]) -> Result<Mode, String> {
        mode(arguments.iter().map(|argument| (*argument).to_owned()))
    }

    #[test]
    fn the_command_line_chooses_a_node_or_a_development_server() {
        assert_eq!(parsed(&[]), Ok(Mode::Node));
        assert_eq!(parsed(&["start-dev"]), Ok(Mode::Development(None)));
        assert_eq!(
            parsed(&["start-dev", "--db-file", "dev.db"]),
            Ok(Mode::Development(Some(PathBuf::from("dev.db"))))
        );
        assert_eq!(parsed(&["--help"]), Ok(Mode::Help));
        parsed(&["start-dev", "--db-file"]).unwrap_err();
        parsed(&["start-dev", "--join", "other"]).unwrap_err();
        parsed(&["serve"]).unwrap_err();
    }

    #[test]
    fn a_node_without_a_name_goes_by_that_of_its_machine() {
        let machine = || Some("machine".to_owned());
        assert_eq!(name_of_node(Some("node-1".to_owned()), machine()), "node-1");
        assert_eq!(name_of_node(None, machine()), "machine");
        assert_eq!(name_of_node(None, None), "lamport");
    }

    #[cfg(unix)]
    #[test]
    fn a_machine_has_the_name_it_says() {
        let said = std::process::Command::new("uname").arg("-n").output().unwrap().stdout;
        assert_eq!(machine_name().unwrap(), String::from_utf8(said).unwrap().trim());
    }

    /// Kubernetes sets `LAMPORT_GRPC_PORT` to such an address for a Service named `lamport-grpc`.
    #[test]
    fn a_port_is_a_number_and_the_address_of_a_service_is_none() {
        let read = |text| port("LAMPORT_GRPC_PORT", text);
        assert_eq!(read(None), Ok(None));
        assert_eq!(read(Some("8125")), Ok(Some(8125)));
        assert_eq!(read(Some("tcp://10.96.0.12:8124")), Ok(None));
        for refused in ["65536", "-1", "grpc", "8125 ", "10.96.0.12:8124"] {
            let error = read(Some(refused)).expect_err(refused);
            assert!(error.starts_with("LAMPORT_GRPC_PORT is not a port: "), "{error}");
        }
    }

    #[test]
    fn a_limit_is_a_number_from_one_to_the_highest_it_may_be() {
        let read = |text| limit("LAMPORT_LIMIT_X", text, 64, 256);
        assert_eq!(read(None), Ok(64));
        assert_eq!(read(Some("1")), Ok(1));
        assert_eq!(read(Some("256")), Ok(256));
        for refused in ["0", "257", "-1", "many", "99999999999999999999999"] {
            let error = read(Some(refused)).expect_err(refused);
            assert_eq!(
                error,
                format!("LAMPORT_LIMIT_X is not a number from 1 to 256: {refused}")
            );
        }
    }
}

//! Every setting of a server, once.
//!
//! The comment of a field is also the description of the setting in the documentation and in the template,
//! so it is written for operators. `x-env` is the environment variable. A setting without a default has an example.

use std::fmt;
use std::net::Ipv6Addr;
use std::num::NonZeroU16;
use std::path::PathBuf;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Longest time that a setting can have, in milliseconds: one year.
const LONGEST_MS: u64 = 365 * 24 * 60 * 60 * 1000;

/// Bytes of the largest message other than an append. It has to fit into the limits for messages.
const LARGEST_MESSAGE: u64 = 4 * 1024 * 1024;

/// Bytes before an event in an append at most.
const EVENT_PREFIX: u64 = 6;

/// A text that no message shows.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(transparent)]
pub struct Secret(String);

impl Secret {
    /// Returns the text itself.
    #[must_use]
    pub fn reveal(&self) -> &str {
        &self.0
    }
}

impl From<String> for Secret {
    fn from(text: String) -> Self {
        Self(text)
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(...)")
    }
}

/// The settings of a Lamport server.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    /// Ports of the server.
    pub listen: Listen,
    /// Who can call the server. Without these settings, every client can do everything.
    pub access: Access,
    /// Database of the server.
    pub database: Database,
    /// Commands and their handlers.
    pub commands: Commands,
    /// Queries and their handlers.
    pub queries: Queries,
    /// Events.
    pub events: Events,
    /// Limits for clients.
    pub limits: Limits,
    /// Removal of what deleted contexts stored.
    pub reclaim: Reclaim,
    /// Shutdown of the server.
    pub shutdown: Shutdown,
    /// Metrics and traces of the server.
    pub telemetry: Telemetry,
    /// Log of the server.
    pub log: Log,
}

/// Ports of the server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Listen {
    /// Port for gRPC, on every IPv4 network interface.
    #[schemars(range(min = 1), extend("x-env" = "LAMPORT_GRPC_PORT"))]
    pub grpc_port: u16,
    /// Port for the health checks, the metrics and the log level over HTTP, on every IPv4 network interface.
    #[schemars(range(min = 1), extend("x-env" = "LAMPORT_METRICS_PORT"))]
    pub metrics_port: u16,
    /// Encryption of the gRPC port.
    pub grpc_tls: GrpcTls,
}

impl Default for Listen {
    fn default() -> Self {
        Self {
            grpc_port: 19780,
            metrics_port: 19782,
            grpc_tls: GrpcTls::default(),
        }
    }
}

/// Encryption of the gRPC port.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct GrpcTls {
    /// Certificate that the server presents to clients, with its intermediate certificates, as PEM. Turns TLS on.
    #[schemars(extend("x-env" = "LAMPORT_GRPC_TLS_CERT_FILE"), example = "/certs/server.pem")]
    pub cert_file: Option<PathBuf>,
    /// Private key of `listen.grpc_tls.cert_file`, as PEM.
    #[schemars(extend("x-env" = "LAMPORT_GRPC_TLS_KEY_FILE"), example = "/certs/server.key")]
    pub key_file: Option<PathBuf>,
    /// Authorities for client certificates, as PEM. With it, each client needs a certificate of one of them.
    #[schemars(extend("x-env" = "LAMPORT_GRPC_TLS_CLIENT_CA_FILE"), example = "/certs/clients-ca.pem")]
    pub client_ca_file: Option<PathBuf>,
    /// Time between two checks of the files for renewed certificates. With 0, they are read only at the start.
    #[schemars(range(max = LONGEST_MS), extend("x-env" = "LAMPORT_GRPC_TLS_REFRESH_INTERVAL_MS"))]
    pub refresh_interval_ms: u64,
}

/// Who can call the server. Without these settings, every client can do everything.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Access {
    /// Token that clients share, for development and tests. Has the role `write` for the whole system.
    #[schemars(extend("x-env" = "LAMPORT_ACCESS_TOKEN"), example = &"a-long-random-text")]
    pub token: Option<Secret>,
    /// Token with the role `admin` for the whole system. Without it, `access.token` has that role.
    #[schemars(extend("x-env" = "LAMPORT_ADMIN_TOKEN"), example = &"another-long-random-text")]
    pub admin_token: Option<Secret>,
    /// Identity provider (OIDC) whose tokens identify clients, in place of shared tokens.
    pub identity_provider: IdentityProvider,
}

/// Identity provider (OIDC) whose tokens identify clients, in place of shared tokens.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct IdentityProvider {
    /// Addresses of the keys of the identity provider (JWKS), separated by commas in the variable. Turns on its tokens.
    #[schemars(
        extend("x-env" = "LAMPORT_JWT_KEY_SOURCES"),
        extend("examples" = [["https://idp.example.com/realms/lamport/protocol/openid-connect/certs"]])
    )]
    pub key_sources: Vec<String>,
    /// Time between two reads of the keys. With 0, they aren't read again after the first successful read.
    #[schemars(range(max = LONGEST_MS), extend("x-env" = "LAMPORT_JWT_KEY_REFRESH_INTERVAL_MS"))]
    pub key_refresh_interval_ms: u64,
    /// Authorities for the certificates of the key sources, as PEM. Without it, those of the system.
    #[schemars(extend("x-env" = "LAMPORT_JWT_CA_FILE"), example = "/certs/idp-ca.pem")]
    pub ca_file: Option<PathBuf>,
    /// Issuer (`iss`) that each token names. Required with key sources.
    #[schemars(extend("x-env" = "LAMPORT_JWT_ISSUER"), example = "https://idp.example.com/realms/lamport")]
    pub issuer: Option<String>,
    /// Audience (`aud`) that each token names. Without it, the audience is not checked.
    #[schemars(extend("x-env" = "LAMPORT_JWT_AUDIENCE"), example = &"lamport")]
    pub audience: Option<String>,
    /// Claim with the list of permissions.
    #[schemars(extend("x-env" = "LAMPORT_JWT_PERMISSIONS_CLAIM"))]
    pub permissions_claim: String,
    /// Regular expression for a whole permission, with the groups `context` and `role`, instead of `<context>:<role>`.
    #[schemars(
        extend("x-env" = "LAMPORT_JWT_PERMISSIONS_REGEX"),
        example = "lamport-(?<context>.+)-(?<role>[a-z_]+)"
    )]
    pub permissions_regex: Option<String>,
}

impl Default for IdentityProvider {
    fn default() -> Self {
        Self {
            key_sources: Vec::new(),
            key_refresh_interval_ms: 60_000,
            ca_file: None,
            issuer: None,
            audience: None,
            permissions_claim: "permissions".to_owned(),
            permissions_regex: None,
        }
    }
}

/// Database of the server. A development server uses none of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Database {
    /// Host and port of PostgreSQL, or the folder of its Unix socket. Required, except by `lamport start-dev`.
    #[schemars(extend("x-env" = "LAMPORT_DATABASE_ADDRESS"), example = "localhost:5432")]
    pub address: Option<String>,
    /// Name of the database.
    #[schemars(extend("x-env" = "LAMPORT_DATABASE_NAME"))]
    pub name: String,
    /// User that signs in. `lamport schema update` needs one that can create tables.
    #[schemars(extend("x-env" = "LAMPORT_DATABASE_USER"))]
    pub user: String,
    /// Password of the user.
    #[schemars(extend("x-env" = "LAMPORT_DATABASE_PASSWORD"), example = &"secret")]
    pub password: Option<Secret>,
    /// Program that prints the password, in place of `database.password`.
    pub password_command: PasswordCommand,
    /// Encryption of the connections.
    pub tls: Tls,
    /// Connections to PostgreSQL for statements. Further statements wait in the server.
    // The maximum is that of `max_connections` in PostgreSQL.
    #[schemars(range(min = 1, max = 262_143), extend("x-env" = "LAMPORT_DATABASE_MAX_CONNECTIONS"))]
    pub max_connections: u32,
}

impl Default for Database {
    fn default() -> Self {
        Self {
            address: None,
            name: "lamport".to_owned(),
            user: "lamport".to_owned(),
            password: None,
            password_command: PasswordCommand::default(),
            tls: Tls::default(),
            max_connections: 12,
        }
    }
}

impl Database {
    /// Returns the host, or the folder of the Unix socket, and the port. `None` if the address is missing or wrong.
    #[must_use]
    pub fn endpoint(&self) -> Option<(&str, u16)> {
        let address = self.address.as_deref()?;
        let (host, port) = match address.rsplit_once(':') {
            Some((host, port)) if !address.ends_with(']') => (host, port.parse::<NonZeroU16>().ok()?.get()),
            _ => (address, 5432),
        };
        if let Some(bare) = host.strip_prefix('[').and_then(|host| host.strip_suffix(']')) {
            return bare.parse::<Ipv6Addr>().is_ok().then_some((bare, port));
        }
        let is_name = !host.is_empty() && !host.contains([':', '/', '@', ' ']);
        (is_name || host.starts_with('/')).then_some((host, port))
    }
}

/// Program that prints the password of the database.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct PasswordCommand {
    /// Program that prints the password, in place of `database.password`. It runs again when the password is refused.
    #[schemars(example = "/usr/local/bin/database-password")]
    pub command: Option<String>,
    /// Arguments of the program.
    #[schemars(extend("examples" = [["--user", "lamport"]]))]
    pub args: Vec<String>,
}

/// Encryption of the connections to the database.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Tls {
    /// Use of TLS. Only `verify-full` checks the certificate. `prefer` connects without TLS if the database has none.
    #[schemars(extend("x-env" = "LAMPORT_DATABASE_TLS_MODE"))]
    pub mode: TlsMode,
    /// Certificates of further authorities to trust, as PEM, for `verify-full`. Those of the system are always trusted.
    #[schemars(extend("x-env" = "LAMPORT_DATABASE_TLS_CA_FILE"), example = "/certs/ca.pem")]
    pub ca_file: Option<PathBuf>,
    /// Certificate that the server presents to the database, as PEM.
    #[schemars(extend("x-env" = "LAMPORT_DATABASE_TLS_CERT_FILE"), example = "/certs/client.pem")]
    pub cert_file: Option<PathBuf>,
    /// Private key of `database.tls.cert_file`, as PEM.
    #[schemars(extend("x-env" = "LAMPORT_DATABASE_TLS_KEY_FILE"), example = "/certs/client.key")]
    pub key_file: Option<PathBuf>,
}

/// Use of TLS for the connections to the database, as in PostgreSQL's own clients.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum TlsMode {
    /// Never.
    Disable,
    /// If the database supports it.
    #[default]
    Prefer,
    /// Always, without a check of the certificate.
    Require,
    /// Always, with a check of the certificate and of the host name in it.
    VerifyFull,
}

/// Commands and their handlers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Commands {
    /// Longest timeout that a sender can set for a command, in milliseconds.
    #[schemars(range(min = 1, max = LONGEST_MS), extend("x-env" = "LAMPORT_COMMAND_TIMEOUT_MS"))]
    pub timeout_ms: u64,
}

impl Default for Commands {
    fn default() -> Self {
        Self { timeout_ms: 300_000 }
    }
}

/// Queries and their handlers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Queries {
    /// Longest timeout that a sender can set for each result of a query, in milliseconds.
    #[schemars(range(min = 1, max = LONGEST_MS), extend("x-env" = "LAMPORT_QUERY_TIMEOUT_MS"))]
    pub timeout_ms: u64,
}

impl Default for Queries {
    fn default() -> Self {
        Self { timeout_ms: 300_000 }
    }
}

/// Events.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Events {
    /// When an append is confirmed. With `deferred`, a crash of the database can lose the latest appends.
    #[schemars(extend("x-env" = "LAMPORT_APPEND_DURABILITY"))]
    pub append_durability: AppendDurability,
}

/// When an append is confirmed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum AppendDurability {
    /// Once it is on disk.
    #[default]
    Flushed,
    /// Once it is in the log of the database, before that is on disk.
    Deferred,
}

/// Limits for clients.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    /// Connections that are open at once, of all clients.
    #[schemars(range(min = 1, max = u32::MAX), extend("x-env" = "LAMPORT_LIMIT_CONNECTIONS"))]
    pub connections: u32,
    /// Bytes of incomplete messages, of all clients. At least the largest append, by default about 68 MiB.
    #[schemars(range(min = LARGEST_MESSAGE), extend("x-env" = "LAMPORT_LIMIT_RECEIVING_BYTES"))]
    pub receiving_bytes: u64,
    /// Bytes of unread messages of more than 32 KiB, of all clients.
    #[schemars(range(min = LARGEST_MESSAGE), extend("x-env" = "LAMPORT_LIMIT_SENDING_BYTES"))]
    pub sending_bytes: u64,
    /// Bytes of unread results and updates of one query.
    #[schemars(range(min = LARGEST_MESSAGE), extend("x-env" = "LAMPORT_LIMIT_UNREAD_BYTES"))]
    pub unread_bytes: u64,
    /// Bytes of unread results and updates of all queries.
    #[schemars(range(min = LARGEST_MESSAGE), extend("x-env" = "LAMPORT_LIMIT_UNREAD_TOTAL_BYTES"))]
    pub unread_total_bytes: u64,
    /// Bytes of commands and queries that wait for a handler, and of open live queries, of all clients.
    #[schemars(range(min = 1), extend("x-env" = "LAMPORT_LIMIT_WAITING_CALL_BYTES"))]
    pub waiting_call_bytes: u64,
    /// Bytes of appends and snapshots that wait for the database, of all clients.
    #[schemars(range(min = 1), extend("x-env" = "LAMPORT_LIMIT_WAITING_APPEND_BYTES"))]
    pub waiting_append_bytes: u64,
    /// Bytes of new events kept in memory for event streams and consumers, of all contexts. `0` disables the cache.
    #[schemars(extend("x-env" = "LAMPORT_LIMIT_NEW_EVENTS_CACHE_BYTES"))]
    pub new_events_cache_bytes: u64,
    /// Bytes of events that reads returned, kept in memory for repeated reads, of all contexts. `0` disables the cache.
    #[schemars(extend("x-env" = "LAMPORT_LIMIT_READ_CACHE_BYTES"))]
    pub read_cache_bytes: u64,
    /// Command or query names that one handler can subscribe to.
    #[schemars(range(min = 1), extend("x-env" = "LAMPORT_LIMIT_SUBSCRIPTIONS"))]
    pub subscriptions: u64,
    /// Events in one append.
    #[schemars(range(min = 1, max = 2_147_483_647), extend("x-env" = "LAMPORT_LIMIT_APPEND_EVENTS"))]
    pub append_events: u64,
    /// Bytes of the events in one append. Each tag and each entry of the metadata counts 128 bytes more.
    // PostgreSQL accepts no message over 1 GiB.
    #[schemars(range(min = 1, max = 536_870_912), extend("x-env" = "LAMPORT_LIMIT_APPEND_BYTES"))]
    pub append_bytes: u64,
    /// Tags and names in the criteria of one append, read, event stream or subscription.
    // Each criterion is a query within a query. The stack of PostgreSQL holds 6,000 of them, and not 8,192.
    #[schemars(range(min = 1, max = 4_096), extend("x-env" = "LAMPORT_LIMIT_CRITERIA_TERMS"))]
    pub criteria_terms: u64,
    /// Segments of one subscription.
    // A subscription with more could exceed the 4 MiB that clients accept in a message.
    #[schemars(range(min = 1, max = 1_024), extend("x-env" = "LAMPORT_LIMIT_SEGMENTS"))]
    pub segments: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            connections: 1_000,
            receiving_bytes: 256 * 1024 * 1024,
            sending_bytes: 256 * 1024 * 1024,
            unread_bytes: 64 * 1024 * 1024,
            unread_total_bytes: 256 * 1024 * 1024,
            waiting_call_bytes: 256 * 1024 * 1024,
            waiting_append_bytes: 256 * 1024 * 1024,
            new_events_cache_bytes: 256 * 1024 * 1024,
            read_cache_bytes: 256 * 1024 * 1024,
            subscriptions: 10_000,
            append_events: 10_000,
            append_bytes: 64 * 1024 * 1024,
            criteria_terms: 1_024,
            segments: 1_024,
        }
    }
}

impl Limits {
    /// Returns the size of the largest append as a message, in bytes.
    pub(crate) fn largest_append(&self) -> u64 {
        self.append_bytes + self.append_events * EVENT_PREFIX + LARGEST_MESSAGE
    }
}

/// Removal of what deleted contexts stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Reclaim {
    /// Rows of a deleted context that one transaction removes at most.
    #[schemars(range(min = 1, max = i64::MAX), extend("x-env" = "LAMPORT_RECLAIM_BATCH_ROWS"))]
    pub batch_rows: i64,
}

impl Default for Reclaim {
    fn default() -> Self {
        Self { batch_rows: 5_000 }
    }
}

/// Shutdown of the server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Shutdown {
    /// Longest time for running calls to finish during a shutdown, in milliseconds.
    #[schemars(range(min = 1, max = LONGEST_MS), extend("x-env" = "LAMPORT_SHUTDOWN_DRAIN_MS"))]
    pub drain_ms: u64,
}

impl Default for Shutdown {
    fn default() -> Self {
        Self { drain_ms: 10_000 }
    }
}

/// Metrics and traces of the server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Telemetry {
    /// Whether the server collects metrics and serves them for Prometheus at `/metrics`.
    #[schemars(extend("x-env" = "LAMPORT_PROMETHEUS"))]
    pub prometheus: bool,
    /// Export over OpenTelemetry.
    pub otlp: Otlp,
}

impl Default for Telemetry {
    fn default() -> Self {
        Self {
            prometheus: true,
            otlp: Otlp::default(),
        }
    }
}

/// Export over OpenTelemetry, with OTLP over gRPC.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Otlp {
    /// Whether the server exports metrics over OpenTelemetry.
    #[schemars(extend("x-env" = "LAMPORT_OTLP_METRICS"))]
    pub metrics: bool,
    /// Whether the server exports traces over OpenTelemetry.
    #[schemars(extend("x-env" = "LAMPORT_OTLP_TRACES"))]
    pub traces: bool,
    /// URL of the collector, for OTLP over gRPC. The connection uses TLS with `https`.
    #[schemars(extend("x-env" = "OTEL_EXPORTER_OTLP_ENDPOINT"))]
    pub endpoint: String,
    /// Headers of each export, such as a token, as `name=value,name=value`. Values are percent-encoded.
    #[schemars(extend("x-env" = "OTEL_EXPORTER_OTLP_HEADERS"), example = "authorization=Bearer%20secret")]
    pub headers: Option<Secret>,
    /// Certificates of further authorities to trust, as PEM, for `https`. Those of the system are always trusted.
    #[schemars(extend("x-env" = "OTEL_EXPORTER_OTLP_CERTIFICATE"), example = "/certs/ca.pem")]
    pub ca_file: Option<PathBuf>,
    /// Name of the server in the exported metrics and traces.
    #[schemars(extend("x-env" = "OTEL_SERVICE_NAME"))]
    pub service_name: String,
}

impl Default for Otlp {
    fn default() -> Self {
        Self {
            metrics: false,
            traces: false,
            endpoint: "http://localhost:4317".to_owned(),
            headers: None,
            ca_file: None,
            service_name: "lamport".to_owned(),
        }
    }
}

/// Log of the server, on the standard error stream.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Log {
    /// Most detailed level that the server logs, until it is changed over HTTP.
    #[schemars(extend("x-env" = "LAMPORT_LOG_LEVEL"))]
    pub level: LogLevel,
    /// Form of a line. With `json`, each line is a JSON object.
    #[schemars(extend("x-env" = "LAMPORT_LOG_FORMAT"))]
    pub format: LogFormat,
}

/// How detailed a log is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum LogLevel {
    /// Everything.
    Trace,
    /// What a developer follows the server with.
    Debug,
    /// What the server does.
    #[default]
    Info,
    /// What an operator should look at.
    Warn,
    /// What has failed.
    Error,
    /// Nothing.
    Off,
}

/// Form of a line of the log.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum LogFormat {
    /// For people, with colors in a terminal.
    #[default]
    Text,
    /// One JSON object for each line.
    Json,
}

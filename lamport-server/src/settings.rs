//! What a server needs to start.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use lamport_config::{AppendDurability, Settings};
use lamport_frontend::{EventLimits, ReceiveLimits};
use lamport_gateway::{Limits, QueryLimits};
use lamport_persistence::{Database, Durability, Password, PostgresServer, StoreSettings, Tls, TlsMode};
use lamport_security::{AccessControl, IdentityProvider};
use lamport_telemetry::{Headers, Otlp};

/// What a server needs to start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// Where the server keeps its data. In memory by default.
    pub database: Database,
    /// The address for gRPC. Port 19780 on every IPv4 interface by default.
    pub address: SocketAddr,
    /// The address for the health checks and the metrics over HTTP. Port 19782 on every IPv4 interface by default.
    pub metrics_address: SocketAddr,
    /// TLS on the address for gRPC. Without it by default.
    pub tls: Option<GrpcTls>,
    /// Who can call the server. Everyone by default.
    pub access: AccessControl,
    /// Connections that can be open at once. 1,000 by default.
    pub connections: u32,
    /// The limits of the command bus.
    pub limits: Limits,
    /// The limits of the query bus.
    pub queries: QueryLimits,
    /// How events are appended, and how many stay in memory.
    pub store: StoreSettings,
    /// The limits of an append and of criteria.
    pub events: EventLimits,
    /// Rows of a deleted context that one transaction removes at most. 5,000 by default.
    pub reclaim_rows: i64,
    /// The limits for messages that clients don't complete.
    pub receive: ReceiveLimits,
    /// Bytes of the large messages that clients don't read, of all clients. 256 MiB by default.
    pub sending_bytes: usize,
    /// How long handlers can finish the commands and queries that they received, once the server shuts down. 10
    /// seconds by default.
    pub drain: Duration,
    /// When the server closes the connection of a client that doesn't respond.
    pub keepalive: Keepalive,
    /// Whether the server collects metrics, and serves them for Prometheus. True by default.
    pub prometheus: bool,
    /// What the process exports over OpenTelemetry. Nothing by default. The server itself only reads metrics for it,
    /// and [`lamport_telemetry::export`] exports them.
    pub otlp: Otlp,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            database: Database::Embedded { path: None },
            address: SocketAddr::from(([0, 0, 0, 0], 19780)),
            metrics_address: SocketAddr::from(([0, 0, 0, 0], 19782)),
            tls: None,
            access: AccessControl::Open,
            connections: 1_000,
            limits: Limits::default(),
            queries: QueryLimits::default(),
            store: StoreSettings::default(),
            events: EventLimits::default(),
            reclaim_rows: 5_000,
            receive: ReceiveLimits::default(),
            sending_bytes: 256 * 1024 * 1024,
            drain: Duration::from_secs(10),
            keepalive: Keepalive::default(),
            prometheus: true,
            otlp: Otlp::default(),
        }
    }
}

/// The files for TLS on the address for gRPC, as PEM.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrpcTls {
    /// The certificate of the server, with its intermediate certificates.
    pub cert_file: PathBuf,
    /// The private key of the certificate.
    pub key_file: PathBuf,
    /// The authorities for client certificates. With it, each client needs a certificate of one of them.
    pub client_ca_file: Option<PathBuf>,
    /// Time between two checks of the files for renewed certificates. Without it, they are read only at the start.
    pub refresh_interval: Option<Duration>,
}

/// How a server detects that a client is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Keepalive {
    /// Time without traffic until the server sends a ping. 5 seconds by default.
    pub interval: Duration,
    /// Time that the client has to respond, to start HTTP/2 on a new connection, and to accept more data. 10
    /// seconds by default.
    pub timeout: Duration,
}

impl Default for Keepalive {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(5),
            timeout: Duration::from_secs(10),
        }
    }
}

/// Returns the PostgreSQL database that `settings` name, if they name one.
#[must_use]
pub fn postgres(settings: &lamport_config::Database) -> Option<Database> {
    let (host, port) = settings.endpoint()?;
    let command = &settings.password_command;
    let password = match (&settings.password, &command.command) {
        (Some(password), _) => Password::Fixed(password.reveal().to_owned()),
        (None, Some(program)) => Password::Command {
            program: program.clone(),
            args: command.args.clone(),
        },
        (None, None) => Password::None,
    };
    let tls = &settings.tls;
    Some(Database::Postgres(PostgresServer {
        host: host.to_owned(),
        port,
        name: settings.name.clone(),
        user: settings.user.clone(),
        password,
        tls: Tls {
            mode: match tls.mode {
                lamport_config::TlsMode::Disable => TlsMode::Disable,
                lamport_config::TlsMode::Prefer => TlsMode::Prefer,
                lamport_config::TlsMode::Require => TlsMode::Require,
                lamport_config::TlsMode::VerifyFull => TlsMode::VerifyFull,
            },
            ca_file: tls.ca_file.clone(),
            cert_file: tls.cert_file.clone(),
            key_file: tls.key_file.clone(),
        },
        connections: settings.max_connections,
    }))
}

/// Returns the files for TLS that `settings` name, if they name a certificate and its key.
fn grpc_tls(settings: &lamport_config::GrpcTls) -> Option<GrpcTls> {
    let refresh = settings.refresh_interval_ms;
    Some(GrpcTls {
        cert_file: settings.cert_file.clone()?,
        key_file: settings.key_file.clone()?,
        client_ca_file: settings.client_ca_file.clone(),
        refresh_interval: (refresh > 0).then(|| Duration::from_millis(refresh)),
    })
}

/// Returns who can call the server by `settings`.
#[must_use]
pub fn access(settings: &lamport_config::Access) -> AccessControl {
    let text = |token: &lamport_config::Secret| token.reveal().to_owned();
    if let Some(application) = &settings.token {
        return AccessControl::SharedTokens {
            application: text(application),
            admin: settings.admin_token.as_ref().map(text),
        };
    }
    let provider = &settings.identity_provider;
    let Some(issuer) = &provider.issuer else {
        return AccessControl::Open;
    };
    let refresh = provider.key_refresh_interval_ms;
    AccessControl::IdentityProvider(IdentityProvider {
        key_sources: provider.key_sources.clone(),
        key_refresh_interval: (refresh > 0).then(|| Duration::from_millis(refresh)),
        ca_file: provider.ca_file.clone(),
        issuer: issuer.clone(),
        audience: provider.audience.clone(),
        permissions_claim: provider.permissions_claim.clone(),
        permissions_regex: provider.permissions_regex.clone(),
    })
}

impl Config {
    /// Returns what a server with these `settings` needs, and with its data in `database`.
    #[must_use]
    pub fn new(settings: &Settings, database: Database) -> Self {
        // A limit above the memory of the machine is no limit.
        let size = |number: u64| usize::try_from(number).unwrap_or(usize::MAX);
        let mut config = Self {
            database,
            ..Self::default()
        };
        config.address.set_port(settings.listen.grpc_port);
        config.metrics_address.set_port(settings.listen.metrics_port);
        config.tls = grpc_tls(&settings.listen.grpc_tls);
        config.access = access(&settings.access);
        config.connections = settings.limits.connections;
        config.limits.timeout = Duration::from_millis(settings.commands.timeout_ms);
        config.limits.queued_bytes = size(settings.limits.waiting_call_bytes);
        config.limits.subscriptions = size(settings.limits.subscriptions);
        config.queries.timeout = Duration::from_millis(settings.queries.timeout_ms);
        config.queries.subscriptions = size(settings.limits.subscriptions);
        config.queries.unread_bytes = size(settings.limits.unread_bytes);
        config.queries.unread_total_bytes = size(settings.limits.unread_total_bytes);
        config.store = StoreSettings {
            durability: match settings.events.append_durability {
                AppendDurability::Flushed => Durability::Flushed,
                AppendDurability::Deferred => Durability::Deferred,
            },
            waiting_bytes: size(settings.limits.waiting_append_bytes),
            new_events_cache_bytes: size(settings.limits.new_events_cache_bytes),
            read_cache_bytes: size(settings.limits.read_cache_bytes),
        };
        config.events = EventLimits {
            append_events: size(settings.limits.append_events),
            append_bytes: size(settings.limits.append_bytes),
            criteria_terms: size(settings.limits.criteria_terms),
            segments: size(settings.limits.segments),
        };
        config.reclaim_rows = settings.reclaim.batch_rows;
        config.receive.bytes = size(settings.limits.receiving_bytes);
        config.sending_bytes = size(settings.limits.sending_bytes);
        config.drain = Duration::from_millis(settings.shutdown.drain_ms);
        config.prometheus = settings.telemetry.prometheus;
        let otlp = &settings.telemetry.otlp;
        let headers = otlp.headers.as_ref().map(|headers| headers.reveal().to_owned());
        config.otlp = Otlp {
            metrics: otlp.metrics,
            traces: otlp.traces,
            endpoint: otlp.endpoint.clone(),
            headers: Headers(headers.unwrap_or_default()),
            ca_file: otlp.ca_file.clone(),
            service_name: otlp.service_name.clone(),
        };
        config
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use lamport_config::{
        AppendDurability, Commands, Events, Limits, Listen, Log, Purpose, Queries, Reclaim, Settings, Shutdown,
        Telemetry,
    };
    use lamport_frontend::{EventLimits, MAX_MESSAGE_BYTES};
    use lamport_persistence::{Database, Durability, Password, PostgresServer, Tls, TlsMode};
    use lamport_security::{AccessControl, IdentityProvider};
    use lamport_telemetry::{Headers, Otlp};

    use super::{Config, postgres};

    #[test]
    fn the_defaults_are_those_of_the_docs() {
        let settings = Settings::default();
        assert_eq!(postgres(&settings.database), None);
        let database = lamport_config::Database {
            address: Some("localhost".to_owned()),
            ..settings.database.clone()
        };
        assert_eq!(postgres(&database), Some(Database::Postgres(PostgresServer::default())));
        let config = Config::new(&settings, Database::Embedded { path: None });
        assert_eq!(config, Config::default());
        assert_eq!(config.address.to_string(), "0.0.0.0:19780");
        assert_eq!(config.metrics_address.to_string(), "0.0.0.0:19782");
        assert_eq!(config.receive.timeout, Duration::from_secs(30));
        assert_eq!(config.keepalive.interval, Duration::from_secs(5));
        assert_eq!(config.keepalive.timeout, Duration::from_secs(10));
    }

    #[test]
    fn a_command_can_print_the_password() {
        let settings = lamport_config::Database {
            address: Some("db".to_owned()),
            password_command: lamport_config::PasswordCommand {
                command: Some("print".to_owned()),
                args: vec!["a".to_owned()],
            },
            ..lamport_config::Database::default()
        };
        let Some(Database::Postgres(server)) = postgres(&settings) else {
            panic!("the settings have an address");
        };
        let expected = Password::Command {
            program: "print".to_owned(),
            args: vec!["a".to_owned()],
        };
        assert_eq!(server.password, expected);
    }

    #[test]
    fn each_setting_reaches_the_server() {
        let settings = Settings {
            listen: Listen {
                grpc_port: 1,
                metrics_port: 21,
                grpc_tls: lamport_config::GrpcTls {
                    cert_file: Some("/server".into()),
                    key_file: Some("/server-key".into()),
                    client_ca_file: Some("/clients".into()),
                    refresh_interval_ms: 22,
                },
            },
            access: lamport_config::Access::default(),
            database: lamport_config::Database {
                address: Some("db:12".to_owned()),
                name: "events".to_owned(),
                user: "me".to_owned(),
                password: Some("secret".to_owned().into()),
                password_command: lamport_config::PasswordCommand::default(),
                tls: lamport_config::Tls {
                    mode: lamport_config::TlsMode::VerifyFull,
                    ca_file: Some("/ca".into()),
                    cert_file: Some("/cert".into()),
                    key_file: Some("/key".into()),
                },
                max_connections: 13,
            },
            commands: Commands { timeout_ms: 2 },
            queries: Queries { timeout_ms: 9 },
            events: Events {
                append_durability: AppendDurability::Deferred,
            },
            limits: Limits {
                connections: 3,
                receiving_bytes: 4,
                sending_bytes: 5,
                unread_bytes: 10,
                unread_total_bytes: 11,
                waiting_call_bytes: 6,
                waiting_append_bytes: 12,
                new_events_cache_bytes: 18,
                read_cache_bytes: 20,
                subscriptions: 7,
                append_events: 13,
                append_bytes: 14,
                criteria_terms: 15,
                segments: 17,
            },
            reclaim: Reclaim { batch_rows: 16 },
            shutdown: Shutdown { drain_ms: 8 },
            telemetry: Telemetry {
                prometheus: false,
                ..Telemetry::default()
            },
            log: Log::default(),
        };
        let database = postgres(&settings.database).unwrap();
        let config = Config::new(&settings, database);
        let expected = PostgresServer {
            host: "db".to_owned(),
            port: 12,
            name: "events".to_owned(),
            user: "me".to_owned(),
            password: Password::Fixed("secret".to_owned()),
            tls: Tls {
                mode: TlsMode::VerifyFull,
                ca_file: Some("/ca".into()),
                cert_file: Some("/cert".into()),
                key_file: Some("/key".into()),
            },
            connections: 13,
        };
        assert_eq!(config.database, Database::Postgres(expected));
        assert_eq!(config.address.port(), 1);
        assert_eq!(config.metrics_address.port(), 21);
        let tls = config.tls.unwrap();
        let files = (tls.cert_file, tls.key_file, tls.client_ca_file.unwrap());
        assert_eq!(files, ("/server".into(), "/server-key".into(), "/clients".into()));
        assert_eq!(tls.refresh_interval, Some(Duration::from_millis(22)));
        assert_eq!(config.limits.timeout, Duration::from_millis(2));
        assert_eq!(config.connections, 3);
        assert_eq!(config.receive.bytes, 4);
        assert_eq!(config.sending_bytes, 5);
        assert_eq!(config.limits.queued_bytes, 6);
        assert_eq!(config.limits.subscriptions, 7);
        assert_eq!(config.queries.timeout, Duration::from_millis(9));
        assert_eq!(config.queries.subscriptions, 7);
        assert_eq!(config.queries.unread_bytes, 10);
        assert_eq!(config.queries.unread_total_bytes, 11);
        assert_eq!(config.store.durability, Durability::Deferred);
        assert_eq!(config.store.waiting_bytes, 12);
        assert_eq!(config.store.new_events_cache_bytes, 18);
        assert_eq!(config.store.read_cache_bytes, 20);
        assert_eq!(config.events.append_events, 13);
        assert_eq!(config.events.append_bytes, 14);
        assert_eq!(config.events.criteria_terms, 15);
        assert_eq!(config.events.segments, 17);
        assert_eq!(config.reclaim_rows, 16);
        assert_eq!(config.drain, Duration::from_millis(8));
        assert!(!config.prometheus);
    }

    #[test]
    fn the_shared_tokens_reach_the_server() {
        let mut settings = Settings::default();
        settings.access.token = Some("app".to_owned().into());
        let access = |settings: &Settings| Config::new(settings, Database::Embedded { path: None }).access;
        let tokens = |admin: Option<&str>| AccessControl::SharedTokens {
            application: "app".to_owned(),
            admin: admin.map(str::to_owned),
        };
        assert_eq!(access(&settings), tokens(None));
        settings.access.admin_token = Some("admin".to_owned().into());
        assert_eq!(access(&settings), tokens(Some("admin")));
    }

    #[test]
    fn the_identity_provider_reaches_the_server() {
        let mut settings = Settings::default();
        settings.access.identity_provider = lamport_config::IdentityProvider {
            key_sources: vec!["https://idp/keys".to_owned()],
            key_refresh_interval_ms: 1,
            ca_file: Some("/idp-ca".into()),
            issuer: Some("https://idp".to_owned()),
            audience: Some("lamport".to_owned()),
            permissions_claim: "roles".to_owned(),
            permissions_regex: Some("a".to_owned()),
        };
        let mut expected = IdentityProvider {
            key_sources: vec!["https://idp/keys".to_owned()],
            key_refresh_interval: Some(Duration::from_millis(1)),
            ca_file: Some("/idp-ca".into()),
            issuer: "https://idp".to_owned(),
            audience: Some("lamport".to_owned()),
            permissions_claim: "roles".to_owned(),
            permissions_regex: Some("a".to_owned()),
        };
        let access = |settings: &Settings| Config::new(settings, Database::Embedded { path: None }).access;
        assert_eq!(access(&settings), AccessControl::IdentityProvider(expected.clone()));
        settings.access.identity_provider.key_refresh_interval_ms = 0;
        expected.key_refresh_interval = None;
        assert_eq!(access(&settings), AccessControl::IdentityProvider(expected));
    }

    #[test]
    fn each_setting_of_the_export_reaches_the_server() {
        let mut settings = Settings::default();
        settings.telemetry.otlp = lamport_config::Otlp {
            metrics: true,
            traces: true,
            endpoint: "http://collector:4317".to_owned(),
            headers: Some("a=b".to_owned().into()),
            ca_file: Some("/otlp-ca".into()),
            service_name: "orders".to_owned(),
        };
        let config = Config::new(&settings, Database::Embedded { path: None });
        let expected = Otlp {
            metrics: true,
            traces: true,
            endpoint: "http://collector:4317".to_owned(),
            headers: Headers("a=b".to_owned()),
            ca_file: Some("/otlp-ca".into()),
            service_name: "orders".to_owned(),
        };
        assert_eq!(config.otlp, expected);
    }

    /// `lamport-config` can't refer to the protocol, so it repeats the sizes.
    #[test]
    fn the_limits_for_messages_leave_room_for_the_largest_one() {
        let load = |variables: &[(&str, usize)]| {
            let variable = |name: &str| {
                let value = variables.iter().find(|(variable, _)| *variable == name);
                value
                    .map(|(_, bytes)| bytes.to_string())
                    .ok_or(std::env::VarError::NotPresent)
            };
            lamport_config::load(None, variable, Purpose::Server)
        };
        for name in [
            "LAMPORT_LIMIT_SENDING_BYTES",
            "LAMPORT_LIMIT_UNREAD_BYTES",
            "LAMPORT_LIMIT_UNREAD_TOTAL_BYTES",
        ] {
            load(&[(name, MAX_MESSAGE_BYTES)]).unwrap();
            load(&[(name, MAX_MESSAGE_BYTES - 1)]).unwrap_err();
        }
        for (append_events, append_bytes) in [(10_000, 64 * 1024 * 1024), (1, 1), (2_147_483_647, 536_870_912)] {
            let limits = EventLimits {
                append_events,
                append_bytes,
                ..EventLimits::default()
            };
            let load = |receiving| {
                load(&[
                    ("LAMPORT_LIMIT_APPEND_EVENTS", append_events),
                    ("LAMPORT_LIMIT_APPEND_BYTES", append_bytes),
                    ("LAMPORT_LIMIT_RECEIVING_BYTES", receiving),
                ])
            };
            load(limits.largest_append()).unwrap();
            load(limits.largest_append() - 1).unwrap_err();
        }
    }
}

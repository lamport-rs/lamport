//! What a server needs to start.

use std::net::SocketAddr;
use std::time::Duration;

use lamport_config::Settings;
use lamport_frontend::ReceiveLimits;
use lamport_gateway::{Limits, QueryLimits};
use lamport_persistence::{Database, Password, PostgresServer, Tls, TlsMode};

/// What a server needs to start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// Where the server keeps its data. In memory by default.
    pub database: Database,
    /// The address for gRPC. Port 19780 on every IPv4 interface by default.
    pub address: SocketAddr,
    /// Connections that can be open at once. 1,000 by default.
    pub connections: u32,
    /// The limits of the command bus.
    pub limits: Limits,
    /// The limits of the query bus.
    pub queries: QueryLimits,
    /// The limits for messages that clients don't complete.
    pub receive: ReceiveLimits,
    /// Bytes of the large messages that clients don't read, of all clients. 256 MiB by default.
    pub sending_bytes: usize,
    /// How long handlers can finish the commands and queries that they received, once the server shuts down. 10
    /// seconds by default.
    pub drain: Duration,
    /// When the server closes the connection of a client that doesn't respond.
    pub keepalive: Keepalive,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            database: Database::Embedded { path: None },
            address: SocketAddr::from(([0, 0, 0, 0], 19780)),
            connections: 1_000,
            limits: Limits::default(),
            queries: QueryLimits::default(),
            receive: ReceiveLimits::default(),
            sending_bytes: 256 * 1024 * 1024,
            drain: Duration::from_secs(10),
            keepalive: Keepalive::default(),
        }
    }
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
        config.connections = settings.limits.connections;
        config.limits.timeout = Duration::from_millis(settings.commands.timeout_ms);
        config.limits.queued_bytes = size(settings.limits.waiting_call_bytes);
        config.limits.subscriptions = size(settings.limits.subscriptions);
        config.queries.timeout = Duration::from_millis(settings.queries.timeout_ms);
        config.queries.subscriptions = size(settings.limits.subscriptions);
        config.queries.unread_bytes = size(settings.limits.unread_bytes);
        config.queries.unread_total_bytes = size(settings.limits.unread_total_bytes);
        config.receive.bytes = size(settings.limits.receiving_bytes);
        config.sending_bytes = size(settings.limits.sending_bytes);
        config.drain = Duration::from_millis(settings.shutdown.drain_ms);
        config
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use lamport_config::{Commands, Limits, Listen, Purpose, Queries, Settings, Shutdown};
    use lamport_frontend::MAX_MESSAGE_BYTES;
    use lamport_persistence::{Database, Password, PostgresServer, Tls, TlsMode};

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
        assert_eq!(config.receive.timeout, Duration::from_secs(30));
        assert_eq!(config.keepalive.interval, Duration::from_secs(5));
        assert_eq!(config.keepalive.timeout, Duration::from_secs(10));
    }

    #[test]
    fn each_setting_reaches_the_server() {
        let settings = Settings {
            listen: Listen { grpc_port: 1 },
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
            limits: Limits {
                connections: 3,
                receiving_bytes: 4,
                sending_bytes: 5,
                unread_bytes: 10,
                unread_total_bytes: 11,
                waiting_call_bytes: 6,
                subscriptions: 7,
            },
            shutdown: Shutdown { drain_ms: 8 },
        };
        let database = postgres(&settings.database).unwrap();
        let config = Config::new(&settings, database);
        let mut expected = PostgresServer {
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
        assert_eq!(config.database, Database::Postgres(expected.clone()));

        let with_command = lamport_config::Database {
            password: None,
            password_command: lamport_config::PasswordCommand {
                command: Some("print".to_owned()),
                args: vec!["a".to_owned()],
            },
            ..settings.database
        };
        expected.password = Password::Command {
            program: "print".to_owned(),
            args: vec!["a".to_owned()],
        };
        assert_eq!(postgres(&with_command), Some(Database::Postgres(expected)));
        assert_eq!(config.address.port(), 1);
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
        assert_eq!(config.drain, Duration::from_millis(8));
    }

    /// `lamport-config` can't refer to the protocol, so it repeats the number.
    #[test]
    fn the_limits_for_messages_leave_room_for_the_largest_one() {
        let load = |bytes: usize| {
            lamport_config::load(
                None,
                |name| match name {
                    "LAMPORT_LIMIT_RECEIVING_BYTES"
                    | "LAMPORT_LIMIT_SENDING_BYTES"
                    | "LAMPORT_LIMIT_UNREAD_BYTES"
                    | "LAMPORT_LIMIT_UNREAD_TOTAL_BYTES" => Ok(bytes.to_string()),
                    _ => Err(std::env::VarError::NotPresent),
                },
                Purpose::Server,
            )
        };
        load(MAX_MESSAGE_BYTES).unwrap();
        load(MAX_MESSAGE_BYTES - 1).unwrap_err();
    }
}

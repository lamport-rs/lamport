//! Where the settings come from, and what is refused.

use std::env::VarError;
use std::ffi::OsString;

use lamport_config::{
    Commands, Database, Limits, Listen, PasswordCommand, Purpose, Queries, Settings, Shutdown, Tls, TlsMode, load,
};

/// The variables that contain a number.
const VARIABLES: [&str; 12] = [
    "LAMPORT_GRPC_PORT",
    "LAMPORT_DATABASE_MAX_CONNECTIONS",
    "LAMPORT_COMMAND_TIMEOUT_MS",
    "LAMPORT_QUERY_TIMEOUT_MS",
    "LAMPORT_LIMIT_CONNECTIONS",
    "LAMPORT_LIMIT_RECEIVING_BYTES",
    "LAMPORT_LIMIT_SENDING_BYTES",
    "LAMPORT_LIMIT_UNREAD_BYTES",
    "LAMPORT_LIMIT_UNREAD_TOTAL_BYTES",
    "LAMPORT_LIMIT_WAITING_CALL_BYTES",
    "LAMPORT_LIMIT_SUBSCRIPTIONS",
    "LAMPORT_SHUTDOWN_DRAIN_MS",
];

fn read(variables: &[(&str, &str)]) -> Result<Settings, String> {
    let settings = load(
        None,
        |name| {
            let found = variables.iter().find(|(known, _)| *known == name);
            found.map(|(_, value)| (*value).to_owned()).ok_or(VarError::NotPresent)
        },
        Purpose::Server,
    );
    settings.map_err(|error| error.to_string())
}

/// The defaults that the documentation states.
fn defaults() -> Settings {
    Settings {
        listen: Listen { grpc_port: 19780 },
        database: Database {
            address: None,
            name: "lamport".to_owned(),
            user: "lamport".to_owned(),
            password: None,
            password_command: PasswordCommand {
                command: None,
                args: Vec::new(),
            },
            tls: Tls {
                mode: TlsMode::Prefer,
                ca_file: None,
                cert_file: None,
                key_file: None,
            },
            max_connections: 12,
        },
        commands: Commands { timeout_ms: 300_000 },
        queries: Queries { timeout_ms: 300_000 },
        limits: Limits {
            connections: 1_000,
            receiving_bytes: 268_435_456,
            sending_bytes: 268_435_456,
            unread_bytes: 67_108_864,
            unread_total_bytes: 268_435_456,
            waiting_call_bytes: 268_435_456,
            subscriptions: 10_000,
        },
        shutdown: Shutdown { drain_ms: 10_000 },
    }
}

#[test]
fn a_setting_without_a_value_has_its_default() {
    assert_eq!(read(&[]).unwrap(), defaults());
    assert_eq!(read(&VARIABLES.map(|name| (name, ""))).unwrap(), defaults());
    assert_eq!(
        read(&[("LAMPORT_DATABASE_PASSWORD", ""), ("LAMPORT_DATABASE_TLS_MODE", "")]).unwrap(),
        defaults()
    );
}

#[test]
fn each_variable_sets_one_value() {
    let settings = read(&[
        ("LAMPORT_GRPC_PORT", "65535"),
        ("LAMPORT_DATABASE_ADDRESS", "db"),
        ("LAMPORT_DATABASE_NAME", "events"),
        ("LAMPORT_DATABASE_USER", "me"),
        ("LAMPORT_DATABASE_PASSWORD", "secret"),
        ("LAMPORT_DATABASE_TLS_MODE", "verify-full"),
        ("LAMPORT_DATABASE_TLS_CA_FILE", "/ca"),
        ("LAMPORT_DATABASE_TLS_CERT_FILE", "/cert"),
        ("LAMPORT_DATABASE_TLS_KEY_FILE", "/key"),
        ("LAMPORT_DATABASE_MAX_CONNECTIONS", "262143"),
        ("LAMPORT_COMMAND_TIMEOUT_MS", "31536000000"),
        ("LAMPORT_QUERY_TIMEOUT_MS", "3"),
        ("LAMPORT_LIMIT_CONNECTIONS", "4294967295"),
        ("LAMPORT_LIMIT_RECEIVING_BYTES", "4194304"),
        ("LAMPORT_LIMIT_SENDING_BYTES", "4194305"),
        ("LAMPORT_LIMIT_UNREAD_BYTES", "4194306"),
        ("LAMPORT_LIMIT_UNREAD_TOTAL_BYTES", "4194307"),
        ("LAMPORT_LIMIT_WAITING_CALL_BYTES", "2"),
        ("LAMPORT_LIMIT_SUBSCRIPTIONS", "18446744073709551615"),
        ("LAMPORT_SHUTDOWN_DRAIN_MS", "1"),
    ]);
    let expected = Settings {
        listen: Listen { grpc_port: 65_535 },
        database: Database {
            address: Some("db".to_owned()),
            name: "events".to_owned(),
            user: "me".to_owned(),
            password: Some("secret".to_owned().into()),
            password_command: PasswordCommand::default(),
            tls: Tls {
                mode: TlsMode::VerifyFull,
                ca_file: Some("/ca".into()),
                cert_file: Some("/cert".into()),
                key_file: Some("/key".into()),
            },
            max_connections: 262_143,
        },
        commands: Commands {
            timeout_ms: 31_536_000_000,
        },
        queries: Queries { timeout_ms: 3 },
        limits: Limits {
            connections: u32::MAX,
            receiving_bytes: 4_194_304,
            sending_bytes: 4_194_305,
            unread_bytes: 4_194_306,
            unread_total_bytes: 4_194_307,
            waiting_call_bytes: 2,
            subscriptions: u64::MAX,
        },
        shutdown: Shutdown { drain_ms: 1 },
    };
    assert_eq!(settings.unwrap(), expected);
}

#[test]
fn a_variable_with_a_value_that_is_no_number_or_out_of_range_is_refused() {
    for name in VARIABLES {
        for value in ["0", "-1", "1.5", "ten", " 1", "1_000", "18446744073709551616"] {
            let error = read(&[(name, value)]).unwrap_err();
            assert!(
                error.starts_with(&format!("{name} must be a whole number")),
                "{name}={value}: {error}"
            );
        }
    }
    for (name, value, range) in [
        ("LAMPORT_GRPC_PORT", "65536", "from 1 to 65535"),
        ("LAMPORT_LIMIT_CONNECTIONS", "4294967296", "from 1 to 4294967295"),
        ("LAMPORT_COMMAND_TIMEOUT_MS", "31536000001", "from 1 to 31536000000"),
        ("LAMPORT_QUERY_TIMEOUT_MS", "31536000001", "from 1 to 31536000000"),
        ("LAMPORT_SHUTDOWN_DRAIN_MS", "31536000001", "from 1 to 31536000000"),
        ("LAMPORT_LIMIT_RECEIVING_BYTES", "4194303", "of at least 4194304"),
        ("LAMPORT_LIMIT_SENDING_BYTES", "4194303", "of at least 4194304"),
        ("LAMPORT_LIMIT_UNREAD_BYTES", "4194303", "of at least 4194304"),
        ("LAMPORT_LIMIT_UNREAD_TOTAL_BYTES", "4194303", "of at least 4194304"),
    ] {
        let error = read(&[(name, value)]).unwrap_err();
        assert_eq!(error, format!("{name} must be a whole number {range}"));
    }
    let not_text = load(None, |_| Err(VarError::NotUnicode(OsString::new())), Purpose::Server).unwrap_err();
    assert!(
        not_text.to_string().starts_with("LAMPORT_GRPC_PORT must be"),
        "{not_text}"
    );
}

#[test]
fn a_variable_with_a_wrong_text_is_refused_without_it() {
    let variable = |name: &str| match name {
        "LAMPORT_DATABASE_PASSWORD" => Err(VarError::NotUnicode(OsString::from("hunter2"))),
        _ => Err(VarError::NotPresent),
    };
    let error = load(None, variable, Purpose::Server).unwrap_err();
    assert_eq!(error.to_string(), "LAMPORT_DATABASE_PASSWORD must be text");
    assert_eq!(
        read(&[("LAMPORT_DATABASE_TLS_MODE", "hunter2")]).unwrap_err(),
        "LAMPORT_DATABASE_TLS_MODE must be one of: disable, prefer, require, verify-full"
    );
}

/// A server on the same machine can need them.
#[test]
fn a_development_server_ignores_the_variables_of_the_database() {
    let variable = |name: &str| match name {
        "LAMPORT_DATABASE_ADDRESS" => Ok("db".to_owned()),
        "LAMPORT_DATABASE_MAX_CONNECTIONS" => Ok("none".to_owned()),
        "LAMPORT_LIMIT_CONNECTIONS" => Ok("5".to_owned()),
        _ => Err(VarError::NotPresent),
    };
    let settings = load(None, variable, Purpose::Development).unwrap();
    assert_eq!(settings.database, Database::default());
    assert_eq!(settings.limits.connections, 5);
}

/// Kubernetes sets `LAMPORT_GRPC_PORT` like this for a Service named `lamport-grpc`.
#[test]
fn a_port_with_the_address_of_a_service_is_ignored() {
    let address = "tcp://10.96.0.12:19780";
    assert_eq!(read(&[("LAMPORT_GRPC_PORT", address)]).unwrap(), defaults());
    read(&[("LAMPORT_LIMIT_CONNECTIONS", address)]).unwrap_err();
}

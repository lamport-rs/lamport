//! Where the settings come from, and what is refused.

use std::env::VarError;
use std::ffi::OsString;

use lamport_config::{
    Access, AppendDurability, Commands, Database, Events, GrpcTls, IdentityProvider, Limits, Listen, Log, LogFormat,
    LogLevel, Otlp, PasswordCommand, Purpose, Queries, Reclaim, Settings, Shutdown, Telemetry, Tls, TlsMode, load,
};

/// The variables that contain a number.
const VARIABLES: [&str; 21] = [
    "LAMPORT_GRPC_PORT",
    "LAMPORT_METRICS_PORT",
    "LAMPORT_DATABASE_MAX_CONNECTIONS",
    "LAMPORT_COMMAND_TIMEOUT_MS",
    "LAMPORT_QUERY_TIMEOUT_MS",
    "LAMPORT_LIMIT_CONNECTIONS",
    "LAMPORT_LIMIT_RECEIVING_BYTES",
    "LAMPORT_LIMIT_SENDING_BYTES",
    "LAMPORT_LIMIT_UNREAD_BYTES",
    "LAMPORT_LIMIT_UNREAD_TOTAL_BYTES",
    "LAMPORT_LIMIT_WAITING_CALL_BYTES",
    "LAMPORT_LIMIT_WAITING_APPEND_BYTES",
    "LAMPORT_LIMIT_NEW_EVENTS_CACHE_BYTES",
    "LAMPORT_LIMIT_READ_CACHE_BYTES",
    "LAMPORT_LIMIT_SUBSCRIPTIONS",
    "LAMPORT_LIMIT_APPEND_EVENTS",
    "LAMPORT_LIMIT_APPEND_BYTES",
    "LAMPORT_LIMIT_CRITERIA_TERMS",
    "LAMPORT_LIMIT_SEGMENTS",
    "LAMPORT_RECLAIM_BATCH_ROWS",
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
        listen: Listen {
            grpc_port: 19780,
            metrics_port: 19782,
            grpc_tls: GrpcTls {
                cert_file: None,
                key_file: None,
                client_ca_file: None,
                refresh_interval_ms: 0,
            },
        },
        access: Access {
            token: None,
            admin_token: None,
            identity_provider: IdentityProvider {
                key_sources: Vec::new(),
                key_refresh_interval_ms: 60_000,
                ca_file: None,
                issuer: None,
                audience: None,
                permissions_claim: "permissions".to_owned(),
                permissions_regex: None,
            },
        },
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
        events: Events {
            append_durability: AppendDurability::Flushed,
        },
        limits: Limits {
            connections: 1_000,
            receiving_bytes: 268_435_456,
            sending_bytes: 268_435_456,
            unread_bytes: 67_108_864,
            unread_total_bytes: 268_435_456,
            waiting_call_bytes: 268_435_456,
            waiting_append_bytes: 268_435_456,
            new_events_cache_bytes: 268_435_456,
            read_cache_bytes: 268_435_456,
            subscriptions: 10_000,
            append_events: 10_000,
            append_bytes: 67_108_864,
            criteria_terms: 1_024,
            segments: 1_024,
        },
        reclaim: Reclaim { batch_rows: 5_000 },
        shutdown: Shutdown { drain_ms: 10_000 },
        telemetry: Telemetry {
            prometheus: true,
            otlp: Otlp {
                metrics: false,
                traces: false,
                endpoint: "http://localhost:4317".to_owned(),
                headers: None,
                ca_file: None,
                service_name: "lamport".to_owned(),
            },
        },
        log: Log {
            level: LogLevel::Info,
            format: LogFormat::Text,
        },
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

/// A value for each variable, other than its default.
const OTHERS: [(&str, &str); 45] = [
    ("LAMPORT_GRPC_PORT", "65535"),
    ("LAMPORT_METRICS_PORT", "65534"),
    ("LAMPORT_GRPC_TLS_CERT_FILE", "/server"),
    ("LAMPORT_GRPC_TLS_KEY_FILE", "/server-key"),
    ("LAMPORT_GRPC_TLS_CLIENT_CA_FILE", "/clients"),
    ("LAMPORT_GRPC_TLS_REFRESH_INTERVAL_MS", "60000"),
    ("LAMPORT_ACCESS_TOKEN", "app-secret"),
    ("LAMPORT_ADMIN_TOKEN", "admin-secret"),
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
    ("LAMPORT_APPEND_DURABILITY", "deferred"),
    // The least for the largest append below.
    ("LAMPORT_LIMIT_RECEIVING_BYTES", "4194323"),
    ("LAMPORT_LIMIT_SENDING_BYTES", "4194305"),
    ("LAMPORT_LIMIT_UNREAD_BYTES", "4194306"),
    ("LAMPORT_LIMIT_UNREAD_TOTAL_BYTES", "4194307"),
    ("LAMPORT_LIMIT_WAITING_CALL_BYTES", "2"),
    ("LAMPORT_LIMIT_WAITING_APPEND_BYTES", "4"),
    ("LAMPORT_LIMIT_NEW_EVENTS_CACHE_BYTES", "0"),
    ("LAMPORT_LIMIT_READ_CACHE_BYTES", "1"),
    ("LAMPORT_LIMIT_SUBSCRIPTIONS", "18446744073709551615"),
    ("LAMPORT_LIMIT_APPEND_EVENTS", "2"),
    ("LAMPORT_LIMIT_APPEND_BYTES", "7"),
    ("LAMPORT_LIMIT_CRITERIA_TERMS", "4096"),
    ("LAMPORT_LIMIT_SEGMENTS", "1023"),
    ("LAMPORT_RECLAIM_BATCH_ROWS", "9223372036854775807"),
    ("LAMPORT_SHUTDOWN_DRAIN_MS", "1"),
    ("LAMPORT_PROMETHEUS", "false"),
    ("LAMPORT_OTLP_METRICS", "true"),
    ("LAMPORT_OTLP_TRACES", "true"),
    ("OTEL_EXPORTER_OTLP_ENDPOINT", "https://collector:4317"),
    ("OTEL_EXPORTER_OTLP_HEADERS", "a=b"),
    ("OTEL_EXPORTER_OTLP_CERTIFICATE", "/otlp-ca"),
    ("OTEL_SERVICE_NAME", "orders"),
    ("LAMPORT_LOG_LEVEL", "trace"),
    ("LAMPORT_LOG_FORMAT", "json"),
];

#[test]
fn each_variable_sets_one_value() {
    let expected = Settings {
        listen: Listen {
            grpc_port: 65_535,
            metrics_port: 65_534,
            grpc_tls: GrpcTls {
                cert_file: Some("/server".into()),
                key_file: Some("/server-key".into()),
                client_ca_file: Some("/clients".into()),
                refresh_interval_ms: 60_000,
            },
        },
        access: Access {
            token: Some("app-secret".to_owned().into()),
            admin_token: Some("admin-secret".to_owned().into()),
            identity_provider: IdentityProvider::default(),
        },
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
        events: Events {
            append_durability: AppendDurability::Deferred,
        },
        limits: Limits {
            connections: u32::MAX,
            receiving_bytes: 4_194_323,
            sending_bytes: 4_194_305,
            unread_bytes: 4_194_306,
            unread_total_bytes: 4_194_307,
            waiting_call_bytes: 2,
            waiting_append_bytes: 4,
            new_events_cache_bytes: 0,
            read_cache_bytes: 1,
            subscriptions: u64::MAX,
            append_events: 2,
            append_bytes: 7,
            criteria_terms: 4_096,
            segments: 1_023,
        },
        reclaim: Reclaim { batch_rows: i64::MAX },
        shutdown: Shutdown { drain_ms: 1 },
        telemetry: Telemetry {
            prometheus: false,
            otlp: Otlp {
                metrics: true,
                traces: true,
                endpoint: "https://collector:4317".to_owned(),
                headers: Some("a=b".to_owned().into()),
                ca_file: Some("/otlp-ca".into()),
                service_name: "orders".to_owned(),
            },
        },
        log: Log {
            level: LogLevel::Trace,
            format: LogFormat::Json,
        },
    };
    assert_eq!(read(&OTHERS).unwrap(), expected);
}

/// They can't be used together with the shared tokens.
#[test]
fn each_variable_of_the_identity_provider_sets_one_value() {
    let read = read(&[
        (
            "LAMPORT_JWT_KEY_SOURCES",
            "https://idp/keys, http://idp:8080/keys,file:///keys",
        ),
        ("LAMPORT_JWT_KEY_REFRESH_INTERVAL_MS", "0"),
        ("LAMPORT_JWT_CA_FILE", "/idp-ca"),
        ("LAMPORT_JWT_ISSUER", "https://idp"),
        ("LAMPORT_JWT_AUDIENCE", "lamport"),
        ("LAMPORT_JWT_PERMISSIONS_CLAIM", "roles"),
        ("LAMPORT_JWT_PERMISSIONS_REGEX", "(?<context>.+)/(?<role>.+)"),
    ]);
    let sources = ["https://idp/keys", "http://idp:8080/keys", "file:///keys"];
    let expected = IdentityProvider {
        key_sources: sources.map(str::to_owned).to_vec(),
        key_refresh_interval_ms: 0,
        ca_file: Some("/idp-ca".into()),
        issuer: Some("https://idp".to_owned()),
        audience: Some("lamport".to_owned()),
        permissions_claim: "roles".to_owned(),
        permissions_regex: Some("(?<context>.+)/(?<role>.+)".to_owned()),
    };
    assert_eq!(read.unwrap().access.identity_provider, expected);
}

#[test]
fn a_variable_with_a_value_that_is_no_number_or_out_of_range_is_refused() {
    for name in VARIABLES {
        for value in ["0", "-1", "1.5", "ten", " 1", "1_000", "18446744073709551616"] {
            if name.ends_with("_CACHE_BYTES") && value == "0" {
                // It disables the cache.
                continue;
            }
            let error = read(&[(name, value)]).unwrap_err();
            assert!(
                error.starts_with(&format!("{name} must be a whole number")),
                "{name}={value}: {error}"
            );
        }
    }
    for (name, value, range) in [
        ("LAMPORT_GRPC_PORT", "65536", "from 1 to 65535"),
        ("LAMPORT_METRICS_PORT", "65536", "from 1 to 65535"),
        ("LAMPORT_LIMIT_CONNECTIONS", "4294967296", "from 1 to 4294967295"),
        ("LAMPORT_COMMAND_TIMEOUT_MS", "31536000001", "from 1 to 31536000000"),
        ("LAMPORT_QUERY_TIMEOUT_MS", "31536000001", "from 1 to 31536000000"),
        ("LAMPORT_SHUTDOWN_DRAIN_MS", "31536000001", "from 1 to 31536000000"),
        ("LAMPORT_LIMIT_RECEIVING_BYTES", "4194303", "of at least 4194304"),
        ("LAMPORT_LIMIT_SENDING_BYTES", "4194303", "of at least 4194304"),
        ("LAMPORT_LIMIT_APPEND_EVENTS", "2147483648", "from 1 to 2147483647"),
        ("LAMPORT_LIMIT_APPEND_BYTES", "536870913", "from 1 to 536870912"),
        ("LAMPORT_LIMIT_CRITERIA_TERMS", "4097", "from 1 to 4096"),
        ("LAMPORT_LIMIT_SEGMENTS", "1025", "from 1 to 1024"),
        (
            "LAMPORT_RECLAIM_BATCH_ROWS",
            "9223372036854775808",
            "from 1 to 9223372036854775807",
        ),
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

#[test]
fn a_switch_is_true_or_false() {
    let of = |value| read(&[("LAMPORT_PROMETHEUS", value)]).map(|settings| settings.telemetry.prometheus);
    assert_eq!(of("true"), Ok(true));
    assert_eq!(of("false"), Ok(false));
    for value in ["TRUE", "1", "no", " true"] {
        let expected = "LAMPORT_PROMETHEUS must be true or false".to_owned();
        assert_eq!(of(value), Err(expected), "{value}");
    }
}

/// The largest append could never arrive otherwise.
#[test]
fn the_largest_append_has_to_fit_into_the_limit_for_incomplete_messages() {
    let least = "71363168";
    read(&[("LAMPORT_LIMIT_RECEIVING_BYTES", least)]).unwrap();
    let too_small = [("LAMPORT_LIMIT_RECEIVING_BYTES", "71363167")];
    let expected = "limits.receiving_bytes must be at least 71363168, the size of the largest append that \
                    limits.append_bytes and limits.append_events allow";
    assert_eq!(read(&too_small).unwrap_err(), expected);
    let smaller_appends = [too_small[0], ("LAMPORT_LIMIT_APPEND_BYTES", "67108863")];
    read(&smaller_appends).unwrap();
    let variable = |name: &str| match name {
        "LAMPORT_LIMIT_RECEIVING_BYTES" => Ok("71363167".to_owned()),
        _ => Err(VarError::NotPresent),
    };
    assert_eq!(
        load(None, variable, Purpose::Development).unwrap_err().to_string(),
        expected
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

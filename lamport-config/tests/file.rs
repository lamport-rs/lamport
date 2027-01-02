//! What a configuration file can contain.

use std::env::VarError;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

use lamport_config::{
    Database, Limits, Listen, Log, LogFormat, LogLevel, PasswordCommand, Purpose, Settings, Tls, TlsMode, load,
};

/// A configuration file that is deleted at the end of the test.
struct File(PathBuf);

impl File {
    fn new(text: &str) -> Self {
        static NUMBER: AtomicU32 = AtomicU32::new(0);
        let number = NUMBER.fetch_add(1, Ordering::Relaxed);
        let name = format!("{}-{number}.yaml", std::process::id());
        let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
        std::fs::write(&path, text).unwrap();
        Self(path)
    }
}

impl Drop for File {
    fn drop(&mut self) {
        std::fs::remove_file(&self.0).unwrap();
    }
}

fn read_with(text: &str, variables: &[(&str, &str)]) -> Result<Settings, String> {
    read_for(Purpose::Server, text, variables)
}

fn read_for(purpose: Purpose, text: &str, variables: &[(&str, &str)]) -> Result<Settings, String> {
    let file = File::new(text);
    let settings = load(
        Some(&file.0),
        |name| {
            let found = variables.iter().find(|(known, _)| *known == name);
            found.map(|(_, value)| (*value).to_owned()).ok_or(VarError::NotPresent)
        },
        purpose,
    );
    settings.map_err(|error| {
        let error = error.to_string();
        // An error about settings that contradict each other can come from a variable, and has no path.
        error
            .strip_prefix(&format!("{}: ", file.0.display()))
            .unwrap_or(&error)
            .to_owned()
    })
}

fn read(text: &str) -> Result<Settings, String> {
    read_with(text, &[])
}

#[test]
fn a_file_sets_what_it_contains_and_a_variable_overrides_it() {
    let text = "listen:\n  grpc_port: 1\nlimits:\n  connections: 2\n  subscriptions: 3\n";
    let mut expected = Settings {
        listen: Listen {
            grpc_port: 1,
            ..Listen::default()
        },
        limits: Limits {
            connections: 2,
            subscriptions: 3,
            ..Limits::default()
        },
        ..Settings::default()
    };
    assert_eq!(read(text).unwrap(), expected);
    let variables = [("LAMPORT_LIMIT_CONNECTIONS", "4"), ("LAMPORT_GRPC_PORT", "")];
    expected.limits.connections = 4;
    assert_eq!(read_with(text, &variables).unwrap(), expected);
}

#[test]
fn a_file_without_settings_gives_the_defaults() {
    for text in ["", "# only a comment\n", "limits: {}\n"] {
        assert_eq!(read(text).unwrap(), Settings::default(), "{text:?}");
    }
}

#[test]
fn a_wrong_value_is_refused_with_its_key_and_range() {
    for value in [
        "0",
        "-1",
        "4294967296",
        "1.5",
        "1e3",
        "1e999",
        ".inf",
        "1_000",
        "\"5\"",
        "ten",
        "true",
        "[5]",
        "{a: 5}",
    ] {
        let error = read(&format!("limits:\n  connections: {value}\n")).unwrap_err();
        assert_eq!(
            error, "limits.connections must be a whole number from 1 to 4294967295",
            "{value}"
        );
    }
    // Also if a variable overrides it.
    let error = read_with("listen:\n  grpc_port: 0\n", &[("LAMPORT_GRPC_PORT", "5")]);
    assert_eq!(
        error.unwrap_err(),
        "listen.grpc_port must be a whole number from 1 to 65535"
    );
}

#[test]
fn a_switch_is_true_or_false() {
    let of =
        |value| read(&format!("telemetry:\n  prometheus: {value}\n")).map(|settings| settings.telemetry.prometheus);
    assert_eq!(of("true"), Ok(true));
    assert_eq!(of("false"), Ok(false));
    for value in ["0", "maybe", "\"true\"", "[true]", "yes", "on", "off"] {
        let expected = "telemetry.prometheus must be true or false";
        assert!(of(value).unwrap_err().ends_with(expected), "{value}");
    }
}

#[test]
fn a_mistake_in_the_form_is_refused_with_its_place() {
    for (text, expected) in [
        ("limits:\n", "limits has no settings"),
        ("limits:\n  connections:\n", "limits.connections has no value"),
        ("limits: 5\n", "limits must contain settings"),
        ("limits\n", "the file must contain sections, such as `listen:`"),
        (
            "limits:\n  conections: 5\n",
            "`conections` at line 2, column 3 is unknown. Expected: connections, receiving_bytes, sending_bytes, \
             unread_bytes, unread_total_bytes, waiting_call_bytes, waiting_append_bytes, new_events_cache_bytes, \
             read_cache_bytes, subscriptions, append_events, append_bytes, criteria_terms, segments",
        ),
        (
            "limit:\n  connections: 5\n",
            "`limit` at line 1, column 1 is unknown. Expected: listen, access, database, commands, queries, events, \
             limits, reclaim, shutdown, telemetry, log",
        ),
        (
            "limits:\n  connections: 5\n  connections: 6\n",
            "`connections` at line 3, column 3 is a duplicate",
        ),
    ] {
        assert_eq!(read(text).unwrap_err(), expected, "{text:?}");
    }
    for text in [
        "limits: [\n",
        "limits:\n  connections: 5\n---\nlimits:\n  connections: 6\n",
    ] {
        let error = read(text).unwrap_err();
        assert!(error.contains(" at line "), "{text:?}: {error}");
        // The library also has messages for programmers.
        assert!(!error.contains("from_str"), "{text:?}: {error}");
    }
}

#[test]
fn the_database_has_sections_of_its_own() {
    let text = "
database:
  address: db:5433
  password_command:
    command: print
    args: [--user, '5']
  tls:
    mode: verify-full
    ca_file: /ca.pem
";
    let mut expected = Database {
        address: Some("db:5433".to_owned()),
        password_command: PasswordCommand {
            command: Some("print".to_owned()),
            args: vec!["--user".to_owned(), "5".to_owned()],
        },
        tls: Tls {
            mode: TlsMode::VerifyFull,
            ca_file: Some("/ca.pem".into()),
            ..Tls::default()
        },
        ..Database::default()
    };
    assert_eq!(read(text).unwrap().database, expected);
    expected.tls.ca_file = Some("/other.pem".into());
    let variables = [("LAMPORT_DATABASE_TLS_CA_FILE", "/other.pem")];
    assert_eq!(read_with(text, &variables).unwrap().database, expected);
}

#[test]
fn the_password_is_not_shown() {
    let settings = read("database:\n  password: hunter2\n").unwrap();
    assert_eq!(settings.database.password.as_ref().unwrap().reveal(), "hunter2");
    assert!(!format!("{settings:?}").contains("hunter2"), "{settings:?}");
}

#[test]
fn an_address_is_a_host_or_a_folder_with_an_optional_port() {
    let read = |address: &str| read(&format!("database:\n  address: '{address}'\n"));
    for (address, host, port) in [
        ("db", "db", 5432),
        ("db.example.com:6432", "db.example.com", 6432),
        ("10.0.0.5:1", "10.0.0.5", 1),
        ("[::1]", "::1", 5432),
        ("[::1]:6432", "::1", 6432),
        ("/run/postgresql", "/run/postgresql", 5432),
        ("/run/postgresql:6432", "/run/postgresql", 6432),
    ] {
        assert_eq!(
            read(address).unwrap().database.endpoint(),
            Some((host, port)),
            "{address}"
        );
    }
    for address in [
        ":5432",
        "db:",
        "db:0",
        "db:65536",
        "db:port",
        "::1",
        "[db]:5432",
        "run/postgresql",
        "postgres://lamport:hunter2@db:5432/lamport",
        "postgres://db",
        "lamport:hunter2@db",
        "lamport@db",
    ] {
        let error = read(address).unwrap_err();
        assert!(
            error.starts_with("database.address must be a host and a port"),
            "{error}"
        );
        assert!(!error.contains("hunter2"), "{error}");
    }
}

#[test]
fn a_wrong_setting_of_the_database_is_refused() {
    for (text, expected) in [
        ("  address:\n", "database.address has no value"),
        ("  password: ''\n", "database.password has no value"),
        ("  password: 81237412\n", "database.password must be text"),
        ("  name: [hunter2]\n", "database.name must be text"),
        ("  tls:\n", "database.tls has no settings"),
        ("  tls: hunter2\n", "database.tls must contain settings"),
        (
            "  tls:\n    mode: hunter2\n",
            "database.tls.mode must be one of: disable, prefer, require, verify-full",
        ),
        (
            "  password_command:\n    args: hunter2\n",
            "database.password_command.args must be a list of texts",
        ),
        (
            "  password_command:\n    args: [5]\n",
            "database.password_command.args must be a list of texts",
        ),
        (
            "  max_connections: 262144\n",
            "database.max_connections must be a whole number from 1 to 262143",
        ),
    ] {
        for purpose in [Purpose::Server, Purpose::Development] {
            let error = read_for(purpose, &format!("database:\n{text}"), &[]).unwrap_err();
            assert_eq!(error, expected, "{text:?}");
        }
    }
}

/// A development server doesn't use them.
#[test]
fn settings_of_the_database_that_contradict_each_other_are_refused_except_in_development() {
    let command = "  password_command:\n    command: print\n";
    let both_in_the_file = format!("  password: hunter2\n{command}");
    let both = "database.password and database.password_command are alternatives. Set one of them";
    for (text, variables, expected) in [
        (both_in_the_file.as_str(), &[][..], both),
        (command, &[("LAMPORT_DATABASE_PASSWORD", "hunter2")], both),
        (
            "  password_command:\n    args: [a]\n",
            &[],
            "database.password_command.args requires database.password_command.command",
        ),
        (
            "  tls:\n    mode: require\n    ca_file: /ca.pem\n",
            &[],
            "database.tls.ca_file requires `verify-full` as database.tls.mode",
        ),
        (
            "  tls:\n    cert_file: /client.pem\n",
            &[],
            "database.tls.cert_file and database.tls.key_file require each other",
        ),
    ] {
        let text = format!("database:\n{text}");
        assert_eq!(read_with(&text, variables).unwrap_err(), expected, "{text}");
        read_for(Purpose::Development, &text, variables).unwrap();
    }
    // The file alone would be wrong.
    let text = "database:\n  tls:\n    ca_file: /ca.pem\n";
    read_with(text, &[("LAMPORT_DATABASE_TLS_MODE", "verify-full")]).unwrap();
}

/// Otherwise a server accepts connections without TLS, or without a certificate, and nobody notices.
#[test]
fn an_incomplete_configuration_of_tls_is_refused() {
    let pair = "listen.grpc_tls.cert_file and listen.grpc_tls.key_file require each other";
    for (text, expected) in [
        ("cert_file: /a.pem", pair),
        ("key_file: /a.key", pair),
        (
            "client_ca_file: /ca.pem",
            "listen.grpc_tls.client_ca_file requires listen.grpc_tls.cert_file",
        ),
        (
            "refresh_interval_ms: 1",
            "listen.grpc_tls.refresh_interval_ms requires listen.grpc_tls.cert_file",
        ),
    ] {
        let text = format!("listen:\n  grpc_tls:\n    {text}\n");
        for purpose in [Purpose::Server, Purpose::Development] {
            assert_eq!(read_for(purpose, &text, &[]).unwrap_err(), expected, "{text}");
        }
    }
    // The file alone would be wrong.
    let text = "listen:\n  grpc_tls:\n    cert_file: /a.pem\n";
    read_with(text, &[("LAMPORT_GRPC_TLS_KEY_FILE", "/a.key")]).unwrap();
}

/// Otherwise a server is open, and nobody notices.
#[test]
fn an_incomplete_configuration_of_access_is_refused() {
    let token = "access:\n  token: app\n";
    for purpose in [Purpose::Server, Purpose::Development] {
        let read = |text, variables: &[_]| read_for(purpose, text, variables).map(|settings| settings.access);
        assert_eq!(
            read("access:\n  admin_token: admin\n", &[]).unwrap_err(),
            "access.admin_token requires access.token"
        );
        // As from a secret that is missing. Every other empty variable has no effect.
        for (text, variable) in [("", "LAMPORT_ACCESS_TOKEN"), (token, "LAMPORT_ADMIN_TOKEN")] {
            let error = read(text, &[(variable, "")]).unwrap_err();
            assert_eq!(error, format!("{variable} is empty. Remove it, or set a value"));
        }
        // No client can send these in the metadata of a call.
        for wrong in ["a b", "a\n", "\u{e9}"] {
            let error = read("", &[("LAMPORT_ACCESS_TOKEN", wrong)]).unwrap_err();
            let expected = "access.token must consist of visible ASCII characters, without spaces";
            assert_eq!(error, expected, "{wrong:?}");
            let error = read(token, &[("LAMPORT_ADMIN_TOKEN", wrong)]).unwrap_err();
            assert_eq!(error, expected.replace("token", "admin_token"), "{wrong:?}");
        }
        let error = read("access:\n  token: ''\n", &[]).unwrap_err();
        assert!(error.contains("access.token"), "{error}");
        let access = read(token, &[("LAMPORT_ADMIN_TOKEN", "admin")]).unwrap();
        assert_eq!(access.token.as_ref().unwrap().reveal(), "app");
        assert!(!format!("{access:?}").contains("app"), "{access:?}");
    }
}

const IDENTITY_PROVIDER: &str = "access:
  identity_provider:
    key_sources: ['https://idp.example/keys', 'file:///keys.json']
    issuer: https://idp.example
";

#[test]
fn an_incomplete_identity_provider_is_refused() {
    let read = |text: &str, variables: &[_]| {
        let settings = read_for(Purpose::Server, text, variables);
        settings.map(|settings| settings.access.identity_provider)
    };
    let provider = read(IDENTITY_PROVIDER, &[]).unwrap();
    assert_eq!(provider.key_sources, ["https://idp.example/keys", "file:///keys.json"]);

    let without_issuer = IDENTITY_PROVIDER.replace("    issuer: https://idp.example\n", "");
    let requires_issuer = "access.identity_provider.key_sources requires access.identity_provider.issuer";
    assert_eq!(read(&without_issuer, &[]).unwrap_err(), requires_issuer);
    for shared in [
        &[("LAMPORT_ACCESS_TOKEN", "a")][..],
        &[("LAMPORT_ACCESS_TOKEN", "a"), ("LAMPORT_ADMIN_TOKEN", "b")],
    ] {
        assert_eq!(
            read(IDENTITY_PROVIDER, shared).unwrap_err(),
            "access.token and access.identity_provider are alternatives. Set one of them"
        );
    }
    // Without the keys, the server would be open. A setting with its default value shows the intention as well.
    for (variable, value) in [
        ("LAMPORT_JWT_KEY_REFRESH_INTERVAL_MS", "60000"),
        ("LAMPORT_JWT_PERMISSIONS_CLAIM", "permissions"),
        ("LAMPORT_JWT_KEY_REFRESH_INTERVAL_MS", "1000"),
        ("LAMPORT_JWT_CA_FILE", "/ca.pem"),
        ("LAMPORT_JWT_ISSUER", "https://idp.example"),
        ("LAMPORT_JWT_AUDIENCE", "lamport"),
        ("LAMPORT_JWT_PERMISSIONS_CLAIM", "roles"),
        ("LAMPORT_JWT_PERMISSIONS_REGEX", "(?<context>.+)/(?<role>.+)"),
    ] {
        assert_eq!(
            read("", &[(variable, value)]).unwrap_err(),
            "the settings of access.identity_provider require access.identity_provider.key_sources",
            "{variable}"
        );
        let error = read(IDENTITY_PROVIDER, &[(variable, "")]).unwrap_err();
        assert_eq!(error, format!("{variable} is empty. Remove it, or set a value"));
    }
    assert_eq!(
        read("access:\n  identity_provider:\n    key_sources: []\n", &[]).unwrap_err(),
        "access.identity_provider.key_sources has no value"
    );
    for wrong in [
        "idp.example/keys",
        "ftp://idp.example",
        "file://keys.json",
        "https://",
        "https://a/k,",
        "https://a b",
    ] {
        let error = read(IDENTITY_PROVIDER, &[("LAMPORT_JWT_KEY_SOURCES", wrong)]).unwrap_err();
        let expected = "access.identity_provider.key_sources must begin with `https://`, `http://` or \
                        `file:///`";
        assert_eq!(error, expected, "{wrong:?}");
    }
}

/// An older server can read a file with settings that it doesn't have.
#[test]
fn no_message_contains_a_secret() {
    for text in [
        "database:\n  pasword: hunter2\n",
        "database:\n  password: hunter2\n  pasword: 5\n",
        "database: {password:hunter2}\n",
        "limits:\n  password: hunter2\n",
        "limits: hunter2\n",
        "limits:\n  connections: hunter2\n",
        "hunter2\n",
        "{token:hunter2}\n",
        "limits: {token:hunter2}\n",
        "{token:hunter2, token:hunter2}\n",
        "database:\n  password: 'hunter2\n",
        "database:\n  password: a: hunter2\n",
        "limits: [\ndatabase:\n  password: hunter2\n",
        "database:\n  password: *hunter2\n",
        // Numbers that are too large for the library.
        "database:\n  token: 8123e7412\n",
        "limits:\n  connections: 8123e7412\n",
        "database:\n  token: 81237412812374128123\n",
    ] {
        let error = read(text).unwrap_err();
        assert!(
            !error.contains("hunter2") && !error.contains("8123"),
            "{text:?}: {error}"
        );
    }
}

#[test]
fn the_log_has_a_level_and_a_format() {
    let info = Log {
        level: LogLevel::Info,
        format: LogFormat::Text,
    };
    assert_eq!(Settings::default().log, info);
    let other = Log {
        level: LogLevel::Off,
        format: LogFormat::Json,
    };
    assert_eq!(read("log:\n  level: off\n  format: json\n").unwrap().log, other);
    // A variable without a value is one that stands for another variable that is not set.
    let variables = [("LAMPORT_LOG_LEVEL", ""), ("LAMPORT_LOG_FORMAT", "json")];
    let mixed = Log {
        format: LogFormat::Json,
        ..info
    };
    assert_eq!(read_with("", &variables).unwrap().log, mixed);

    let error = read("log:\n  level: verbose\n").unwrap_err();
    assert_eq!(error, "log.level must be one of: trace, debug, info, warn, error, off");
    let error = read_with("", &[("LAMPORT_LOG_FORMAT", "JSON")]).unwrap_err();
    assert_eq!(error, "LAMPORT_LOG_FORMAT must be one of: text, json");
}

#[test]
fn a_file_that_cannot_be_read_is_refused() {
    let missing = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("missing.yaml");
    let error = load(Some(&missing), |_| Err(VarError::NotPresent), Purpose::Server).unwrap_err();
    assert_eq!(error.to_string(), format!("cannot read {}", missing.display()));
    assert!(std::error::Error::source(&error).is_some(), "the cause is missing");
}

#[test]
fn the_headers_for_a_collector_are_not_shown() {
    let settings = read("telemetry:\n  otlp:\n    headers: a=hunter2\n").unwrap();
    assert_eq!(settings.telemetry.otlp.headers.as_ref().unwrap().reveal(), "a=hunter2");
    assert!(!format!("{settings:?}").contains("hunter2"), "{settings:?}");
}

/// The variable can be there for other programs.
#[test]
fn the_endpoint_of_a_collector_must_be_a_url_if_something_is_exported() {
    let with = |switch: &str, endpoint: &str| {
        let text = format!("telemetry:\n  otlp:\n    endpoint: {endpoint}\n{switch}");
        read(&text).map(|_settings| ())
    };
    let (metrics, traces) = ("    metrics: true\n", "    traces: true\n");
    for right in ["http://a:4317", "https://a:4317"] {
        with(metrics, right).unwrap();
    }
    for wrong in [
        "hunter2:4317",
        "grpc://hunter2:4317",
        "http://",
        "https://user:hunter2@host name:4317",
    ] {
        with("", wrong).unwrap();
        for switch in [metrics, traces] {
            let error = with(switch, wrong).unwrap_err();
            assert!(error.contains("telemetry.otlp.endpoint must be a URL"), "{error}");
            assert!(!error.contains("hunter2"), "{error}");
        }
    }
}

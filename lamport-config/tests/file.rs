//! What a configuration file can contain.

use std::env::VarError;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

use lamport_config::{Limits, Listen, Purpose, Settings, load};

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
        // Errors about another file have its path.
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
        listen: Listen { grpc_port: 1 },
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
fn a_mistake_in_the_form_is_refused_with_its_place() {
    for (text, expected) in [
        ("limits:\n", "limits has no settings"),
        ("limits:\n  connections:\n", "limits.connections has no value"),
        ("limits: 5\n", "limits must contain settings"),
        ("limits\n", "the file must contain sections, such as `listen:`"),
        (
            "limits:\n  conections: 5\n",
            "`conections` at line 2, column 3 is unknown. Expected: connections, receiving_bytes, sending_bytes, \
             unread_bytes, unread_total_bytes, waiting_call_bytes, subscriptions",
        ),
        (
            "limit:\n  connections: 5\n",
            "`limit` at line 1, column 1 is unknown. Expected: listen, database, commands, queries, limits, shutdown",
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
fn the_url_of_the_database_is_in_the_file_or_in_a_file_of_its_own() {
    let url = |settings: &Settings| settings.database.url.as_ref().map(|url| url.reveal().to_owned());
    let other = [("LAMPORT_DATABASE_URL", "postgres://other")];
    let file = "database:\n  url: postgres://u:hunter2@h/db\n";
    let settings = read(file).unwrap();
    assert_eq!(url(&settings).as_deref(), Some("postgres://u:hunter2@h/db"));
    assert!(!format!("{settings:?}").contains("hunter2"), "{settings:?}");
    assert_eq!(
        url(&read_with(file, &other).unwrap()).as_deref(),
        Some("postgres://other")
    );

    let secret = File::new("postgres://own\n");
    let named = format!("database:\n  url_file: {}\n", secret.0.display());
    assert_eq!(url(&read(&named).unwrap()).as_deref(), Some("postgres://own"));
    assert_eq!(
        url(&read_with(&named, &other).unwrap()).as_deref(),
        Some("postgres://other")
    );
    // Both are valid. A server uses the variable, and a development server needs neither.
    let missing = "database:\n  url_file: /missing/url\n";
    assert_eq!(
        url(&read_with(missing, &other).unwrap()).as_deref(),
        Some("postgres://other")
    );
    assert_eq!(url(&read_for(Purpose::Check, missing, &[]).unwrap()), None);
    assert_eq!(url(&read_for(Purpose::Development, missing, &other).unwrap()), None);
    assert_eq!(read(missing).unwrap_err(), "cannot read /missing/url");

    let empty = File::new("\n");
    let named = format!("database:\n  url_file: {}\n", empty.0.display());
    assert_eq!(
        read(&named).unwrap_err(),
        format!("{}: the file is empty", empty.0.display())
    );
}

#[test]
fn a_wrong_setting_of_the_database_is_refused() {
    for (text, expected) in [
        ("  url:\n", "database.url has no value"),
        ("  url: ''\n", "database.url has no value"),
        ("  url: 81237412\n", "database.url must be text"),
        ("  url: [hunter2]\n", "database.url must be text"),
        ("  url_file: true\n", "database.url_file must be text"),
        (
            "  url: hunter2\n  url_file: /missing/url\n",
            "database.url and database.url_file are alternatives. Set one of them",
        ),
        (
            "  max_connections: 262144\n",
            "database.max_connections must be a whole number from 1 to 262143",
        ),
    ] {
        for purpose in [Purpose::Server, Purpose::Development, Purpose::Check] {
            let error = read_for(purpose, &format!("database:\n{text}"), &[]).unwrap_err();
            assert_eq!(error, expected, "{text:?}");
        }
    }
}

/// An older server can read a file with settings that it doesn't have.
#[test]
fn no_message_contains_a_secret() {
    for text in [
        "database:\n  ur: postgres://u:hunter2@h/db\n",
        "database:\n  url: postgres://u:hunter2@h/db\n  ur: 5\n",
        "database: {url:postgres://u:hunter2@h/db}\n",
        "limits:\n  url: postgres://u:hunter2@h/db\n",
        "limits: hunter2\n",
        "limits:\n  connections: hunter2\n",
        "hunter2\n",
        "{token:hunter2}\n",
        "limits: {token:hunter2}\n",
        "{token:hunter2, token:hunter2}\n",
        "database:\n  url: 'hunter2\n",
        "database:\n  url: a: hunter2\n",
        "limits: [\ndatabase:\n  url: hunter2\n",
        "database:\n  url: *hunter2\n",
        // Numbers that are too large for the library.
        "database:\n  password: 8123e7412\n",
        "limits:\n  connections: 8123e7412\n",
        "database:\n  password: 81237412812374128123\n",
    ] {
        let error = read(text).unwrap_err();
        assert!(
            !error.contains("hunter2") && !error.contains("8123"),
            "{text:?}: {error}"
        );
    }
}

#[test]
fn a_file_that_cannot_be_read_is_refused() {
    let missing = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join("missing.yaml");
    let error = load(Some(&missing), |_| Err(VarError::NotPresent), Purpose::Server).unwrap_err();
    assert_eq!(error.to_string(), format!("cannot read {}", missing.display()));
    assert!(std::error::Error::source(&error).is_some(), "the cause is missing");
}

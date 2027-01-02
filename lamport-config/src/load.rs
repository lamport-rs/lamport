//! Reads the settings.

use std::env::VarError;
use std::io;
use std::path::{Path, PathBuf};

use http::Uri;
use serde_json::{Map, Value, json};

use crate::schema::{Kind, Setting, settings};
use crate::{Access, Database, GrpcTls, Secret, Settings, TlsMode};

/// What the settings are read for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Purpose {
    /// To start a server on PostgreSQL.
    Server,
    /// To start a development server. It ignores the variables of the database, so that it can share the rest with a
    /// server.
    Development,
}

/// Settings that a server can't start with. No message contains a value.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The file can't be read.
    #[error("cannot read {}", path.display())]
    Read {
        /// The path of the file.
        path: PathBuf,
        /// The error of the operating system.
        source: io::Error,
    },
    /// The file has a mistake.
    #[error("{}: {reason}", path.display())]
    File {
        /// The path of the file.
        path: PathBuf,
        /// The mistake, with its key or its place.
        reason: String,
    },
    /// An environment variable has a value that its setting can't have.
    #[error("{0}")]
    Setting(String),
}

/// Reads the settings from `file`, and from the environment variables that `variable` returns.
///
/// A variable overrides the file, and the file overrides the default. A variable that is missing or empty has
/// no effect, except that an empty one about access is an error.
///
/// # Errors
///
/// Returns an error if the file can't be read, has a mistake or an unknown key, or if a value has the wrong type, is
/// outside its range or contradicts another one. A value in the file has to be right also if a variable overrides it.
pub fn load(
    file: Option<&Path>,
    variable: impl Fn(&str) -> Result<String, VarError>,
    purpose: Purpose,
) -> Result<Settings, Error> {
    let settings = settings();
    // Only what is set. The rest gets its default at the end.
    let mut values = match file {
        Some(path) => read(path, &settings)?,
        None => json!({}),
    };
    for setting in settings {
        let Some(name) = &setting.variable else {
            continue;
        };
        if purpose == Purpose::Development && setting.path[0] == "database" {
            continue;
        }
        let value = variable(name);
        // As from a secret that is missing. Without the error, the server would be open.
        if setting.path[0] == "access" && value.as_ref().is_ok_and(String::is_empty) {
            return Err(Error::Setting(format!("{name} is empty. Remove it, or set a value")));
        }
        if let Some(value) = from_variable(name, &setting.kind, value)? {
            let place = setting
                .path
                .iter()
                .fold(&mut values, |section, name| &mut section[name]);
            *place = value;
        }
    }
    // Seen only here, because a setting can have the value of its default. Without the error, the server would be open.
    let provider = &values["access"]["identity_provider"];
    if !provider.is_null() && provider["key_sources"].is_null() {
        return Err(Error::Setting(
            "the settings of access.identity_provider require access.identity_provider.key_sources".to_owned(),
        ));
    }
    // The values have been checked.
    let settings: Settings = serde_json::from_value(values).map_err(|error| Error::Setting(error.to_string()))?;
    let largest = settings.limits.largest_append();
    if settings.limits.receiving_bytes < largest {
        return Err(Error::Setting(format!(
            "limits.receiving_bytes must be at least {largest}, the size of the largest append that \
             limits.append_bytes and limits.append_events allow"
        )));
    }
    let otlp = &settings.telemetry.otlp;
    let endpoint = otlp.endpoint.parse::<Uri>();
    let is_url = endpoint.is_ok_and(|url| matches!(url.scheme_str(), Some("http" | "https")));
    if (otlp.metrics || otlp.traces) && !is_url {
        return Err(Error::Setting(
            "telemetry.otlp.endpoint must be a URL, such as `http://localhost:4317`".to_owned(),
        ));
    }
    check_access(&settings.access).map_err(Error::Setting)?;
    check_tls(&settings.listen.grpc_tls).map_err(|reason| Error::Setting(reason.to_owned()))?;
    if purpose == Purpose::Server {
        check(&settings.database).map_err(|reason| Error::Setting(reason.to_owned()))?;
    }
    Ok(settings)
}

/// Checks the tokens.
fn check_access(access: &Access) -> Result<(), String> {
    let tokens = [
        ("access.token", &access.token),
        ("access.admin_token", &access.admin_token),
    ];
    for (key, token) in tokens {
        // Clients send it after a space, in the metadata of a call.
        let can_be_sent = |token: &Secret| token.reveal().bytes().all(|byte| byte.is_ascii_graphic());
        if !token.as_ref().is_none_or(can_be_sent) {
            return Err(format!(
                "{key} must consist of visible ASCII characters, without spaces"
            ));
        }
    }
    if access.admin_token.is_some() && access.token.is_none() {
        return Err("access.admin_token requires access.token".to_owned());
    }
    check_identity_provider(access).map_err(str::to_owned)
}

/// Checks the identity provider, if there is one.
fn check_identity_provider(access: &Access) -> Result<(), &'static str> {
    let provider = &access.identity_provider;
    if provider.key_sources.is_empty() {
        return Ok(());
    }
    if access.token.is_some() {
        return Err("access.token and access.identity_provider are alternatives. Set one of them");
    }
    if provider.issuer.is_none() {
        return Err("access.identity_provider.key_sources requires access.identity_provider.issuer");
    }
    if !provider.key_sources.iter().all(|source| is_key_source(source)) {
        return Err("access.identity_provider.key_sources must begin with `https://`, `http://` or `file:///`");
    }
    Ok(())
}

fn is_key_source(source: &str) -> bool {
    if source.starts_with("file:///") {
        return true;
    }
    let address = source.parse::<Uri>();
    address.is_ok_and(|url| matches!(url.scheme_str(), Some("http" | "https")) && url.host().is_some())
}

/// Checks the settings of TLS that depend on each other.
fn check_tls(tls: &GrpcTls) -> Result<(), &'static str> {
    if tls.cert_file.is_some() != tls.key_file.is_some() {
        return Err("listen.grpc_tls.cert_file and listen.grpc_tls.key_file require each other");
    }
    if tls.client_ca_file.is_some() && tls.cert_file.is_none() {
        return Err("listen.grpc_tls.client_ca_file requires listen.grpc_tls.cert_file");
    }
    if tls.refresh_interval_ms > 0 && tls.cert_file.is_none() {
        return Err("listen.grpc_tls.refresh_interval_ms requires listen.grpc_tls.cert_file");
    }
    Ok(())
}

/// Checks the settings of the database that depend on each other.
fn check(database: &Database) -> Result<(), &'static str> {
    let (command, tls) = (&database.password_command, &database.tls);
    if database.address.is_some() && database.endpoint().is_none() {
        return Err(
            "database.address must be a host and a port, such as `localhost:5432`, or the folder of a Unix socket",
        );
    }
    if database.password.is_some() && command.command.is_some() {
        return Err("database.password and database.password_command are alternatives. Set one of them");
    }
    if command.command.is_none() && !command.args.is_empty() {
        return Err("database.password_command.args requires database.password_command.command");
    }
    if tls.ca_file.is_some() && tls.mode != TlsMode::VerifyFull {
        return Err("database.tls.ca_file requires `verify-full` as database.tls.mode");
    }
    if tls.cert_file.is_some() != tls.key_file.is_some() {
        return Err("database.tls.cert_file and database.tls.key_file require each other");
    }
    Ok(())
}

/// Returns the values in the file, which are right.
fn read(path: &Path, settings: &[Setting]) -> Result<Value, Error> {
    let text = std::fs::read_to_string(path).map_err(|source| Error::Read {
        path: path.to_owned(),
        source,
    })?;
    parse(&text, settings).map_err(|reason| Error::File {
        path: path.to_owned(),
        reason,
    })
}

fn parse(text: &str, settings: &[Setting]) -> Result<Value, String> {
    // The lines around a mistake can contain a secret, and so can a number that is too large. Without
    // underscores, a number has the same form as in a variable. So has a switch, and `off` stays a level of the log.
    let options = serde_saphyr::options! {
        strict_booleans: true,
        with_snippet: false,
        non_finite_float_policy: serde_saphyr::options::NonFiniteFloatPolicy::AsString,
        allow_numeric_underscores: false,
    };
    let values: Value = serde_saphyr::from_str_with_options(text, options.clone()).map_err(|error| describe(&error))?;
    let sections = match &values {
        Value::Null => return Ok(json!({})),
        Value::Object(sections) => sections,
        _ => return Err("the file must contain sections, such as `listen:`".to_owned()),
    };
    for setting in settings {
        let Some(value) = find(sections, &setting.path)? else {
            continue;
        };
        // Without keys of an identity provider, the server would be open.
        let is_empty_access = setting.path[0] == "access" && *value == json!([]);
        if value.is_null() || value == "" || is_empty_access {
            return Err(format!("{} has no value", setting.key()));
        }
        let right = match &setting.kind {
            Kind::Text { .. } => value.is_string(),
            Kind::Choice { values, .. } => values.iter().any(|known| value == known),
            Kind::Switch { .. } => value.is_boolean(),
            Kind::List { .. } => value.as_array().is_some_and(|items| items.iter().all(Value::is_string)),
            Kind::Number { range, .. } => value.as_u64().is_some_and(|number| range.contains(number)),
        };
        if !right {
            return Err(wrong(&setting.key(), &setting.kind));
        }
    }
    // Every known key is right. This finds the unknown ones, with their place.
    let _known: Settings = serde_saphyr::from_str_with_options(text, options).map_err(|error| describe(&error))?;
    Ok(values)
}

/// Returns the value at `path`, if there is one.
fn find<'v>(mut sections: &'v Map<String, Value>, path: &[String]) -> Result<Option<&'v Value>, String> {
    for (depth, name) in path.iter().enumerate() {
        let value = sections.get(name);
        if depth + 1 == path.len() {
            return Ok(value);
        }
        let section = || path[..=depth].join(".");
        sections = match value {
            None => break,
            Some(Value::Null) => return Err(format!("{} has no settings", section())),
            Some(Value::Object(section)) => section,
            Some(_) => return Err(format!("{} must contain settings", section())),
        };
    }
    Ok(None)
}

/// Describes `error` without a value from the file.
fn describe(error: &serde_saphyr::Error) -> String {
    use serde_saphyr::Error::{DuplicateMappingKey, SerdeUnknownField};

    // Without the space after its colon, `{token:hunter2}` is a key that contains a secret.
    let shown = |key: &str| {
        let is_name = key.chars().all(|letter| letter.is_ascii_lowercase() || letter == '_');
        if is_name {
            format!("`{key}`")
        } else {
            "a key".to_owned()
        }
    };
    match error {
        SerdeUnknownField {
            field,
            expected,
            location,
        } => format!(
            "{} at line {}, column {} is unknown. Expected: {}",
            shown(field),
            location.line(),
            location.column(),
            expected.join(", ")
        ),
        DuplicateMappingKey { key, location } => format!(
            "{} at line {}, column {} is a duplicate",
            shown(key.as_deref().unwrap_or("?")),
            location.line(),
            location.column()
        ),
        other => other.render_with_formatter(&serde_saphyr::UserMessageFormatter),
    }
}

/// Returns the value that the variable `name` has for a setting of this `kind`.
fn from_variable(name: &str, kind: &Kind, value: Result<String, VarError>) -> Result<Option<Value>, Error> {
    let value = match value {
        Err(VarError::NotPresent) => return Ok(None),
        Ok(value) if value.is_empty() => return Ok(None),
        // For a Service named `lamport-grpc`, Kubernetes sets `LAMPORT_GRPC_PORT` to its address.
        Ok(value) if name.ends_with("_PORT") && value.starts_with("tcp://") => return Ok(None),
        value => value.ok(),
    };
    let right = value.and_then(|value| match kind {
        Kind::Text { .. } => Some(Value::from(value)),
        Kind::Choice { values, .. } => values.contains(&value).then(|| value.into()),
        Kind::Number { range, .. } => {
            let number = value.parse().ok().filter(|number| range.contains(*number));
            number.map(Value::from)
        }
        Kind::Switch { .. } => value.parse::<bool>().ok().map(Value::from),
        Kind::List { .. } => Some(value.split(',').map(str::trim).collect()),
    });
    right.map(Some).ok_or_else(|| Error::Setting(wrong(name, kind)))
}

/// Describes what the setting or the variable `name` must be.
fn wrong(name: &str, kind: &Kind) -> String {
    match kind {
        Kind::Text { .. } => format!("{name} must be text"),
        Kind::Choice { values, .. } => format!("{name} must be one of: {}", values.join(", ")),
        Kind::Switch { .. } => format!("{name} must be true or false"),
        Kind::List { .. } => format!("{name} must be a list of texts"),
        Kind::Number { range, .. } => format!("{name} must be a whole number {range}"),
    }
}

//! Reads the settings.

use std::env::VarError;
use std::io;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::schema::{Kind, Range, Setting, settings};
use crate::{Secret, Settings};

/// What the settings are read for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Purpose {
    /// To start a server on PostgreSQL.
    Server,
    /// To start a development server. It ignores the variables of the database and the file with its URL, so that it can
    /// share the rest with a server.
    Development,
    /// To validate the settings. The file with the URL of the database isn't read, because it can be missing on this
    /// machine.
    Check,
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
/// no effect. The URL of the database can also be in a file of its own, `database.url_file`.
///
/// # Errors
///
/// Returns an error if a file can't be read, has a mistake or an unknown key, or if a value has the wrong type or is
/// outside its range. A value in the file has to be right also if a variable overrides it.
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
        if purpose == Purpose::Development && setting.section == "database" {
            continue;
        }
        if let Some(value) = from_variable(name, &setting.kind, variable(name))? {
            values[&setting.section][&setting.name] = value;
        }
    }
    // The values have been checked.
    let mut settings: Settings = serde_json::from_value(values).map_err(|error| Error::Setting(error.to_string()))?;
    let database = &mut settings.database;
    if let (Purpose::Server, None, Some(file)) = (purpose, &database.url, &database.url_file) {
        database.url = Some(read_secret(file)?);
    }
    Ok(settings)
}

/// Returns the secret that is the only content of the file at `path`.
fn read_secret(path: &Path) -> Result<Secret, Error> {
    let text = std::fs::read_to_string(path).map_err(|source| Error::Read {
        path: path.to_owned(),
        source,
    })?;
    // An editor ends a file with a line break.
    let secret = text.trim_end_matches(['\r', '\n']);
    if secret.is_empty() {
        return Err(Error::File {
            path: path.to_owned(),
            reason: "the file is empty".to_owned(),
        });
    }
    Ok(secret.to_owned().into())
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
    // underscores, a number has the same form as in a variable.
    let options = serde_saphyr::options! {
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
        let section = match sections.get(&setting.section) {
            None => continue,
            Some(Value::Null) => return Err(format!("{} has no settings", setting.section)),
            Some(Value::Object(section)) => section,
            Some(_) => return Err(format!("{} must contain settings", setting.section)),
        };
        let Some(value) = section.get(&setting.name) else {
            continue;
        };
        if value.is_null() || value == "" {
            return Err(format!("{} has no value", setting.key()));
        }
        let wrong = match setting.kind {
            Kind::Text { .. } => (!value.is_string()).then(|| not_text(&setting.key())),
            Kind::Number { range, .. } => {
                let right = value.as_u64().is_some_and(|number| range.contains(number));
                (!right).then(|| not_in(&setting.key(), range))
            }
        };
        if let Some(wrong) = wrong {
            return Err(wrong);
        }
    }
    let database = &values["database"];
    if database.get("url").is_some() && database.get("url_file").is_some() {
        return Err("database.url and database.url_file are alternatives. Set one of them".to_owned());
    }
    // Every known key is right. This finds the unknown ones, with their place.
    let _known: Settings = serde_saphyr::from_str_with_options(text, options).map_err(|error| describe(&error))?;
    Ok(values)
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
    let checked = match kind {
        Kind::Text { .. } => value.map(Value::from).ok_or_else(|| not_text(name)),
        Kind::Number { range, .. } => {
            let number = value.and_then(|value| value.parse().ok());
            let number = number.filter(|number| range.contains(*number));
            number.map(Value::from).ok_or_else(|| not_in(name, *range))
        }
    };
    checked.map(Some).map_err(Error::Setting)
}

fn not_text(name: &str) -> String {
    format!("{name} must be text")
}

fn not_in(name: &str, range: Range) -> String {
    format!("{name} must be a whole number {range}")
}

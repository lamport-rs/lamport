//! Reads the settings.

use std::env::VarError;
use std::io;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::Settings;
use crate::schema::{Range, Setting, settings};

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
/// no effect.
///
/// # Errors
///
/// Returns an error if the file can't be read, has a mistake or an unknown key, or if a value is no number or
/// outside its range. A value in the file has to be right also if a variable overrides it.
pub fn load(file: Option<&Path>, variable: impl Fn(&str) -> Result<String, VarError>) -> Result<Settings, Error> {
    let settings = settings();
    // Only what is set. The rest gets its default at the end.
    let mut values = match file {
        Some(path) => read(path, &settings)?,
        None => json!({}),
    };
    for setting in settings {
        if let Some(number) = from_variable(&setting, variable(&setting.variable))? {
            values[&setting.section][&setting.name] = number.into();
        }
    }
    // The values have been checked.
    serde_json::from_value(values).map_err(|error| Error::Setting(error.to_string()))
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
        match section.get(&setting.name) {
            None => {}
            Some(Value::Null) => return Err(format!("{} has no value", setting.key())),
            Some(value) if value.as_u64().is_some_and(|number| setting.range.contains(number)) => {}
            Some(_) => return Err(not_in(&setting.key(), setting.range)),
        }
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

fn from_variable(setting: &Setting, value: Result<String, VarError>) -> Result<Option<u64>, Error> {
    let value = match value {
        Err(VarError::NotPresent) => return Ok(None),
        Ok(value) if value.is_empty() => return Ok(None),
        // For a Service named `lamport-grpc`, Kubernetes sets `LAMPORT_GRPC_PORT` to its address.
        Ok(value) if setting.variable.ends_with("_PORT") && value.starts_with("tcp://") => return Ok(None),
        value => value.ok(),
    };
    let number = value.and_then(|value| value.parse().ok());
    match number.filter(|number| setting.range.contains(*number)) {
        None => Err(Error::Setting(not_in(&setting.variable, setting.range))),
        number => Ok(number),
    }
}

fn not_in(name: &str, range: Range) -> String {
    format!("{name} must be a whole number {range}")
}

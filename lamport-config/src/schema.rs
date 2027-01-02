//! The list of settings, read from the declarations.

use std::fmt::{self, Write as _};

use schemars::generate::SchemaSettings;
use serde_json::Value;

use crate::Settings;

/// What the template begins with.
const TEMPLATE_START: &str = "\
## Settings of a Lamport server, with their defaults or an example. To change one, remove the # before the setting and
## before its section. An environment variable overrides the setting in this file.
##
## Validate this file: lamport config check lamport.yaml
## Create the schema:  lamport schema update --config-file lamport.yaml
## Start a server:     lamport --config-file lamport.yaml
";

/// A setting as it is declared.
#[derive(Debug)]
pub(crate) struct Setting {
    /// The sections that contain it, outermost first, and its name.
    pub(crate) path: Vec<String>,
    /// The environment variable, if one sets it.
    pub(crate) variable: Option<String>,
    pub(crate) meaning: String,
    pub(crate) kind: Kind,
}

/// What a setting can contain.
#[derive(Debug)]
pub(crate) enum Kind {
    Number {
        default: u64,
        range: Range,
    },
    /// A text without a default has an example.
    Text {
        default: Option<String>,
        example: String,
    },
    Choice {
        default: String,
        values: Vec<String>,
    },
    /// Either `true` or `false`.
    Switch {
        default: bool,
    },
    /// Texts, none by default.
    List {
        example: String,
    },
}

impl Setting {
    /// Returns the key in the file.
    pub(crate) fn key(&self) -> String {
        self.path.join(".")
    }
}

/// The values that a setting can have.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Range {
    least: u64,
    most: Option<u64>,
}

impl Range {
    pub(crate) fn contains(self, number: u64) -> bool {
        number >= self.least && self.most.is_none_or(|most| number <= most)
    }
}

impl fmt::Display for Range {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.most {
            Some(most) => write!(f, "from {} to {most}", self.least),
            None => write!(f, "of at least {}", self.least),
        }
    }
}

/// Returns the JSON schema of the file.
fn schema() -> Value {
    let settings = SchemaSettings::draft2020_12().with(|settings| settings.inline_subschemas = true);
    settings.into_generator().into_root_schema_for::<Settings>().to_value()
}

/// Returns every setting, in the order of the declarations.
pub(crate) fn settings() -> Vec<Setting> {
    let mut settings = Vec::new();
    collect(&schema(), &[], &mut settings);
    settings
}

/// Adds the settings of the section at `path`, and of the sections in it.
fn collect(section: &Value, path: &[String], settings: &mut Vec<Setting>) {
    for (name, declared) in section["properties"].as_object().into_iter().flatten() {
        let path = [path, std::slice::from_ref(name)].concat();
        if declared["properties"].is_object() {
            collect(declared, &path, settings);
            continue;
        }
        settings.push(Setting {
            path,
            variable: declared["x-env"].as_str().map(str::to_owned),
            meaning: declared["description"].as_str().unwrap_or_default().to_owned(),
            kind: kind(declared),
        });
    }
}

fn kind(declared: &Value) -> Kind {
    let default = &declared["default"];
    let example = &declared["examples"][0];
    if let Some(default) = default.as_u64() {
        return Kind::Number {
            default,
            range: Range {
                least: declared["minimum"].as_u64().unwrap_or_default(),
                most: declared["maximum"].as_u64(),
            },
        };
    }
    if let Some(default) = default.as_bool() {
        return Kind::Switch { default };
    }
    if let Some(values) = declared["oneOf"].as_array() {
        let values = values.iter().filter_map(|value| value["const"].as_str());
        return Kind::Choice {
            default: default.as_str().unwrap_or_default().to_owned(),
            values: values.map(str::to_owned).collect(),
        };
    }
    if declared["type"] == "array" {
        return Kind::List {
            example: example.to_string(),
        };
    }
    Kind::Text {
        default: default.as_str().map(str::to_owned),
        example: example.as_str().unwrap_or_default().to_owned(),
    }
}

/// Returns a configuration file with every setting and its default or an example, all of them commented out.
#[must_use]
pub fn template() -> String {
    let mut template = TEMPLATE_START.to_owned();
    let mut open: Vec<String> = Vec::new();
    for setting in settings() {
        let Some((name, sections)) = setting.path.split_last() else {
            continue;
        };
        // The sections that the setting before it isn't in.
        let shared = open.iter().zip(sections).take_while(|(open, section)| open == section);
        for (depth, section) in sections.iter().enumerate().skip(shared.count()) {
            let _infallible = write!(template, "\n#{}{section}:\n", "  ".repeat(depth));
        }
        open = sections.to_vec();
        let (values, value) = match setting.kind {
            Kind::Number { default, range } => (format!("A whole number {range}."), default.to_string()),
            Kind::Choice { default, values } => (format!("One of: {}.", values.join(", ")), default),
            Kind::Switch { default } => ("Either true or false.".to_owned(), default.to_string()),
            Kind::Text {
                default: Some(default), ..
            } => ("A text.".to_owned(), default),
            Kind::Text { example, .. } => ("No default. This is an example.".to_owned(), example),
            Kind::List { example } => ("A list of texts. This is an example.".to_owned(), example),
        };
        let variable = setting
            .variable
            .map_or_else(String::new, |variable| format!(" Variable: {variable}"));
        let (meaning, indent) = (setting.meaning, "  ".repeat(sections.len()));
        let _infallible = write!(
            template,
            "\n## {meaning}\n## {values}{variable}\n#{indent}{name}: {value}\n"
        );
    }
    template
}

#[cfg(test)]
mod tests {
    use std::env::VarError;
    use std::fmt::Write as _;
    use std::path::Path;

    use super::{Kind, settings, template};
    use crate::{PasswordCommand, Purpose, Settings, load};

    #[test]
    fn every_setting_is_declared_completely() {
        let settings = settings();
        assert_eq!(settings.len(), 54);
        for setting in settings {
            let key = setting.key();
            match setting.variable {
                // OpenTelemetry has names of its own.
                Some(variable) if key.starts_with("telemetry.otlp.") && variable.starts_with("OTEL_") => {}
                Some(variable) => assert!(variable.starts_with("LAMPORT_"), "{key}"),
                // The arguments of the program can contain every character that could separate them.
                None => assert!(key.starts_with("database.password_command."), "{key}"),
            }
            match setting.kind {
                Kind::Number { default, range } => {
                    // A range is missing, or 0 disables what the setting limits.
                    let can_be_off = key.ends_with("_cache_bytes") || key.ends_with("refresh_interval_ms");
                    assert!(range.least > 0 || can_be_off, "{key}");
                    assert!(range.contains(default), "{key}");
                }
                Kind::Text { default, example } => assert!(default.is_some() == example.is_empty(), "{key}"),
                Kind::Choice { default, values } => assert!(values.contains(&default), "{key}"),
                Kind::Switch { .. } => {}
                Kind::List { example } => assert!(example.starts_with('['), "{key}"),
            }
            assert!(setting.meaning.ends_with('.'), "{key}");
            assert!(
                !setting.meaning.contains(['\n', '|']),
                "{key} does not fit into a line of a table"
            );
        }
    }

    #[test]
    fn the_template_contains_every_setting_with_its_default() {
        let template = template();
        // `##` is a comment, and `#` a setting.
        let lines = template.lines().filter(|line| !line.starts_with("##"));
        let lines = lines.map(|line| line.strip_prefix('#').unwrap_or(line));
        let text = lines.collect::<Vec<_>>().join("\n") + "\n";
        let path = std::env::temp_dir().join(format!("lamport-template-{}.yaml", std::process::id()));
        let read = |text: &str| {
            std::fs::write(&path, text).unwrap();
            let read = load(Some(&path), |_| Err(VarError::NotPresent), Purpose::Server);
            std::fs::remove_file(&path).unwrap();
            read.unwrap_or_else(|error| panic!("{error}: {text}"))
        };
        let mut defaults = text.clone();
        for setting in settings() {
            let (key, name) = (setting.key(), setting.path.last().unwrap());
            let (value, is_example) = match setting.kind {
                Kind::Number { default, .. } => (default.to_string(), false),
                Kind::Switch { default } => (default.to_string(), false),
                Kind::Choice { default, .. }
                | Kind::Text {
                    default: Some(default), ..
                } => (default, false),
                Kind::Text { example, .. } | Kind::List { example } => (example, true),
            };
            let line = format!("\n{}{name}: {value}\n", "  ".repeat(setting.path.len() - 1));
            assert!(text.contains(&line), "{key} is missing: {text}");
            if is_example {
                defaults = defaults.replace(&line, "\n");
            }
        }
        // A section without settings is a mistake.
        let defaults = defaults.replace("\n  password_command:\n", "\n");
        // The settings of an identity provider need its keys.
        let (before, provider) = defaults.split_once("\naccess:\n").unwrap();
        let (_, after) = provider.split_once("\ndatabase:\n").unwrap();
        let defaults = format!("{before}\ndatabase:\n{after}");
        assert_eq!(read(&defaults), Settings::default(), "{defaults}");

        // A certificate authority needs a check of the certificate, only one setting has the password, and shared
        // tokens are an alternative to an identity provider.
        let examples = text.replace("mode: prefer", "mode: verify-full");
        let examples = examples.replace("\n  token: a-long-random-text\n", "\n");
        let examples = examples.replace("\n  admin_token: another-long-random-text\n", "\n");
        let examples = read(&examples.replace("\n  password: secret\n", "\n")).database;
        assert_eq!(examples.endpoint(), Some(("localhost", 5432)));
        assert_ne!(examples.password_command, PasswordCommand::default());
        assert!(examples.tls.ca_file.is_some() && examples.tls.key_file.is_some());
        assert!(
            template.lines().all(|line| line.starts_with('#') || line.is_empty()),
            "{template}"
        );
    }

    /// Run with `UPDATE_GENERATED_FILES=1` to write the list anew.
    #[test]
    fn the_documentation_lists_every_setting() {
        const START: &str = "<!-- Generated from lamport-config: start -->\n";
        const END: &str = "<!-- Generated from lamport-config: end -->\n";

        let mut list = "\n| Setting | Description | Default | Values |\n| --- | --- | ---: | --- |\n".to_owned();
        for setting in settings() {
            let key = setting.key();
            let (default, values) = match setting.kind {
                Kind::Text { default, .. } => {
                    let default = default.map_or_else(|| "None".to_owned(), |default| format!("`{default}`"));
                    (default, "Text".to_owned())
                }
                Kind::Choice { default, values } => (format!("`{default}`"), format!("`{}`", values.join("`, `"))),
                Kind::Switch { default } => (format!("`{default}`"), "`true`, `false`".to_owned()),
                Kind::List { .. } => ("None".to_owned(), "List of texts".to_owned()),
                Kind::Number { default, range } => {
                    let values = match range.most {
                        Some(most) => format!("{} to {most}", range.least),
                        None => format!("At least {}", range.least),
                    };
                    (default.to_string(), values)
                }
            };
            let meaning = setting.meaning.trim_end_matches('.');
            let variable = setting
                .variable
                .map_or_else(String::new, |variable| format!("<br>`{variable}`"));
            writeln!(list, "| `{key}`{variable} | {meaning} | {default} | {values} |").unwrap();
        }
        list.push('\n');

        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../docs/admin/configuration.md");
        let page = std::fs::read_to_string(&path).unwrap();
        let (before, rest) = page.split_once(START).unwrap();
        let (written, after) = rest.split_once(END).unwrap();
        if std::env::var_os("UPDATE_GENERATED_FILES").is_some_and(|value| value == "1") {
            std::fs::write(&path, format!("{before}{START}{list}{END}{after}")).unwrap();
        } else {
            assert_eq!(
                written, list,
                "docs/admin/configuration.md is outdated. Run: UPDATE_GENERATED_FILES=1 cargo test -p lamport-config"
            );
        }
    }
}

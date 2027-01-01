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
## Start a server:     lamport --config-file lamport.yaml
";

/// A setting as it is declared.
#[derive(Debug)]
pub(crate) struct Setting {
    pub(crate) section: String,
    pub(crate) name: String,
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
    /// A text has no default.
    Text {
        example: String,
    },
}

impl Setting {
    /// Returns the key in the file.
    pub(crate) fn key(&self) -> String {
        format!("{}.{}", self.section, self.name)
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
    let schema = schema();
    let mut settings = Vec::new();
    for (section, declared) in schema["properties"].as_object().into_iter().flatten() {
        for (name, declared) in declared["properties"].as_object().into_iter().flatten() {
            settings.push(Setting {
                section: section.clone(),
                name: name.clone(),
                variable: declared["x-env"].as_str().map(str::to_owned),
                meaning: declared["description"].as_str().unwrap_or_default().to_owned(),
                kind: match declared["default"].as_u64() {
                    Some(default) => Kind::Number {
                        default,
                        range: Range {
                            least: declared["minimum"].as_u64().unwrap_or_default(),
                            most: declared["maximum"].as_u64(),
                        },
                    },
                    None => Kind::Text {
                        example: declared["examples"][0].as_str().unwrap_or_default().to_owned(),
                    },
                },
            });
        }
    }
    settings
}

/// Returns a configuration file with every setting and its default or an example, all of them commented out.
#[must_use]
pub fn template() -> String {
    let mut template = TEMPLATE_START.to_owned();
    let mut section = String::new();
    for setting in settings() {
        if setting.section != section {
            template.extend(["\n#", &setting.section, ":\n"]);
            section.clone_from(&setting.section);
        }
        let Setting {
            name,
            variable,
            meaning,
            kind,
            ..
        } = setting;
        let (values, value) = match kind {
            Kind::Number { default, range } => (format!("A whole number {range}."), default.to_string()),
            Kind::Text { example } => ("No default. This is an example.".to_owned(), example),
        };
        let variable = variable.map_or_else(String::new, |variable| format!(" Variable: {variable}"));
        let _infallible = write!(template, "\n## {meaning}\n## {values}{variable}\n#  {name}: {value}\n");
    }
    template
}

#[cfg(test)]
mod tests {
    use std::env::VarError;
    use std::fmt::Write as _;
    use std::path::Path;

    use super::{Kind, settings, template};
    use crate::{Purpose, Settings, load};

    #[test]
    fn every_setting_is_declared_completely() {
        let settings = settings();
        assert_eq!(settings.len(), 14);
        for setting in settings {
            let key = setting.key();
            match setting.variable {
                Some(variable) => assert!(variable.starts_with("LAMPORT_"), "{key}"),
                // A file can be shared. The variable has the secret itself.
                None => assert_eq!(key, "database.url_file"),
            }
            match setting.kind {
                Kind::Number { default, range } => assert!(range.least > 0 && range.contains(default), "{key}"),
                Kind::Text { example } => assert!(!example.is_empty(), "{key}"),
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
        let mut text = lines.collect::<Vec<_>>().join("\n") + "\n";
        let path = std::env::temp_dir().join(format!("lamport-template-{}.yaml", std::process::id()));
        let read = |text: &str| {
            std::fs::write(&path, text).unwrap();
            let read = load(Some(&path), |_| Err(VarError::NotPresent), Purpose::Check);
            std::fs::remove_file(&path).unwrap();
            read.unwrap_or_else(|error| panic!("{error}: {text}"))
        };
        for setting in settings() {
            let (key, name) = (setting.key(), setting.name);
            let value = match &setting.kind {
                Kind::Number { default, .. } => default.to_string(),
                Kind::Text { example } => example.clone(),
            };
            let line = format!("\n  {name}: {value}\n");
            assert!(text.contains(&line), "{key} is missing: {text}");
            if let Kind::Text { .. } = setting.kind {
                assert_ne!(
                    read(&format!("{}:{line}", setting.section)),
                    Settings::default(),
                    "{key}"
                );
                text = text.replace(&line, "\n");
            }
        }
        assert_eq!(read(&text), Settings::default(), "{text}");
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
            let (default, values) = match setting.kind {
                Kind::Text { .. } => ("None".to_owned(), "Text".to_owned()),
                Kind::Number { default, range } => {
                    let values = match range.most {
                        Some(most) => format!("{} to {most}", range.least),
                        None => format!("At least {}", range.least),
                    };
                    (default.to_string(), values)
                }
            };
            let (key, meaning) = (setting.key(), setting.meaning.trim_end_matches('.'));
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

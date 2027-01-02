//! The commands for configuration files.

use std::error::Error;
use std::path::{Path, PathBuf};

use clap::Subcommand;
use lamport_config::Purpose;
use lamport_server::{AccessControl, access};

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Validate a configuration file and the environment variables
    Check {
        /// File to validate. The variable `LAMPORT_CONFIG_FILE` is ignored
        file: PathBuf,
    },
    /// Print a configuration file with every setting
    Template,
}

impl Command {
    /// Returns what the command prints.
    pub(crate) fn run(self) -> Result<String, Box<dyn Error>> {
        match self {
            Self::Check { file } => check(&file),
            Self::Template => Ok(lamport_config::template()),
        }
    }
}

/// Checks the settings in `file`, and describes them if they are valid.
fn check(file: &Path) -> Result<String, Box<dyn Error>> {
    let settings = lamport_config::load(Some(file), |name| std::env::var(name), Purpose::Server)?;
    if let AccessControl::IdentityProvider(provider) = access(&settings.access) {
        provider.check()?;
    }
    let mut text = "the settings are valid\n".to_owned();
    if settings.database.address.is_none() {
        text.push_str("only `lamport start-dev` can use them, because database.address is missing\n");
    }
    Ok(text)
}

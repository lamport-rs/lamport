//! The arguments of the `lamport` command.

pub(crate) mod config;
pub(crate) mod schema;

use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};
use lamport_config::{Purpose, Settings};
use lamport_server::VERSION;

/// An event-sourcing server.
///
/// Without a command, starts a server on the PostgreSQL database of the settings. An environment variable overrides its
/// setting in the configuration file.
#[derive(Debug, Parser)]
#[command(name = "lamport", version = VERSION, args_conflicts_with_subcommands = true)]
pub(crate) struct Arguments {
    #[command(subcommand)]
    pub(crate) command: Option<Command>,
    #[command(flatten)]
    pub(crate) file: ConfigFile,
}

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Start a development server, without PostgreSQL
    StartDev {
        /// Keep the data in this file. Without it, the data is in memory, and lost when the server stops
        #[arg(long, value_name = "FILE")]
        db_file: Option<PathBuf>,
        #[command(flatten)]
        file: ConfigFile,
    },
    /// Validate a configuration file, or print a template
    #[command(subcommand)]
    Config(config::Command),
    /// Create, update or check the schema of the PostgreSQL database
    #[command(subcommand)]
    Schema(schema::Command),
}

/// The option for the configuration file.
#[derive(Debug, Args)]
pub(crate) struct ConfigFile {
    /// Read the settings from this file. Without it, the variable `LAMPORT_CONFIG_FILE` can contain the path
    #[arg(long = "config-file", value_name = "FILE")]
    path: Option<PathBuf>,
}

impl ConfigFile {
    /// Reads the settings from the file, if there is one, and the environment.
    pub(crate) fn settings(self, purpose: Purpose) -> Result<Settings, lamport_config::Error> {
        // Not read by the parser, which refuses an empty variable, and one together with a command.
        let named = || std::env::var_os("LAMPORT_CONFIG_FILE").filter(|file| !file.is_empty());
        let path = self.path.or_else(|| named().map(PathBuf::from));
        lamport_config::load(path.as_deref(), |name| std::env::var(name), purpose)
    }
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory as _;

    use super::Arguments;

    /// The parser checks its definitions only when it runs, and only those of the command that it reads.
    #[test]
    fn the_definitions_of_all_commands_are_right() {
        Arguments::command().debug_assert();
    }
}

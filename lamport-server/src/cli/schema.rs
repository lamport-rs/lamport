//! The commands for the schema of the PostgreSQL database.

use std::error::Error;

use clap::Subcommand;
use lamport_config::Purpose;
use lamport_server::{PostgresServer, Schema, postgres};

use super::ConfigFile;

#[derive(Debug, Subcommand)]
pub(crate) enum Command {
    /// Create the schema, or update it to the version of this binary
    ///
    /// Run it before the servers start, as a user that can create tables. It can run again, and while servers use the
    /// database.
    Update(ConfigFile),
    /// Print the version of the schema, and fail if a server of this version can't use it
    Version(ConfigFile),
}

impl Command {
    /// Returns what the command prints.
    pub(crate) fn run(self) -> Result<String, Box<dyn Error>> {
        let runtime = tokio::runtime::Runtime::new()?;
        let schema: Result<Schema, Box<dyn Error>> = runtime.block_on(async {
            match self {
                Self::Update(file) => Ok(Schema::update(&server(file)?).await?),
                Self::Version(file) => Ok(Schema::read(&server(file)?).await?),
            }
        });
        // Dropping the runtime would wait for a lookup of the database's name, which can take long.
        runtime.shutdown_background();
        let schema = schema?;
        schema.check()?;
        let (found, required) = (schema.version().unwrap_or_default(), Schema::required());
        Ok(format!(
            "the schema has version {found}, and version {required} is required\n"
        ))
    }
}

/// Returns the database of the settings.
fn server(file: ConfigFile) -> Result<PostgresServer, Box<dyn Error>> {
    let settings = file.settings(Purpose::Server)?;
    let server = postgres(&settings.database);
    Ok(server.ok_or("database.address or LAMPORT_DATABASE_ADDRESS is required")?)
}

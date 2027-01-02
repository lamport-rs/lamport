//! The `lamport` command.

mod cli;

use std::error::Error;
use std::io::{self, Write as _};
use std::path::PathBuf;
use std::pin::pin;
use std::process::ExitCode;

use clap::Parser as _;
use lamport_config::{LogFormat, LogLevel, Purpose, Settings};
use lamport_server::{AccessControl, Config, Database, Server, postgres};
use lamport_telemetry::log::{self, LevelFilter};

use crate::cli::{Arguments, Command, ConfigFile};

/// The allocator of the whole process.
///
/// A node allocates on every thread for each message, and the allocator of the system makes the threads
/// wait for each other.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Where a server keeps its data.
enum Data {
    /// In the PostgreSQL database that the settings name.
    Postgres,
    /// In this file or in memory, for development.
    Development(Option<PathBuf>),
}

fn main() -> ExitCode {
    let Arguments { command, file } = Arguments::parse();
    let printed = match command {
        None => return start(Data::Postgres, file),
        Some(Command::StartDev { db_file, file }) => return start(Data::Development(db_file), file),
        Some(Command::Config(command)) => command.run(),
        Some(Command::Schema(command)) => command.run(),
    };
    let printed = printed.and_then(|text| Ok(io::stdout().write_all(text.as_bytes())?));
    match printed {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{}", with_causes(error.as_ref()));
            ExitCode::FAILURE
        }
    }
}

/// Runs a server, and logs why it ends if nothing asked it to.
fn start(data: Data, file: ConfigFile) -> ExitCode {
    let purpose = match data {
        Data::Postgres => Purpose::Server,
        Data::Development(_) => Purpose::Development,
    };
    let settings = file.settings(purpose);
    // Also if the settings are wrong, for the error.
    let log = settings.as_ref().map_or_default(|settings| settings.log);
    log::start(level(log.level), log.format == LogFormat::Json);
    log::panics();
    let config = settings.map_err(Box::from).and_then(|settings| config(data, &settings));
    match config.and_then(serve) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let text = with_causes(error.as_ref());
            if tracing::enabled!(tracing::Level::ERROR) {
                tracing::error!(name: "server.failed", "{text}");
            } else {
                eprintln!("{text}");
            }
            ExitCode::FAILURE
        }
    }
}

/// Describes `error` with its causes, except those that its own text contains.
fn with_causes(error: &(dyn Error + 'static)) -> String {
    let text = error.to_string();
    match error.source().map(with_causes) {
        Some(cause) if !text.ends_with(&cause) => format!("{text}: {cause}"),
        _ => text,
    }
}

/// Returns what the server needs to start.
fn config(data: Data, settings: &Settings) -> Result<Config, Box<dyn Error>> {
    let database = match data {
        Data::Postgres => Database::Postgres(postgres(&settings.database).ok_or(
            "database.address or LAMPORT_DATABASE_ADDRESS is required. `lamport start-dev` starts a development server \
             without PostgreSQL",
        )?),
        Data::Development(path) => Database::Embedded { path },
    };
    Ok(Config::new(settings, database))
}

fn level(level: LogLevel) -> LevelFilter {
    match level {
        LogLevel::Trace => LevelFilter::TRACE,
        LogLevel::Debug => LevelFilter::DEBUG,
        LogLevel::Info => LevelFilter::INFO,
        LogLevel::Warn => LevelFilter::WARN,
        LogLevel::Error => LevelFilter::ERROR,
        LogLevel::Off => LevelFilter::OFF,
    }
}

/// Runs a server until the process is asked to stop.
fn serve(config: Config) -> Result<(), Box<dyn Error>> {
    let runtime = tokio::runtime::Runtime::new()?;
    let ended = runtime.block_on(run(config));
    // Closes the connections that are left. Dropping the runtime would also wait for a lookup of the database's name,
    // which can block a thread for long.
    runtime.shutdown_background();
    ended
}

async fn run(config: Config) -> Result<(), Box<dyn Error>> {
    let exporters = lamport_telemetry::export(&config.otlp, config.prometheus)?;
    let ended = Box::pin(run_server(config)).await;
    exporters.shutdown().await;
    ended
}

async fn run_server(config: Config) -> Result<(), Box<dyn Error>> {
    // Before the server opens its database and listens, so that no signal is missed.
    let mut stop = pin!(stop_signal()?);
    match &config.database {
        Database::Postgres(_) => {}
        Database::Embedded { path: None } => tracing::info!(
            name: "server.development",
            "this is a development server, not for production. Its data is lost when it stops",
        ),
        Database::Embedded { path: Some(file) } => tracing::info!(
            name: "server.development",
            file = %file.display(),
            "this is a development server, not for production",
        ),
    }
    let (is_open, is_encrypted) = (config.access == AccessControl::Open, config.tls.is_some());
    if let AccessControl::IdentityProvider(provider) = &config.access {
        for source in provider
            .key_sources
            .iter()
            .filter(|source| source.starts_with("http://"))
        {
            tracing::warn!(
                name: "access.keys.unencrypted",
                source,
                "the keys of the identity provider are read without TLS: whoever controls the network can replace them",
            );
        }
    }
    let (tls, clients) = match &config.tls {
        None => ("off", "every client that can reach the server"),
        Some(tls) if tls.client_ca_file.is_none() => ("on", "every client that can reach the server"),
        Some(_) => ("on, with client certificates", "every client with a certificate"),
    };
    let server = tokio::select! {
        biased;
        () = &mut stop => {
            tracing::info!(name: "server.stopped", "the server was asked to stop before it had started");
            return Ok(());
        }
        server = Server::bind(config) => server?,
    };
    tracing::info!(
        name: "server.listening",
        address = %server.address(),
        metrics_address = %server.metrics_address(),
        tls,
        "the server accepts connections",
    );
    if is_open {
        tracing::warn!(
            name: "server.access.open",
            "access is open: {clients} can store and read events, send and handle commands and queries, and create and \
             delete contexts",
        );
    } else if !is_encrypted {
        tracing::warn!(
            name: "server.access.unencrypted",
            "tokens are sent unencrypted, because TLS is off on the gRPC port",
        );
    }
    Box::pin(server.run(stop)).await?;
    tracing::info!(name: "server.stopped", "the server has shut down");
    Ok(())
}

/// Completes when the process receives SIGINT or SIGTERM.
#[cfg(unix)]
fn stop_signal() -> io::Result<impl Future<Output = ()>> {
    use tokio::signal::unix::{SignalKind, signal};

    let (mut interrupt, mut terminate) = (signal(SignalKind::interrupt())?, signal(SignalKind::terminate())?);
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    })
}

/// Completes when the process receives Ctrl+C.
#[cfg(not(unix))]
fn stop_signal() -> io::Result<impl Future<Output = ()>> {
    Ok(async {
        let _failed = tokio::signal::ctrl_c().await;
    })
}

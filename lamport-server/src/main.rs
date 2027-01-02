//! The `lamport` command.

use std::error::Error;
use std::ffi::{OsStr, OsString};
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::process::ExitCode;

use lamport_config::{LogFormat, LogLevel, Purpose, Settings};
use lamport_server::{AccessControl, Config, Database, Server, VERSION, access, postgres};
use lamport_telemetry::log::{self, LevelFilter};

const USAGE: &str = "usage: lamport [--config-file FILE]
           start a server on the PostgreSQL database at LAMPORT_DATABASE_ADDRESS
       lamport start-dev [--db-file FILE] [--config-file FILE]
           start a development server, with its data in memory or in the file of --db-file
       lamport config check FILE
           validate a configuration file
       lamport config template
           print a configuration file with every setting
       lamport --version
           print the version

LAMPORT_CONFIG_FILE has the path of the file if --config-file is missing. An environment variable overrides
its setting in the file.";

/// The allocator of the whole process.
///
/// A node allocates on every thread for each message, and the allocator of the system makes the threads
/// wait for each other.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// What the command line asks for.
enum Mode {
    /// Start a server, with this configuration file.
    Serve(Data, Option<PathBuf>),
    Check(PathBuf),
    Template,
    Version,
}

/// Where a server keeps its data.
enum Data {
    /// In the PostgreSQL database that the settings name.
    Postgres,
    /// In this file or in memory, for development.
    Development(Option<PathBuf>),
}

/// Returns nothing if the arguments are wrong.
fn mode(arguments: &[OsString]) -> Option<Mode> {
    let path = |path: &OsStr| (!path.is_empty()).then(|| PathBuf::from(path));
    let texts: Vec<_> = arguments.iter().map(|argument| argument.to_str()).collect();
    match texts.as_slice() {
        [Some("config"), Some("check"), _] => Some(Mode::Check(path(&arguments[2])?)),
        [Some("config"), Some("template")] => Some(Mode::Template),
        [Some("--version")] => Some(Mode::Version),
        [Some("start-dev"), ..] => serve_mode(&arguments[1..], true),
        _ => serve_mode(arguments, false),
    }
}

/// Reads the options of a server, each as `--option value` or `--option=value`.
fn serve_mode(options: &[OsString], development: bool) -> Option<Mode> {
    let (mut data, mut config) = (None, None);
    let mut options = options.iter();
    while let Some(option) = options.next() {
        let (name, value) = match option.to_str()?.split_once('=') {
            Some((name, value)) => (name, OsStr::new(value)),
            None => (option.to_str()?, options.next()?.as_os_str()),
        };
        let chosen = match name {
            "--config-file" => &mut config,
            "--db-file" if development => &mut data,
            _ => return None,
        };
        if value.is_empty() || chosen.replace(PathBuf::from(value)).is_some() {
            return None;
        }
    }
    let data = if development {
        Data::Development(data)
    } else {
        Data::Postgres
    };
    let named = || std::env::var_os("LAMPORT_CONFIG_FILE").filter(|file| !file.is_empty());
    Some(Mode::Serve(data, config.or_else(|| named().map(PathBuf::from))))
}

fn main() -> ExitCode {
    let arguments: Vec<_> = std::env::args_os().skip(1).collect();
    let Some(mode) = mode(&arguments) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let printed = match mode {
        Mode::Serve(data, file) => return start(data, file.as_deref()),
        Mode::Check(file) => check(&file),
        Mode::Template => Ok(lamport_config::template()),
        Mode::Version => Ok(format!("lamport {VERSION}\n")),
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

/// Reads the settings from `file` and the environment.
fn settings(file: Option<&Path>, purpose: Purpose) -> Result<Settings, lamport_config::Error> {
    lamport_config::load(file, |name| std::env::var(name), purpose)
}

/// Checks the settings in `file`, and describes them if they are valid.
fn check(file: &Path) -> Result<String, Box<dyn Error>> {
    let settings = settings(Some(file), Purpose::Server)?;
    if let AccessControl::IdentityProvider(provider) = access(&settings.access) {
        provider.check()?;
    }
    let mut text = "the settings are valid\n".to_owned();
    if settings.database.address.is_none() {
        text.push_str("only `lamport start-dev` can use them, because database.address is missing\n");
    }
    Ok(text)
}

/// Runs a server, and logs why it ends if nothing asked it to.
fn start(data: Data, file: Option<&Path>) -> ExitCode {
    let purpose = match data {
        Data::Postgres => Purpose::Server,
        Data::Development(_) => Purpose::Development,
    };
    let settings = settings(file, purpose);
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
        Data::Postgres => postgres(&settings.database).ok_or(
            "database.address or LAMPORT_DATABASE_ADDRESS is required. `lamport start-dev` starts a development server \
             without PostgreSQL",
        )?,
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

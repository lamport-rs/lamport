//! The `lamport` command.

use std::error::Error;
use std::ffi::{OsStr, OsString};
use std::io::{self, IsTerminal as _, Write as _};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use lamport_config::Settings;
use lamport_server::{Config, Server, VERSION};

const USAGE: &str = "usage: lamport [--config-file FILE]  start a server
       lamport config check FILE     validate a configuration file
       lamport config template       print a configuration file with every setting
       lamport --version             print the version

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
    Serve(Option<PathBuf>),
    Check(PathBuf),
    Template,
    Version,
}

/// Returns nothing if the arguments are wrong.
fn mode(arguments: &[OsString]) -> Option<Mode> {
    let path = |path: &OsStr| (!path.is_empty()).then(|| PathBuf::from(path));
    let texts: Vec<_> = arguments.iter().map(|argument| argument.to_str()).collect();
    match texts.as_slice() {
        [] => Some(Mode::Serve(
            std::env::var_os("LAMPORT_CONFIG_FILE").as_deref().and_then(path),
        )),
        [Some("--config-file"), _] => Some(Mode::Serve(Some(path(&arguments[1])?))),
        [Some("config"), Some("check"), _] => Some(Mode::Check(path(&arguments[2])?)),
        [Some("config"), Some("template")] => Some(Mode::Template),
        [Some("--version")] => Some(Mode::Version),
        [Some(option)] => Some(Mode::Serve(Some(path(
            option.strip_prefix("--config-file=")?.as_ref(),
        )?))),
        _ => None,
    }
}

fn main() -> ExitCode {
    let arguments: Vec<_> = std::env::args_os().skip(1).collect();
    let Some(mode) = mode(&arguments) else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };
    let printed = match mode {
        Mode::Serve(file) => return start(file.as_deref()),
        Mode::Check(file) => settings(Some(&file)).map(|_valid| "the settings are valid\n".to_owned()),
        Mode::Template => Ok(lamport_config::template()),
        Mode::Version => Ok(format!("lamport {VERSION}\n")),
    };
    let printed = printed
        .map_err(Box::<dyn Error>::from)
        .and_then(|text| Ok(io::stdout().write_all(text.as_bytes())?));
    match printed {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{}", with_causes(error.as_ref()));
            ExitCode::FAILURE
        }
    }
}

/// Reads the settings from `file` and the environment.
fn settings(file: Option<&Path>) -> Result<Settings, lamport_config::Error> {
    lamport_config::load(file, |name| std::env::var(name))
}

/// Runs a server, and logs why it ends if nothing asked it to.
fn start(file: Option<&Path>) -> ExitCode {
    // https://no-color.org
    let no_color = std::env::var_os("NO_COLOR").is_some_and(|value| !value.is_empty());
    tracing_subscriber::fmt()
        .with_writer(io::stderr)
        .with_ansi(io::stderr().is_terminal() && !no_color)
        .init();
    match serve(file) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(name: "server.failed", "{}", with_causes(error.as_ref()));
            ExitCode::FAILURE
        }
    }
}

fn with_causes(error: &(dyn Error + 'static)) -> String {
    match error.source() {
        Some(cause) => format!("{error}: {}", with_causes(cause)),
        None => error.to_string(),
    }
}

/// Runs a server until the process is asked to stop.
fn serve(file: Option<&Path>) -> Result<(), Box<dyn Error>> {
    let config = Config::from(settings(file)?);
    // Dropping the runtime closes the connections that are left.
    tokio::runtime::Runtime::new()?.block_on(async {
        // Before the server listens, so that no signal is missed once clients can connect.
        let stop = stop_signal()?;
        let server = Server::bind(config).await?;
        tracing::info!(name: "server.listening", address = %server.address(), "the server accepts connections");
        tracing::warn!(
            name: "server.access.open",
            "access is open: every client that can reach the server can send and handle commands and queries",
        );
        server.run(stop).await?;
        tracing::info!(name: "server.stopped", "the server has shut down");
        Ok(())
    })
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

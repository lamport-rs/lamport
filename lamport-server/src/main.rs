//! The `lamport` command.

use std::error::Error;
use std::io::{self, IsTerminal as _};
use std::process::ExitCode;

use lamport_server::{Config, Server, VERSION};

const USAGE: &str = "usage: lamport            start a server
       lamport --version  print the version";

/// The allocator of the whole process.
///
/// A node allocates on every thread for each message, and the allocator of the system makes the threads
/// wait for each other.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> ExitCode {
    let arguments: Vec<_> = std::env::args_os().skip(1).collect();
    match arguments.as_slice() {
        [] => {}
        [only] if only == "--version" => {
            println!("lamport {VERSION}");
            return ExitCode::SUCCESS;
        }
        _ => {
            eprintln!("{USAGE}");
            return ExitCode::from(2);
        }
    }
    // https://no-color.org
    let no_color = std::env::var_os("NO_COLOR").is_some_and(|value| !value.is_empty());
    tracing_subscriber::fmt()
        .with_writer(io::stderr)
        .with_ansi(io::stderr().is_terminal() && !no_color)
        .init();
    match serve() {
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
fn serve() -> Result<(), Box<dyn Error>> {
    let config = Config::from_env()?;
    // Dropping the runtime closes the connections that are left.
    tokio::runtime::Runtime::new()?.block_on(async {
        // Before the server listens, so that no signal is missed once clients can connect.
        let stop = stop_signal()?;
        let server = Server::bind(config).await?;
        tracing::info!(name: "server.listening", address = %server.address(), "the server accepts connections");
        tracing::warn!(
            name: "server.access.open",
            "access is open: every client that can reach the server can send and handle commands",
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

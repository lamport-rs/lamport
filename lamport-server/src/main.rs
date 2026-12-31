//! The `lamport` command.

use std::process::ExitCode;

use lamport_server::VERSION;

fn main() -> ExitCode {
    if std::env::args().nth(1).as_deref() == Some("--version") {
        println!("lamport {VERSION}");
        return ExitCode::SUCCESS;
    }
    eprintln!("usage: lamport --version");
    ExitCode::from(2)
}

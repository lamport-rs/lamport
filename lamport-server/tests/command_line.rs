//! What the `lamport` command prints and how it exits.

use std::io::{BufRead as _, BufReader, Read as _};
use std::net::TcpListener;
use std::process::{Command, Output, Stdio};

fn lamport(arguments: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_lamport"));
    command.args(arguments);
    command
}

fn output(command: &mut Command) -> (Output, String) {
    let output = command.output().expect("the command runs");
    let errors = String::from_utf8_lossy(&output.stderr).into_owned();
    (output, errors)
}

#[test]
fn prints_its_version() {
    let (output, _) = output(&mut lamport(&["--version"]));
    assert!(output.status.success(), "exits with success");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("lamport {}\n", lamport_server::VERSION)
    );
}

#[test]
fn allocates_memory_with_mimalloc() {
    // The allocator reports itself if it is asked to.
    let (_, errors) = output(lamport(&["--version"]).env("MIMALLOC_VERBOSE", "1"));
    assert!(errors.contains("mimalloc"), "{errors}");
}

#[test]
fn refuses_to_run_with_an_unknown_argument() {
    for arguments in [&["start"][..], &["--version", "more"]] {
        let (output, errors) = output(&mut lamport(arguments));
        assert_eq!(output.status.code(), Some(2));
        assert!(errors.starts_with("usage: lamport"), "{errors}");
    }
}

#[test]
fn does_not_start_with_an_invalid_setting() {
    let (output, errors) = output(lamport(&[]).env("LAMPORT_SHUTDOWN_DRAIN_MS", "ten"));
    assert_eq!(output.status.code(), Some(1));
    assert!(
        errors.contains("LAMPORT_SHUTDOWN_DRAIN_MS must be a whole number"),
        "{errors}"
    );
}

#[test]
fn does_not_start_on_a_port_that_is_in_use() {
    let taken = TcpListener::bind("0.0.0.0:0").unwrap();
    let port = taken.local_addr().unwrap().port().to_string();
    let (output, errors) = output(lamport(&[]).env("LAMPORT_GRPC_PORT", &port));
    assert_eq!(output.status.code(), Some(1));
    assert!(
        errors.contains(&format!("cannot listen on 0.0.0.0:{port}: ")),
        "{errors}"
    );
}

#[cfg(unix)]
#[test]
fn serves_until_it_is_asked_to_stop() {
    for signal in ["TERM", "INT"] {
        let port = TcpListener::bind("0.0.0.0:0").unwrap().local_addr().unwrap().port();
        let mut server = lamport(&[])
            .env("LAMPORT_GRPC_PORT", port.to_string())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut log = BufReader::new(server.stderr.take().unwrap());
        let mut start = String::new();
        while !start.contains("access is open") {
            assert_ne!(log.read_line(&mut start).unwrap(), 0, "the server ended: {start}");
        }
        assert!(start.contains(&format!("0.0.0.0:{port}")), "{start}");
        assert!(!start.contains('\u{1b}'), "colors outside a terminal: {start:?}");
        std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();

        let id = server.id().to_string();
        let sent = Command::new("kill").args(["-s", signal, &id]).status().unwrap();
        assert!(sent.success(), "the signal is sent");
        assert!(server.wait().unwrap().success(), "{signal}");
        let mut end = String::new();
        log.read_to_string(&mut end).unwrap();
        assert!(end.contains("the server has shut down"), "{end}");
    }
}

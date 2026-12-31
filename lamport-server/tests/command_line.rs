//! What the `lamport` command prints and how it exits.

use std::io::{BufRead as _, BufReader, Read as _};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};

fn lamport(arguments: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_lamport"));
    command.args(arguments);
    // A free port or a file from the shell would start a server that never ends.
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("LAMPORT_") {
            command.env_remove(name);
        }
    }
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
    for arguments in [
        &["start"][..],
        &["--version", "more"],
        &["--config-file"],
        &["--config-file="],
        &["--config-file", ""],
        &["--config-file", "a.yaml", "b.yaml"],
        &["config"],
        &["config", "check"],
        &["config", "check", "a.yaml", "b.yaml"],
        &["config", "template", "a.yaml"],
    ] {
        let (output, errors) = output(&mut lamport(arguments));
        assert_eq!(output.status.code(), Some(2), "{arguments:?}");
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

/// Writes a configuration file for the test `name`.
fn file(name: &str, text: &str) -> String {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}.yaml"));
    std::fs::write(&path, text).unwrap();
    path.into_os_string().into_string().unwrap()
}

/// Every port is in use, so the message shows which one the server read.
#[test]
fn starts_with_the_file_that_it_is_given_and_a_variable_overrides_it() {
    let taken = [(); 3].map(|()| TcpListener::bind("0.0.0.0:0").unwrap());
    let [first, second, third] = taken.each_ref().map(|taken| taken.local_addr().unwrap().port());
    let one = file("one", &format!("listen:\n  grpc_port: {first}\n"));
    let two = file("two", &format!("listen:\n  grpc_port: {second}\n"));
    let third = third.to_string();
    let with_equals = format!("--config-file={one}");
    let option = ["--config-file", &one];
    let as_option = [("LAMPORT_CONFIG_FILE", two.as_str())];
    let as_port = [("LAMPORT_GRPC_PORT", third.as_str())];
    let empty = [("LAMPORT_CONFIG_FILE", ""), as_port[0]];
    for (arguments, variables, port) in [
        (&option[..], &[][..], first.to_string()),
        (&[&with_equals], &[], first.to_string()),
        (&[], &as_option, second.to_string()),
        (&option, &as_option, first.to_string()),
        (&option, &as_port, third.clone()),
        (&[], &empty, third.clone()),
    ] {
        let (output, errors) = output(lamport(arguments).envs(variables.iter().copied()));
        assert_eq!(output.status.code(), Some(1));
        let expected = format!("cannot listen on 0.0.0.0:{port}: ");
        assert!(errors.contains(&expected), "{arguments:?} {variables:?}: {errors}");
    }
}

#[test]
fn does_not_start_with_a_file_that_is_wrong_or_missing() {
    let wrong = file("wrong", "limits:\n  connections: 0\n");
    let (output_of_wrong, errors) = output(&mut lamport(&["--config-file", &wrong]));
    assert_eq!(output_of_wrong.status.code(), Some(1));
    assert!(
        errors.contains("wrong.yaml: limits.connections must be a whole number"),
        "{errors}"
    );
    let (output_of_missing, errors) = output(&mut lamport(&["--config-file", "missing.yaml"]));
    assert_eq!(output_of_missing.status.code(), Some(1));
    assert!(errors.contains("cannot read missing.yaml: "), "{errors}");
}

#[test]
fn checks_a_file_without_a_start() {
    let right = file("right", "limits:\n  connections: 5\n");
    let wrong = file("unknown", "limits:\n  conections: 5\n");
    // Only the argument counts.
    let (output_of_right, errors) = output(lamport(&["config", "check", &right]).env("LAMPORT_CONFIG_FILE", &wrong));
    assert_eq!(output_of_right.status.code(), Some(0), "{errors}");
    assert_eq!(
        String::from_utf8_lossy(&output_of_right.stdout),
        "the settings are valid\n"
    );

    let (output_of_wrong, errors) = output(&mut lamport(&["config", "check", &wrong]));
    assert_eq!(output_of_wrong.status.code(), Some(1));
    assert!(errors.contains("`conections` at line 2"), "{errors}");

    let (output_of_variable, errors) =
        output(lamport(&["config", "check", &right]).env("LAMPORT_LIMIT_CONNECTIONS", "0"));
    assert_eq!(output_of_variable.status.code(), Some(1));
    assert!(
        errors.contains("LAMPORT_LIMIT_CONNECTIONS must be a whole number"),
        "{errors}"
    );
}

#[test]
fn prints_a_template_that_can_be_used() {
    let (output_of_template, _) = output(&mut lamport(&["config", "template"]));
    assert!(output_of_template.status.success(), "exits with success");
    let text = String::from_utf8(output_of_template.stdout).unwrap();
    assert!(text.contains("#  grpc_port: 19780\n"), "{text}");
    let (output_of_check, errors) = output(&mut lamport(&["config", "check", &file("template", &text)]));
    assert_eq!(output_of_check.status.code(), Some(0), "{errors}");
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

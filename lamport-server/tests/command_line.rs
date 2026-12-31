//! What the `lamport` command prints and how it exits.

use std::process::Command;

#[test]
fn prints_its_version() {
    let output = Command::new(env!("CARGO_BIN_EXE_lamport"))
        .arg("--version")
        .output()
        .expect("the command runs");
    assert!(output.status.success(), "exits with success");
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        format!("lamport {}\n", lamport_server::VERSION)
    );
}

#[test]
fn refuses_to_run_without_an_argument() {
    let output = Command::new(env!("CARGO_BIN_EXE_lamport"))
        .output()
        .expect("the command runs");
    assert_eq!(output.status.code(), Some(2));
}

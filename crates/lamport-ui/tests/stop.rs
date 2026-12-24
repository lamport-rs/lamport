//! The standalone UI server stops when it is asked to, as a container runtime asks.
//!
//! Runs the `lamport-ui` binary, which Cargo only hands to the tests of the crate
//! that builds it.

#![cfg(unix)]

use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::Duration;

/// How often to look again, and how many times: ten seconds in all.
const PAUSE: Duration = Duration::from_millis(50);
const ATTEMPTS: u32 = 200;

/// Ends the server process with the test, however the test ends.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ignored = self.0.kill();
        let _ignored = self.0.wait();
    }
}

impl Server {
    /// Waits until the process has ended by itself.
    fn ended(&mut self) -> ExitStatus {
        for _ in 0..ATTEMPTS {
            if let Some(status) = self.0.try_wait().expect("the process can be asked for") {
                return status;
            }
            std::thread::sleep(PAUSE);
        }
        panic!("the UI server never stopped");
    }
}

#[test]
fn the_ui_server_stops_cleanly_on_a_terminate_signal() {
    let port = TcpListener::bind((Ipv4Addr::UNSPECIFIED, 0))
        .and_then(|listener| listener.local_addr())
        .expect("a port is free")
        .port();
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_lamport-ui"))
            .env("LAMPORT_UI_PORT", port.to_string())
            .stdout(Stdio::null())
            .spawn()
            .expect("the UI server starts"),
    );
    let answers = (0..ATTEMPTS).any(|_| {
        std::thread::sleep(PAUSE);
        TcpStream::connect((Ipv4Addr::LOCALHOST, port)).is_ok()
    });
    assert!(answers, "the UI server listens");

    let asked = Command::new("kill")
        .args(["-TERM", &server.0.id().to_string()])
        .status()
        .expect("the signal is sent");
    assert!(asked.success());

    let status = server.ended();
    assert!(
        status.success(),
        "the UI server ends by itself, not by the signal: {status}"
    );
}

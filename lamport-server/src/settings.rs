//! The settings of a server, and the environment variables that they are read from.

use std::env::VarError;
use std::net::SocketAddr;
use std::ops::RangeInclusive;
use std::time::Duration;

use lamport_frontend::{MAX_MESSAGE_BYTES, ReceiveLimits};
use lamport_gateway::Limits;

/// Longest time that a setting can have, in milliseconds: one year.
const LONGEST_MS: u64 = 365 * 24 * 60 * 60 * 1000;

/// What a server needs to start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    /// The address for gRPC. Port 19780 on every interface by default.
    pub address: SocketAddr,
    /// Connections that can be open at once. 1,000 by default.
    pub connections: u32,
    /// The limits of the command bus.
    pub limits: Limits,
    /// The limits for messages that clients don't complete.
    pub receive: ReceiveLimits,
    /// Bytes of the large messages that clients don't read, of all clients. 256 MiB by default.
    pub sending_bytes: usize,
    /// How long handlers can answer the commands that they received, once the server shuts down. 10
    /// seconds by default.
    pub drain: Duration,
    /// When the server closes the connection of a client that doesn't respond.
    pub keepalive: Keepalive,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            address: SocketAddr::from(([0, 0, 0, 0], 19780)),
            connections: 1_000,
            limits: Limits::default(),
            receive: ReceiveLimits::default(),
            sending_bytes: 256 * 1024 * 1024,
            drain: Duration::from_secs(10),
            keepalive: Keepalive::default(),
        }
    }
}

/// How a server detects that a client is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Keepalive {
    /// Time without traffic until the server sends a ping. 5 seconds by default.
    pub interval: Duration,
    /// Time that the client has to respond, to start HTTP/2 on a new connection, and to accept more data. 10
    /// seconds by default.
    pub timeout: Duration,
}

impl Default for Keepalive {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(5),
            timeout: Duration::from_secs(10),
        }
    }
}

/// An environment variable with a value that can't be used.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{name} must be a whole number from {} to {}", range.start(), range.end())]
pub struct InvalidSetting {
    name: &'static str,
    range: RangeInclusive<u64>,
}

impl Config {
    /// Reads the settings from the environment. A variable that is missing or empty has its default.
    ///
    /// # Errors
    ///
    /// Returns the first variable with a value that is no number or outside its range.
    pub fn from_env() -> Result<Self, InvalidSetting> {
        Self::read(|name| std::env::var(name))
    }

    fn read(variable: impl Fn(&str) -> Result<String, VarError>) -> Result<Self, InvalidSetting> {
        let read = |name: &'static str, range: RangeInclusive<u64>| match variable(name) {
            Err(VarError::NotPresent) => Ok(None),
            Ok(value) if value.is_empty() => Ok(None),
            value => match value.ok().and_then(|value| value.parse().ok()) {
                Some(number) if range.contains(&number) => Ok(Some(number)),
                _ => Err(InvalidSetting { name, range }),
            },
        };
        // Every number in the range fits.
        let size = |number: u64| usize::try_from(number).unwrap_or(usize::MAX);
        let sizes = 1..=u64::try_from(usize::MAX).unwrap_or(u64::MAX);

        let mut config = Self::default();
        if let Some(port) = read("LAMPORT_GRPC_PORT", 1..=u16::MAX.into())? {
            config.address.set_port(u16::try_from(port).unwrap_or(u16::MAX));
        }
        if let Some(connections) = read("LAMPORT_LIMIT_CONNECTIONS", 1..=u32::MAX.into())? {
            config.connections = u32::try_from(connections).unwrap_or(u32::MAX);
        }
        if let Some(ms) = read("LAMPORT_COMMAND_TIMEOUT_MS", 1..=LONGEST_MS)? {
            config.limits.timeout = Duration::from_millis(ms);
        }
        if let Some(ms) = read("LAMPORT_SHUTDOWN_DRAIN_MS", 1..=LONGEST_MS)? {
            config.drain = Duration::from_millis(ms);
        }
        if let Some(bytes) = read("LAMPORT_LIMIT_WAITING_CALL_BYTES", sizes.clone())? {
            config.limits.queued_bytes = size(bytes);
        }
        // The largest message has to fit.
        let messages = MAX_MESSAGE_BYTES.try_into().unwrap_or(u64::MAX)..=*sizes.end();
        if let Some(bytes) = read("LAMPORT_LIMIT_RECEIVING_BYTES", messages.clone())? {
            config.receive.bytes = size(bytes);
        }
        if let Some(bytes) = read("LAMPORT_LIMIT_SENDING_BYTES", messages)? {
            config.sending_bytes = size(bytes);
        }
        if let Some(names) = read("LAMPORT_LIMIT_SUBSCRIPTIONS", sizes)? {
            config.limits.subscriptions = size(names);
        }
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use std::env::VarError;
    use std::ffi::OsString;
    use std::time::Duration;

    use super::{Config, InvalidSetting};

    fn read(variables: &[(&str, &str)]) -> Result<Config, String> {
        let find = |name: &str| variables.iter().find(|(known, _)| *known == name);
        let config = Config::read(|name| {
            find(name)
                .map(|(_, value)| (*value).to_owned())
                .ok_or(VarError::NotPresent)
        });
        config.map_err(|error: InvalidSetting| error.to_string())
    }

    #[test]
    fn the_defaults_are_those_of_the_docs() {
        let config = read(&[]).unwrap();
        assert_eq!(config.address.to_string(), "0.0.0.0:19780");
        assert_eq!(config.connections, 1_000);
        assert_eq!(config.limits.timeout, Duration::from_mins(5));
        assert_eq!(config.limits.queued_bytes, 256 * 1024 * 1024);
        assert_eq!(config.limits.subscriptions, 10_000);
        assert_eq!(config.receive.bytes, 256 * 1024 * 1024);
        assert_eq!(config.sending_bytes, 256 * 1024 * 1024);
        assert_eq!(config.receive.timeout, Duration::from_secs(30));
        assert_eq!(config.drain, Duration::from_secs(10));
        assert_eq!(config.keepalive.interval, Duration::from_secs(5));
        assert_eq!(config.keepalive.timeout, Duration::from_secs(10));
    }

    #[test]
    fn each_variable_sets_one_value() {
        let config = read(&[
            ("LAMPORT_GRPC_PORT", "65535"),
            ("LAMPORT_LIMIT_CONNECTIONS", "4294967295"),
            ("LAMPORT_COMMAND_TIMEOUT_MS", "31536000000"),
            ("LAMPORT_SHUTDOWN_DRAIN_MS", "1"),
            ("LAMPORT_LIMIT_WAITING_CALL_BYTES", "2"),
            ("LAMPORT_LIMIT_SUBSCRIPTIONS", "3"),
            ("LAMPORT_LIMIT_RECEIVING_BYTES", "4194304"),
            ("LAMPORT_LIMIT_SENDING_BYTES", "4194305"),
        ])
        .unwrap();
        assert_eq!(config.address.port(), 65_535);
        assert_eq!(config.connections, u32::MAX);
        assert_eq!(config.limits.timeout, Duration::from_hours(365 * 24));
        assert_eq!(config.drain, Duration::from_millis(1));
        assert_eq!(config.limits.queued_bytes, 2);
        assert_eq!(config.limits.subscriptions, 3);
        assert_eq!(config.receive.bytes, 4_194_304);
        assert_eq!(config.sending_bytes, 4_194_305);
        assert_eq!(read(&[("LAMPORT_GRPC_PORT", "")]), Ok(Config::default()));
    }

    #[test]
    fn rejects_values_that_are_no_number_or_out_of_range() {
        let names = [
            "LAMPORT_GRPC_PORT",
            "LAMPORT_LIMIT_CONNECTIONS",
            "LAMPORT_COMMAND_TIMEOUT_MS",
            "LAMPORT_SHUTDOWN_DRAIN_MS",
            "LAMPORT_LIMIT_WAITING_CALL_BYTES",
            "LAMPORT_LIMIT_SUBSCRIPTIONS",
            "LAMPORT_LIMIT_RECEIVING_BYTES",
            "LAMPORT_LIMIT_SENDING_BYTES",
        ];
        for name in names {
            for value in ["0", "-1", "1.5", "ten", " 1", "18446744073709551616"] {
                let error = read(&[(name, value)]).unwrap_err();
                assert!(error.starts_with(name), "{name}={value}: {error}");
            }
        }
        for (name, value, expected) in [
            (
                "LAMPORT_GRPC_PORT",
                "65536",
                "LAMPORT_GRPC_PORT must be a whole number from 1 to 65535",
            ),
            (
                "LAMPORT_LIMIT_CONNECTIONS",
                "4294967296",
                "LAMPORT_LIMIT_CONNECTIONS must be a whole number from 1 to 4294967295",
            ),
            (
                "LAMPORT_COMMAND_TIMEOUT_MS",
                "31536000001",
                "LAMPORT_COMMAND_TIMEOUT_MS must be a whole number from 1 to 31536000000",
            ),
            (
                "LAMPORT_SHUTDOWN_DRAIN_MS",
                "31536000001",
                "LAMPORT_SHUTDOWN_DRAIN_MS must be a whole number from 1 to 31536000000",
            ),
            (
                "LAMPORT_LIMIT_RECEIVING_BYTES",
                "4194303",
                "LAMPORT_LIMIT_RECEIVING_BYTES must be a whole number from 4194304 to 18446744073709551615",
            ),
            (
                "LAMPORT_LIMIT_SENDING_BYTES",
                "4194303",
                "LAMPORT_LIMIT_SENDING_BYTES must be a whole number from 4194304 to 18446744073709551615",
            ),
        ] {
            assert_eq!(read(&[(name, value)]).unwrap_err(), expected);
        }
        let not_text = Config::read(|_| Err(VarError::NotUnicode(OsString::new())));
        assert_eq!(not_text.unwrap_err().name, "LAMPORT_GRPC_PORT");
    }
}

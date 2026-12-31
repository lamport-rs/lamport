//! Every setting of a server, once.
//!
//! The comment of a field is also the description of the setting in the documentation and in the template,
//! so it is written for operators. `x-env` is the environment variable.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Longest time that a setting can have, in milliseconds: one year.
const LONGEST_MS: u64 = 365 * 24 * 60 * 60 * 1000;

/// Bytes of the largest message, which has to fit into the limits for messages.
const LARGEST_MESSAGE: u64 = 4 * 1024 * 1024;

/// The settings of a Lamport server.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    /// Ports of the server.
    pub listen: Listen,
    /// Commands and their handlers.
    pub commands: Commands,
    /// Limits for all clients together.
    pub limits: Limits,
    /// Shutdown of the server.
    pub shutdown: Shutdown,
}

/// Ports of the server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Listen {
    /// Port for gRPC, on every network interface.
    #[schemars(range(min = 1), extend("x-env" = "LAMPORT_GRPC_PORT"))]
    pub grpc_port: u16,
}

impl Default for Listen {
    fn default() -> Self {
        Self { grpc_port: 19780 }
    }
}

/// Commands and their handlers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Commands {
    /// Longest time from the arrival of a command to its result, in milliseconds.
    #[schemars(range(min = 1, max = LONGEST_MS), extend("x-env" = "LAMPORT_COMMAND_TIMEOUT_MS"))]
    pub timeout_ms: u64,
}

impl Default for Commands {
    fn default() -> Self {
        Self { timeout_ms: 300_000 }
    }
}

/// Limits for all clients together.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    /// Open connections.
    #[schemars(range(min = 1, max = u32::MAX), extend("x-env" = "LAMPORT_LIMIT_CONNECTIONS"))]
    pub connections: u32,
    /// Bytes of incomplete messages from clients.
    #[schemars(range(min = LARGEST_MESSAGE), extend("x-env" = "LAMPORT_LIMIT_RECEIVING_BYTES"))]
    pub receiving_bytes: u64,
    /// Bytes of large messages that clients have not read.
    #[schemars(range(min = LARGEST_MESSAGE), extend("x-env" = "LAMPORT_LIMIT_SENDING_BYTES"))]
    pub sending_bytes: u64,
    /// Bytes of commands that wait for a handler.
    #[schemars(range(min = 1), extend("x-env" = "LAMPORT_LIMIT_WAITING_CALL_BYTES"))]
    pub waiting_call_bytes: u64,
    /// Subscriptions of handlers to command names.
    #[schemars(range(min = 1), extend("x-env" = "LAMPORT_LIMIT_SUBSCRIPTIONS"))]
    pub subscriptions: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            connections: 1_000,
            receiving_bytes: 256 * 1024 * 1024,
            sending_bytes: 256 * 1024 * 1024,
            waiting_call_bytes: 256 * 1024 * 1024,
            subscriptions: 10_000,
        }
    }
}

/// Shutdown of the server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Shutdown {
    /// Time for handlers to answer the commands that they received, in milliseconds.
    #[schemars(range(min = 1, max = LONGEST_MS), extend("x-env" = "LAMPORT_SHUTDOWN_DRAIN_MS"))]
    pub drain_ms: u64,
}

impl Default for Shutdown {
    fn default() -> Self {
        Self { drain_ms: 10_000 }
    }
}

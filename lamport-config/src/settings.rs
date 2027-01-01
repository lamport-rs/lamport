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
    /// Queries and their handlers.
    pub queries: Queries,
    /// Limits for clients.
    pub limits: Limits,
    /// Shutdown of the server.
    pub shutdown: Shutdown,
}

/// Ports of the server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Listen {
    /// Port for gRPC, on every IPv4 network interface.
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
    /// Longest timeout that a sender can set for a command, in milliseconds.
    #[schemars(range(min = 1, max = LONGEST_MS), extend("x-env" = "LAMPORT_COMMAND_TIMEOUT_MS"))]
    pub timeout_ms: u64,
}

impl Default for Commands {
    fn default() -> Self {
        Self { timeout_ms: 300_000 }
    }
}

/// Queries and their handlers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Queries {
    /// Longest timeout that a sender can set for each result of a query, in milliseconds.
    #[schemars(range(min = 1, max = LONGEST_MS), extend("x-env" = "LAMPORT_QUERY_TIMEOUT_MS"))]
    pub timeout_ms: u64,
}

impl Default for Queries {
    fn default() -> Self {
        Self { timeout_ms: 300_000 }
    }
}

/// Limits for clients.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    /// Connections that are open at once, of all clients.
    #[schemars(range(min = 1, max = u32::MAX), extend("x-env" = "LAMPORT_LIMIT_CONNECTIONS"))]
    pub connections: u32,
    /// Bytes of incomplete messages, of all clients.
    #[schemars(range(min = LARGEST_MESSAGE), extend("x-env" = "LAMPORT_LIMIT_RECEIVING_BYTES"))]
    pub receiving_bytes: u64,
    /// Bytes of unread messages of more than 32 KiB, of all clients.
    #[schemars(range(min = LARGEST_MESSAGE), extend("x-env" = "LAMPORT_LIMIT_SENDING_BYTES"))]
    pub sending_bytes: u64,
    /// Bytes of unread results and updates of one query.
    #[schemars(range(min = LARGEST_MESSAGE), extend("x-env" = "LAMPORT_LIMIT_UNREAD_BYTES"))]
    pub unread_bytes: u64,
    /// Bytes of unread results and updates of all queries.
    #[schemars(range(min = LARGEST_MESSAGE), extend("x-env" = "LAMPORT_LIMIT_UNREAD_TOTAL_BYTES"))]
    pub unread_total_bytes: u64,
    /// Bytes of commands and queries that wait for a handler, and of open live queries, of all clients.
    #[schemars(range(min = 1), extend("x-env" = "LAMPORT_LIMIT_WAITING_CALL_BYTES"))]
    pub waiting_call_bytes: u64,
    /// Command or query names that one handler can subscribe to.
    #[schemars(range(min = 1), extend("x-env" = "LAMPORT_LIMIT_SUBSCRIPTIONS"))]
    pub subscriptions: u64,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            connections: 1_000,
            receiving_bytes: 256 * 1024 * 1024,
            sending_bytes: 256 * 1024 * 1024,
            unread_bytes: 64 * 1024 * 1024,
            unread_total_bytes: 256 * 1024 * 1024,
            waiting_call_bytes: 256 * 1024 * 1024,
            subscriptions: 10_000,
        }
    }
}

/// Shutdown of the server.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Shutdown {
    /// Longest time for running commands and queries to finish during a shutdown, in milliseconds.
    #[schemars(range(min = 1, max = LONGEST_MS), extend("x-env" = "LAMPORT_SHUTDOWN_DRAIN_MS"))]
    pub drain_ms: u64,
}

impl Default for Shutdown {
    fn default() -> Self {
        Self { drain_ms: 10_000 }
    }
}

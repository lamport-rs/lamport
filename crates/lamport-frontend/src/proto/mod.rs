//! Wire contracts of Axon Server's client protocol.
//!
//! This module is the only place that knows the literal names fixed by the client protocol:
//! the generated gRPC types live in [`grpc`], generated from the vendored contracts in
//! `proto/` at the root of this crate, and every other protocol literal (metadata keys,
//! environment variable names, asserted error text) lives in [`compat`]. The rest of the
//! crate, and the test tooling that plays a client, use these items and never spell the
//! literals themselves.

pub mod compat;

/// Generated gRPC messages, clients, and servers.
///
/// Messages shared by every channel sit at the root. [`grpc::control`] is the platform
/// channel a client opens first, [`grpc::event`] is the aggregate-based event store with
/// its scheduler and transformation service, [`grpc::event::dcb`] is the DCB event store
/// with its snapshot store, [`grpc::streams`] is persistent streams, where the server
/// tracks each consumer's progress, [`grpc::admin`] is administration, of which Lamport
/// serves the event processor service, [`grpc::command`] is the command bus, and
/// [`grpc::query`] is the query bus.
#[allow(
    clippy::all,
    clippy::pedantic,
    clippy::restriction,
    clippy::nursery,
    missing_debug_implementations,
    reason = "generated code"
)]
pub mod grpc {
    tonic::include_proto!("io.axoniq.axonserver.grpc");

    pub mod control {
        tonic::include_proto!("io.axoniq.axonserver.grpc.control");
    }

    pub mod admin {
        tonic::include_proto!("io.axoniq.axonserver.grpc.admin");
    }

    pub mod command {
        tonic::include_proto!("io.axoniq.axonserver.grpc.command");
    }

    pub mod query {
        tonic::include_proto!("io.axoniq.axonserver.grpc.query");
    }

    pub mod streams {
        tonic::include_proto!("io.axoniq.axonserver.grpc.streams");
    }

    pub mod event {
        tonic::include_proto!("io.axoniq.axonserver.grpc.event");

        pub mod dcb {
            tonic::include_proto!("io.axoniq.axonserver.grpc.event.dcb");
        }
    }
}

/// Request metadata key under which a client names a write, so that it can make the write
/// again without it being made twice.
///
/// This is Lamport's own; clients written for Axon Server do not send it. A
/// client that does not get an answer to an append, because the node it called went away
/// or the connection broke, cannot know whether the append was written. If the call
/// carried a value under this key, the client repeats the call with the same value, to any
/// node: an append already written under it is answered as the first time, with the
/// positions it got then, and one that was not is written now. The value is the client's
/// to choose, unique per append within a context, such as a UUID. It is remembered for ten
/// minutes.
pub const WRITE_ID_METADATA_KEY: &str = "lamport-write-id";

/// Longest value accepted under [`WRITE_ID_METADATA_KEY`], in bytes.
pub const WRITE_ID_MAX_LENGTH: usize = 128;

/// Request metadata key under which the client that appends events names the command whose
/// handling made them: the command's message identifier.
///
/// This is Lamport's own. The command is recorded in the transaction that stores the
/// events, and a command appends once: a second append under its identifier is refused,
/// so a command that is handled twice stores its events once, and the command, sent again,
/// is answered as done and given to no handler.
///
/// An application built on Axon Framework 5 does not need to send it: the events it
/// publishes while it handles a command say so themselves, and Lamport reads it there.
pub const COMMAND_ID_METADATA_KEY: &str = "lamport-command-id";

/// Longest value accepted under [`COMMAND_ID_METADATA_KEY`], in bytes.
pub const COMMAND_ID_MAX_LENGTH: usize = 128;

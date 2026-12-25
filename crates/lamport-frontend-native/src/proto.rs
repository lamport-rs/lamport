//! The wire contract of Lamport's own protocol, generated from the contracts in `proto/`.
//!
//! Beside what the server needs it has the clients of the services, for tests and tools.

#[allow(
    clippy::all,
    clippy::pedantic,
    clippy::restriction,
    clippy::nursery,
    missing_debug_implementations,
    reason = "generated code"
)]
mod generated {
    tonic::include_proto!("lamport.v1");
}

pub use generated::*;

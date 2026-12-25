//! The gateway of Lamport: requests routed between applications and their handlers.
//!
//! [`Commands`] is the command bus of one node. It holds everything in memory and knows no
//! wire type: a frontend gives it its own command and answer types, and translates what the
//! bus decides into what its protocol's clients expect.
//!
//! [`Queries`] is the query bus, in the same way.
//!
//! Both also reach handlers on other nodes. What the nodes say to each other for that is
//! Lamport's own protocol, in [`proto`]; a frontend serves it and calls it.

mod commands;
mod queries;

/// The protocol between nodes, generated from `proto/gateway.proto`.
#[allow(
    clippy::all,
    clippy::pedantic,
    clippy::restriction,
    missing_docs,
    reason = "generated code"
)]
pub mod proto {
    tonic::include_proto!("lamport.gateway.v1");
}

pub use crate::commands::{Command, Commands, Elsewhere, Given, Handler, Outcome, Queue, Subscription};
pub use crate::queries::{
    Asked, Deliveries, Delivery, Queries, Query, QueryHandler, QuerySubscription, Relay, Reply, Told, Unread, Watch,
};

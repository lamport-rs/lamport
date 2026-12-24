//! The gateway of Lamport: requests routed between the applications connected to a node.
//!
//! [`Commands`] is the command bus of one node. It holds everything in memory and knows no
//! wire type: a frontend gives it its own command and answer types, and translates what the
//! bus decides into what its protocol's clients expect.

mod commands;
mod queries;

pub use crate::commands::{Command, Commands, Handler, Outcome};
pub use crate::queries::{Asked, Deliveries, Delivery, Queries, Query, QueryHandler, Reply, Told, Watch};

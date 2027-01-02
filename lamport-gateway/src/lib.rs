//! The gateway of a Lamport node: commands and queries, from their senders to the handlers of
//! applications.
//!
//! [`Commands`] is the command bus, and [`Queries`] is the query bus. They hold everything in memory and know
//! no wire format: the caller chooses the types of what they carry.

mod commands;
mod measured;
mod queries;
mod queued;
mod routing;

pub use crate::commands::{Command, Commands, Delivery, Error, Handler, Limits, NotRun, Outcome, Unknown};
pub use crate::queries::{Asked, Queries, Query, QueryDelivery, QueryHandler, QueryLimits, Reply};
pub use crate::queued::QueuedBytes;

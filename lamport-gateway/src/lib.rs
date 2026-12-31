//! The gateway of a Lamport node: commands routed from their senders to the handlers of applications.
//!
//! [`Commands`] is the command bus. It holds everything in memory and knows no wire format: the caller
//! chooses the types of the commands and of the answers.

mod commands;
mod queued;
mod routing;

pub use crate::commands::{Command, Commands, Delivery, Error, Handler, Limits, NotRun, Outcome, Unknown};
pub use crate::queued::QueuedBytes;

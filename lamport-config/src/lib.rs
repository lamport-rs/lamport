//! The settings of a Lamport server.
//!
//! [`Settings`] declares each setting once, with its meaning, default, range and environment variable.
//! [`load`] reads them, and [`template`] is a file to start from.

mod load;
mod schema;
mod settings;

pub use crate::load::{Error, load};
pub use crate::schema::template;
pub use crate::settings::{Commands, Limits, Listen, Queries, Settings, Shutdown};

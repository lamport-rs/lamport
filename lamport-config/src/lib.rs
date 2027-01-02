//! The settings of a Lamport server.
//!
//! [`Settings`] declares each setting once, with its meaning, default, range and environment variable.
//! [`load`] reads them, and [`template`] is a file to start from.

mod load;
mod schema;
mod settings;

pub use crate::load::{Error, Purpose, load};
pub use crate::schema::template;
pub use crate::settings::{
    Access, AppendDurability, Commands, Database, Events, GrpcTls, IdentityProvider, Limits, Listen, Log, LogFormat,
    LogLevel, Otlp, PasswordCommand, Queries, Reclaim, Secret, Settings, Shutdown, Telemetry, Tls, TlsMode,
};

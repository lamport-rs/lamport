//! The stored forms of events and snapshots, which are the bodies that the store keeps without looking into them.
//!
//! The types are generated from `proto/record.proto`, and encoded as protocol buffers.

#[allow(
    clippy::all,
    clippy::pedantic,
    clippy::restriction,
    missing_debug_implementations,
    reason = "generated code"
)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/lamport.store.v1.rs"));
}

pub use generated::{Binary, Event, Snapshot, Value, value};

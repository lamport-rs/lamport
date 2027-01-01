//! The stored forms of events, snapshots and selections of subscriptions, which the store keeps without looking into
//! them.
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

pub use generated::{Binary, Criterion, Event, Everything, Selection, Snapshot, Tag, Value, selection, value};

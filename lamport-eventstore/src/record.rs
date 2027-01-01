//! The stored form of an event, which is the body that the store keeps without looking into it.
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

pub use generated::{Binary, Event, Value, value};

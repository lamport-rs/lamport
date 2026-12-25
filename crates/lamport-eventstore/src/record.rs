//! What a stored body holds: the record of a tagged event and of a keyed snapshot, and what a
//! subscription selects.
//!
//! The storage layer keeps bodies as opaque bytes. They are these messages, generated from
//! `proto/record.proto`, encoded as protocol buffers. Every frontend writes bodies in this
//! form and reads them back from it, so that each sees what the others wrote.
//!
//! Stored rows are never rewritten: change the messages only in ways old bodies still
//! decode under.

#[allow(
    clippy::all,
    clippy::pedantic,
    clippy::restriction,
    clippy::nursery,
    missing_debug_implementations,
    reason = "generated code"
)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/lamport.store.v1.rs"));
}

pub use generated::{Binary, Criterion, Event, Everything, Selection, Snapshot, Tag, Value, selection, value};

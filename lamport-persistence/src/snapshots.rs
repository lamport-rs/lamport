//! Snapshots, which the store keeps by context and key.

/// A state that an application computed from the events of a context.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    /// The position after the last event that the state can contain.
    pub position: i64,
    /// Version of the state. A reader asks for the one that it can use.
    pub version: String,
    /// The stored form of the snapshot, which is opaque to the store.
    pub body: Vec<u8>,
}

impl Snapshot {
    /// Approximate number of bytes in memory, with its key.
    pub(crate) fn cost(&self, key: &[u8]) -> usize {
        size_of::<Self>() + self.version.len() + self.body.len() + key.len()
    }
}

/// The result of a search for a snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FoundSnapshot {
    /// Identifier of the context. The events after the snapshot have to be from the same one.
    pub context_id: i64,
    /// The snapshot, if the reader can use it.
    pub snapshot: Option<Snapshot>,
}

# Snapshots

A snapshot is application state that a client computed from events. A read can start from a snapshot and return only
the events after it.

## Concepts

### Key and version

A client stores a snapshot under a key that it chooses, with a version that identifies the format of the state. Each
key must be used with one set of criteria. With different criteria, the state doesn't match the events that follow it.

### Position

The position of a snapshot is the [next position](./reading-events.md#head-and-next-position) of the read that produced
its state. The snapshot doesn't include events at or after this position.

## Storing

Storing a snapshot is a write and is forwarded to the [leader](./leadership.md#forwarding). A single statement stores
the snapshot, deletes the older snapshots of the key and reads the head.

- A snapshot older than the stored snapshot is not stored, and the reply reports this.
- A snapshot beyond the head is rejected, because it would hide events from every reader.

## Reading

A read specifies the key and the version that the client supports:

- **The stored version matches**: the first reply contains the snapshot, followed by the events from its position.
- **No snapshot or a different version**: the read returns all events from the first event.

## Design decisions

### Only the newest snapshot per key

- **Benefit**: storage doesn't grow with the number of snapshots created.
- **Cost**: no earlier snapshot is available as a fallback. During a rolling deployment, old and new application
  versions overwrite each other's snapshots.

### Version compared by the server

- **Reason**: a reader with a different version receives all events in the same call, without a second call.

## Related reading

- [Reading events](./reading-events.md)
- [Event store](./event-store.md#condition)

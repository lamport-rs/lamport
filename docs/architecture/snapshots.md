# Snapshots

A snapshot is application state that a client computed from events. A read can start from a snapshot and return only
the events after it.

```mermaid
sequenceDiagram

participant client as Client
participant node as Node
participant db as Database

client->>node: Read, with key and version
node->>db: find the snapshot
node->>db: read the events from its position on
node-->>client: snapshot
node-->>client: matching events, next position
client->>client: compute the new state
client->>node: Store, with the new state and the next position
node->>db: replace the snapshot
```

## Concepts

### Key and version

A client stores a snapshot under a key that it chooses, with a version that identifies the format of the state. Each
key must be used with one set of criteria. With different criteria, the state doesn't match the events that follow it.

A change of the format requires a new version, and so does a change of the code that computes the state.

### Position

The state contains every matching event below the position of the snapshot, and no other event. The position is one of
these:

- The [next position](./reading-events.md#head-and-next-position) of the read, oldest events first, that produced the
  state.
- The next position of a later append, if the state contains the appended events that match the criteria. The
  [condition](./event-store.md#condition) of the append must have the next position of the read and the same criteria.

> [!WARNING]
> With a position that is too high, every read from the snapshot misses events. The server detects this only for a
> position beyond the head.

## Storing

`Store` in `lamport.snapshots.v1.SnapshotsService` stores the snapshot of a key. Storing a snapshot is a write and is
forwarded to the [leader](./leadership.md#forwarding). One transaction reads the head and replaces the stored snapshot.

| Position of the snapshot | Result |
| --- | --- |
| Below 1 | `REQUEST_INVALID` |
| Lower than the one of the stored snapshot | Not stored, reported in the response |
| Equal or higher, up to the head | Replaces the stored snapshot |
| Beyond the head | `POSITION_BEYOND_HEAD`. The context was created again, or the database [lost commits](../admin/postgresql.md#durability). The client must discard the state |

- **Repeated call**: safe after any failure.
- **Size**: at most 4 MiB for the request, which contains the key and the snapshot.
- **Database overloaded**: the call fails with `NODE_BUSY` at the limit for [waiting appends and
  snapshots](./flow-control.md#limits-on-queued-data).

## Reading

`Read` in `lamport.events.v1.EventsService` accepts the key and the version that the client supports. Together
with a start position or the order newest first, the call fails with `REQUEST_INVALID`.

| Snapshot of the key | Result |
| --- | --- |
| Same version | First response with the snapshot only, then the matching events from its position on |
| None | All matching events |
| Other version | All matching events |
| Position beyond the end of the range or the head | All matching events |

The limit of a read doesn't count the snapshot. The next position has the same meaning as without a snapshot.

## Getting a snapshot

`Get` in `lamport.snapshots.v1.SnapshotsService` returns the snapshot of a key without events. The request has the key
and the version that the client supports.

| Snapshot of the key | Result |
| --- | --- |
| Same version, position up to the head | The snapshot |
| None | Empty response |
| Other version | Empty response |
| Position beyond the head | Empty response |

- **Repeated call**: safe after any failure.

## Deleting

`Delete` removes the snapshot of a key, and succeeds if there is none. The [deletion of a
context](./contexts.md#deletion) removes its snapshots.

A snapshot keeps the content of its events. To erase the content of an event, the client must delete the snapshots
that contain it. An application instance that read the event or such a snapshot before can store the content again.

## Lost commits

If the database [lost commits](../admin/postgresql.md#durability) and new events have taken their positions, a client
can still store a state that contains the lost events. The server can't detect this. The snapshot stays wrong until it
is deleted or its version changes.

## Design decisions

### Only the newest snapshot per key

- **Benefit**: storage doesn't grow with the number of snapshots created.
- **Cost**: no earlier snapshot is available as a fallback. During a rolling deployment, old and new application
  versions overwrite each other's snapshots, and some reads return all events.

### Version compared by the server

- **Reason**: a reader with a different version receives all events in the same call, without a second call.

## Related reading

- [Reading events](./reading-events.md)
- [Event store](./event-store.md#condition)

# Event store

The event store appends events to a [context](./contexts.md) and assigns each event a position. An append can be
conditional on the events that the client has read. Lamport rejects a conditional append if newer matching events
exist.

## Concepts

### Event

An event has an identifier, a name, a version, a timestamp, a payload, metadata and tags. The client must set the name
and the version. The server doesn't set a missing timestamp. The payload is opaque to Lamport. Events are indexed by
name and tags. Lamport stores a repeated tag of an event once, and returns the tags in the order of the append.

### Position

Positions are integers that start at 0 and have no gaps. Events become visible in position order. If the database
loses commits, the positions of the lost events are reused.

### Condition

A condition consists of criteria and a position. The condition holds if no event at or after the position matches the
criteria. Without criteria, every event matches. A client uses the [next
position](./reading-events.md#head-and-next-position) of a read in the condition of an append that is based on that
read. Conditions implement the Dynamic Consistency Boundary ([DCB](https://dcb.events)) pattern: the client selects the
events that a decision depends on.

An append has at most one condition. An append without events only checks its condition.

## Append

`Append` in `lamport.events.v1.EventsService` stores all events of a request, or none of them. It returns the position
of the first event and the next position. The leader of the context processes its appends:

1. The leader groups concurrent appends to a context into one transaction. Each append is accepted or rejected
   individually.
2. The leader rejects an append if an event of an earlier accepted append of the group violates its condition. One
   statement, which is a transaction of its own, then stores the events and tags of the others and moves the head. The
   statement also checks that no stored event violates a condition, that no write identifier has a receipt, and that the
   [epoch](./leadership.md#term-and-epoch) is current. If one of the checks fails, the statement stores nothing.
3. If the statement stored nothing, the leader locks the context row in a transaction of several statements, checks each
   append, and stores the events of the accepted ones. A group without events, with more than 1000 events, or with more
   than 4096 criteria and tags in its conditions skips step 2.
4. After the commit, the leader replies to the callers and notifies the other nodes.

A condition that doesn't hold is reported in the reply, not as an error. The reply identifies the first conflicting
event by its position, name and tags. The reply also contains the head. If the head is below the position of the
condition, the reply identifies no event: the context was deleted and created again, or the database lost commits. The
client must read from the start.

### Append receipts

An append can include a write identifier with 1 to 128 visible ASCII characters. The leader stores the write identifier
and the resulting positions in the same transaction as the events. An append with the same write identifier within 10
minutes returns the recorded result, and its events are not stored again. The result of an append without events is not
recorded, so its condition is checked each time.

A node that forwards an append without a write identifier generates one. A lost connection between two nodes therefore
can't cause the events to be stored twice.

Lamport doesn't compare the events of the two appends. A different append with a used write identifier also returns the
result of the first append, and its events are not stored.

## Durability

| `LAMPORT_APPEND_DURABILITY` | Reply sent after | Data loss on a database crash |
| --- | --- | --- |
| `flushed` (default) | Commit, as durable as `synchronous_commit` in the database provides | No acknowledged append, with `synchronous_commit` on |
| `deferred` | Commit in the write-ahead log, not flushed | Latest appends, up to 3 × `wal_writer_delay` (delay of 200 ms by default) |

With `deferred`, an append is never lost while a later one survives.

## Design decisions

### DCB contexts only

- **Benefit**: one type of context, one event table and one append path. An aggregate is represented by a tag.
- **Cost**: aggregates have no gap-free sequence numbers.
- **Alternative**: a second type of context with one stream per aggregate. Rejected, because it needs a second event
  table and append path.

### Positions assigned under a row lock

- **Reason**: after a reader has read position 104, no new event may appear at position 103. With a PostgreSQL
  sequence, transactions can commit in a different order than their numbers, and aborted transactions leave gaps.
- **Cost**: transactions that append to the same context run one after another.
- **Alternative**: two concurrent transactions per context. Rejected, because smaller batches cost more than the
  concurrency saves.

### Appends in one statement

- **Reason**: appends to a context wait for each other, so every round trip to the database limits their rate.
- **Cost**: if a stored event violates the condition of an append, the statement stores nothing. The leader then also
  needs the transaction of several statements, which sends the events of the accepted appends a second time. If the
  connection to the database is lost during the statement, the node can't determine whether the events were stored, and
  doesn't repeat the append.

### One stored record for all protocols

- **Reason**: an event stored through one protocol is readable through every other protocol.
- **Cost**: a change to the record format affects every protocol. It must be backward compatible, because stored records
  are never converted.

### Tags fixed at the append

- **Reason**: a condition checks only events at or after its position. If a tag were added to an older event, a decision
  that depends on this tag could be stored although the client never read the event.
- **Cost**: a wrong tag can't be corrected. The application must append a new event.

### No event scheduling

- **Cost**: an application that needs delayed events needs another component.

## Related reading

- [Reading events](./reading-events.md): reads and streams
- [Tiered storage](./tiered-storage.md): archival of old event bodies in object storage
- [Leadership](./leadership.md): fencing and forwarding
- [Flow control](./flow-control.md): size limits of an append

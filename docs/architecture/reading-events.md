# Reading events

Lamport supports three types of reads:

- A read up to the head of the context
- A stream that follows new events
- A [subscription](./subscriptions.md), with a position stored by the server

Nodes cache events in memory, because many readers follow the same context, and because applications read the same
events before each decision.

## Concepts

### Head and next position

The head is the position that the next event will receive. A read returns the next position, which is the starting point
for a [condition](./event-store.md#condition) or for a later read. Oldest first, the reader has received every matching
event up to the next position. Newest first, the reader has received every matching event between the last one that it
received and the next position.

### Page

A read takes its events from the database in pages. A page ends at 256 events or at 4 MiB, whichever comes first. A
single event larger than 4 MiB is a page of its own.

## Reading up to the head

`Read` in `lamport.events.v1.EventsService` returns the events up to the head at its start, and ends. A request can
select:

- **Events**: by criteria, as in a [condition](./event-store.md#condition). Without criteria, every event matches.
- **Range**: the lowest position, and the position below which events are returned
- **Order**: oldest first, or newest first
- **Number of events**: a limit, without which the read returns all of them
- **Tags**: left out unless requested
- **Snapshot**: the state to [start from](./snapshots.md#reading), in place of the lowest position

| Read | Next position | Returned in |
| --- | --- | --- |
| Oldest first | Head at the start of the read, or the end of the range if it is lower | Last response |
| Oldest first, ended by the limit | After the last event | Last response |
| Newest first | Head at the start of the read, or the end of the range if it is lower | First response |

For a decision that depends only on the latest matching event, a read of the newest event with a limit of 1 is
sufficient. Its next position is valid for the condition of the append.

- **Response size**: at most 1 MiB, or one larger event. A snapshot has a response of its own, of at most 4 MiB. gRPC
  client libraries reject messages of more than 4 MiB by default, so a client that reads larger events must raise this
  limit.
- **Deleted context**: a read fails with `CONTEXT_MISSING` if its context is deleted before the node has read the last
  page, also if a new context has the same name. The client must discard the events that it has received.

## Finding a position

`Find` returns the head, or the position at a time:

| Events of the context | Position |
| --- | --- |
| None after the time | Head |
| All after the time | 0 |
| Some after the time, others not | Event with the latest timestamp that is not after the time. Highest position among equal timestamps |

Clients set the timestamps, so they don't have to increase with the positions. An event before the returned position can
have the same timestamp or a later one. A read from that position doesn't return it.

## Memory

Each node has three in-memory caches:

| Cache | Contents | Serves | Limit |
| --- | --- | --- | --- |
| New events | Latest events that the node appended to a context with an event stream or a consumer | Event streams and consumers that keep up | 4096 events or 4 MiB per context, 256 MiB per node (`LAMPORT_LIMIT_NEW_EVENTS_CACHE_BYTES`) |
| Shared | New events appended by other nodes, read once | Streams at the head | 4 MiB per context, 16 contexts |
| Repeated reads | Events that `Read` returned, for each criterion | `Read` of the same criterion, oldest first | 16 MiB per context and criterion, 256 MiB per node (`LAMPORT_LIMIT_READ_CACHE_BYTES`) |

- **New events** are cached only while the node receives notifications. A change of leader clears the cache. At the
  limit of the node, the context whose last append is the oldest loses its events.
- **Reader that is behind**: an event stream or a consumer whose next event is no longer in the cache reads from the
  database.
- **Repeated reads** are cached on PostgreSQL, for reads with criteria that each have a tag, and only while the node
  receives notifications. A read that starts before the cached events of a criterion, or after a gap behind them,
  replaces them with its own events. Events beyond the limit of the criterion come from the database. At the limit of
  the node, the criterion that was not read for the longest time loses its events.
- **`Read`** always asks the database for the head and for matching events after the cached ones, so it returns every
  append that was confirmed before the call.
- **Lost commits**: an event stream or a consumer that is behind can receive an event that the database
  [lost](../admin/postgresql.md#durability). The node [detects the loss of the
  database](./clustering.md#loss-of-the-database) within 10 seconds, and then clears its caches. `Read` [checks the
  cached events](#cache-check-by-the-last-event) against the database. Until the node has detected the loss, `Read` can
  still return a lost event in rare cases, for example if a client has appended the last cached event again with the
  same content and at the same position.
- **Shared** is activated when the streams on a node would make two or more reads for each append. On any unexpected
  state, the node clears the cache and wakes the streams, which then read from the database. A cache fault causes
  additional reads but no missing events.

## Following

```mermaid
sequenceDiagram

participant client as Client
participant node as Node
participant db as Database
participant other as Other client

client->>node: Follow, with criteria and start position
node->>db: read up to the head
node-->>client: events, next position
other->>node: Append
node->>db: store the events
node->>node: wake the stream
node-->>client: matching events from memory, next position
```

`Follow` in `lamport.events.v1.EventsService` returns the events from a position on, and then each new one once it is
stored. Each event is returned once, in position order. A request can select events by criteria, and request tags.

- **First response**: sent at once, also without an event.
- **Next position**: in every response. The client has received every matching event from the start position up to it,
  and continues from it after a lost connection or a failure, except `CONTEXT_MISSING` and `POSITION_BEYOND_HEAD`.
- **Later response without an event**: only the next position changed, because the new events don't match.
- **Response size**: as for a [read](#reading-up-to-the-head).

A stream starts to watch the context before its first read. Events appended between the two steps are therefore not
missed.

A stream never ends without a failure. These failures end it:

| Failure | Cause | Continue |
| --- | --- | --- |
| `CONTEXT_MISSING` | Context deleted, also if a new context has the same name | From the start of a new context |
| `POSITION_BEYOND_HEAD` | Position beyond the head, because the context was deleted and created again before the call, or the database [lost commits](../admin/postgresql.md#durability) | From the start, without the events received before |
| `LEFT_UNREAD` | [Large response](./flow-control.md#limits-on-unread-messages) left unread by the client | From the next position |
| `DATABASE_AWAY` | Database unreachable while the node reads new events | From the next position |
| `TOKEN_INVALID` | Token [expired](./security.md#streams-and-expired-tokens) | From the next position, with a new token |
| `NODE_STOPPING` | Node [shutting down](./health.md#shutdown) | From the next position |
| `INTERNAL` | Fault in the node or the database | From the next position |

> [!WARNING]
> A call from a stored position doesn't fail if the context was created again and its head has reached that position. If
> the database lost commits and the head has reached the position again, neither a new call nor a running stream fails.
> In both cases, the client misses the new events below the position.

A stream without new events stays open while the database is unreachable. The client must send its own [keepalive
pings](./protocol.md#client-keepalive) to detect a lost connection.

## Reading from a replica

If a [read replica](../admin/postgresql.md#read-replica) is configured, streams that follow a context read events that
are not in memory from it. The node wakes these streams when the append is visible on the replica, not when the append
is announced.

Reads that affect a decision always use the primary: reads before an append, snapshots, and the
events and positions of [subscriptions](./subscriptions.md#events-and-positions-read-from-the-primary).

## Design decisions

### Pages limited by bytes

- **Reason**: with a limit on the number of events only, 256 events of 1 MiB would use 256 MiB for a single reader.
- **Cost**: the node must know the size of large event bodies before it reads them, which takes a second statement.

### One read of new events per node

- **Reason**: with one read per stream, the database load would grow with the number of streams.
- **Cost**: the node reads every new event in full, even if no stream on the node matches it.

### New events limited per node

- **Reason**: with a limit per context only, a node that leads 5,000 busy contexts could use about 20 GiB.
- **Cost**: with more busy contexts than fit into the limit, more reads go to the database.

### Cache check by the last event

For each criterion, a repeated read compares the SHA-256 checksum of the last cached event with the event that the
database has at this position in the same context. If it differs or is missing, the database has lost commits, or the
context was deleted and created again. The node then clears the cached events of the context, and reads the page from
the database.

- **Reason**: a failover can lose only the latest commits. If the last cached event is still stored, so are all events
  before it.
- **Benefit**: the database uses about 70% less CPU time for a repeated read of an entity with 100 events. An entity
  with 5 events gains almost nothing.
- **Cost**: a repeated read still requires one database round trip per page.

## Related reading

- [Clustering](./clustering.md#notifications): notifications about appends
- [Flow control](./flow-control.md): handling of slow readers
- [Tiered storage](./tiered-storage.md): reads of archived events

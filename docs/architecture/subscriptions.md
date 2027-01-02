# Subscriptions

A subscription is a persistent read of events. The server stores its position, so consumers resume where the previous
consumer stopped. Multiple instances of an application can share a subscription.

## Concepts

### Segment

A subscription is divided into segments. Each segment has its own position and delivers its events in order. Segments
are the unit of assignment to consumers. A subscription has 1 to 1024 segments. `LAMPORT_LIMIT_SEGMENTS`
lowers the maximum.

### Order

The order defines which events must be delivered in sequence: all events, which requires exactly one segment, or the
events with the same value of a tag. If an event has several values of the tag, the first one counts. Events without the
tag belong together. The order can't be changed after creation.

### Version

The version is a hash of the criteria and the order of the subscription. The sequence of the criteria, and of the tags
and names in them, has no effect on it. The version doesn't contain the number of segments. A consumer opens the version
that its handlers support. After the criteria change, consumers of the old version can't confirm events.

### Grant

A grant is one assignment of a segment to a consumer. It is identified by a number that is used only once per consumer
stream. Every confirmation, failure and release includes its grant, so the server doesn't apply a late confirmation to
a newer grant.

## Management

Clients manage subscriptions with `lamport.subscriptions.v1.SubscriptionsService`. The name of a subscription has 1 to
255 bytes and is unique in its context.

| Call | Effect | Repeated call |
| --- | --- | --- |
| `Create` | Creates a subscription at a position, unless the name exists | Safe |
| `Change` of the criteria alone | Changes the [criteria](#changed-criteria) | Safe. Returns `DIFFERENT` if the first call was executed |
| `Change` with a number of segments | Divides the events into [other segments](#changed-number-of-segments) | Can undo a newer change of the number |
| `Reset` | Sets all segments to a position. Events below a higher position are skipped | Discards the progress since the first call |
| `Pause`, `Resume` | [Pauses](#pausing) a subscription, or resumes it | Safe. A late one undoes a newer `Resume` or `Pause` |
| `Delete` | Deletes a subscription with its positions | Deletes a new subscription with the same name |
| `List` | Returns all subscriptions, sorted by name, with the position, the consumer and the failure of each segment | Safe |

A client library must not repeat `Reset`, `Delete` and a `Change` with a number of segments automatically.

| Case | Result |
| --- | --- |
| `Create`, name exists with the same version | `SAME`, with the stored subscription. Its number of segments can differ |
| `Create`, name exists with another version | `DIFFERENT`, with the stored subscription |
| `Change` based on another version than the stored one | `DIFFERENT`, with the stored subscription. Nothing changed |
| `Change`, subscription missing | `MISSING` |
| `Reset`, `Pause`, `Resume` or `Delete`, subscription missing | Reported in the response |
| Position beyond the head | `POSITION_BEYOND_HEAD`, unless `Create` finds the name or `Reset` finds no subscription |

Every instance of an application can call `Create` at every start, because the call never changes a stored
subscription. To start at the head or at a time, a client [requests the
position](./reading-events.md#finding-a-position) first.

`List` returns each subscription in a message of its own, which has less than 4 MiB. The subscriptions are read one
after the other, so they can show different points in time.

## Consuming

A consumer opens a subscription with the call `Consume`, and the server sends it events until the stream ends. The first
message names the subscription, the version that the handlers support, the consumer and the window.

```mermaid
sequenceDiagram

participant client as Consumer
participant node as Node
participant db as Database

client->>node: Open
node-->>client: Opened
node-->>client: Granted: segment, position
loop while the window has room
node->>db: read a page of events,<br>unless they are in memory
node-->>client: Delivery
end
client->>node: Confirm
node->>db: store the position
node-->>client: Confirmed
note over client,node: another consumer connects
node-->>client: Revoking
client->>node: Confirm, Release
node->>db: store the position
node-->>client: Confirmed, Ended
```

- **Window**: the maximum number of events of a segment that are delivered and not confirmed, 1 to 10,000.
- **Confirmation**: covers all events of a grant below a position. The server answers after the position is stored.
- **Skipped events**: the position also moves past events that don't match the criteria. Without a confirmation, the
  server stores such a position every 5 seconds.
- **Failure**: a consumer that can't handle an event reports the reason with `Failed`. `List` returns the reason until
  the next confirmation. The server doesn't deliver the event again for the same grant, and continues to deliver later
  events of the segment until the window is full.

### Dividing segments

Each consumer of a subscription gets the same number of segments. The consumers that connected first get the remainder.
If there are more consumers than segments, the others wait. When a consumer connects or disconnects, only the segments
above a share move.

The node keeps the assignment in memory, because [one server uses a
database](../admin/postgresql.md#one-server-per-database). The database stores the positions. `List` returns the name of
the consumer of each segment.

```mermaid
stateDiagram-v2

[*] --> Free
Free --> Granted: assigned to a consumer
Granted --> Revoking: reassignment, change, reset, pause<br>or shutdown, with unconfirmed events
Granted --> Free: the same without unconfirmed events,<br>or consumer disconnected
Revoking --> Free: consumer released the segment,<br>confirmed all events or disconnected,<br>or 30 seconds over
```

A revoked segment waits for its consumer for at most 30 seconds. During a [shutdown](./health.md#shutdown), the limit is
the time that is left for the shutdown, if this is shorter. Confirmations count until the grant ends, unless the
subscription was changed or reset.

| Case | Result for the consumer |
| --- | --- |
| Segment assigned to another consumer | `Revoking`, then `Ended` with the reason `MOVED` |
| Subscription paused | `Revoking`, then `Ended` with `PAUSED`. Segments assigned again after `Resume` |
| Subscription reset, or number of segments changed | `Revoking`, then `Ended` with `RESTARTED`. Later confirmations ignored |
| Criteria changed | `Revoking`, then `Ended` and `Closed` with `CHANGED`. Later confirmations ignored |
| Database lost its latest commits in a [failover](../admin/postgresql.md#durability) | `Revoking`, then `Ended` with `RESTARTED`, for grants that are beyond the new head. Later confirmations ignored. Delivery continues from the stored position |
| Subscription deleted | `Closed` with `DELETED` |
| Subscription missing, or of another version, when opened | `Closed` with `MISSING` or `CHANGED` |
| Context missing or deleted | `CONTEXT_MISSING` |
| Token [expired](./security.md#streams-and-expired-tokens) | `TOKEN_INVALID` |
| Messages left unread for 30 seconds | `LEFT_UNREAD` |
| Node shutting down | `Revoking` and `Ended` with `MOVED`, then `NODE_STOPPING` |
| Database unreachable while the node reads or stores for the stream | `DATABASE_AWAY`. A stream with nothing to read or store stays open |
| Invalid message, such as a confirmation of an event that wasn't delivered | `REQUEST_INVALID` |

Without unconfirmed events, no `Revoking` comes before `Ended`.

> [!WARNING]
> After a failover that loses commits, new events get the positions of the lost ones. If they reach the positions that
> were read before the node compares them with the new head, connected consumers miss these new events.

### Client libraries

A client library must:

- Read the stream at all times, also while handlers run. Otherwise, the library receives `Revoking` too late.
- Start the events of a new grant only after the handlers are done with the events of all earlier grants that ended.
- Repeat a failed event, and hold back the later events of its segment that must wait for it. A confirmation of a later
  event also confirms the failed one.
- Open the subscription again after a stream that ended without `Closed`, with a pause between attempts.
- Report `Closed` to the application, and not open the subscription again. After `CHANGED`, the library can open it once the
  stored version is its own again.

## Delivery

- **At-least-once delivery.** An event that was handled but not confirmed is delivered again, possibly to another
  consumer.
- **In-order delivery** within a segment.
- **One consumer per segment**, except in the cases listed below.
- **No skipping of failed events.** The position of a segment stays at a failed event until the consumer confirms it.

Each consumer reads all events that match the criteria, also those in segments of other consumers. Ten consumers read
the events ten times. Consumers that keep up read new events [from memory](./reading-events.md#memory). Each
confirmation is a commit in the database. Confirmations that arrive together share one.

A consumer reads one page at a time for all its segments. If few events match the criteria, the database can need a long
time to find the next ones for a segment. New events of the other segments of the consumer wait until then, also if the
segment was reset or moved in the meantime.

### Concurrent delivery

Two consumers can receive the same events at the same time, so handlers must tolerate duplicates:

| Cause | Ends when |
| --- | --- |
| Stream ended while handlers were running | Handlers finish |
| Network connection between client and node lost | Client detects the loss. Segments reassigned after up to 15 seconds |
| Revocation time exceeded by a handler | Handler finishes |
| Another server took over the database | First server stops |

Each grant has a source, which identifies the subscription between two resets. An event with the same identifier and the
same source is a duplicate. After a reset, the source differs, so that handlers can process the events again.

### Changed criteria

New criteria apply from the current position of each segment. Events before that position are not delivered, even if
they match the new criteria.

### Changed number of segments

A different number of segments moves events between segments. All segments therefore start at the lowest position that a
segment had before, and events are delivered again.

No segment is assigned until every earlier grant has ended, which takes at most 30 seconds. Until then, `List` returns
no consumer.

## Pausing

A paused subscription delivers no events, also after a restart of the node. Pausing revokes all segments. Consumers stay
connected, and get segments again after the subscription is resumed, from the stored positions.

To handle events again, pause the subscription, wait until `List` returns no consumer, and reset it before resuming.
Handlers of a stream that ended, and handlers that exceeded the revocation time, can still be running.

## Design decisions

### Assignment in memory

- **Reason**: only one server uses a database. The assignment needs no writes and no expiry, so a segment is free as
  soon as its consumer disconnects.
- **Cost**: consumers on different nodes can't share a subscription.

### Confirmations checked against changes

- **Reason**: a confirmation can reach the database after a reset or a change. The database rejects it, so it can't
  replace the new position.
- **Cost**: each reset and change revokes all segments of the subscription.

### Events and positions read from the primary

- **Reason**: a confirmed position covers all events that were checked, including events that didn't match. A replica
  that lags behind could return data of a deleted context with the same name, and events of the new context would be
  skipped.
- **Events in memory**: only events that the node has committed to the primary.
- **Cost**: a subscription that is catching up adds read load to the primary.

### Failed events left to the application

- **Benefit**: events within a segment stay in order after a failure.
- **Cost**: the application needs its own handling for events that always fail, such as storing them for later analysis.

## Related reading

- [Reading events](./reading-events.md): the source of delivered events
- [Health](./health.md#shutdown): release of segments during shutdown
- [Observability](./observability.md#subscriptions): metrics for events behind and consumers

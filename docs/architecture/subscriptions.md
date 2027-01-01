# Subscriptions

A subscription is a persistent read of events. The server stores its position, so consumers resume where the previous
consumer stopped. Multiple instances of an application can share a subscription across nodes.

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
| `List` | Returns all subscriptions, sorted by name, with the position and the failure of each segment | Safe |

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

## Dividing segments

Consumers claim segments in the database under a lock on the subscription row. Each node renews the claims of its
consumers. A claim expires after 10 seconds without a renewal. During a database outage, no claim can be renewed. A
node that couldn't renew its claims therefore treats no other claim as expired at first. It must have renewed its
claims for 10 seconds without a gap.

```mermaid
stateDiagram-v2

[*] --> Free
Free --> Granted: consumer claims the segment
Granted --> Revoking: rebalancing, pause<br>or node shutdown
Revoking --> Free: consumer releases the segment,<br>or the revocation times out
Granted --> Free: consumer disconnects,<br>or its claim expires
```

## Delivery

- **At-least-once delivery.** An event that was handled but not confirmed is delivered again, possibly to another
  consumer.
- **In-order delivery** within a segment.
- **One consumer per segment**, except in the cases listed below.
- **No skipping of failed events.** A failed event blocks its segment until the application confirms it.

A consumer must respond to a revocation within 30 seconds. A [node shutdown](./health.md#shutdown) has its
own limit.

Each consumer sets a window, the maximum number of events of a segment that are in transit or being handled. A
consumer that doesn't read from its stream for 30 seconds while messages are waiting loses its segments.

### Concurrent delivery

Two consumers can receive the same events at the same time, so handlers must tolerate duplicates:

| Cause | Ends when |
| --- | --- |
| Stream ended while handlers were running | Handlers finish |
| Network connection between client and node lost | Client detects the loss. Segments reassigned after up to 15 seconds |
| Database connection of the node lost for 10 seconds | Node reconnects |
| Number of segments changed | Handlers finish |
| Revocation time exceeded by a handler | Handler finishes |

### Changed criteria

New criteria apply from the current position of each segment. Events before that position are not delivered, even if
they match the new criteria.

### Changed number of segments

A different number of segments moves events between segments. All segments therefore start at the lowest position that a
segment had before, and events are delivered again.

## Pausing

Pausing a subscription reduces the share of every consumer to zero, which revokes the segments through the normal
reassignment process. The pause applies to all nodes and persists across restarts. After the subscription is resumed,
segments are assigned again from their stored positions.

## Design decisions

### Segments divided in the database

- **Reason**: consumers on different nodes can share a subscription without a protocol between the nodes.
- **Cost**: each claim and each renewal writes to the database.

### Claims renewed over the append connections

- **Reason**: slow reads can hold all connections of the main pool for longer than a claim lasts without a renewal.
- **Cost**: renewals compete with appends for the connections of the [append
  pool](./persistence.md#connections-to-postgresql).

### No leader for a subscription

- **Reason**: consumers stay connected to their node, and a change of leader doesn't interrupt delivery.
- **Cost**: the lock on the subscription row serializes all segment changes.

### Events and positions read from the primary

- **Reason**: a confirmed position covers all events that were checked, including events that didn't match. A replica
  that lags behind could return data of a deleted context with the same name, and events of the new context would be
  skipped.
- **Cost**: a subscription that is catching up adds read load to the primary.

### Failed events left to the application

- **Benefit**: events within a segment stay in order after a failure.
- **Cost**: the application needs its own handling for events that always fail, such as storing them for later analysis.

## Related reading

- [Reading events](./reading-events.md): the source of delivered events
- [Health](./health.md#shutdown): release of segments during shutdown

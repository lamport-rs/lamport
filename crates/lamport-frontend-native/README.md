# lamport-frontend-native

The frontend of Lamport for clients of its own protocol, `lamport.v1`: the gRPC contract (`proto/`), the types generated from it, and the services behind it.

**The contract is not stable.** It may change in any release until a client library has used it and this line is gone.

A client of this protocol sees the events that clients of Axon Server's protocol stored, and the other way round: both frontends store and read the same record (`lamport-eventstore`).

## What works

| Call | Served |
| --- | --- |
| `Events.Append` | With conditions that start at one position, and `write_id`, through any node |
| `Events.Append` with `handled`, `messages`, or conditions with different `next` | Not yet: `UNIMPLEMENTED` |
| `Events.Read` | Forward or `backward`, by criteria, positions and limit, with or without tags |
| `Events.Read` with `follow` | Goes on past the head, with events as they are stored |
| `Events.Read` with `snapshot` | Not yet: `UNIMPLEMENTED` |
| `Events.Find` | The head, or the position at a time |
| `Events.IsHandled` | Not yet: `UNIMPLEMENTED` |
| `Subscriptions.Create`, `Change`, `Reset`, `Delete`, `List` | Subscriptions, whose place the server keeps |
| `Subscriptions.Consume` | The events of a subscription, shared between its consumers on any node |

## Calling it

It is served on the gRPC port, beside Axon Server's protocol.

| Metadata | Meaning |
| --- | --- |
| `lamport-context` | The context the call applies to; `default` without it |
| `authorization` | `Bearer <token>`, where the server asks for a token |
| `traceparent` | The trace the call belongs to |

```bash
grpcurl -plaintext -import-path proto -proto events.proto \
  -d '{"criteria": [{"names": ["OrderPlaced"]}], "limit": 10}' \
  localhost:8124 lamport.v1.Events/Read
```

## Deciding on what was read

A read ends with `next`: the position up to which the client has seen every event that matches. An append that was decided on the read names it, with the same criteria, and is stored only if nothing that matches was stored since:

```json
{
  "events": [{"identifier": "…", "time": 1766664000000, "name": "OrderPaid", "version": "1", "tags": [{"key": "…", "value": "…"}]}],
  "conditions": [{"next": 42, "criteria": [{"tags": [{"key": "…", "value": "…"}]}]}],
  "write_id": "…"
}
```

If something was, the reply is a `Conflict` with the first event in the way, not an error: read on from `next` and decide again. A condition without criteria allows nothing at all to be stored since.

A `Conflict` without an event, whose `head` is below the `next` of the condition, says that the context was deleted and made again under its name. What the client read is gone: read from the start.

An append that is answered `UNAVAILABLE` or `INTERNAL`, or not at all, may have been stored. Send it again under the same `write_id`, to any node, within 10 minutes: it is stored once, and answered as the first time. Give every append a `write_id` of its own. A different append under a used one is not stored, and gets the first one's answer.

An event needs a name and a version, because Axon Framework cannot read one without. The server fills in neither, and no time.

## Newest first

A read with `backward` returns the events with the highest positions first. `from` and `before` mean what they mean forward: the lowest position to return, and the one to stay below.

- **`next`** with the first reply: the head as it was when the read began, or `before` if that is lower. A client that has found what it looks for can leave, and append under a condition that starts there
- **The newest event that matches**: `limit` of 1
- **A page at a time**: a `limit`, and then the position of the last event as `before`. Keep the `next` of the first page: a condition starts there
- **Context deleted during a read**: ends with `NOT_FOUND`. Forget what was read
- **Context made again between two pages**: a `next` below the `before` that was asked for. Forget what was read

## Finding a position

| `Find` with | Position |
| --- | --- |
| `next` | The head |
| `time` | The last event that is not after the time; the head if no event is after it, 0 if every event is |

To read what happened from a time on, ask for a time a little before it, and read from the position. Events before the position can have the same time, as those of one append often do, or a later one, because their writers' clocks differ. An event that was stored long after its time, or without one, can still be the one that is found, and then newer events lie before it. Only a read from 0 that compares the times misses none.

## Following

A read with `follow` does not end at the head. It has no end, so `before`, `limit` and `backward` are refused with it.

- **First reply** at once, also without an event
- **`next`** with every reply, and a reply whenever it grew, also when nothing that was stored matched. Keep it, and follow from there after a break: no event is missed, and none comes twice
- **From beyond the head**: `OUT_OF_RANGE`. The context was deleted and made again under its name, or the database lost its last events, so start over
- **Context deleted**: ends with `NOT_FOUND`
- **With a replica of the database** (`LAMPORT_REPLICA_DATABASE_URL`), events come once the replica shows them

## Subscriptions

A subscription is a read of events whose place the server keeps. Its events are divided over segments, so that several instances of an application can share the work.

- **`Create`** at every start, by every instance. It makes the subscription, or answers `SAME` or `DIFFERENT` with the one there is, and never changes that. The number of segments and `next` do not count for this
- **`next`** is required: 0 for every event from the first on. To start from now, or from a time, ask `Find` first. One beyond the head is `OUT_OF_RANGE`
- **`order`** says which events are delivered one after the other: `everything`, which takes exactly one segment, or those with the same value of a `tag`. It cannot be changed
- **`Change`** takes the `version` it was decided on. If the subscription has another by now, it is left as it is and returned
  - New criteria count from each segment's `next` on. An event before it is not delivered, though it matches now
  - Another number of segments moves events between segments, so all go on from the lowest `next`, and events come again. Stop the consumers first
- **`Reset`** sets every segment to a position, with consumers or without
- **`List`** shows the `next` of each segment, who has it, and what that consumer said of an event it cannot handle

### Consuming

`Consume` is a stream in both directions. The first message opens a subscription in the `version` the application has handlers for, with a `window`: how many events of a segment may be on their way or at work.

| Message | From | Meaning |
| --- | --- | --- |
| `Opened` | Server | Takes part, perhaps without a segment for now |
| `Granted` | Server | Has a segment, from `next` on. `grant` names this one hand-out of it |
| `Delivery` | Server | Events of a grant, in order |
| `Confirm`, `Confirmed` | Both | Every event of the grant below `next` is done; stored |
| `Failed` | Client | Cannot handle an event. Shown in `List`, no other effect |
| `Revoking` | Server | The segment is to go. Finish what was started, confirm, release |
| `Release` | Client | Done with a grant that is being revoked |
| `Ended` | Server | The grant is over |
| `Closed` | Server | The last message: subscription `MISSING`, `CHANGED` or `DELETED` |

What a client can count on:

- **Every event at least once**. One that was handled and not confirmed comes again, perhaps to another consumer
- **In order** within a segment, so all events with one value of the tag are. An event with several values goes by the first
- **One consumer at a time** for a segment, as long as a client answers `Revoking` in time: 30 seconds, less when the node stops. After that the segment goes to the next one, and what the first confirms does not count
- **No event passed over by a change** of the criteria. A consumer of the old version confirms nothing after the change, and those events come to the new one
- **`source`** with a grant tells an event that comes again (the same) from one to be handled anew after a reset (another). Keep it with the event's `identifier`, not with its position: after the database lost its last events, others have theirs

What a client has to do:

- **Read all the time**, also while its handlers run. One that takes nothing for 30 seconds loses its segments, once more waits for it than fits on the way, and its stream ends with `RESOURCE_EXHAUSTED`
- **Start events of a grant** only once its handlers are done with those of an earlier grant of the same segment. The end of a grant stops no handler
- **Ping the connection** when it is idle, or it never learns that the network was cut
- **Take messages of more than 1 MiB**: a delivery has at most that, unless one event is larger
- **Stop** by confirming what is done and ending its side of the stream. Its segments are free at once, not after 10 seconds
- **Open again after a pause** when a stream ends without `Closed`, on any node
- **Go by `milliseconds_left`** in the last `Revoking` of a grant, not by 30 seconds. A node that stops waits for handlers at work for three quarters of `LAMPORT_SHUTDOWN_DRAIN_MS`, which is 750 milliseconds by default, and for 30 seconds at most. Set it to more if handlers take longer

Two consumers can be at the same events all the same, so a handler has to bear an event that comes twice:

| Cause | For how long |
| --- | --- |
| Stream ended for any reason, handlers still at work | Until they are done |
| Network cut | Until the client's own ping notices. The segments move after up to 15 seconds |
| Node without its database for 10 seconds | Until the node reaches it again |
| New number of segments | Until the handlers are done |
| Handler slower than `Revoking` allows | Until it is done |

An event is delivered as it is when its segment comes to it. One that starts to match later, or whose tag for the `order` is added or removed later, may be behind the segment it is for, and is not delivered then.

An event that cannot be handled holds up its segment until it is confirmed. The server skips none: the application tries again, or puts the event aside and confirms it.

A handler may take as long as it likes while its segment is not to go. While events that match nothing are stored, the position of a segment moves on without the client.

Persistent streams of Axon Server's clients share the names of a context with subscriptions. One cannot be used as the other: it is `FAILED_PRECONDITION` here, `CANCELLED` there. Their `ListStreams` and the web UI show both.

## Limits

More than a limit is refused as `RESOURCE_EXHAUSTED`: what one request holds before it is decoded, and what waits when it is to be written.

| What | Limit |
| --- | --- |
| Events of an append | `LAMPORT_LIMIT_APPEND_EVENTS`, `LAMPORT_LIMIT_APPEND_BYTES`; each tag and entry of metadata counts 128 bytes more |
| Tags and names in the criteria of a read, an append or a subscription | `LAMPORT_LIMIT_CRITERIA_TERMS` |
| Segments of a subscription | `LAMPORT_LIMIT_STREAM_SEGMENTS` |
| Appends of all clients that wait to be written | `LAMPORT_LIMIT_WAITING_APPEND_BYTES`. Nothing of this call is stored; send the append again later, under its `write_id` if an earlier call went unanswered |
| Conditions of an append, any other request | 4 MiB |

The name of an event, and the key and value of a tag it carries together, have at most 2,048 bytes, the name of a subscription 255. More is `INVALID_ARGUMENT`.

## Who may call

Reading needs the role `read` in the context, and so does listing or consuming subscriptions. Appending needs the role `write`, and so does making, changing, resetting or deleting a subscription. Those four are written to the audit log. A call without a valid token is `UNAUTHENTICATED`, one the caller's roles do not allow is `PERMISSION_DENIED`, and one to a method this server does not have is `UNIMPLEMENTED` to any known caller, so a client can tell an older server from a missing role.

# lamport-frontend-native

The frontend of Lamport for clients of its own protocol, `lamport.v1`: the gRPC contract (`proto/`), the types generated from it, and the services behind it.

**The contract is not stable.** It may change in any release until a client library has used it and this line is gone.

A client of this protocol sees the events that clients of Axon Server's protocol stored, and the other way round: both frontends store and read the same record (`lamport-eventstore`).

## What works

| Call | Served |
| --- | --- |
| `Events.Append` | With conditions that start at one position, and `write_id`, through any node |
| `Events.Append` with `handled`, `messages`, or conditions with different `next` | Not yet: `UNIMPLEMENTED` |
| `Events.Read` | Forward, by criteria, positions and limit, with or without tags |
| `Events.Read` with `follow` | Goes on past the head, with events as they are stored |
| `Events.Read` with `backward` or `snapshot` | Not yet: `UNIMPLEMENTED` |
| `Events.Find`, `Events.IsHandled` | Not yet: `UNIMPLEMENTED` |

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

## Following

A read with `follow` does not end at the head. It has no end, so `before` and `limit` are refused with it.

- **First reply** at once, also without an event
- **`next`** with every reply, and a reply whenever it grew, also when nothing that was stored matched. Keep it, and follow from there after a break: no event is missed, and none comes twice
- **From beyond the head**: `OUT_OF_RANGE`. The context was deleted and made again under its name, so start over
- **Context deleted**: ends with `NOT_FOUND`
- **With a replica of the database** (`LAMPORT_REPLICA_DATABASE_URL`), events come once the replica shows them

## Limits

More than a limit is refused as `RESOURCE_EXHAUSTED`, before the request is decoded.

| What | Limit |
| --- | --- |
| Events of an append | `LAMPORT_LIMIT_APPEND_EVENTS`, `LAMPORT_LIMIT_APPEND_BYTES`; each tag and entry of metadata counts 128 bytes more |
| Tags and names in the criteria of a read or an append | `LAMPORT_LIMIT_CRITERIA_TERMS` |
| Conditions of an append, any other request | 4 MiB |

The name of an event, and the key and value of a tag it carries together, have at most 2,048 bytes. More is `INVALID_ARGUMENT`.

## Who may call

Reading needs the role `read` in the context, appending the role `write`. A call without a valid token is `UNAUTHENTICATED`, one the caller's roles do not allow is `PERMISSION_DENIED`, and one to a method this server does not have is `UNIMPLEMENTED` to any known caller, so a client can tell an older server from a missing role.

# lamport-frontend-native

The frontend of Lamport for clients of its own protocol, `lamport.v1`: the gRPC contract (`proto/`), the types generated from it, and the services behind it.

**The contract is not stable.** It may change in any release until a client library has used it and this line is gone.

A client of this protocol sees the events that clients of Axon Server's protocol stored, and the other way round: both frontends store and read the same record (`lamport-eventstore`).

## What works

| Call | Served |
| --- | --- |
| `Events.Read` | Forward, by criteria, positions and limit, with or without tags |
| `Events.Read` with `backward`, `follow` or `snapshot` | Not yet: `UNIMPLEMENTED` |
| `Events.Append`, `Events.Find`, `Events.IsHandled` | Not yet: `UNIMPLEMENTED` |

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

Reading needs the role `read` in the context. A call without a valid token is `UNAUTHENTICATED`, one the caller's roles do not allow is `PERMISSION_DENIED`, and one to a method this server does not have is `UNIMPLEMENTED` to any known caller, so a client can tell an older server from a missing role.

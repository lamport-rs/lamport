# Protocol

Applications communicate with Lamport over gRPC. The frontend translates between the protocol and the internal layers
of the server. It contains access checks, request limits, metrics and traces.

```mermaid
flowchart LR
    app["Application"] -->|gRPC| frontend
    subgraph node["Node"]
        frontend["Frontend"] --> bus["Command and query bus"]
        frontend --> store["Event store"]
    end
```

A node accepts gRPC connections on port 19780 (`LAMPORT_GRPC_PORT`) of every IPv4 network interface. It doesn't listen
on IPv6.

The proto files in [`proto/`](../../proto) define the services, messages and failure reasons.

| Package | Service | Subject |
| --- | --- | --- |
| `lamport.commands.v1` | `CommandsService` | Sending and handling [commands](./commands.md) |
| `lamport.queries.v1` | `QueriesService` | Sending and handling [queries](./queries.md) |
| `lamport.events.v1` | `EventsService` | [Appending](./event-store.md#append), [reading](./reading-events.md) and [following](./reading-events.md#following) events |
| `lamport.snapshots.v1` | `SnapshotsService` | Storing, returning and deleting [snapshots](./snapshots.md) |
| `lamport.subscriptions.v1` | `SubscriptionsService` | [Managing](./subscriptions.md#management) and [consuming](./subscriptions.md#consuming) subscriptions |
| `lamport.admin.v1` | `ContextsService` | Managing [contexts](./contexts.md#management) |
| `lamport.common.v1` | None | Metadata values, failure reasons |

## Call metadata

The call metadata `lamport-context` names the [context](./contexts.md), with 1 to 255 visible ASCII characters.
All calls for commands, queries, events, snapshots and subscriptions require it. Without it, the call fails with
`REQUEST_INVALID`.
Calls that [manage contexts](./contexts.md#management) name the context in the request and ignore the metadata.

The call metadata `authorization` contains the [token](./security.md#authentication) of the caller, as
`Bearer <token>`. An open server ignores it.

## Answers and failures

Expected outcomes are returned in the response. Examples are a condition that doesn't hold and a command without a
handler. Failures are returned as gRPC statuses with a reason that the contract defines. The details of the status
contain a `google.rpc.ErrorInfo` with the domain `lamport` and the reason.

A status without `ErrorInfo` means that the server can have executed the call. It comes from the client library or a
proxy, for example after a lost connection. The server sends one itself in a single case: `CANCELLED`, when the deadline
of the call has passed.

| Reason | Status | Meaning |
| --- | --- | --- |
| `REQUEST_INVALID` | `INVALID_ARGUMENT` | Invalid value, request not decodable, call without a [context](#call-metadata), or call from a [website](./security.md#browsers) |
| `TOKEN_MISSING` | `UNAUTHENTICATED` | Call without a [token](#call-metadata) on a server that requires one |
| `TOKEN_INVALID` | `UNAUTHENTICATED` | Token not valid, or [expired during a stream](./security.md#streams-and-expired-tokens) |
| `ROLE_MISSING` | `PERMISSION_DENIED` | Caller without the [role](./security.md#roles) that the call requires |
| `REQUEST_TOO_LARGE` | `RESOURCE_EXHAUSTED` | Limit of the server exceeded |
| `FIELD_UNKNOWN` | `UNIMPLEMENTED` | Field not supported by the server |
| `METHOD_UNKNOWN` | `UNIMPLEMENTED` | Method not supported by the server |
| `COMPRESSION_UNKNOWN` | `UNIMPLEMENTED` | Compression of the request not supported by the server |
| `COMMAND_ID_TAKEN` | `ALREADY_EXISTS` | Command with the same identifier still running |
| `QUERY_ID_TAKEN` | `ALREADY_EXISTS` | Query or live query with the same identifier still open |
| `LEFT_UNREAD` | `RESOURCE_EXHAUSTED` | Too many messages of a stream, too many [query results or updates](./flow-control.md#limits-on-unread-query-results), or a [large message](./flow-control.md#limits-on-unread-messages), left unread by the client. For a [consumer](./subscriptions.md#dividing-segments), any message left unread for 30 seconds |
| `NODE_STOPPING` | `UNAVAILABLE` | Node shutting down |
| `DATABASE_AWAY` | `UNAVAILABLE` | Database unreachable, or sign-in refused. The node can have executed the call |
| `CONTEXT_MISSING` | `NOT_FOUND` | Context of an append, a read, a [snapshot](./snapshots.md), a [subscription](./subscriptions.md#management), an [event stream](./reading-events.md#following), a [handler](./contexts.md#handlers-of-a-context) or a [consumer](./subscriptions.md#consuming) doesn't exist, or was deleted |
| `POSITION_BEYOND_HEAD` | `OUT_OF_RANGE` | Position of an [event stream](./reading-events.md#following), a [snapshot](./snapshots.md#storing) or a [subscription](./subscriptions.md#management) beyond the head of the context |
| `NODE_BUSY` | `RESOURCE_EXHAUSTED` | Too much memory used by [incomplete requests](./flow-control.md#limits-on-incomplete-requests) or [waiting appends and snapshots](./flow-control.md#limits-on-queued-data) of all clients |
| `REQUEST_TOO_SLOW` | `DEADLINE_EXCEEDED` | Message not complete within 30 seconds |
| `INTERNAL` | `INTERNAL` | Failure of the server, or [large answer or response dropped](./flow-control.md#limits-on-unread-messages) before the client had read it |

After some failures, the client can't determine whether an append was stored. For safe
retries, see [Append receipts](./event-store.md#append-receipts). For commands, see [Repeating a
command](./commands.md#repeating-a-command). For queries, see
[Asking](./queries.md#asking). For changes of a subscription, see [Management](./subscriptions.md#management).

## Client keepalive

A node pings a client connection after 5 seconds without traffic and closes the connection if no response arrives within
10 seconds. The pings start after the HTTP/2 handshake. A client that doesn't respond in time, for example while paused
in a debugger or during garbage collection, loses its calls. For the other time limits, see [Limits on
connections](./flow-control.md#limits-on-connections).

The client of a handler, a consumer, a live query or an event stream must send its own ping after at most 10 seconds
without traffic. Otherwise, the client doesn't detect a lost connection, and waits for commands, queries, updates or
events that can't arrive.

## Design decisions

### No default context

- **Benefit**: a client whose context isn't configured fails at its first call. With a default, its calls would go to
  another context than intended.
- **Cost**: every client must configure a context, also if the database has only one.

### One package per subject

- **Benefit**: an incompatible change to one subject doesn't affect clients that use only other subjects.
- **Cost**: client libraries must support several packages.

### Expected outcomes in the response

- **Reason**: a condition that doesn't hold is a normal result, but client libraries usually report a gRPC error status
  as an exception.
- **Cost**: tools that count gRPC statuses report conflicts as successful calls. Conflicts therefore have a [separate
  metric](./observability.md#events).

### Unknown fields rejected

- **Reason**: protobuf ignores unknown fields. An older server would execute the request without the behavior that a new
  field asks for.
- **Cost**: clients can't send new fields to older servers.

### Separate services for administration

- **Benefit**: applications that only store and read events don't depend on the administration API.
- **Cost**: a tool that both administers contexts and reads events needs clients for several services.

### The contract stays unstable until a client library uses it

- **Benefit**: the contract can be corrected based on experience with the first library.
- **Cost**: early users must adapt to breaking changes.

## Related reading

- [New RPCs](../development/new-rpcs.md)
- [Node roles](./node-roles.md#control-channel): control channel
- [Security](./security.md): access checks
- [Flow control](./flow-control.md): request limits

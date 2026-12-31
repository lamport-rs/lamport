# Protocol

Applications communicate with Lamport over gRPC. The frontend translates between the protocol and the internal layers
of the server. It contains the protocol contracts, access checks, request limits and metrics.

```mermaid
flowchart LR
    app["Application"] -->|gRPC| frontend
    subgraph node["Node"]
        frontend["Frontend<br>contracts, access checks,<br>limits, metrics"] --> bus["Command and query bus"]
        frontend --> store["Event store"]
    end
```

The proto files in `lamport-frontend` define the services, messages and failure reasons.

## Answers and failures

Expected outcomes are returned as replies. Examples are a condition that doesn't hold and a command without a handler.
Failures are returned as gRPC statuses with a reason that the contract defines.

After some failures, the client can't determine whether an append was stored. For safe
retries, see [Append receipts](./event-store.md#append-receipts).

## Client keepalive

A node pings a client connection after 5 seconds without traffic and closes the connection if no response arrives
within 10 seconds. A client that pauses for that long, for example in a debugger or during garbage collection, loses
its calls.

## Design decisions

### One package per subject

- **Benefit**: an incompatible change to one subject doesn't affect clients that use only other subjects.
- **Cost**: client libraries must support several packages.

### Expected outcomes as replies

- **Reason**: a condition that doesn't hold is a normal result, but client libraries usually report a gRPC error status
  as an exception.
- **Cost**: tools that count gRPC statuses report conflicts as successful calls. Conflicts therefore have a separate
  metric.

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

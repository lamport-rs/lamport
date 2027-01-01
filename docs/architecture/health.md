# Health

Lamport has separate health checks for liveness, readiness and write readiness.

| Endpoint | Reports | Used by |
| --- | --- | --- |
| `GET /health/live` | Whether the process responds | Liveness probe |
| `GET /health`, gRPC health service | Whether the node can serve requests | Readiness probe |
| `GET /health/write` | Whether events can be written | Operators, alerts |

The endpoints require no authentication. The HTTP endpoints are available on the HTTP port and the metrics port. The
gRPC health service is available on the gRPC port.

## Checks

Checks are either enforced or reported. A node is ready only if all enforced checks pass.

| Check | Type |
| --- | --- |
| Node not shutting down | Enforced |
| Response from the database, and from the replica if configured, within 2 seconds | Enforced |
| Subscription to change notifications active | Enforced |
| Node registration current | Enforced |
| Leader session open | Reported |

A node without a leader session leads no groups, but still serves reads and forwards writes.

## Write readiness

Readiness doesn't cover all write failures. A database with a full disk still responds to pings, and a group without a
leader accepts no events although every node is ready. Write readiness reports both failures.

`GET /health/write` returns the overall state and the number of replication groups that accept events. It contains no
names, because the endpoint requires no authentication and a group is named after its context by default. The JSON API
returns the state of each group to callers with the role `read` for the whole system.

Each replication group has one of these states:

| State | Condition |
| --- | --- |
| `DOWN` | No leader |
| `DOWN` | Leader unreachable, or unable to write |
| `DOWN` | Append failed for lack of disk space or memory |
| `DOWN` | No response from the database |
| `DOWN` | Registration of the node not written for more than 6 seconds |
| `DOWN` | Node shutting down |
| `WARN` | Recovery from a lack of disk space or memory not yet confirmed by a new event |
| `WARN` | Leader not checked yet, or last check more than 6 seconds old |
| `UP` | All other cases |

After a lack of disk space or memory, the state changes from `DOWN` to `WARN` when a registration is written at least
10 seconds after the last failure, and to `UP` when the leader stores a new event.

Write readiness is based on appends, registrations and leader checks. The server never writes test events. Write
readiness affects neither the readiness of a node nor the routing of writes.

## Shutdown

```mermaid
sequenceDiagram

participant client as Client library
participant a as Stopping node
participant b as Other nodes

a->>b: shutting down, through the database
a-->>client: connect to other nodes
client->>b: connect
client->>b: new calls
note over client,a: LAMPORT_SHUTDOWN_DELAY_MS
a->>a: close listeners
a->>b: release replication groups
a-->>client: revoke segments
note over client,a: running handlers and calls finish,<br>at most LAMPORT_SHUTDOWN_DRAIN_MS
a-->>client: close remaining connections
```

`SIGTERM` or `SIGINT` starts the shutdown. The node ignores further `SIGTERM` and `SIGINT` signals during the shutdown.

1. The node reports that it is not ready and marks its registration as shutting down. The other nodes remove it from
   the nodes that they send to clients. They forward only two kinds of calls to it: writes to the contexts that it
   still leads, and commands and queries for its connected handlers.
2. The node tells its clients through the [control channel](./node-roles.md#control-channel) to connect to other
   nodes. For `LAMPORT_SHUTDOWN_DELAY_MS` (2000 by default), it still accepts calls, so that clients have time to
   connect elsewhere. The development server (`lamport start-dev`) has no delay by default.
3. The node closes its listeners.
4. The node releases its replication groups, revokes the segments of its consumers, and [closes its handler
   streams](./commands.md#closing-a-handler-stream) to new commands and queries. It then waits until no handler is
   running and no accepted call is in progress, for at most `LAMPORT_SHUTDOWN_DRAIN_MS` (10,000 by default, at most
   one year). For the handlers of subscriptions, the limit is never more than 30 seconds. Event streams and live queries
   don't extend the wait. During the wait, the node still accepts calls on existing connections, except new handler
   streams, and forwards writes to the new leaders, so that running handlers can store their events. The node then ends
   the live queries, and waits within the same limit until their clients have read the remaining updates.
5. The node ends the remaining streams, sends the last outcomes for at most 1 second, and closes the remaining
   connections.

With the default settings, a shutdown takes between 2 and 13 seconds. The container runtime must allow at least this
time before it kills the process. [`docker stop`](https://docs.docker.com/reference/cli/docker/container/stop/) allows
only 10 seconds by default, so its timeout must be increased.

A client without the control channel connects to another node only after its connection is closed. The same applies to
all clients that haven't connected elsewhere when the delay ends.

## Design decisions

### Liveness without the database

- **Reason**: an orchestrator restarts a node that fails its liveness probe, and a restart can't fix an unavailable
  database.
- **Cost**: liveness doesn't detect a node that can't serve requests.

### Write readiness separate from readiness

- **Reason**: a node that can't write still serves reads. Treating it as not ready would reduce read capacity without
  restoring writes.
- **Cost**: operators must monitor two endpoints.

### Clients moved before shutdown

- **Benefit**: clients with a control channel connect to another node before their node stops accepting calls.
- **Cost**: every shutdown takes 2 seconds longer with the default delay, also if no client is connected.

### Running handlers and calls get the default command timeout

- **Reason**: a command can take 10 seconds by default. A shorter wait would leave commands with an unknown
  [outcome](./commands.md#outcome) at every restart, and a retry could run them twice.
- **Cost**: a shutdown takes up to 10 seconds longer while handlers or calls are running. Commands with a longer
  timeout can still be cut off.

### A node stops when any component fails

- **Reason**: after a panic, the state of a task is undefined. If one component ends, the node shuts down gracefully
  and the process exits with an error.
- **Cost**: every node requires a restart policy.

## Related reading

- [Leadership](./leadership.md)
- [Node roles](./node-roles.md#control-channel): control channel
- [Observability](./observability.md)

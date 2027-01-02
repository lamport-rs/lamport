# Health

Lamport has two health checks over HTTP, on port 19782 (`LAMPORT_METRICS_PORT`) of every IPv4 network interface:

| Endpoint | Starting | Running | Shutting down | Used by |
| --- | --- | --- | --- | --- |
| `GET /health/live` | 200 | 200 | 200 | Liveness probe |
| `GET /health/ready` | 503 | 200 | 503 | Readiness probe |

- **Start**: the port opens before the node connects to its database. The node is ready once it accepts gRPC
  connections.
- **Access**: [neither TLS nor authentication](./security.md). The responses of the health checks contain no data of the
  node.
- **Metrics and log level**: [`GET /metrics`](./observability.md) and [`/log/level`](./observability.md#logs) on the
  same port.
- **Limits**: 100 connections at once, for at most 10 seconds each. Further connections wait. A connection ends after
  one response.

## Loss of the database

Neither check depends on the database after the start. While the database is unreachable, the node remains ready:

- Calls that need the database fail with [`DATABASE_AWAY`](./protocol.md#answers-and-failures).
- [Handlers](./contexts.md#handlers-of-a-context) stay connected.
- The metric [`lamport_database_reachable`](./observability.md#database) is 0.
- The node logs `lost the subscription to changes`, and then `cannot subscribe to changes` for each failed attempt.

## Probes in Kubernetes

In the container of a [Deployment](../admin/postgresql.md#one-server-per-database):

```yaml
livenessProbe:
  httpGet:
    path: /health/live
    port: 19782
readinessProbe:
  httpGet:
    path: /health/ready
    port: 19782
```

## Shutdown

```mermaid
sequenceDiagram

participant client as Client library
participant a as Stopping node
participant b as Other nodes

a->>b: shutting down, through the database
a-->>client: connect to other nodes
a->>a: close gRPC listener
client->>b: connect
client->>b: new calls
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
   nodes.
3. The node closes its gRPC listener. The health checks respond until the remaining connections are closed.
4. The node releases its replication groups, revokes the segments of its consumers, and [closes its handler
   streams](./commands.md#closing-a-handler-stream) to new commands and queries. It then waits until no handler is
   running, no consumer has unconfirmed events and no accepted call is in progress, for at most
   `LAMPORT_SHUTDOWN_DRAIN_MS` (10,000 by default, at most one year). For consumers, the limit is never more than 30
   seconds. Event streams, live queries and calls that [manage contexts](./contexts.md#management) don't extend the
   wait. During the wait, the node still accepts calls on existing connections, except new streams of handlers and
   consumers. It forwards writes to the new leaders, so that running handlers can store their events.
5. The node ends the remaining streams, sends the last outcomes for at most 1 second, and closes the remaining
   connections.
6. With an [export over OpenTelemetry](./observability.md#export-over-opentelemetry), the node exports the remaining
   metrics and spans for at most 1 second.

With the default settings, a shutdown takes at most 11 seconds, or 12 seconds with an export over OpenTelemetry. The
container runtime must allow at least this time before it kills the process. [`docker
stop`](https://docs.docker.com/reference/cli/docker/container/stop/) allows only 10 seconds by default, so its timeout
must be increased.

A client without the control channel connects to another node only after its connection is closed.

## Design decisions

### Health checks without the database

- **Reason**: a restart can't fix an unavailable database. If readiness failed, a load balancer would send no
  connections to any node, and clients would receive a refused connection without a cause.
- **Cost**: a ready node can be unable to store events. Operators must monitor the database, the log or
  the metric `lamport_database_reachable`.

### No delay before the listener closes

- **Reason**: a delay would extend every restart, also if no client is connected.
- **Cost**: a load balancer can send connections to the node until it detects that the node isn't ready. The node
  refuses them.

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

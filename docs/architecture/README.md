# Architecture

Lamport is an event store and message router for event-sourced applications. It stores events in PostgreSQL and
routes commands and queries between applications.

**Storage**

- [Persistence](./persistence.md)
- [Contexts](./contexts.md)
- [Event store](./event-store.md)
- [Reading events](./reading-events.md)
- [Snapshots](./snapshots.md)
- [Tiered storage](./tiered-storage.md)

**Messaging**

- [Subscriptions](./subscriptions.md)
- [Commands](./commands.md)
- [Queries](./queries.md)
- [Protocol](./protocol.md)

**Clusters**

- [Clustering](./clustering.md)
- [Node roles](./node-roles.md)
- [Leadership](./leadership.md)
- [Flow control](./flow-control.md)

**Operations**

- [Security](./security.md)
- [Health](./health.md)
- [Observability](./observability.md)
- [Configuration](./configuration.md)
- [Web UI](./web-ui.md)

## Requirements

- **Durability**: an acknowledged append is stored. With the default durability, and `synchronous_commit` on in
  the database, it survives a database crash.
- **Ordering**: the events of a context are totally ordered. After a reader has read a position, no new event
  appears below it, unless the database [lost commits or was restored](../admin/postgresql.md#durability).
- **Consistency**: an append can specify the events that its decision depends on. Lamport rejects the append if a
  matching event was stored after the client's read ([DCB](https://dcb.events)).
- **Location transparency**: an application can connect to any node of a cluster and gets the same service,
  whatever the [roles](./node-roles.md) of the node.
- **Dependencies**: PostgreSQL is the only service required for storage and routing. Authentication in production also
  requires an OIDC identity provider. [Tiered storage](./tiered-storage.md) is optional and requires object storage.

## Design decisions

- **PostgreSQL holds all shared state.** Nodes run no replication or consensus protocol. See
  [Clustering](./clustering.md).
- **Each context has one writer at a time**, the leader, elected through the database. See
  [Leadership](./leadership.md).
- **Commands and queries are routed but not stored.** Events are the durable record. See
  [Commands](./commands.md).
- **Protocols are isolated in frontends.** A frontend contains all code of one protocol and depends on no other
  frontend. The layers below the frontends don't use the wire types of any client protocol.
- **The server allocates memory with mimalloc.** With the system allocator, threads contend for the allocator on every
  event read and sent. The cost is a C dependency in the build.

## High-level architecture

<img src="../_assets/lamport-high-level.svg">

A node is a single process. By default, it runs all components. [Node roles](./node-roles.md) limit a node to some of
them.

Applications connect to a node over gRPC. Event streams, live queries, command handlers and query handlers use
long-lived connections.

### Crates

Crates are located at the root of the repository.

| Crate | Responsibility |
| --- | --- |
| `lamport-server` | The `lamport` binary: assembly, listeners, health checks, shutdown |
| `lamport-frontend` | Lamport's gRPC protocol and the JSON API |
| `lamport-node` | Forwarding of writes to the leader, connections between nodes, handler registry |
| `lamport-gateway` | Command bus and query bus, in memory |
| `lamport-eventstore` | Change notifications, leadership, subscription delivery |
| `lamport-persistence` | Storage in PostgreSQL and Turso |
| `lamport-security` | Roles, tokens, TLS, audit log |
| `lamport-config` | Settings from a file and environment variables |
| `lamport-telemetry` | Metrics, traces and their export, and the log |
| `lamport-ui` | Web UI |
| `lamport-e2e-tests` | Tests of the whole server through its clients. Not part of the product |
| `lamport-testing` | Containers for PostgreSQL and an OpenTelemetry collector, interrupted database connections and free ports for the tests. Not part of the product |

### Append sequence

```mermaid
sequenceDiagram

participant app as Application
participant node as Node
participant leader as Context leader
participant db as Database

app->>node: append events, with conditions
node->>leader: forward, if another node leads
leader->>db: lock context, check epoch and conditions,<br>store events
db-->>leader: committed
leader-->>node: positions
node-->>app: positions
leader->>db: notify
db-->>node: context has new events
node-->>node: wake streams of the context
```

### Command sequence

```mermaid
sequenceDiagram

participant sender as Sender
participant a as Sender's node
participant b as Handler's node
participant handler as Handler

handler->>b: subscribe to command names, grant permits
b-->>a: handler registration, through the database
sender->>a: send command
a->>a: select handler by routing key
a->>b: deliver
b->>handler: command, when the handler has a permit
handler-->>b: result
b-->>a: result
a-->>sender: outcome
```

## Further reading

- [Testing](../development/testing.md)
- [PostgreSQL](../admin/postgresql.md)

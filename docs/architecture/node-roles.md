# Node roles

A node role is a kind of work that a node performs. The roles of a node are configured, and a node can have any
combination of them. By default, each node has all roles, so a cluster needs no role configuration. Applications
connect to the nodes directly, and an application can connect to any node, whatever its roles.

Separate nodes for a role isolate its CPU, memory and network use from the other roles, and allow the number of nodes
to be chosen per role.

<img src="../_assets/node-roles.svg">

The diagram shows a cluster with one role per node. Node roles are unrelated to the [access
roles](./security.md#roles) of a caller.

## Roles

| Role | Work of the node |
| --- | --- |
| `events` | Appends, reads, streams, subscriptions, snapshots, [leadership](./leadership.md) |
| `messaging` | Routing of commands and queries, connections of handlers |
| `archiver` | [Archival, eviction](./tiered-storage.md#archival-and-eviction) and deletion of archived objects |

All nodes process administration calls, health checks and metrics, and serve the JSON API and the web UI, regardless
of their roles. A node forwards the calls of the JSON API like all other calls.

### Events

Only nodes with the role `events` lead replication groups. A node without the role never acquires the lock of a group
and isn't included in [leader balancing](./leadership.md#balancing).

These nodes also delete the stored rows of [deleted contexts](./contexts.md#deletion).

The role includes reads of archived events. These nodes therefore need read access to object storage while tiered
storage is enabled or archived events exist.

### Messaging

Only nodes with the role `messaging` keep the [handler registry](./clustering.md#handler-registry) in memory. Commands
and queries are routed between these nodes only.

### Archiver

Any number of nodes can have the role `archiver`. They [share the
work](./tiered-storage.md#archival-and-eviction).

## Calls to a node without the role

A node forwards a call whose role it doesn't have to a node with the role, and returns the reply:

```mermaid
flowchart TD
    A["Call arrives"] --> B{"Node has the role?"}
    B -->|Yes| C["Process call"]
    B -->|No| D{"Another node has the role?"}
    D -->|Yes| E["Forward call, return reply"]
    D -->|No| F["Reject call"]
```

- **Selection**: forwarded calls are distributed across the nodes with the role. A write is forwarded directly to the
  [leader](./leadership.md#forwarding) of its context.
- **Streams**: a stream is forwarded for its whole duration. If the node at either end of the forwarding fails, the
  stream ends. A slow client slows down the stream on both nodes.
- **Handlers**: a handler that connects through a forwarding node is registered on the node with the role `messaging`.
- **Failures**: the rules for [calls between nodes](./clustering.md#calls-between-nodes) apply. A call that was
  forwarded because of its role isn't forwarded for that reason again. For a command or query, the first node with the
  role `messaging` takes the part of the sender's node, and can [deliver](./commands.md#dispatch) it to the node of
  the handler. If the leader of a context changes in the meantime, the rules for
  [forwarding to the leader](./leadership.md#forwarding) apply.
- **Rejection**: the error states that no node has the role.

## Control channel

The control channel is a stream that a client library opens to the node it is connected to. The node uses the channel to
tell the client which nodes to connect to for each role. Calls then reach a node with the role directly and aren't
forwarded.

```mermaid
sequenceDiagram

participant client as Client library
participant a as Node A (messaging)
participant b as Node B (events)

client->>a: open control channel
a-->>client: nodes and addresses for each role
client->>a: send command
a-->>client: outcome
client->>b: connect
client->>b: append events
b-->>client: positions
note over a,b: roles or nodes change
a-->>client: new nodes for each role
```

1. The client connects to any of the nodes in its configuration and opens the control channel.
2. The node sends the addresses of the nodes for each role, from their [registrations](./clustering.md#node). It sends
   them again whenever a node or a role is added or removed.
3. The client connects to one node for each role it uses, selected at random. If the current node has the role, the
   client keeps using it until the node requests a move.
4. If the client can't connect to any of these nodes, it sends the calls to the current node, which forwards them.
5. When a node joins or gets an additional role, every node requests a move from some of the clients on its control
   channels. These clients move their connection for that role to the new node. If *n* nodes have the role, including
   the new one, each node selects one in *n* of its clients at random.
6. If the control channel ends, the client opens it again on another node.

The client opens its streams on the new node first. It then [closes](./commands.md#closing-a-handler-stream) the old
streams, which end when their running handlers have finished. The nodes never end a stream because of a change of
nodes or roles. A node that [shuts down](./health.md#shutdown) tells its clients in advance to connect to other nodes.

The control channel is optional. A client without it can make every call, and the nodes forward the calls.

The control channel requires the same authentication as other calls. A client that uses TLS connects to the other
nodes with TLS too, so the certificate of each node must be valid for its address.

## Configuration

```yaml
node:
  roles: [events, messaging]
```

The environment variable is `LAMPORT_NODE_ROLES`, with a comma-separated list. The default is all roles. The server
doesn't start if `node.roles` is an empty list or if a role is unknown. An empty `LAMPORT_NODE_ROLES` is [treated as
unset](./configuration.md#precedence). The development server (`lamport start-dev`) is a single node and always has
all roles.

Roles are read at startup, so a change requires a restart.

### Deployments

| Deployment | Nodes | Use |
| --- | --- | --- |
| Default | All roles on every node | Small clusters |
| Separate archiver | `events, messaging` and `archiver` | Archival that must not slow down calls, or restricted write access to object storage |
| Separate messaging | `events, archiver` and `messaging` | Many handler connections, or a high rate of commands and queries |
| Fully separate | One role per node | Independent number of nodes for each role |

High availability requires at least two nodes with
`events`, and at least two with `messaging` if the cluster routes commands or queries. A single `archiver` node is
sufficient, because archival can be delayed.

### Access to object storage

| Role | Access |
| --- | --- |
| `events` | Read |
| `archiver` | Read, upload, delete |
| `messaging` | None |

With separate archiver nodes, the other nodes
need no credentials that can change or delete archived objects.

## Missing roles

A cluster can run without a node for a role. A role is missing if no [current registration](./clustering.md#node)
includes it.

| Missing role | Effect |
| --- | --- |
| `events` | No appends, reads, subscriptions or snapshots. [Write readiness](./health.md#write-readiness) is `DOWN` |
| `messaging` | Commands and queries rejected. Events unaffected |
| `archiver` | No archival, eviction or object deletion. Bodies that are not evicted yet stay in PostgreSQL. Archived events remain readable |

If tiered storage is enabled and no node has the role `archiver`, each node logs a warning. To move a role to other
nodes, start the new nodes before the role is removed from the old ones.

## Design decisions

### All roles by default

- **Benefit**: a single node is a complete server, and small clusters need no planning.
- **Cost**: until roles are separated, all kinds of work compete for the resources of each node.

### Roles as a set

- **Benefit**: a role can be moved to separate nodes when a measurement shows the need, by configuration and rolling
  restarts.
- **Cost**: every combination must work, so tests must cover each role alone and all roles together.
- **Alternative**: one fixed type per node. Rejected: a highly available cluster would need at least five nodes.

### Calls forwarded by default

- **Reason**: an application can connect to any node and gets the same service.
- **Cost**: a forwarded call needs an additional network hop, and its traffic passes through a node without the role.
  The roles are fully isolated only for clients that use the control channel.
- **Alternative**: rejecting the call. Every client would need the roles of the nodes in its
  configuration.

### Clients directed through a control channel

- **Benefit**: clients reach the right node without configuration, and follow changes of nodes and roles.
- **Cost**: each client library must implement the channel and keep a connection for each role. The nodes must be
  reachable at their registered addresses.
- **Alternative**: a redirect in the reply to each call. The client would learn of a change only from its next call, and
  the first call for each role would take an additional round trip.

### Clients moved to new nodes

- **Reason**: clients stay connected to their node, and no load balancer distributes them. Without a request to move, a
  new or restarted node would get only new clients.
- **Cost**: some clients reconnect whenever a node joins. Moving the consumers and handlers of a client can cause
  duplicate delivery and route commands with the same routing key to a different handler.

### Several archivers without a designated node

- **Benefit**: archival continues after the failure of an archiver if another node has the role.
- **Cost**: archivers must coordinate through [claims and leases](./tiered-storage.md#archival-and-eviction) in the
  database.
- **Alternative**: one designated archiver, as in KurrentDB. There, the archiver is an additional read-only replica
  with its own copy of the data. Lamport nodes store no events, so an archiver needs no replica, and the leases allow
  several archivers.

### Roles don't separate the database

- **Cost**: all roles use the same PostgreSQL database. A separate role doesn't reduce the load that its work puts on
  the database, and each additional node opens its own [database
  connections](./persistence.md#connections-to-postgresql).

## Related reading

- [Clustering](./clustering.md): registration of nodes and calls between them
- [Leadership](./leadership.md): election among nodes with the role `events`
- [Tiered storage](./tiered-storage.md): work of the role `archiver`
- [Security](./security.md#roles): access roles of callers

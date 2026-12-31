# Clustering

A cluster consists of nodes that share one PostgreSQL database. Each context has one
[leader](./leadership.md), the only node that writes its events. Any node accepts calls for any context.

Nodes share state through the database. They call each other only to forward calls, and to check
whether leaders can write.

## Concepts

### Node

Each node registers its name, addresses and [roles](./node-roles.md) in the database and refreshes the registration
periodically. A registration is current for 10 seconds after its last refresh. The handlers and roles of a node
without a current registration are ignored. After 10 minutes, other nodes delete the registration.

While the database is unavailable, no node can refresh its registration. A node therefore counts the 10 seconds of the
other nodes only while it can reach the database itself. After an outage, the count starts again.

Node names are unique within a cluster. Before a node opens its listeners or writes any data, it acquires an advisory
lock for its name on its [leader session](./leadership.md#leader-session). A second node with the same name fails to
start. A node that loses its leader session acquires the lock again. If another node has the name by then, the node
exits.

### Notifications

Nodes announce appends, and changes to contexts, leaders and handlers, with `pg_notify`. Each node receives
notifications on a dedicated connection and wakes the affected streams.

Notifications are lost while a node is disconnected. After the node subscribes again, it wakes all its streams, which
then read the missed events.

Two rules cover a notification that is never sent:

- **Failed notification**: the leader repeats the notification until it succeeds.
- **Failed leader**: a leader can fail after the commit and before the notification. A change of leader therefore wakes
  all streams on every node.

### Handler registry

Every node with the role `messaging` keeps a list of all command and query handlers and the nodes they are connected
to. Each of these nodes publishes its complete list of handlers on every change and every 5 seconds. Only differences
are written to the table.

The registry is an `UNLOGGED` table, which PostgreSQL empties after a crash. The nodes repopulate it within seconds.
Until then, they use the last known handlers for up to 10 seconds.

## Calls between nodes

Nodes communicate over gRPC. A forwarded write uses the same RPC as the original client call. Commands and queries use
internal contracts that are not part of the client protocol.

| Failure | Consequence |
| --- | --- |
| Connection not established | Call not delivered. Another node or handler is tried |
| Connection lost during the call | Call possibly executed |
| Call rejected | Call not executed. Connection still usable |

Connections don't reconnect automatically. A lost connection is closed and reported, because a call made while a
connection closes could otherwise wait indefinitely.

## Loss of the database

Database statements have no timeout, so a statement would wait indefinitely if the database host became unreachable.
Each node uses its notification connection to detect the loss of the database:

1. After 5 seconds without traffic, the node sends a query on the connection.
2. If the database doesn't respond within another 5 seconds, the node closes all its connections and opens new ones.
   Every statement on the old connections fails with an error.

Slow statements are not interrupted while the database responds. If the database closes a single connection, the node
replaces only that connection.

Known limitation: the node doesn't detect the loss of the network path of a single pooled connection while the other
connections work.

## Design decisions

### One shared database

- **Benefit**: nodes need no replication protocol, and a new node has no data to copy.
- **Cost**: the database is a single point of failure. High availability depends on database failover.

### Handlers in the database

- **Benefit**: a starting node reads all handlers at once, and nodes need no membership protocol.
- **Cost**: the handlers of a failed node stay registered for up to 10 seconds. During this time, commands are tried
  on the failed node first and then routed to another handler.

### Loss of the database detected by the node

- **Reason**: the statement timeout of PostgreSQL is enforced by the database server, so it has no effect if the
  server is unreachable.
- **Cost**: one additional connection per node, because the notification connection can't come from a pool. If a single
  pooled connection fails while the others work, the node detects this only when it uses the connection again.
- **Alternative**: a patched database driver with timeouts. Rejected, because the patch would have to be maintained.

## Related reading

- [Node roles](./node-roles.md#calls-to-a-node-without-the-role): forwarding to a node with the role
- [Leadership](./leadership.md#forwarding): forwarding to the leader
- [Security](./security.md#roles): authorization of forwarded calls
- [Commands](./commands.md) and [Queries](./queries.md)

# PostgreSQL

This page lists what Lamport requires from PostgreSQL, the limit of one server per database, the supported connection
poolers, and the data that can be lost in a failover. For the design decisions, see
[Persistence](../architecture/persistence.md).

## Connection

For the address, the password and TLS, see [Specify the database](./configuration.md#specify-the-database).

## Requirements

- **Version**: PostgreSQL 18.
- **Privileges**: a user that owns the schema.
- **Extensions and parameters**: none.
- **Connections**: 31 per node with default settings, and 2 more on nodes that archive events. See [Connections to
  PostgreSQL](../architecture/persistence.md#connections-to-postgresql).
- **Encryption**: not required by default. See [TLS](./configuration.md#tls).

## One server per database

Only one Lamport server can use a database at a time. The server has an advisory lock on the database, on a connection
outside its pools. A second server waits 20 seconds for the lock, and then exits with the error `another Lamport server
uses the database`.

- **Upgrade**: stop the old server before the new one starts. In a Kubernetes Deployment, set `strategy.type` to
  `Recreate`. The default, `RollingUpdate`, starts the new server first.
- **Server gone**: PostgreSQL releases the lock at once if the process ends. If the server stalls or its host becomes
  unreachable, PostgreSQL releases the lock within 15 seconds, so the next server can start.
- **Connection lost**: the server detects the loss within 10 seconds, and takes the lock again after it has reconnected.
  If another server has the lock by then, the first one waits 20 seconds for it, and then exits with an error. Calls in
  progress are cut off. Until the exit, appends on both servers keep one order of positions and respect their
  conditions. Commands and queries reach only the handlers that are connected to the same server as the sender. An
  event stream returns the appends of the other server late: when it reads again after an append to the context on its
  own server.

## Connection poolers

| Pooler mode | Supported |
| --- | --- |
| None, or session | Yes |
| Transaction or statement | No |

Transaction and statement pooling don't support session-level advisory locks or listening for notifications.

## Durability

| Configuration | Data loss on failover |
| --- | --- |
| Synchronous standby, with `flushed` appends and `synchronous_commit` on | No acknowledged append |
| Synchronous standby, with `deferred` appends | Latest appends |
| Asynchronous standby | Data not yet received by the standby |

Appends with `deferred` durability don't wait for the standby. See [Event
store](../architecture/event-store.md#durability).

After data loss, the positions of the lost events are reused. An event stream or a consumer that is behind can still
[receive a lost event from memory](../architecture/reading-events.md#memory), and in rare cases a read can too. A client
with a stored position beyond the new head receives an error and must start over. Confirmed positions of
[subscriptions](../architecture/subscriptions.md) can also be lost, and the events are then delivered again.

> [!WARNING]
> A client with a stored position at or below the new head receives no error. If events below its position were lost,
> the client misses the events that replaced them.

## After a crash or failover

PostgreSQL empties `UNLOGGED` tables during recovery. Lamport uses them only for data that the nodes write again within
seconds, such as the handler registry.

## Read replica

A node can read event streams from a hot standby, the read replica.

- The address must resolve to a single server, not to a load balancer with several servers.
- Each node can use a different replica.
- A node doesn't start with a replica of a different Lamport database. A replica of a copy of the database, such as a
  restored backup, is not detected. After restoring the database, configure a replica of the restored
  database.
- For the effect of an unavailable replica on readiness, see [Health](../architecture/health.md#checks).

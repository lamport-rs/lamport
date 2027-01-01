# PostgreSQL

This page lists what Lamport requires from PostgreSQL, the supported connection poolers, and the
data that can be lost in a failover. For the design decisions, see [Persistence](../architecture/persistence.md).

## Connection

`LAMPORT_DATABASE_URL` contains the connection URL. For a URL in a file, see [Specify the
database](./configuration.md#specify-the-database).

Percent-encode special characters in the password: `p@ss/word` becomes `p%40ss%2Fword`.

## Requirements

- **Version**: PostgreSQL 18.
- **Privileges**: a user that owns the schema.
- **Extensions and parameters**: none.
- **Connections**: 30 per node with default settings, and 2 more on nodes that archive events. See [Connections to
  PostgreSQL](../architecture/persistence.md#connections-to-postgresql).
- **Encryption**: TLS is used if the database supports it. Otherwise, the connection is unencrypted, without a warning.
  To require TLS, set `sslmode=require` in the database URL. To also verify the certificate, set `sslmode=verify-full`.
  For a private certificate authority, also set `sslrootcert` to the path of its certificate. For a client certificate,
  set `sslcert` and `sslkey`.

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

After data loss, the positions of the lost events are reused. The nodes detect the new history at the first append and
clear their caches. Until then, a node can return a lost event from its cache. A client with a stored position beyond
the new head receives an error and must start over.

> [!WARNING]
> A client with a stored position at or below the new head receives no error. If events below its position were lost,
> the client misses the events that replaced them.

## After a crash or failover

PostgreSQL empties `UNLOGGED` tables during recovery. Lamport uses them only for data that the nodes write again within
seconds, such as the handler registry.

## Read replica

`LAMPORT_REPLICA_DATABASE_URL` specifies a hot standby for event streams.

- The address must resolve to a single server, not to a load balancer with several servers.
- Each node can use a different replica.
- A node doesn't start with a replica of a different Lamport database. A replica of a copy of the database, such as a
  restored backup, is not detected. After restoring the database, set `LAMPORT_REPLICA_DATABASE_URL` to a replica of
  the restored database.
- For the effect of an unavailable replica on readiness, see [Health](../architecture/health.md#checks).

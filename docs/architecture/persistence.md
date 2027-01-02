# Persistence

The persistence layer stores contexts, events, snapshots, subscription positions and cluster state. Other layers
access it through a single type, `Store`, which hides the database engine.

## Engines

| Engine | Use | Runs as |
| --- | --- | --- |
| PostgreSQL | All deployments and clusters | Separate database server |
| Turso | Development server (`lamport start-dev`) | In-process library with the SQLite dialect, in memory or in a file |

Both engines implement the same traits and pass the same tests. Each engine has its own SQL. Logic that needs no
SQL, such as whether an append is accepted, is shared.

Turso supports a single node. In-process equivalents replace the PostgreSQL features used between nodes: a channel for
notifications and a set for leader locks. The engine has one connection, which runs one transaction at a time. It
deletes a context and its rows in one transaction. A database file is locked to the process that opened it, through a
file with the suffix `.lock` next to it.

## Connections to PostgreSQL

| Connections | Count | Use |
| --- | ---: | --- |
| Main pool | 12 (`LAMPORT_DATABASE_MAX_CONNECTIONS`) | Reads and all other statements |
| Append pool | 12 | Appends, node registration, handler registry |
| Follow pool | 4 | New events, read once for all event streams of a context |
| Archive pool | 2 (`LAMPORT_ARCHIVE_MAX_CONNECTIONS`) | Archival, eviction and object deletion. Opened only on nodes with the role `archiver` while [tiered storage](./tiered-storage.md) is configured |
| Notifications | 1 | Changes made by other nodes |
| Server lock | 1 | Limit of [one server per database](../admin/postgresql.md#one-server-per-database) |
| Leader session | 1 | Locks of the replication groups led by the node |

Lamport configures each session with a statement, because connection poolers drop connection options. PostgreSQL
terminates a transaction that is idle for 5 seconds, which releases the row locks of a stalled node. A [transaction that
sends many MiB](./leadership.md#failover) has a longer limit. PostgreSQL also terminates the sessions of a node that is
unreachable for 30 seconds. In the sessions of the append pool, PostgreSQL plans each statement once and prefers indexes
to reading a whole table.

Before a statement uses a pooled connection that was idle for more than 1 second, the node checks the connection, and
replaces it if it is broken. A statement on a connection that broke within that second fails. While PostgreSQL accepts
no connections, a statement waits up to 30 seconds for one. For a database that stops responding, see
[Clustering](./clustering.md#loss-of-the-database).

## Design decisions

### PostgreSQL as the only production engine

- **Reason**: stock PostgreSQL provides conditional appends, notifications, advisory locks and per-transaction
  durability.
- **Cost**: a single primary database limits the write throughput of a cluster.
- **Alternative**: CockroachDB and VoltDB. Rejected: a conditional append spans their partitions, and the store
  depends on `pg_notify`, advisory locks and `synchronous_commit` per transaction.

### Turso for development only

- **Reason**: a development server runs as a single process without installing a database.
- **Cost**: two SQL implementations must be kept consistent.

### Stock PostgreSQL only

- **Reason**: many PostgreSQL installations give an application no superuser privileges, extensions or access to server
  files.

### No DDL at run time

- **Benefit**: creating a context or a subscription is an ordinary, short transaction.
- **Cost**: contexts share tables, so deleting a context deletes rows instead of dropping a table. See
  [Contexts](./contexts.md#deletion).

### Schema updated by a command

- **Reason**: with several nodes, the first one of a new version would change the schema under the others.
- **Benefit**: the operator decides when the schema changes. The user of a server needs no right to change tables, and a
  long change doesn't delay a start.
- **Cost**: each deployment has one more step. From the first beta on, the previous version of the server must work with
  each new schema. See [Schema](../admin/postgresql.md#schema).

### One migration until the first beta

- **Reason**: no deployment has data to preserve, so upgrade migrations would be unused.
- **Cost**: a schema change requires an empty database, also for the development server. This decision will be reviewed
  before the first beta.

### Few connections

- **Reason**: excess statements queue in the node instead of competing with appends for CPU on the database server.
- **Cost**: during a burst, reads can wait although the database has free capacity.

### Separate connections for archival

- **Reason**: archival reads large ranges of events. In the main pool, it would delay the reads of clients.
- **Cost**: two additional connections per archiver, which also limit how fast it archives.

## Related reading

- [PostgreSQL](../admin/postgresql.md): privileges, connection poolers, durability
- [Clustering](./clustering.md#loss-of-the-database): node behavior when the database is unavailable

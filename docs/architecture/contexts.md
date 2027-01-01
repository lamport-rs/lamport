# Contexts

A context is an isolated sequence of events with its own positions. Each call that reads or writes data specifies a
context, and access can be granted for a single context. All contexts share the tables of one database.

## Concepts

### Name and identifier

Clients address a context by name. The database also assigns each context an immutable identifier. An identifier is
reused only if the database [was restored](./tiered-storage.md#history-identifier) to an earlier time. Events, tags,
snapshots and append receipts reference the identifier. Each statement resolves the name to the identifier. A read or
stream keeps the identifier it started with, so it never continues in another context with the same name.

A context that is deleted and created again with the same name is a new context.

### Revision

The revision is a random value on the context row. It changes when the database may have lost commits. A database that
crashed or was restored can lose its latest commits, and new events then reuse their positions. An append replaces the
revision unless the context is still in the state left by the last append of the same node. Nodes key all [cached
data](./reading-events.md#memory) of a context by its revision.

## Management

Clients manage contexts with `lamport.admin.v1.ContextsService`:

| Call | Effect | Repeated call |
| --- | --- | --- |
| `CreateContext` | Creates a context | Safe |
| `ListContexts` | Returns all contexts, sorted by name | Safe |
| `DeleteContext` | Deletes a context, and returns whether it existed | Deletes a new context with the same name |

If the database is unreachable or refuses the sign-in, these calls fail with `DATABASE_AWAY` after up to 30 seconds. The
node can have executed the call. A [shutdown](./health.md#shutdown) doesn't wait for these calls.

## Creation

The name of a context has 1 to 255 ASCII letters, digits, `-`, `_`, `.` and `@`.

A context is created in a [replication group](./leadership.md#replication-group). No context or replication group can
be named `lamport-system`, because a [permission](./security.md#roles) with that name grants a system-wide role.
Creating an existing context has no effect. The reply states whether the context is in the requested group.

A new database has no context, and Lamport creates none automatically. There is [no default
context](./protocol.md#no-default-context).

## Deletion

1. A short transaction releases the name and deletes the records that reference the context by name.
2. Nodes with the [role](./node-roles.md) `events` delete the stored rows in the background, one deleted context at a
   time, in batches of 5000 rows (`LAMPORT_RECLAIM_BATCH_ROWS`) with a pause between batches.
3. Nodes with the role `archiver` delete the [archived
   objects](./tiered-storage.md#deletion-of-a-context) of the context, if there are any, after the [restore
   window](./tiered-storage.md#restore-window) is over.
4. The context row is deleted last. If a node stops during the deletion, another node continues it.

The [append receipts](./event-store.md#append-receipts) of a deleted context expire like all others. They have no effect
on a new context with the same name.

On [Turso](./persistence.md#engines), one transaction deletes the context and everything that it stored.

## Handlers of a context

The [stream of a handler](./commands.md#handler-and-permit), for commands or queries, belongs to one context and needs
it to exist. Senders don't need the context:

| Case | Result |
| --- | --- |
| Handler connects, context missing | `CONTEXT_MISSING` |
| Handler connects, database unreachable or sign-in refused | `DATABASE_AWAY` after up to 30 seconds |
| Context deleted | Streams of its handlers ended with `CONTEXT_MISSING` on all nodes, as if the handlers had disconnected |
| Command, query or live query sent, context missing | Not run, with the reason `NO_HANDLER` |
| Database unreachable while a handler is connected | Stream stays open, and the handler still receives commands and queries |

A node receives the deletion as a [notification](./clustering.md#notifications), normally within a second. A
node that lost its connection for notifications ends the streams after it has connected again. If the context was
created again in the meantime, the handlers stay connected, now to the new context.

A handler that connects immediately after its context was deleted and created again can still be disconnected with
`CONTEXT_MISSING`, by the notification of the deletion. It can connect again.

A live query that has returned its current results [stays open](./queries.md#handlers-of-a-live-query) after the
deletion. If a context with the same name is created, its handlers receive the live query, and their updates reach the
sender.

## Design decisions

### Handlers need the context

- **Benefit**: an application that names a context that doesn't exist fails when it connects. Otherwise it would wait
  for commands that never arrive.
- **Cost**: a handler can't connect while the database is unreachable.

### Deletion in the background

- **Reason**: the duration of a single transaction would grow with the size of the context, and a transaction that
  deletes millions of rows delays vacuum and replicas.
- **Cost**: the space is freed some time after the call returns.

### Shared tables

- **Benefit**: creating a context requires no DDL and no new connections.
- **Cost**: contexts share the CPU and write-ahead log of the database, so a busy context slows down the others.
- **Alternative**: one database per context. Rejected. If a single database ever limits many contexts, the next step
  is an optional database per replication group, based on a measurement.

## Related reading

- [Leadership](./leadership.md): the single writer of a context
- [Security](./security.md): roles per context
- [Tiered storage](./tiered-storage.md): archival of old event bodies in object storage

# PostgreSQL

This page lists what Lamport requires from PostgreSQL, how to create and update the schema, the limit of one server per
database, the supported connection poolers, and the data that can be lost in a failover. For the design decisions, see
[Persistence](../architecture/persistence.md).

## Connection

For the address, the password and TLS, see [Specify the database](./configuration.md#specify-the-database).

## Requirements

- **Version**: PostgreSQL 18.
- **Privileges**: `lamport schema update` needs a user that can create tables and owns the existing ones. The server
  needs the right to read and write their rows. In production, use [two users](#two-users-in-production).
- **Extensions and parameters**: none.
- **Connections**: 31 per node with default settings, and 2 more on nodes that archive events. See [Connections to
  PostgreSQL](../architecture/persistence.md#connections-to-postgresql).
- **Encryption**: not required by default. See [TLS](./configuration.md#tls).

## Schema

`lamport schema update` creates the tables in an empty database, and updates them for a new version of Lamport. Run it
before the server starts:

```bash
LAMPORT_DATABASE_PASSWORD=secret lamport schema update --config-file lamport.yaml
```

The command reads the same [settings](./configuration.md#specify-the-database) as the server, and uses only those of the
section `database`. It can run again, and while a server uses the database. If two updates run at once, one waits for
the other.

A server never changes the schema, and checks it at the start:

| Schema in the database | Server | `lamport schema update` |
| --- | --- | --- |
| None, or an older version | Exits with an error that names the command | Creates or updates the schema |
| Version of the server | Starts | No change |
| Newer version | Starts | No change |
| Same version with other tables, from before the first beta | Exits with an error | Fails. An empty database is required |

`lamport schema version` checks the schema as a server does. It prints the version in the database and the required one,
or an error if a server of this version can't use the schema:

| Exit code | Meaning |
| ---: | --- |
| 0 | A server of this version can use the schema |
| 1 | Schema missing, too old or different, database not available, or invalid settings |
| 2 | Wrong arguments |

### Two users in production

A server that signs in as the owner of the tables can also change and drop them. In production, use a second user that
can only read and write rows:

1. As an administrator of PostgreSQL, create both users and the database:

   ```sql
   CREATE ROLE lamport_admin LOGIN PASSWORD 'admin-secret';
   CREATE ROLE lamport LOGIN PASSWORD 'secret';
   CREATE DATABASE lamport OWNER lamport_admin;
   ```

2. As `lamport_admin`, in the database `lamport`, give the user of the server access to all tables that the update will
   create:

   ```sql
   GRANT USAGE ON SCHEMA public TO lamport;
   ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO lamport;
   ```

3. Create a configuration file for the update, `admin.yaml`:

   ```yaml
   database:
     address: db.example.com:5432
     user: lamport_admin
   ```

   Update the schema with this file:

   ```bash
   LAMPORT_DATABASE_PASSWORD=admin-secret lamport schema update --config-file admin.yaml
   ```

4. Start the server as `lamport`:

   ```bash
   LAMPORT_DATABASE_PASSWORD=secret lamport --config-file lamport.yaml
   ```

Give the password of `lamport_admin` only to the update, for example in a Kubernetes Secret that the Job of the update
mounts, and the pods of the server don't.

### Change from one user to two

In a database that was used with one user, `lamport` owns the tables. The following steps give them to `lamport_admin`.
`lamport` must not be a superuser, which has all rights and can't give its objects away. `REASSIGN OWNED` also transfers
everything else that `lamport` owns in this database, and other databases that it owns.

1. Stop the server.

2. As an administrator of PostgreSQL, in the database `lamport`:

   ```sql
   CREATE ROLE lamport_admin LOGIN PASSWORD 'admin-secret';
   ALTER DATABASE lamport OWNER TO lamport_admin;
   REASSIGN OWNED BY lamport TO lamport_admin;
   REVOKE CREATE ON SCHEMA public FROM lamport;
   GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO lamport;
   ```

3. Follow steps 2 to 4 of [Two users in production](#two-users-in-production). Step 2 covers the tables of later
   updates.

## One server per database

Only one Lamport server can use a database at a time. The server has an advisory lock on the database, on a connection
outside its pools. A second server waits 20 seconds for the lock, and then exits with the error `another Lamport server
uses the database`.

- **Upgrade**: [update the schema](#schema) with the new version, and stop the old server before the new one starts. In
  a Kubernetes Deployment, set `strategy.type` to `Recreate`. The default, `RollingUpdate`, starts the new server first.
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

# lamport-persistence

Storage for Lamport. Events are opaque byte bodies plus the columns the store indexes. `Store` is the facade, opened with `Store::open` from a `Database`, which names the engine and holds what only that engine needs (its URLs, or its file). Behind it is one of two engines, which implement the traits in `src/engine.rs`: PostgreSQL (`src/postgres/`, `migrations/`), the engine of every deployment and every cluster, and Turso (`src/turso/`), the engine of a development server. Everything below about the database is about PostgreSQL; the last sections are about Turso and the tests.

## What the database must offer

Plain PostgreSQL (Lamport is tested on 18.7, which Amazon RDS offers): no extension, no parameter, no privilege beyond owning the schema. It runs on Amazon RDS for PostgreSQL as an ordinary master user.

The schema is one migration, `migrations/0001_schema.sql`, which creates it as it is; there is no history of earlier schemas to replay. The server runs no DDL once the schema exists: contexts are rows in shared tables, and deleting one deletes its rows.

### Deleting a context

As Temporal deletes a namespace: deleting a context is a short transaction that frees its name and removes what refers to it by name, and what it stored (events, tags, snapshots, keyed by the context's immutable identifier) is removed afterwards by `Store::reclaim`, which every node calls in the background. Each call removes at most a batch of rows, in a transaction of its own, so that no transaction runs as long as a context is large and the write-ahead log, a replica, and vacuum take the removal at a pace. A context of the same name may be created at once; it has another identifier, and starts empty.

### The leader session

Contexts are led by the replication group: a context belongs to the group it was created in, or to a group of its own name, and one node at a time leads a group and every context in it. That is decided by a session-level advisory lock per group (`pg_try_advisory_lock`, through SQLx's `PgAdvisoryLock`). Advisory locks are stock PostgreSQL and need no privilege. A node takes all its locks on one connection of its own, the leader session, which it opens outside the connection pool and keeps open; PostgreSQL releases the locks when that session ends. A lock named after the node, taken as the session opens, gives the node its name: no other node gets a session under it (`Error::NameTaken`), and the others see that the node can lead (`LeaderSession::present`). A second one, named after the process, tells a node whether the session that has its name is what is left of its own last one (`Error::EarlierSession`). The session's application name is `lamport-leader/<node>`, which tells it apart from the node's other connections in `pg_stat_activity`.

- **The session must be a real session.** A pooler that hands the server connection to another client between transactions (PgBouncer in transaction or statement mode) breaks session locks: the lock would be taken on one server session and outlive, or not survive, the node that asked for it. It breaks the notifications and the prepared statements of the other connections as well, so such a pooler is not supported, for any of them. One in session mode is.
- **It is given its settings by a statement**, as every session is, before it takes a lock. A pooler drops the options a connection starts with, and without the settings nothing ends the session of a node that stands still.
- **The session asks the server to give up on it** when nobody uses it (`idle_session_timeout`, set for the session, which any user may do). A node that vanished without closing its connection, or whose process stands still, loses its locks after `LAMPORT_LEADER_SESSION_TIMEOUT_MS`, five seconds unless set, and is replaced one election interval later. The node uses the session every third of that time, reads the registry on it, and does what goes through the pool in between in no more than a third. It bounds each use by the whole and stops leading when the session does not answer.
- **It waits for the writes in flight a third of that time at most** (`lock_timeout`, and `statement_timeout` for the contexts of a group together). A change of leader waits for the rows of the group's contexts, and a large append may hold one for longer. The group is then left as it is and tried again, and the session keeps the locks of all its other groups.
- **Every session sets `idle_in_transaction_session_timeout`**, to five seconds, and to a second more for each MiB of the events a transaction stores: a node that vanished or froze in the middle of a transaction would keep the rows it locked from its successor.
- **Every session has the server probe its connection** (`tcp_keepalives_*`, `tcp_user_timeout`), so that the sessions of a node that vanished are gone after 30 to 40 seconds. By the usual settings of a server they would stay for two hours and count against `max_connections`.
- **One connection per node**, whatever the number of groups, on top of the pool and of the one the node hears changes on. Each election interval a node reads the registry and `pg_locks` once, and tries only the locks that are free. A change of leader is one lock, one registry row, and one notification for the group, however many contexts it has.

`replication_groups` is the group and the registry of its leader (`name`, `epoch`, `node_id`, `endpoint`) the other nodes read to find it; a group exists for as long as a context belongs to it. The epoch of a group's current term is taken from the sequence `replication_group_epochs` each time a leader starts or gives up a term, and written to `contexts.leader_epoch` of every context of the group in the same transaction. That column is the fencing token: a write carries the epoch it was accepted under and is refused, storing nothing, if the context row it locks says otherwise, so a write looks at no other row than it did before there were groups. Creating a context takes the lock of its group's row, which a change of leader holds, so a context joins its group in the group's current term. A new group takes a value of the sequence as well, so a group that is deleted and created again is in a later term. All of it is logged and survives a failover: the sessions do not, so after one every context gets a new term. A failover that loses the last commits can take the sequence back with them, and later terms get lower epochs then; the nodes allow for that (`Leaders::learn`).

The fence relies on row locks of three strengths on the context row, all of them stock PostgreSQL at the default isolation level, `READ COMMITTED`:

| Who | Lock | Waits for |
| --- | --- | --- |
| An append | `FOR NO KEY UPDATE` | other appends, a change of leader |
| A snapshot or tag write | `FOR KEY SHARE` | a change of leader |
| A change of leader, on every context of the group | `FOR UPDATE` | all of the above |

### When the database's host is gone

A host that vanishes closes nothing, and a node that waits for the answer to a statement would wait for ever. The connection on which a node hears of changes is its sign of life: when nothing came for five seconds the node asks for one, and without an answer in another five it opens a new pool, and every statement on the old one ends with an error. The same happens when that connection is reset, or when no new one is answered. After a failover the node therefore goes on with the new primary within some ten seconds, and does not need the name of the database to change. A slow statement on a database that answers is never cut off.

An append whose commit was on its way then may be stored or not, as with any broken connection. A database that closes the connection, refuses a new one or takes it is there, and nothing is given up. Not covered is a single connection of the pool that loses its way on the network, with a statement under way, while the others are fine.

### Append receipts

A node that sends an append on to the leader gives it an identifier, unless the client named the append itself, and the leader records it in `append_receipts` with the positions the append got, in the transaction that writes the events. If the call breaks on its way, the node sends the append again under the same identifier, and whoever leads by then answers with the recorded positions instead of writing the events again. Only appends with an identifier leave a row; the nodes remove rows older than ten minutes. A row is keyed by the context's identifier, so the rows of a deleted context answer nothing in a later context of its name, and are removed when they are that old. The table is logged on purpose: a row must survive whatever made the append be sent again.

### When an append is confirmed

By default an append is confirmed once its commit is on disk (`synchronous_commit` as the server has it, `on` unless changed). With `LAMPORT_APPEND_DURABILITY=deferred`, each append transaction sets `synchronous_commit` to `off` for itself (`set_config(..., true)`, in the statement that locks the context), so it is confirmed once its commit is in the write-ahead log and before that is flushed. Any user may set it for a transaction, on RDS too; no parameter group changes. PostgreSQL flushes the log within `wal_writer_delay` (200 ms by default) three times over at most, so a crash of the database loses at most that much of the latest appends, in order, and leaves the rest consistent. With a synchronous standby (RDS Multi-AZ), such a transaction does not wait for the standby either. Every other write keeps the server's setting.

### The last events, in memory

A node keeps the events it appended last to each context in memory (`src/tail.rs`), up to 4096 events or 4 MiB per context, and serves reads of them from there, so that a stream following the head reads what was just appended without a query. It does so only while a subscription to the changes is open, which tells it when another node appended or a context changed leader; for that, appends are announced on `lamport_appended` with the position they left the context at, as `<head>:<context>`. Nothing about the database changes; both engines do the same.

### The events of other nodes, in memory

What another node appended is not in that memory, so each stream that follows a context would read it from the database. In a context that is shared (`Store::share`), one reader fetches the new events whenever they are announced (`Store::fill`), up to 256 or 4 MiB at a time and fewer if those before them were large, and the streams take them from memory (`Store::following`). The statement brings the identifier and the `revision` of the context along, so that nothing stays of another context of the name, or of a history the database lost. Each stream asks once for the identifier of the context it follows, and is given nothing of another from memory: this node may not have heard yet that a context was deleted and made anew. A change of an event's tags is announced on `lamport_tagged`, as `<position>:<context>`, and forgets the events up to there. The rules are in `src/shared.rs`.

### A database that goes back

A crash or a failover can cost the database its last commits (with `deferred` appends, or an asynchronous standby), and a restore costs more. Positions are then given out a second time, to other events, while nodes still hold the first ones in memory. `contexts.revision` tells the two apart: a random value that an append replaces unless it finds the context exactly as its own node left it, and that everything a node remembers of a context is kept under.

### Unlogged tables

Four tables are `UNLOGGED`: `platform_clients`, `processor_instances`, `processor_instructions`, and `request_handlers`. The first three hold what connected clients report about their event processors and the instructions on their way to those clients, the last the handlers of commands and queries, by the node they are connected to. What is lost of them is written again within seconds, except an instruction, which matters for seconds only and is not sent again. So keeping them out of the write-ahead log costs nothing that matters. PostgreSQL empties unlogged tables on crash recovery, and on RDS that includes a failover; they are also absent from read replicas. Lamport expects this: a connection whose row is gone registers again and rewrites what it reported, and an operation that was waiting for a client at that moment fails as if the client had left. A node goes on with the handlers it knew until their nodes have written them again.

## The Turso engine

`Database::Embedded` (or `Store::embedded`) opens a Turso database in the process (the `turso` crate, SQLite dialect), in memory or in a file. It is what `lamport start-dev` runs on: one node, one process, nothing to install. It is not for production.

- **One process.** The file is locked (`<file>.lock`) for as long as the store has it open; a second process that opens it is refused. A development server never shares its database and never joins a cluster.
- **One connection.** Every operation takes it, and a transaction keeps it until it ends, so transactions run one after another. That orders appends, as the lock of the context row does on PostgreSQL; appends waiting together still share a transaction.
- **What PostgreSQL gives between nodes, the process gives itself.** Changes are announced on a channel when the transaction that made them commits. A replication group's lock is an entry in a set the process holds; terms and their epochs are kept in the database as on PostgreSQL, so writes are fenced the same way.
- **Its own schema** (`src/turso/schema.sql`), versioned in `lamport_schema`. There are no foreign keys; the engine removes what belongs to a removed row itself. Times are seconds since the Unix epoch. There is no replica, and appends are always confirmed once committed.
- **No compound queries.** Turso 0.8 answers a `UNION` whose later members have bound parameters wrongly, so events are found by one query per criterion and united in Rust.

## Tests

`tests/store.rs` holds the store to its contract on both engines. Each test is written once and run twice, as `turso::<test>` on a database in memory and as `postgres::<test>` on PostgreSQL 18.7 in a container of its own (Testcontainers, so Docker must be running). What only one engine does is tested after them, under that engine's name. `cargo test -p lamport-persistence --test store turso::` runs the Turso half without Docker.

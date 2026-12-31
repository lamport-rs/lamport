# Leadership

Each [context](./contexts.md) has one leader, the only node that writes its events. Other nodes forward writes to the
leader. If the leader fails, another node becomes the leader. A write without a reply may have been stored. For safe
retries, see [Append receipts](./event-store.md#append-receipts).

Leaders are elected through PostgreSQL. Nodes don't vote.

## Concepts

### Replication group

Leadership is assigned per replication group. A context joins a group at creation and can't change its group. If the
request specifies no group, the context gets a group with its own name.

### Leader session

Each node keeps one database connection outside its pools, the leader session. The node holds a session-level advisory
lock on this connection for each group it leads. PostgreSQL releases the locks when the session ends, so a failed node
loses its groups automatically.

The session has an `idle_session_timeout` of 5 seconds (`LAMPORT_LEADER_SESSION_TIMEOUT_MS`). The node sends a
statement on the session at intervals of one third of the timeout. If the node stalls or its host becomes unreachable,
its locks are released after 5 seconds.

### Term and epoch

A term is the period during which one node leads a group. Each term is identified by an epoch, a number from a
database sequence. When a node starts or releases a term, it writes a new epoch to the group row and to the row of
every context in the group, in one transaction.

```mermaid
stateDiagram-v2

[*] --> Free
Free --> Led: node acquires the lock,<br>writes a new epoch
Led --> Free: node releases the group,<br>or its session ends
```

## Writes

### Fencing

Each write includes the epoch of the term in which it was accepted. The statement that locks the context row compares
this epoch with the epoch on the row. If the epochs differ, the write is rejected and stores nothing. A leader that
has lost its session without detecting it therefore can't cause conflicting writes: once another node starts a term,
writes with the old epoch are rejected.

Three row lock modes on the context row enforce fencing:

| Operation | Lock | Waits for |
| --- | --- | --- |
| Append | `FOR NO KEY UPDATE` | Other appends, a change of leader |
| Snapshot | `FOR KEY SHARE` | A change of leader |
| Change of leader, on every context of the group | `FOR UPDATE` | All of the above |

A change of leader waits for in-flight writes for up to one third of the session timeout. After that, the change is
abandoned without modifying the group, and then retried.

### Forwarding

Appends and snapshots are processed by the leader. A node that doesn't lead the context forwards the call and returns
the leader's reply. Forwarded calls are marked and never forwarded again.

A node retries a forwarded write that received no reply. The node waits for a leader for up to 8 seconds
(`LAMPORT_LEADER_WAIT_MS`). A write whose connection was lost is retried once more after that limit. If no leader
replies, the client receives an error, and the write may have been stored.

Retries between nodes are safe:

- A node that isn't the leader rejects the write without storing anything.
- An [append receipt](./event-store.md#append-receipts) prevents a repeated append from being stored twice.
- Storing a snapshot is idempotent.

## Failover

| Failure of the leader | Time until a new leader is elected |
| --- | --- |
| Process terminated | About 1 second, or 2 seconds if the nodes share several groups |
| Process stalled, or host unreachable | Up to 6 seconds |

The 6 seconds are the session timeout plus one election interval (1 second, `LAMPORT_ELECTION_INTERVAL_MS`). Failover
takes longer if the leader fails during an append of many MiB, because the context stays locked. PostgreSQL terminates
that transaction after 5 seconds plus 1 second for each MiB.

## Balancing

A node that leads more than its share of the groups releases one group at a time. Nodes below their share acquire a
released group immediately. The other nodes wait 200 ms before they try to acquire it.

Balancing includes a node with the [role](./node-roles.md#events) `events` while its registration is current and its
leader session is open.

## Design decisions

### Leaders elected with PostgreSQL's advisory locks

- **Benefit**: leader election requires no additional system. A cluster can't write without PostgreSQL in any case.
- **Cost**: the leader session requires a dedicated database session. This limits the
  [supported connection poolers](../admin/postgresql.md#connection-poolers).

### Epoch on the context row

- **Reason**: every write already locks the context row, so checking the epoch requires no additional read.
- **Cost**: a change of leader updates the row of every context in the group.
- **Alternative**: an epoch on the group row only. Rejected, because it requires this additional read.

### Leadership per group, not per context

- **Reason**: a leader needs one advisory lock, one registry row and one notification for the whole group, instead of
  one for each context. Only the epoch is written to every context row.
- **Cost**: the contexts of a group can't have different leaders.

### One writer per context

- **Benefit**: the leader keeps the position of its last append in memory, which enables an [append in one
  statement](./event-store.md#append).
- **Cost**: a write through another node requires an additional network hop. A context without a leader accepts no
  writes.

### Reads without a leader

- **Benefit**: any node with the role `events` can read committed events, so reads don't add load to the leader.
- **Cost**: nodes must be notified of appends made by other nodes. See [Reading events](./reading-events.md).

## Configuration and observability

| Setting | Default |
| --- | --- |
| `LAMPORT_ELECTION_INTERVAL_MS` | 1000 |
| `LAMPORT_LEADER_SESSION_TIMEOUT_MS` | 5000 |
| `LAMPORT_LEADER_WAIT_MS` | 8000 |
| `LAMPORT_LEADER_BALANCING` | `true` |

`LAMPORT_LEADER_WAIT_MS` must be longer than the failover time for an unreachable leader host, which is up to 6 seconds
by default. A failover during a large append can exceed `LAMPORT_LEADER_WAIT_MS`.

## Related reading

- [Clustering](./clustering.md): node registration and notifications
- [Event store](./event-store.md): append processing
- [Health](./health.md#write-readiness): reporting of a missing leader

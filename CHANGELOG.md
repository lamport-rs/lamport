# Changelog

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- Event store with DCB on PostgreSQL
- Snapshots
- Lamport's own protocol, `lamport.v1`, on the gRPC port. Not stable: it may change in any release. So far it
  reads events forward and backward, by criteria, positions and limit, follows them as they are stored,
  finds the position at a time, appends events under conditions, through any node, and makes, changes,
  resets, deletes and lists subscriptions. The consumers of a subscription, on any node, share its
  segments; an event comes at least once, in order within its segment
  (`crates/lamport-frontend-native/README.md`)
- Persistent streams. A segment whose client still has events it did not confirm goes to another client, or
  starts again after a reset, once its client is done with them, or after 30 seconds. A client that has
  still not said so when it is to get that segment back has to open the stream again, and can finish its
  other segments first. A client that reads slowly keeps its segments, and one that takes nothing for 30
  seconds loses them. What it confirms counts meanwhile, and is stored once for many events. After a
  failover that lost the last commits, a stream goes on with the events there are. A stream that an
  interruption of the database ended goes on as soon as its client opens it again. A call whose stream is
  still there never ends without an error, because clients would take that for the end of the stream. A node
  that stops gives its clients time to finish the events they have, and the other nodes go on with the
  stream right after
- Open streams hear of every append on every node, also after a failure of the database or of the leader
- Events that another node stored read once for all streams of a context on a node, from two streams on, instead of
  once by each. Counted by `lamport_follower_reads_total` and `lamport_shared_reads_total`
- A stream that opens on a context made anew under its name gets nothing of the one before, on any node
- Event processor administration, over gRPC and over Axon Server's HTTP paths
  (`/v1/components/{component}/processors`). Rebalancing by a stored strategy is made again until it is
  done. Of an instance's equal segments, the one it reported last is split or merged, as on Axon Server
- Web UI
- Development server without PostgreSQL (`start-dev`)
- Access tokens, OIDC, and TLS, to PostgreSQL included
- A token of an identity provider has to say when it expires (`exp`), and to name the issuer in
  `LAMPORT_JWT_ISSUER` where that is set. Its times may be off by 5 seconds
- A node whose access settings are set by half does not start, and names what is missing: the authorizer
  without the claim mapper or the other way round, a `LAMPORT_JWT_*` setting without the two, or the admin
  token without the access token. A node that anyone may call warns of it when it starts
- The keys of an identity provider with a certificate of a private authority (`LAMPORT_JWT_KEY_SOURCE_CA_CERT`).
  A key source that cannot be read leaves the keys of the other
- Roles checked in the context a request names, also where its message names another than the call.
  Opening a persistent stream that does not exist needs the `write` role, as creating one does
- Names of contexts and replication groups: 1 to 255 ASCII letters, digits, `-`, `_`, `.` and `@`, and
  not `lamport-system`. A call whose context name is not ASCII is refused
- Limits on what a client sends (`LAMPORT_LIMIT_*`): the segments of a persistent stream, the length, depth
  and conditions of a filter, the tags and names a read or a condition asks for, the events and bytes of an
  append, the bytes of the appends that wait to be written, the names a handler subscribes to, the reports of
  an application's event processors, and what handlers send for a query while its sender does not read. More
  is refused as `CANCELLED` (`RESOURCE_EXHAUSTED` over Lamport's own protocol, and over both for the bytes
  that wait), an instruction by its acknowledgement, and a query ends with `AXONIQ-5002`. The first append
  refused because too many wait is logged
- Long replies read and sent in pages: the events of an aggregate and its snapshots
- Events read at most 4 MiB at a time, or one larger event, over both protocols. A client that reads events
  of 1 MiB slowly costs a node about 14 MiB, not up to 256 events and more
- Prometheus metrics and OpenTelemetry export. Counters and durations name only methods the node serves,
  contexts there are, and error codes of the protocol
- Health checks for containers
- Settings that cannot be meant refused at the start: a `LAMPORT_LOG_LEVEL` there is not, and a replica of
  the database of another Lamport, unless one is a copy of the other. A node that cannot reach its replica
  says which it is, and why. A variable set to nothing counts as not set, and so does a port that Kubernetes
  set to the address of a Service
- A node whose background work or listener fails stops with an error, instead of running on without it
- A node that stops refuses connections while it waits for its clients to leave, so that they go to
  another node at once
- A node that waits for its database at the start stops when it is asked to. One whose database does not
  answer stops without waiting for the health check under way
- As many connections to a node as its hard limit of open files allows, not its soft one. A node that
  reached the limit logs so once a second
- A node whose reads hold all their connections to the main database still serves, still counts as there, and
  the other nodes still learn of the handlers that connect to it
- Command bus: subscription, routing by key and load factor, permits, priorities. A command that waits
  for a handler that leaves goes to another, on any node
- Commands remembered by their identifier: a command answered with success and sent again gets the
  same answer and is not handled again (`LAMPORT_COMMAND_RETENTION_MS`, 24 hours). A command of another
  name under that identifier is refused with `AXONIQ-4005`
- A time limit for commands (`LAMPORT_COMMAND_TIMEOUT_MS`, 5 minutes): the sender is answered with
  `AXONIQ-4002` then. A command no handler was sent by then is taken back, and the success of one that
  was is still remembered
- A time limit for queries (`LAMPORT_QUERY_TIMEOUT_MS`, 5 minutes): a query without a response by then is
  answered with `AXONIQ-5006`, and its handler is told. One with responses that is not completed ends too,
  unless its sender takes streamed responses
- A command's events appended once: the append a handler makes records its command in the same
  statement, by the events' `causationId` or the request metadata `lamport-command-id`
- Query bus: queries to one handler per application, whose instances take turns for each query name,
  streamed responses with permits, subscription queries. A handler that connects later, to any node, is
  told of the subscription queries that are open
- Clients that go silent without closing their connection are given up after 15 seconds: the commands and
  queries they were sent are answered with `AXONIQ-4001`, and their segments go to others
- One node for a name (`LAMPORT_NODE_NAME`), by default the host name of its machine or container. A node
  whose name another node of the database has does not start, and says why, and neither does one that
  cannot find out. One that is gone for 10 minutes is no longer listed
- PostgreSQL behind a connection pooler in session mode. One in transaction or statement mode is not supported
- Leaders spread over the nodes that can lead. One without a session for it is left no group. The groups of
  a node that stops are led again within some 200 ms
- Writes that wait for the next leader when a node's host vanishes or its process stands still, up to 8
  seconds (`LAMPORT_LEADER_WAIT_MS`), and are refused then, also if the database does not answer
- A node that others cannot reach, or whose address leads to another node, named in their log with its
  address and the cause, about once a minute, and once more when it answers again, by each kind of call.
  Writes to a context it leads are refused with that reason, and counted (`lamport_writes_unreached_total`)
- An append whose call to the leader broke answered as `UNAVAILABLE` with `AXONIQ-0001`, however it broke.
  It may be stored, which `CANCELLED` rules out
- Calls between nodes over TLS or not at all where a node has a certificate: one that is registered
  without TLS is sent nothing. A `LAMPORT_TLS_INTERNODE_SERVER_NAME` that no certificate can carry is
  refused at the start
- Appends answered together when the database cannot be reached, after 30 seconds at most, instead of one
  after another. An append whose caller left while it waited is not stored
- Appends under an identifier (`write_id`, `lamport-write-id`, and every append a node sends on to the leader)
  stored in one statement, as others are, not in several under a lock. How a node wrote its appends is counted
  by `lamport_append_transactions_total`
- A database host that vanishes in the middle of a statement noticed within some 10 seconds, on the database
  and on a replica: what waits for its answer ends with an error, and the node goes on with the next host
- Work that waits for the database goes on about a second after it is back, instead of up to 6
- Confirmed writes kept, also when a call that shares their database connection is cancelled as its
  transaction begins
- Streams ended when their context is deleted while the node cannot hear of it. Those that read from a
  replica are woken in time when a context of that name is made anew, or the database lost its last commits
- Readiness: a node whose replica has not received the schema yet does not serve
- The database sessions of a node that vanished ended after 40 seconds at most, instead of two hours
- Events a node holds in memory given up once the database went back, after a failover that lost its last
  commits or a restore, and other events were stored in their place
- Writes that find their leader through every node, also after a failover or a restore that lost the last
  changes of leader
- Commands and queries across nodes: handlers reached whichever node they are connected to, also while a
  database that crashed is told of them again. One that never got to its handler, because there is no way
  to its node or the handler had left, goes to another. So does the request for the initial result of a
  subscription query

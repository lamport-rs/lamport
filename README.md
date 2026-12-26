# Lamport

An event-sourcing server for applications that use the Axon Server client, with PostgreSQL as the
data store. Your application connects to it as it would to Axon Server, and the events end up in
PostgreSQL.

It serves:

- the event store
- DCB
- snapshots
- persistent streams
- event processor administration

> [!IMPORTANT]
> Commands are tried with Axon Framework 5.0.5 on one node, queries with the Java connector's own
> tests and not yet with the framework. Neither is tried with an application on a cluster yet.

Lamport can run as a cluster of nodes that share one PostgreSQL database. Clustering is
experimental.

> [!WARNING]
> Lamport has no release yet. A new version may need an empty database, so don't keep events in it
> that you can't lose.

## Quick start

You need Docker. Build the image from a copy of this repository:

```bash
docker build -f docker/Dockerfile --target server -t lamport .
```

Start a development server. It needs no PostgreSQL, and its data is gone when it stops:

```bash
docker run -d --name lamport -p 127.0.0.1:8124:8124 -p 127.0.0.1:9024:9024 \
  lamport start-dev
```

Or start Lamport on PostgreSQL, which is how to run it for anything else:

```bash
docker network create lamport
docker run -d --name lamport-db --network lamport \
  -e POSTGRES_USER=lamport -e POSTGRES_PASSWORD=lamport -e POSTGRES_DB=events postgres:18.7
docker run -d --name lamport --network lamport --restart on-failure \
  -p 127.0.0.1:8124:8124 -p 127.0.0.1:9024:9024 \
  -e LAMPORT_DATABASE_URL=postgres://lamport:lamport@lamport-db:5432/events \
  lamport
```

Keep a restart policy, there or in your orchestrator: a node that loses a part of itself to a fault
stops with an error, so that a whole one takes its place.

Either way, create the `default` context once the server is up:

```bash
curl -X POST --retry 10 --retry-all-errors http://localhost:9024/v1/context/init
```

| Port | Serves |
| --- | --- |
| 8124 | Applications (gRPC) |
| 9024 | Web UI, HTTP API, `/health` |
| 9124 | Prometheus metrics |

Connections to PostgreSQL are encrypted whenever the database offers TLS. To verify the database's
certificate as well, mount its authority into the container and end the URL with
`?sslmode=verify-full&sslrootcert=/path/to/ca.pem`. The container runs as user 65532, which must
be able to read the file.

Open <http://localhost:9024> to see the contexts and their events. Every setting is listed at the
top of [`main.rs`](crates/lamport-server/src/main.rs).

### Connecting an Axon Framework application

Tried with Axon Framework 5.0.5 and its `axon-server-connector` module. That module sends commands
and queries through the server unless told otherwise, and Lamport passes both on to their handlers:

```java
var server = new AxonServerConfiguration();
server.setServers("localhost:8124");

EventSourcingConfigurer.create()
    .componentRegistry(registry -> registry
        .registerComponent(AxonServerConfiguration.class, config -> server));
```

### Writes when a node fails

One node at a time writes a context, and the others send their writes on to it.

- **Node's process dies**: another node takes over about a second later. Writes through the other nodes
  wait for it
- **Node's host vanishes**: another node takes over 5 to 6 seconds later, and writes wait for that too. In
  the middle of an append of many MiB it takes longer. An append whose answer was lost is sent again and
  stored once
- **Node's process stands still** for more than 5 seconds (`LAMPORT_LEADER_SESSION_TIMEOUT_MS`): the same.
  What it still tries to write once it goes on is refused
- **No node takes over** within 8 seconds (`LAMPORT_LEADER_WAIT_MS`): the write is refused with
  `NOT_FOUND` and `AXONIQ-2100`. One that was on its way to the failed node is answered with `UNAVAILABLE`
  and `AXONIQ-0001` instead, because it may be stored
- **Clients of the failed node** connect to another one. For up to 5 seconds a client that asks where to
  connect may still be sent to the node that failed

### Commands and queries in a cluster

A command or a query reaches its handlers whichever nodes they and the sender are connected to.
Every node picks the same handler for a routing key.

- **New handler**: known to the other nodes a moment after it subscribed
- **Handler leaves**: a command it was sent is answered with `AXONIQ-4001`, because it may have run.
  A command that still waited for its permit goes to another handler, on any node, or is answered
  with `AXONIQ-4000` if there is none
- **Handler's node dies, or the network to it is cut**: the commands and queries it had, and those sent to
  it before that was noticed, are answered with `AXONIQ-4001` within about 10 seconds. Send such a command
  again: if its events were stored, nothing runs twice
- **Once that is noticed**, new commands go to another handler, and new queries to another instance of the
  application, on a node that can be reached. `AXONIQ-4001` if there is none. Those meant for a host that
  vanished wait up to 2 seconds each first, until the other nodes forget its handlers after about 15. If
  the network is cut, they do so for as long as the cut lasts, and commands with the same routing key can
  reach different handlers meanwhile, depending on the node they are sent to
- **Handler's node stands still**, its host still there: commands and queries for its handlers are answered
  with `AXONIQ-4001` after up to 10 seconds each, until the other nodes forget those handlers after about 15
- **Handler goes silent**, its connection still open: taken for one that left, 10 to 15 seconds after it
  went silent. Any client that does not answer the node's HTTP/2 pings within 10 seconds is
  disconnected, so a pause that long, for garbage collection or in a debugger, ends its commands too
- **Subscription query**: goes on with the handlers there are, on any node, those that connect or
  come back later included. An initial result is asked of another instance if there is no way to the
  first one's node. Its sender is not told that a handler or its node is gone. Updates sent while the
  way between two nodes is broken, and up to 5 seconds after, are lost. If the sender's token has
  expired, handlers that connect to its own node are still told, and those on other nodes are not
- **Ports**: nodes reach each other at `LAMPORT_INTERNAL_HOST_NAME` and `LAMPORT_INTERNAL_GRPC_PORT`

### Time limit of a command

A command may take 5 minutes (`LAMPORT_COMMAND_TIMEOUT_MS`), counted from when the node its sender is
connected to receives it. Then the sender is answered with `AXONIQ-4002`:

- **Command still waiting for a permit**: taken back, its handler never gets it
- **Command already with its handler**: the handler goes on, and a success is still kept. The same
  command sent again gets that answer. While the handler is still at it, a copy sent to the same node
  waits, with a time limit of its own. One sent to another node is handled a second time, and only its
  events are stored once

Axon Server has the same limit, but still sends a command that waited to its handler afterwards.

### Time limit of a query

A query may take 5 minutes (`LAMPORT_QUERY_TIMEOUT_MS`), counted from when the node its sender is
connected to receives it:

- **Query without a response**: its sender is answered with `AXONIQ-5006`
- **Query with responses that isn't completed**: ends with `AXONIQ-5006` after them, unless its sender takes
  streamed responses. Then it goes on as long as it likes
- **Handler**: told that the query is over. It never gets a query that was still waiting for a permit
- **Subscription query**: no time limit for its updates. Its first result has one if the client gets it with a
  query of its own, as Axon Framework 5 does

Axon Server never ends a query whose sender takes streamed responses, even without any response. Axon
Framework 5 asks every query that way, so a handler of it that needs more than 5 minutes before its first
response needs a longer limit here.

### Commands sent twice

A command is named by its message identifier. Once a handler has answered it with success, Lamport
keeps the answer for 24 hours (`LAMPORT_COMMAND_RETENTION_MS`). The same command sent again in that
time gets the kept answer and is not handled again, so a sender that stopped waiting can send it
again and find its answer. A second copy that arrives at the same node while the first still runs
waits for the first one's answer.

An identifier belongs to one command. Once its success is kept, and on the node where it still runs, a
command with another name under it is refused with `AXONIQ-4005` and reaches no handler. Lamport compares
the names, not the payloads.

The events a handler appends while it handles a command belong to that command. The statement that
stores them records the command, so events and record are stored together or not at all:

- **Handler stops after its append**: the command sent again is answered with success, without a
  result, and is not handled again
- **A second append under the same command**: refused with `ALREADY_EXISTS`, nothing stored
- **One command, one append**: a handler that appends in several calls has only the first accepted

A command whose handler stored no events under it can run again if it is sent again before its answer is
recorded: to another node, or after the node its sender is connected to stopped or lost the connection to
the handler's node. While the database is away, a node keeps the answers it has and records them later.

Lamport learns which command an append belongs to in two ways:

- **Axon Framework 5**: nothing to configure. The framework gives every event the identifier of the
  message that caused it (metadata `causationId`), and Lamport takes it for the command when that
  command is being handled on the node
- **Any other client**: the append names its command in the request metadata `lamport-command-id`

A command that failed is not kept, and runs again when it is sent again. Axon Framework gives every
send a new identifier, so this covers a sender that repeats a message, not one that builds it anew.

Axon Server handles a command each time it is sent. Set the retention to `0` for that: nothing is
recorded then, by an answer or by an append, and no command is refused for its identifier.

### Queries

Lamport passes a query on to the applications that subscribed to its name, and their responses
back to the sender, as Axon Server's clients know it:

- **Who is asked**: one handler of each application. Its instances take turns for each query name.
  A query for one result (`NR_OF_RESULTS` of 1) is asked of one handler in all
- **Permits**: a query waits until its handler has a permit, and is not sent once its sender gave up
- **End of a query**: when every handler asked has completed it, or at the
  [time limit](#time-limit-of-a-query). A sender that leaves earlier has the query cancelled at its handlers
- **Errors**: kept back until the query ends, and dropped when a handler answers after them. Of
  several the latest is passed on. A handler that disconnects counts as one (`AXONIQ-4001`).
  At the time limit `AXONIQ-5006` takes their place
- **Nobody handles it**: one response with `AXONIQ-5000`
- **Streamed responses**: a handler is allowed 32 responses to a query, and more as the sender
  takes them
- **Subscription queries**: told to every handler, also to those that connect later. Each update
  costs the subscriber a permit, and without one the subscription ends with `CANCELLED`

Nothing about a query is stored. A sender can say how long it waits. Lamport tells the handler how much
of that time is left, and doesn't end the query when it is up: it ends one only at its own time limit.

## Limits

- **Upgrades**: none before the first beta
- **Commands**: passed from node to node in memory. Answers are kept in the database, which every
  node reads. A command that has no handler, or whose handler is lost, is not kept: its sender is told, and
  sends it again
- **Queries**: passed from node to node in memory
- **Event scheduling**: not supported
- **Contexts**: DCB only
- **Access**: open to anyone who can reach the ports, until you configure tokens and TLS
- **Clustering**: experimental
- **PostgreSQL**: tested on 18.7 only

## Performance

Not measured yet.

## Tests

[`tests/README.md`](tests/README.md) says what the tests cover and how to run
them. The Java connector's own tests are run against Lamport too, outside this repository. Of its
378 tests, 308 pass, 60 are skipped and 10 fail, because they need a context for aggregates, which
Lamport doesn't have ([`tests/README.md`](tests/README.md) says how a DCB context answers).

## Acknowledgements

Two open-source projects shaped how Lamport is built:

- [Temporal](https://github.com/temporalio/temporal): how a server on PostgreSQL is divided
  into components, its development server, and its security model.
- [ReadySet](https://github.com/readysettech/readyset): how a production Rust service is put
  together, and how to declare, record, and export metrics in Rust.

## Development

Lamport was co-authored by Claude, Anthropic's AI.

## License

Apache License 2.0; see `LICENSE`. `NOTICE` lists the material from others that the repository
includes. Lamport is an independent project, not affiliated with, sponsored by, or endorsed by
AxonIQ B.V.

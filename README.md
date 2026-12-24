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
> Commands reach handlers connected to the same node, which is a start and not yet tried with Axon
> Framework. Queries are planned. Until both are done your application handles them itself.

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
and queries through the server unless told otherwise, and Lamport doesn't handle them fully yet. Keep both
in your application by turning two defaults off:

```java
var server = new AxonServerConfiguration();
server.setServers("localhost:8124");

EventSourcingConfigurer.create()
    .componentRegistry(registry -> registry
        .registerComponent(AxonServerConfiguration.class, config -> server)
        .disableEnhancer("org.axonframework.messaging.commandhandling.distributed.DistributedCommandBusConfigurationEnhancer")
        .disableEnhancer("org.axonframework.messaging.queryhandling.distributed.DistributedQueryBusConfigurationEnhancer"));
```

Without the second, the first query fails with `UNIMPLEMENTED`.

### Commands sent twice

A command is named by its message identifier. Once a handler has answered it with success, Lamport
keeps the answer for 24 hours (`LAMPORT_COMMAND_RETENTION_MS`). The same command sent again in that
time gets the kept answer and is not handled again, so a sender that stopped waiting can send it
again and find its answer. A second copy that arrives while the first still runs waits for the
first one's answer.

The events a handler appends while it handles a command belong to that command. The statement that
stores them records the command, so events and record are stored together or not at all:

- **Handler stops after its append**: the command sent again is answered with success, without a
  result, and is not handled again
- **A second append under the same command**: refused with `ALREADY_EXISTS`, nothing stored
- **One command, one append**: a handler that appends in several calls has only the first accepted

Lamport learns which command an append belongs to in two ways:

- **Axon Framework 5**: nothing to configure. The framework gives every event the identifier of the
  message that caused it (metadata `causationId`), and Lamport takes it for the command when that
  command is being handled on the node
- **Any other client**: the append names its command in the request metadata `lamport-command-id`

A command that failed is not kept, and runs again when it is sent again. Axon Framework gives every
send a new identifier, so this covers a sender that repeats a message, not one that builds it anew.

Axon Server handles a command each time it is sent. Set the retention to `0` for that: nothing is
recorded then, by an answer or by an append.

## Limits

- **Upgrades**: none before the first beta
- **Commands**: one node only, where sender and handler are both connected. Answers are kept in
  the database, which every node reads
- **Queries**: not supported yet
- **Event scheduling**: not supported
- **Contexts**: DCB only
- **Access**: open to anyone who can reach the ports, until you configure tokens and TLS
- **Clustering**: experimental
- **PostgreSQL**: tested on 18.7 only

## Performance

Not measured yet. [`perf/README.md`](perf/README.md) says how to run the tests.

## Tests

[`tests/README.md`](tests/README.md) covers the Rust tests, and
[`tests/connector-acceptance/README.md`](tests/connector-acceptance/README.md) covers the Java
connector's own tests, which run against Lamport.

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

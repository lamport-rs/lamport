# lamport-tests

The integration tests of Lamport: everything a client can observe, tested through the gRPC
services and the HTTP endpoints of a running server.

```bash
cargo test -p lamport-tests            # needs Docker, for PostgreSQL
```

## The connector's scenarios

Four files stand for the event integration tests of the client connector, scenario for
scenario. Each test names the scenario it stands for in its documentation, as
``Connector scenario: `Class#method` ``, and `scenarios.rs` fails if a scenario has no test, has
two, or does not exist. Two more files hold 18 of the scenarios a second time, on a classic
context: see "On a classic context" below.

| File | Connector test class | Scenarios |
| --- | --- | ---: |
| `event_handling.rs` | `EventHandlingIntegrationTest` | 14 |
| `dcb_end_to_end.rs` | `DcbEndToEndTest` | 33 |
| `dcb_snapshot_channel.rs` | `DcbSnapshotChannelTest` | 15 |
| `event_transformation.rs` | `ETChannelTest` | 4 |

The connector drives a server through its client API. These tests make the calls the
connector makes, including its translation of tokens, so no Java is needed to run them. The
connector's own tests are run against Lamport's image too, outside this repository.

Lamport has only DCB contexts, so every scenario is held to what Axon Server does on
a DCB context. For most scenarios that is what the connector asserts. Where it is not, the
test's documentation says how and why:

- **Aggregate sequence numbers** (`testCancelAggregateStream`). An aggregate event is numbered
  by its global sequence, so the connector's numbering from 0 is refused after the first event.
- **Query columns** (the four `testQuery*` scenarios). A row's payload is in the column `data`,
  and a query over snapshots ends with the stored rows even when it is asked to stay live.
- **Token at an instant** (`testCreateTokenAt`). It is the last event at or before the instant.
- **Transformations** (all of `ETChannelTest`). A DCB context refuses them.
- **Scheduling** (two scenarios of `EventHandlingIntegrationTest` and the four the connector
  itself disables in `DcbEndToEndTest`). Lamport does not schedule events; the tests assert
  the refusal.

### Checking the scenarios against Axon Server

The scenarios run against Lamport started in the test process. To run them against a server
that is already running, name it:

```bash
LAMPORT_TEST_SERVER=http://localhost:8124,http://localhost:8024 \
  cargo test -p lamport-tests --test event_handling --test dcb_end_to_end \
  --test dcb_snapshot_channel --test event_transformation
```

The value is the gRPC URL and the HTTP URL. The tests then take turns on that server's
`default` context, purging it before each scenario as the connector's tests do. This is how
the expectations above were established: the same tests pass against Axon Server
with a DCB context. The scheduling tests do nothing in this mode.

### On a classic context

The connector runs `EventHandlingIntegrationTest` and `ETChannelTest` on a classic context, one
that stores aggregate events. Two files hold those 18 scenarios as Axon Server answers them
there, which is what the connector's own tests assert:

| File | Connector test class | Scenarios |
| --- | --- | ---: |
| `classic_event_handling.rs` | `EventHandlingIntegrationTest` | 14 |
| `classic_event_transformation.rs` | `ETChannelTest` | 4 |

Lamport has no classic context yet. Asked for one, it makes a DCB context, and 12 of the 18
fail. So every test in the two files is marked `#[ignore]` with what it waits for, and
`cargo test` skips it. They pass against Axon Server:

```bash
LAMPORT_TEST_SERVER=http://localhost:8124,http://localhost:8024 \
  cargo test -p lamport-tests --test classic_event_handling \
  --test classic_event_transformation -- --ignored
```

`Target::start_classic` gives a scenario its classic context. `support/connector.rs` reads a
stream of events with the permits the connector asks for. `scenarios.rs` holds the two files to
the rule of the four above: one test for each scenario of the two classes, and no other.

### On the Turso engine

`LAMPORT_TEST_ENGINE=turso` runs each fixture's server on the Turso engine of a development
server, in memory, with no container. The connector scenarios must pass there as on
PostgreSQL. So do the other tests of one server; a test that starts a second server, or
reaches into PostgreSQL itself (`Fixture::database_url`, `Fixture::in_database`,
`Fixture::require_postgres`), fails at once saying so, because a development server is one
node on its own database.

## Commands

`commands.rs` holds the command bus to what Axon Server answers, case by case, as recorded from it.
The tests pass against Axon Server 2026.2.0 too. Earlier versions lose the commands that wait for a
handler that leaves:

```bash
LAMPORT_TEST_SERVER=http://localhost:8124,http://localhost:8024 cargo test -p lamport-tests --test commands
```

The tests under "Commands that are remembered" and "Commands whose events are appended once" are
Lamport's own, and return at once against Axon Server, which handles a command each time it is
sent. Those under "Commands between nodes" start Lamport nodes of their own whatever server is
named, and return at once on Turso, which serves one node.

That a command's events are stored once is also shown with an Axon Framework 5 application in place
of a played client, outside this repository.

The connector's `CommandChannelIntegrationTest` is not rewritten here scenario for scenario: most
of it tests how the connector itself reconnects. It is run unchanged against Lamport's image, and
the tests here name the scenarios a server takes part in.

`durable_commands.rs` holds what Lamport does in a context that accepts commands, which Axon Server
has nothing like: it always starts Lamport nodes of its own. The tests of a node that died wait up to
25 seconds for the others to notice. Where a test needs what no client can bring about, it writes to
the database itself: a record made behind a node's back, a command that is a node's by its row only,
and claims that fail because a column has another name for six seconds.

What the test files of commands share, a handler and a sender as a test drives them, is in
`support/commands.rs`.

## Queries

`queries.rs` holds the query bus to what Axon Server answers, case by case, as recorded from it: who is asked, permits, responses and errors, the query's end, and
subscription queries. The tests pass against Axon Server too:

```bash
LAMPORT_TEST_SERVER=http://localhost:8124,http://localhost:8024 cargo test -p lamport-tests --test queries
```

The tests under "Queries between nodes" start Lamport nodes of their own whatever server is named,
and return at once on Turso, which serves one node.

Where the order of two messages decides the outcome (an error before or after another handler's
answer), a test waits between them, because Axon Server passes messages of two streams on in
either order.

The connector's `QueryChannelIntegrationTest`, `QueryChannelLegacyApiIntegrationTest`, and
`StreamingQueryIntegrationTest` are not rewritten here. They are run unchanged against Lamport's image.

## Everything else

The other files cover what Lamport does beyond those scenarios: the aggregate API in depth
(`aggregate_api.rs`), the tagged store (`tagged_store.rs`), persistent streams, clustering,
the leadership of contexts (`leaders.rs`), clients that go silent without closing their connection
(`silent_peers.rs`, with a `Proxy` that stalls), events read once for all streams of a node (`shared_reads.rs`), Lamport's own protocol (`native.rs`, `native_appends.rs`, `native_follow.rs`,
`native_backward.rs`, `native_subscriptions.rs`, `native_consume.rs`),
access control by shared tokens and by the roles in tokens of an identity provider, the audit log
included (`access.rs`, with `support/identity.rs`, which signs tokens and publishes its key), TLS and
mutual TLS on the listeners and between nodes (`tls.rs`, with the certificates of
`support/pki.rs`), metrics, the HTTP endpoints, the API behind the web UI and its sign-in with an identity provider
(`ui.rs`, against a fake provider), and event processor
administration (`processors.rs`).

`processors.rs` plays applications over the platform channel: a scripted client reports
event processors and answers the server's instructions as the test tells it to. The
connector has tests for this too (its control channel and admin channel tests); they are
not among the scenarios above, and the instructions and statuses `processors.rs` asserts
were checked against Axon Server. So was which of an instance's equal segments a split or a merge
picks, over gRPC and over Axon Server's HTTP paths alike. Which instance goes first when several
have equal ones, which segments the `threadNumber` strategy moves, and the wording of error
messages are Lamport's own, and are not checked against it. The fixture's servers wait two
seconds for an instruction to be answered and rebalance one second after a change, so that
no test waits the ten and fifteen seconds a server waits by default.

`leaders.rs` has two parts. The first runs one to three servers and watches them as a client
and an operator do: one leader per context, different leaders for different contexts, one
leader and one term for the contexts that share a replication group,
events, snapshots, and tags sent on by the node that does not lead, and what happens when a
leader stops, dies (`Fixture::crash`), loses its database session (the test ends it with
`pg_terminate_backend`), cannot reach it (a `Proxy` that stalls), steps down, or has its
term ended behind its back. It also cuts the connection between two nodes under load (a
`Proxy` between them) to show that appends are sent again and written once, and lets three
nodes even out who leads what. The second part uses the storage layer directly, on a
database without servers (`Fixture::without_servers`), because that is where a change of
leader can be placed exactly: writes of a term that has ended, appends made again under
their identifier, and which locks are free.

Two of these tests reach past the servers into the machinery around them. One takes the
database container off its network (`Fixture::isolate_database`), so that what the database
sends vanishes, to show that the database itself ends the session of a node that vanished;
it connects to the container's own address (`Fixture::direct_database_url`), because the
container runtime closes connections through a mapped port politely. The others play a
client that calls the leader itself while the leader dies or stops, or whose answer is lost
(a `Proxy` that mutes), and repeats its calls under the names it gave its appends.

Axon Server has no leaders in the edition these tests can run against, so none of
this is checked against it. The fixture's servers stand for election every 250 milliseconds
instead of every second, and keep what they lead instead of evening it out, so that a test
decides who leads what; `Fixture::add_server_with` starts one that does otherwise.

`support/lib.rs` is the fixture. `Fixture` is PostgreSQL in a container with one or more
servers in the test process; `Target` is what the connector scenarios run against;
`subscribe` reads a server stream in the background, which a test needs because a stream of
events sends nothing, not even response headers, before its first event.

The tests that run the `lamport` binary live elsewhere, in `crates/lamport-server/tests`
(`process.rs`, `telemetry.rs`): Cargo only hands it to the tests of the crate that builds it.

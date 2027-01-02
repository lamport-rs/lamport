# Testing

## Types of tests

| Type | Scope | Requirements |
| --- | --- | --- |
| Unit tests, in each crate | Logic without I/O: routing, division of segments, limits, settings | None |
| Store tests | The contract of the store, on each engine | Docker, for PostgreSQL |
| End-to-end tests, in `lamport-e2e-tests` | All behavior visible to clients, over gRPC and HTTP | Docker, for PostgreSQL and Keycloak. Tests on a development server need none, except the `keycloak_` tests |

Tests of one crate through its public API are in the `tests` folder of that crate. Tests that need a running server are
in `lamport-e2e-tests`.

`cargo test --workspace` runs all tests. The tests start and remove their own containers. To run the tests
that need no Docker:

```bash
cargo test --workspace -- --skip postgres --skip keycloak --skip a_collector_receives
cargo test -p lamport-persistence --lib
```

The second command runs the unit tests of the PostgreSQL engine, which the first one skips because of their names.

CI runs the tests with [cargo-nextest](https://nexte.st), which starts a process for each test:

```bash
cargo nextest run --workspace
```

## Best practices

### Separate logic from I/O

Write decision logic as functions that take and return values, and keep I/O in the calling code. Segment assignment
follows this pattern and is tested without a database.

### Control the clock

Measure time with `tokio::time`. A test with `#[tokio::test(start_paused = true)]` pauses this clock and moves it
forward, so it tests a timeout of minutes without waiting. Clippy rejects `Instant::now` and `SystemTime::now` of the
standard library, because tests can't control them. End-to-end tests use a real connection, so their clock isn't paused.

### Test both engines

Write each store test once and run it on PostgreSQL and Turso, with the macro `on_every_engine!` in
`lamport-persistence/tests/store`. Do the same for an end-to-end test that stores or reads events, with the macro
`on_both_databases!` in `lamport-e2e-tests/tests/support`. Start the name of a test of engine-specific behavior with
`postgres_` or `turso_`.

### Publish containers on fixed ports

Start PostgreSQL with `Postgres` and an OpenTelemetry collector with `Collector`, both from `lamport-testing`. Take the
host port of any other container from `free_port` in the same crate. Docker can assign a port that another program uses
on 127.0.0.1, and the test then connects to that program.

### Get tokens from a real identity provider

Start `Keycloak` from `lamport-testing`, which creates a client for each `Application` and returns its tokens. It starts
in about 13 seconds and uses 740 MB of memory, so combine cases in a test. Start the name of the test with `keycloak_`.
The unit tests of `lamport-security` sign their own tokens, also those that Keycloak never issues.

### Issue certificates in the test

Create an `Authority` from `lamport-testing`, which issues certificates for servers and clients, also expired ones.
Write them to a `Folder`, which is removed at the end of the test. For a server and clients with TLS, use the module
`tls` in `lamport-e2e-tests/tests/support`.

### Keep tests independent of their process

`cargo test` runs the tests of one file in one process, and cargo-nextest runs each test in its own. A `static` counter
therefore doesn't make a file name unique. Add the process ID to the name.

### Control which node leads

Leader balancing is disabled in tests unless the test covers balancing, so the test determines which node leads a
context.

### Start the server in the test process

`Node` in `lamport-e2e-tests/tests/support` starts a server on a free port, with settings that the test can change, and
creates the context `default`. Before the start, it creates the schema in PostgreSQL, because a server only checks it.
`Node::without_contexts` creates no context. `Node::client` names `default` in its calls.
Wrap any other connection in `in_default`. Only the tests of the command line, in `lamport-server/tests`, start the
`lamport` binary.

### Failure scenarios

Cluster tests start several nodes in the test process. Cover these failures:

- A node that shuts down, crashes or stalls
- A connection between two nodes that is lost, before and after a call was sent
- A database that restarts, stops responding or refuses connections
- A client that disconnects, becomes unreachable without closing its connection, or stops reading

To cut off one node from its database, connect it through `Relay` from `lamport-testing`.

### Don't retry failed tests

Many tests verify timing. An intermittent failure can indicate a real defect.

## Related reading

- [Persistence](../architecture/persistence.md#engines)
- [Clustering](../architecture/clustering.md)

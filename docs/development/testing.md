# Testing

## Types of tests

| Type | Scope | Requirements |
| --- | --- | --- |
| Unit tests, in each crate | Logic without I/O: routing, claims, limits, settings | None |
| Store tests | The contract of the store, on each engine | Docker, for PostgreSQL |
| End-to-end tests, in `lamport-e2e-tests` | All behavior visible to clients, over gRPC and HTTP | Docker, for PostgreSQL. None for commands and queries |

Tests of one crate through its public API are in the `tests` folder of that crate. Tests that need a running server are
in `lamport-e2e-tests`.

`cargo test --workspace` runs all tests. The tests start and remove their own PostgreSQL containers.

## Best practices

### Separate logic from I/O

Write decision logic as functions that take and return values, and keep I/O in the calling code. Segment assignment and
the evaluation of failed health checks follow this pattern and are tested without a database.

### Control the clock

Measure time with `tokio::time`. A test with `#[tokio::test(start_paused = true)]` pauses this clock and moves it
forward, so it tests a timeout of minutes without waiting. Clippy rejects `Instant::now` and `SystemTime::now` of the
standard library, because tests can't control them. End-to-end tests use a real connection, so their clock isn't paused.

### Test both engines

Write each store test once and run it on PostgreSQL and Turso. Name the engine in tests of engine-specific behavior.

### Control which node leads

Leader balancing is disabled in tests unless the test covers balancing, so the test determines which node leads a
context.

### Start the server in the test process

`Node` in `lamport-e2e-tests/tests/support` starts a server on a free port, with settings that the test can change. Only
the tests of the command line, in `lamport-server/tests`, start the `lamport` binary.

### Failure scenarios

Cluster tests start several nodes in the test process. Cover these failures:

- A node that shuts down, crashes or stalls
- A connection between two nodes that is lost, before and after a call was sent
- A database that restarts, stops responding or refuses connections
- A client that disconnects, becomes unreachable without closing its connection, or stops reading

### Don't retry failed tests

Many tests verify timing. An intermittent failure can indicate a real defect.

## Related reading

- [Persistence](../architecture/persistence.md#engines)
- [Clustering](../architecture/clustering.md)

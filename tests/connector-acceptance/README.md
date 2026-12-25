# The connector's acceptance tests

The tests of the Java connector for Axon Server (`AxonIQ/axonserver-connector-java`), all of
them and unmodified, run against one server image: Lamport's, or Axon Server's own to compare.

```bash
tests/connector-acceptance/server/build.sh                        # builds lamport:connector-test
tests/connector-acceptance/run.sh                                 # Lamport
tests/connector-acceptance/run.sh axoniq/axonserver:2026.1.6      # Axon Server, one node
CONNECTOR_TESTS=DcbEndToEndTest tests/connector-acceptance/run.sh # one test class, or several with commas
```

A run takes about ten minutes. It needs Docker, a JDK, and Maven on the host. The connector's own
fixture starts the image with Testcontainers, waits on `/actuator/health` on port 8024, initializes
the `default` context over HTTP, and reaches gRPC on port 8124 through a Toxiproxy container. One
test expects that nothing answers on port 8124 of the host itself, so stop an Axon Server running
there first.

The connector is the submodule `axonserver-connector-java`, pinned to its `2026.1.0` release.
The repository records only which commit to use; the code stays AxonIQ's. That release is
under the Apache License 2.0; later releases of the connector are under the Axoniq Terms of
Service, so check the licence before moving the submodule past `2026.1.0`. Clone with `--recursive`, or run `git submodule update --init`; `run.sh` does that
itself when the submodule is missing. Maven builds in the submodule's `target/`, which
`.gitmodules` tells git to ignore. To test another release, check out its tag in the submodule
and stage the submodule. Reports (Surefire's XML and text, and the console log) go to
`target/connector-acceptance/results/<image>/`.

Both servers run as a single node. Lamport's multi-node behavior is covered by its own Rust
tests (`tests/cluster.rs`, `tests/leaders.rs`, and others), not by this suite.

Lamport's image (`server/`) runs PostgreSQL and Lamport in one container, because the
fixture starts exactly one. Its entrypoint maps the fixture's `AXONIQ_AXONSERVER_*` settings
onto Lamport's own. The fixture pulls an image older than a day again, so rebuild Lamport's
image if it is older than that.

Lamport reports its own version at `/actuator/info`. The connector runs its two scheduled
event tests only against servers that report an Axon Server version. Lamport does not
schedule events, so those two tests are skipped against it.

## Results

Connector 2026.1.0, each server as one node, on 2026-12-25; Lamport with PostgreSQL 18.7. Of 378
tests, Axon Server passes 320 and skips 58. Lamport passes 304, skips 60, and fails the 14 explained
below. A failure not listed here is a regression.

| Test class | Axon Server 2026.1.6 | Lamport |
| --- | --- | --- |
| `DcbEndToEndTest` | 29 passed, 4 skipped | 29 passed, 4 skipped |
| `DcbSnapshotChannelTest` | 15 skipped | 15 skipped |
| `EventHandlingIntegrationTest` | 14 passed | 6 passed, 6 failed, 2 skipped |
| `ETChannelTest` | 4 passed | 4 failed |
| `CommandChannelIntegrationTest` | 9 passed | 9 passed |
| `QueryChannelIntegrationTest` | 41 passed | 41 passed |
| `QueryChannelLegacyApiIntegrationTest` | 40 passed | 40 passed |
| `StreamingQueryIntegrationTest` | 7 passed | 7 passed |
| `ControlChannelIntegrationTest` | 9 passed | 5 passed, 4 failed |
| `AxonServerManagedChannelIntegrationTest` | 45 passed | 45 passed |
| `AdminChannelIntegrationTest` | 39 skipped | 39 skipped |
| The other 20 classes | 122 passed | 122 passed |

The connector runs `EventHandlingIntegrationTest` and `ETChannelTest` on a classic context. 
Lamport has DCB contexts only, so it answers them the way Axon Server answers on a DCB context:

- **Transformations** (all of `ETChannelTest`): a DCB context refuses them.
- **Aggregate sequence numbers** (`testCancelAggregateStream`): an aggregate event is numbered
  by its global sequence, so the connector's numbering from 0 is refused after the first event.
- **Query columns** (the four `testQuery*`): a row's payload is in the column `data`.
- **Token at an instant** (`testCreateTokenAt`): the last event at or before the instant.
- **Scheduling** (two scenarios): skipped, because Lamport does not schedule events.

`ControlChannelIntegrationTest` has four tests that read or instruct event processors through
Axon Server's REST paths, `/v1/components/{component}/processors...`. Lamport does not serve Axon
Server's REST API, so they fail: `testEventProcessorInformationUpdated`, and the three whose names end
in `IsPickedUpByHandler` or `ArePickedUpByHandler`.

The connector itself disables `AdminChannelIntegrationTest`.

`DcbSnapshotChannelTest` checks the classic snapshot channel before it starts, and skips every
test on both servers. Lamport's Rust tests cover its scenarios (`tests/dcb_snapshot_channel.rs`).

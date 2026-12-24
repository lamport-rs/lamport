# Performance testing

A load generator, a monitoring stack around the server under test, and recorded baselines.

```
perf/
  compose.yaml          the stack: Prometheus, Grafana
  compose.<target>.yaml the server under test, added to the stack
  compose.shared.yaml   one budget for Lamport and PostgreSQL together, laid over its file
  run.sh                runs a profile several times, each on a target started anew
  micro.sh              the same for a machine with Docker Desktop; micro.py sets its runs side by side
  stalls.py             lays a run's slow seconds over its database's checkpoints
  targets/              one file per server that can be tested
  profiles/             what to run: baseline.toml, smoke.toml, single concerns of the
                        baseline (tagged-append.toml, live-stream.toml), and dcb-micro.toml:
                        the tagged read and the conditional append at fixed lengths of history
  prometheus/           scrape configuration
  database-exporter/    what the database exporter asks PostgreSQL beyond its own metrics
  grafana/              provisioned data source and dashboard
  baselines/            recorded results, JSON and Markdown
  reports/              what the results mean: one report per baseline
  loadtest/             the load generator (the `lamport-loadtest` crate)
```

## Latest results

None yet.

## Running a baseline

```bash
cargo build --release -p lamport-loadtest
docker build -f docker/Dockerfile --target server -t lamport:server .   # for the lamport target
perf/run.sh axonserver           # three runs of the baseline profile
perf/run.sh lamport baseline 5   # target, profile, number of runs
```

`run.sh` does for every run what makes it worth comparing:

1. It removes the target with everything it stored and starts it anew before every
   scenario (the load generator's `--before-scenario`), so no scenario inherits the data,
   the caches, the warmed-up code, or the clean-up work of the one before. Deleting the
   millions of events a scenario leaves costs a database far more than it costs
   Axon Server's files, and that work would otherwise land in the next scenario's
   measurement.
2. It waits until the machine is quiet (one-minute load average of at most
   `PERF_QUIET_LOAD`, by default 1.0) and gives up if it stays busy.
3. It runs the load generator on cores of its own and tells it what to record about the
   target: image and image id, the cores it is pinned to, its limits.
4. After the last run it removes the target and writes
   `perf/baselines/<target>-<profile>-summary-<timestamp>.md`: the median of every figure
   over the runs and how far the runs lie apart.

Each run writes `perf/baselines/<target>-<profile>-<timestamp>.json` and `.md`. Watch a run
on Grafana at <http://localhost:3000> (dashboard "Event store load test").

### Campaigns: unattended, and resumed when cut short

`perf/campaign.sh` measures one commit with a profile over several runs without anyone
watching, and picks up where it stopped when it is cut short:

```bash
perf/campaign.sh start before main 3          # name, git ref, runs[, profile]
perf/campaign.sh status before
journalctl -u lamport-perf-before -f
```

It checks the commit out in a worktree of its own (under `~/lamport-campaigns/`) and builds
the server image and the load generator from there, so the repository may change while it
runs. Every scenario of every run is a run of `run.sh` of its own, and its report is kept in
`perf/baselines/campaigns/<name>/` as soon as it is written. `start` runs it as a transient
systemd service that restarts it if it fails; started again with the same name after a
crash or a reboot, it runs only what is missing. A scenario that fails is tried again, four
times by default, and then left out so that the others still run; `status` names it. At the
end the reports of each run are put together and summarized in
`perf/baselines/lamport-<profile>-summary-<name>.md`. Campaigns run one at a time: one
started while another runs waits for it. They run Lamport with
`PERF_LAMPORT_DURABILITY=deferred` unless told otherwise, as it is compared with
Axon Server.

A run of the baseline profile takes about half an hour. Run `perf/run.sh <target> smoke 1`
first after any change to the stack; it takes a few minutes and its numbers mean nothing.

Only one target can be up at a time, because both use port 8124 for gRPC (HTTP is on 8024 for Axon Server, 9024 for Lamport). To look at a
target by hand, bring the stack up with its file and run the load generator yourself:

```bash
docker compose -f perf/compose.yaml -f perf/compose.lamport.yaml up -d
taskset --cpu-list 4-7 ./target/release/lamport-loadtest --target perf/targets/lamport.toml \
  --profile perf/profiles/baseline.toml --prometheus http://localhost:9090
```

Take a stack down with the same `-f` files it was brought up with, adding `-v` to remove
its data. For Lamport, the server and PostgreSQL run in separate containers, each with its
own limits, and a PostgreSQL exporter feeds the database's own metrics to Prometheus.

### Who runs on which cores

| Cores | Who | Set by |
| --- | --- | --- |
| 0-3 | The target: Axon Server, or Lamport on 0-1 and its database on 2-3 | `PERF_TARGET_CPUSET`, `PERF_DATABASE_CPUSET` |
| 4-7 | The load generator, on four threads | `PERF_LOADTEST_CPUSET` |
| 8-9 | Prometheus, Grafana, the database exporter | `PERF_MONITOR_CPUSET` |

So the machine needs ten cores, and on one whose cores come in pairs of hardware threads
the sets must be changed so that no pair is split between two of them (`lscpu -e` shows the
pairs). Pinning keeps the stack's own parts off each other; it does not keep other
processes of the machine off those cores, which is what the wait for a quiet machine is for.

## What is measured

Each scenario runs in a DCB context that is deleted and created anew, warms up, and is then
measured for a fixed time. Only the measured window reaches the report. Lamport has only DCB
contexts, so every target is measured on one; the scenarios about aggregates go through
the aggregate API, where an aggregate's event is numbered by its global sequence.

| Workload | What it does | Operations reported |
| --- | --- | --- |
| `append` | Writers append batches of events, to no aggregate or to aggregates of their own | `append` |
| `event-sourcing` | Writers load an aggregate by replaying its events, then append its next event | `load`, `append`, `cycle` |
| `catch-up` | Subscribers read a pre-loaded store from first event to last, over and over | `read-1000` (per thousand events), `full-pass` |
| `live-stream` | Writers append at a fixed rate while subscribers tail the stream | `append`, `deliver` (append to arrival) |
| `tagged-append` | Writers read an entity's tagged events, then append on the condition that none was added. `history` gives every entity that many events first; `steps` runs the read alone (`source`) or the append alone (`append`) | `source`, `append`, `cycle` |

For every operation the report gives throughput (operations and units of work per second;
a unit is an event), exact latency percentiles from an HDR histogram, and errors by code.

### Closed loop and open loop

A scenario without a `rate` is closed-loop: each worker starts its next operation when the
previous one ends. That finds the maximum throughput at that concurrency, and its latency
is the service time under saturation.

Runs made before 20 December 2026 waited a millisecond or more before every operation of a
closed loop, started those of an open loop that much late, and counted the wait as the
target's. Don't compare later runs with them: their latencies are too high, and their
closed-loop throughput too low, most of all where operations are short and writers few.

A scenario with a `rate` is open-loop: operations are due at evenly spaced instants
whatever the earlier ones did, and latency is measured from when an operation was due.
If the target stalls, the operations queued behind the stall are charged for their wait.
This is the latency a client would see at that load, and it is the number to compare
across targets. A closed-loop test hides stalls, because a stalled worker simply sends
less (coordinated omission).

## Reading and comparing results

- `python3 -I perf/compare.py <baseline-summary> <candidate-summary>` sets two summaries
  side by side the way this section says to read them: throughput on closed-loop scenarios,
  p99 on open-loop ones, and a throughput difference within the spread marked as noise.
- Read the summary, not one run. A difference between two targets, or between two
  commits, that is smaller than the spread of their runs is not a finding.
- Compare runs only from the same machine, the same cores and limits, and the same
  profile. Every report records them, with the machine, the kernel, the Docker engine, the
  image id of the target, and the commit of this harness.
- The load generator runs its load on four threads whatever the machine has
  (`WORKER_THREADS` in `loadtest/src/main.rs`), so its own capacity does not change with
  the machine. Every scenario reports the cores it used ("load generator CPU"). Where that
  comes close to four, the load generator set the pace, and the figure is a lower bound on
  what the target can do, not a measurement of it.
- Throughput is compared on the closed-loop scenarios and latency on the open-loop ones
  (those with a `rate`), for the reason given above.
- "Target CPU" in a summary gives the cores each container of the target used, as the kernel
  counts them, read at the start and the end of the measured window. It is counted the same
  way for every target. Where it comes close to the container's limit, its CPU set the pace.
- The other columns of "Resource use while measuring" come from Prometheus queries in the
  target file (`[resources]`), evaluated over each scenario's measured window. Add queries
  there for what a target publishes. A query labelled `Group / name` is shown in a table of its
  group, in a report and, as the median over the runs, in a summary.
- "Database while measuring" is such a table: what PostgreSQL wrote and how it kept up.

  | Column | Meaning |
  | --- | --- |
  | log (bytes per event) | Write-ahead log generated for each event the scenario appended |
  | log (MiB per s) | Write-ahead log generated |
  | full-page images (per 1000 events) | Whole pages copied into the log: the first change to a page after a checkpoint |
  | log syncs (per s) | Times the log was forced to disk |
  | checkpoints by time | Checkpoints that were due (every 5 minutes by default) |
  | checkpoints by log size or command | Checkpoints forced by `max_wal_size`, or asked for |
  | checkpoint writing and syncing (s) | Time checkpoints spent on files; counted when a checkpoint ends |
  | cache hits (% of blocks) | Blocks found in PostgreSQL's cache, of those it needed |
  | context row updates in place (%) | Updates of `contexts` that needed no new index entry (HOT) |
  | dead context rows (max) | Old versions of context rows not yet removed |

  A scenario that appends nothing has no figure per event.
- Beside each report is a directory of its name with two files per scenario:
  `<scenario>.timeline.csv`, what every operation did in every second (done, units, the slowest,
  errors; second 0 is where measuring starts, and an operation counts in the second it ended), and
  `<scenario>.database.log`, the log of the database, which names every checkpoint.
  `python3 -I perf/stalls.py <directory>` lists the checkpoints and every second with an
  operation slower than 100 ms (`--over` for another limit), with the checkpoint that ran
  meanwhile.

### What these results are and are not

Say these with the numbers wherever they are shown:

- **One machine.** The load generator and the target share it, on separate cores. That
  takes the network out and leaves memory bandwidth, caches, and the disk shared. For a
  capacity figure, run the target on hardware of its own and point `grpc` and `http` in
  the target file at it.
- **Default settings, on both sides.** Axon Server runs in development mode with
  its defaults. PostgreSQL runs with the settings the default parameter group of Amazon
  RDS gives an instance of its memory (`perf/compose.lamport.yaml`), which is what Lamport
  is meant to run on; nothing is tuned beyond that.
- **When an append is confirmed.** Axon Server confirms an append before its
  data is forced to disk, which it does on a schedule (once a second by default). Lamport
  confirms an append once its commit is on disk, unless `LAMPORT_APPEND_DURABILITY` is
  `deferred`; then it confirms once the commit is in PostgreSQL's write-ahead log, which
  PostgreSQL writes to disk within a fraction of a second. Choose with
  `PERF_LAMPORT_DURABILITY`; a report lists it among its stack settings.
- **Memory for event bodies.** Lamport keeps the bodies of events it read, 256 MiB by
  default, and a tagged read made before asks PostgreSQL only which events match. A scenario
  that reads few entities over and over shows this at its best. Set
  `PERF_LAMPORT_EVENT_CACHE_MB` (0 for none); a report lists it among its stack
  settings.
- **Equal cores, divided differently.** Axon Server has four cores and 4 GB.
  Lamport and its database have two cores and 2 GB each, because the database is part of
  what Lamport needs. Neither can lend the other what it leaves idle. With
  `PERF_COMPOSE_EXTRA=perf/compose.shared.yaml` and `PERF_TARGET_SLICE` naming a systemd slice
  that holds 4 CPUs and 4 GB, the two share one budget instead, as Axon Server's container has
  it; a report then gives the slice's limits and its CPU as `shared`.
- **One node.** Neither target replicates anything. An Axon Server cluster
  agrees on every write between its nodes; this measures none of that.
- **Short scenarios on empty stores.** A minute on a store that starts empty says little
  about a store of a year's events.
- **A virtual machine has neighbours.** On a cloud instance the spread between runs
  includes what other tenants did. Results to be published belong on dedicated hardware.
- **Axon Server's terms.** They do not allow publishing its benchmark results without
  AxonIQ's written consent. Keep the `axonserver` target's reports to yourself.

## Disk space

A run writes a lot: tens of gigabytes pass through the target's storage over a baseline.
Two things keep that from accumulating on the host.

- Remove the target's data between runs by taking the stack down with its volumes:

  ```bash
  docker compose -f perf/compose.yaml -f perf/compose.lamport.yaml down -v
  ```

  This also removes Prometheus's history; leave out `-v` and remove only the
  `perf_database-data` volume to keep it.

- On Docker Desktop, the virtual disk grows as containers write and does not shrink when
  data inside it is deleted. Hand the unused space back to the host after a run; this
  deletes nothing:

  ```bash
  docker run --rm --privileged --pid=host postgres:18.7 nsenter -t 1 -m -u -i -n fstrim -av
  ```

## Testing a cluster

A target file lists gRPC endpoints; the load generator spreads its connections over them.
To test a cluster, start its nodes, list every node under `grpc`, add each node to
`prometheus/prometheus.yml`, and run the same profile. Nothing in the load generator is
specific to one node.

## Metrics the load generator serves

On port 9464 (`--metrics-port`), all labelled by `scenario` and `operation`:

| Metric | Meaning |
| --- | --- |
| `loadtest_operations_total{outcome}` | Operations by outcome: `ok` or an error code |
| `loadtest_units_total` | Units of work done by successful operations |
| `loadtest_operation_duration_seconds` | Latency histogram of successful operations |

These cover the whole run including warm-up; the report covers only the measured window.

## Keeping results long term

Prometheus keeps 30 days locally. To keep results across machines or for longer, add a
`remote_write` block to `prometheus/prometheus.yml` pointing at long-term storage such as
Mimir and point Grafana's data source at it. A single-node benchmark does not need Mimir's
multi-tenant, horizontally scaled storage, so the stack does not run it.

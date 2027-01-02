# Observability

Lamport exports metrics and traces, and writes logs to the standard error stream. The `lamport-telemetry` crate
configures the exporters.

| Signal | Prometheus | OpenTelemetry (OTLP over gRPC) |
| --- | --- | --- |
| Metrics | `GET /metrics` on port 19782 (`LAMPORT_METRICS_PORT`), on by default | Optional, off by default |
| Traces | Not available | Optional, off by default |

Logs have colors in a terminal, unless `NO_COLOR` is set.

`telemetry.prometheus: false` (`LAMPORT_PROMETHEUS`) turns the metrics for Prometheus off: `/metrics` returns 404, and
the node doesn't collect them. `/metrics` has [neither TLS nor authentication](./security.md): every client that can
reach the port can read the metrics. The [connection limits](./health.md) of the health checks also apply.

## Metrics

All durations are histograms in seconds, with buckets from 0.1 ms to 1 hour. A metric or a series is absent until it has
its first value. A restart of the node resets the counters.

### Calls

| Metric | Type | Labels | Value |
| --- | --- | --- | --- |
| `lamport_calls_total` | Counter | `service`, `method`, `status` | Ended gRPC calls |
| `lamport_call_duration_seconds` | Histogram | `service`, `method` | Time from the start of a call to the end of its response |

- **Status**: name of the gRPC status code at the end of the call, such as `OK` or `UNAVAILABLE`. `CANCELLED` if the
  call ends without a status, for example because the client left.
- **Expected outcomes**: [counted as `OK`](./protocol.md#expected-outcomes-in-the-response), such as a condition that
  doesn't hold.
- **Streams**: counted when they end. The duration of `Handle`, `Consume`, `Follow` and `Watch` is the time that the
  call stays open.
- **Unknown methods**: counted together, with `unknown` as service and method.

### Database

| Metric | Type | Labels | Value |
| --- | --- | --- | --- |
| `lamport_database_reachable` | Gauge | None | 1 while the node is subscribed to changes of the database, 0 after its [loss](./clustering.md#loss-of-the-database) |
| `lamport_database_connections_in_use` | Gauge | `pool` | Connections to PostgreSQL that an operation uses |
| `lamport_database_connection_wait_seconds` | Histogram | `pool` | Wait for a connection to PostgreSQL, also if it ends without one |
| `lamport_database_operation_duration_seconds` | Histogram | `operation` | Duration of an operation, including the wait for a connection |

- **Pools**: `main` and `appends`, two of the [connection pools](./persistence.md#connections-to-postgresql).
- **Reads**: `read_cached` is a page of a `Read` call. `read` is a page that the node reads for other work, such as an
  event stream or a consumer.
- **Appends**: `append` is a transaction, which can contain the [appends of several calls](./event-store.md#append).
- **Other operations**: named after the work, such as `store_snapshot`, `confirm` or `contexts`.

### Server

| Metric | Type | Labels | Value |
| --- | --- | --- | --- |
| `lamport_client_connections` | Gauge | None | Open connections of gRPC clients |
| `lamport_cache_bytes` | Gauge | `cache` | Size of the events in memory |
| `lamport_cache_reads_total` | Counter | `cache`, `result` | Pages of events that the node looked up in a cache. `hit` if the cache served the page, at least in part, otherwise `miss` |
| `lamport_process_cpu_seconds_total` | Counter | None | CPU time, in whole seconds |
| `lamport_process_resident_memory_bytes` | Gauge | None | Resident memory |
| `lamport_process_start_time_seconds` | Gauge | None | Start of the process, as a Unix timestamp |
| `lamport_process_open_fds` | Gauge | None | Open file descriptors, including connections |
| `lamport_process_max_fds` | Gauge | None | Maximum number of open file descriptors |

- **Caches**: `new_events` for event streams and consumers, `reads` for repeated reads. A hit in `reads` still
  [queries the database](./reading-events.md#memory) for later events. The first page of an event stream always comes
  from the database, and is not counted.
- **Update**: the size of the caches and the metrics of the process are updated every 5 seconds.

### Command and query duration

The handler's node measures the duration of a command or query in two parts: queue time and handling time. The sum is
less than the total duration. The remainder is internal processing in the server, which has no metric. Handling time
includes network latency and queuing in the application, so it overstates the execution time of the handler.

## Design decisions

### No client-defined label values

- **Reason**: a counter is kept until the node stops. If clients could define label values, they could create an
  unlimited number of series.
- **Cost**: labels contain only values known to the node, such as existing contexts. All other values share one series.

### Histograms instead of quantiles

- **Reason**: quantiles from several nodes can't be aggregated, but histogram buckets can.
- **Cost**: the accuracy of quantiles depends on the buckets.

### No metrics for the database itself

- **Reason**: database size, write-ahead log and replication belong to database monitoring.
- **Cost**: operators need a second source of metrics.

## Related reading

- [Health](./health.md)
- [Commands](./commands.md) and [Queries](./queries.md)

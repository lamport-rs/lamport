# Observability

Each node exports metrics, traces and logs. The `lamport-telemetry` crate configures the exporters.

| Signal | Prometheus | OpenTelemetry (OTLP) |
| --- | --- | --- |
| Metrics | `GET /metrics` on port 19782 (`LAMPORT_METRICS_PORT`), always enabled | Optional |
| Traces | Not available | Optional |
| Logs | Not available | Optional |

OTLP export is enabled if `OTEL_EXPORTER_OTLP_ENDPOINT` or the endpoint variable of a single signal, such as
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, is set. Any of these variables enables the export of all three signals.
`OTEL_SDK_DISABLED=true` disables the export. The other standard `OTEL_*` variables configure it. Logs are also
written to the console, on the standard error stream. They have colors in a terminal, unless `NO_COLOR` is set.

## Metrics

- **Names**: all metrics have the prefix `lamport_` and the label `node`.
- **Collection**: the store and the buses don't depend on a metrics library and
  pass their values to the node.
- **Durations**: histograms in seconds, with buckets from 0.1 ms to 1 hour.
- **Gauges read at scrape time**: values such as the size of a pool. Omitted if no value is available.

### Command and query duration

The handler's node measures the duration of a command or query in two parts: queue time and handling time. The sum is
less than the total duration. The remainder is internal processing in the server, which has no metric. Handling time
includes network latency and queuing in the application, so it overstates the execution time of the handler.

## Design decisions

### No client-defined label values

- **Reason**: a counter is kept until the node stops. If clients could define label values, they could create an
  unlimited number of series.
- **Cost**: labels contain only values known to the node, such as existing contexts. All other values share one series.
  Gauges are an exception: they include the context name sent by a client until the series expires.

### Histograms instead of quantiles

- **Reason**: quantiles from several nodes can't be aggregated, but histogram buckets can.
- **Cost**: the accuracy of quantiles depends on the buckets.

### No metrics for the database itself

- **Reason**: database size, write-ahead log and replication belong to database monitoring.
- **Cost**: operators need a second source of metrics.

## Related reading

- [Health](./health.md)
- [Commands](./commands.md) and [Queries](./queries.md)

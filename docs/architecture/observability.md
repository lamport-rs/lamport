# Observability

Lamport exports metrics and traces, and writes logs to the standard error stream. The `lamport-telemetry` crate
configures the exporters and the log.

| Signal | Prometheus | OpenTelemetry (OTLP over gRPC) |
| --- | --- | --- |
| Metrics | `GET /metrics` on port 19782 (`LAMPORT_METRICS_PORT`), on by default | Optional, off by default |
| Traces | Not available | Optional, off by default |

`telemetry.prometheus: false` (`LAMPORT_PROMETHEUS`) turns the metrics for Prometheus off: `/metrics` returns 404. The
node collects metrics only if at least one of the two outputs for them is on. `/metrics` has [neither TLS nor
authentication](./security.md): every client that can reach the port can read the metrics, including the names of
contexts, commands, queries and subscriptions. The [connection limits](./health.md) of the health checks also apply.

## Logs

`log.level` (`LAMPORT_LOG_LEVEL`) sets the most detailed level that the node logs, and `log.format`
(`LAMPORT_LOG_FORMAT`) the form of a line. For examples, see [Configure the
log](../admin/configuration.md#configure-the-log).

| Level | Lines |
| --- | --- |
| `error` | Failures, and panics with their thread and place in the code |
| `warn` | Conditions that an operator must check |
| `info` | Start, shutdown and recovery of the node, renewed certificates, new keys of the identity provider, and removal of deleted contexts. The default |
| `debug` | Each statement on the database, and each frame of a gRPC connection |
| `trace` | Steps inside the libraries |

- **Contents**: no level shows payloads, tags, passwords, tokens or the headers for the collector.
- **Load**: `debug` and `trace` write several lines for each call, which slows the node down.
- **Format**: with `text`, lines have colors in a terminal, unless `NO_COLOR` is set. With `json`, the fields of a line
  are members of one JSON object, next to `timestamp`, `level`, `target` and `message`. Lines of libraries can also have
  `span` and `spans`.
- **Error in the settings**: logged as text, because the format is not known yet.
- **Panics**: a line has the backtrace only if `RUST_BACKTRACE` is set, such as to `1`.
- **Level `off`**: the node still writes the [audit log](./security.md#audit-log), changes of the level, panics, and the
  error that stops it. The last two are plain text.

The level can change while the node runs, on port 19782 (`LAMPORT_METRICS_PORT`):

| Request | Result |
| --- | --- |
| `GET /log/level` | Returns the level |
| `PUT /log/level/<level>` | Changes the level until the node stops. 400 for an unknown level, 401 without a valid token on a server that requires one, 403 for a browser or without the [role](./security.md#roles) `admin` for the whole system |

## Export over OpenTelemetry

`telemetry.otlp.metrics` (`LAMPORT_OTLP_METRICS`) and `telemetry.otlp.traces` (`LAMPORT_OTLP_TRACES`) each turn one
export on. The node sends both to the collector at `telemetry.otlp.endpoint`. For an example, see [Export metrics and
traces](../admin/configuration.md#export-metrics-and-traces).

- **Names**: the exported metrics have the names and labels of the [metrics](#metrics) for Prometheus.
- **Interval**: metrics every 60 seconds, spans after 5 seconds or 512 spans.
- **Unavailable collector**: the node continues to serve calls, and logs each failed export. The spans of a failed
  export are lost.
- **Queue**: by default, up to 2,048 spans wait for the export. The node drops further spans and logs the first loss.
- **Shutdown**: the last export is part of the [shutdown](./health.md#shutdown).
- **Limit**: 10,000 series for each metric. Further series share one series with the attribute `otel.metric.overflow`.
  For a histogram, it combines the observations of all of them. For a counter or a gauge, it contains the value of only
  one of them.

## Traces

The node continues the trace of the caller, which it reads from the metadata `traceparent` and `tracestate` ([W3C Trace
Context](https://www.w3.org/TR/trace-context/)). A call without this metadata starts a new trace.

| Span | Example | Time |
| --- | --- | --- |
| Call | `lamport.events.v1.EventsService/Append` | From the start of the call to the end of its response |
| Queue | `queue.append`, `queue.command`, `queue.query` | Wait of an append for its transaction, or of a command or query for the delivery to a handler |
| Database operation | `database.append`, `database.read_cached` | Duration of the [operation](#database), including the wait for a connection |

| Attribute of a call | Value |
| --- | --- |
| `rpc.system` | `grpc` |
| `rpc.service`, `rpc.method` | Name of the service and the method. `unknown` for a method that doesn't exist |
| `rpc.grpc.status_code` | Number of the gRPC status code |
| `lamport.context` | Value of the [call metadata](./protocol.md#call-metadata) `lamport-context`, if the call has it |
| `lamport.command`, `lamport.query` | Name of the command or query |

- **Contents of messages**: in no span. This includes payloads, the metadata of messages, tags and identifiers.
- **Metadata of messages**: unchanged. To continue a trace in a handler, the sender adds the trace context to the
  metadata of the command or query.
- **Errors**: a span has the status `Error` for the codes `UNKNOWN`, `DEADLINE_EXCEEDED`, `UNIMPLEMENTED`, `INTERNAL`,
  `UNAVAILABLE` and `DATA_LOSS`.
- **Streams**: the span of `Handle`, `Consume`, `Follow` and `Watch` ends with the first response. Later work of the
  stream has no spans, and a later failure isn't visible in the trace. The span has `rpc.grpc.status_code` only if the
  call ends before the first message. Within the span of a `Consume` call, the only span is `database.has_context`,
  which checks the context.
- **Appends in one transaction**: the span `database.append` belongs to the trace of one append, and has a link to the
  call of each other append. The queue spans of the other appends have a link to `database.append`.
- **Work without a call**: has no spans, such as the removal of a deleted context.

With the default sampler, `parentbased_always_on`, the sampling flag in `traceparent` decides whether a call is traced,
and the node records every trace that it starts. `OTEL_TRACES_SAMPLER` and `OTEL_TRACES_SAMPLER_ARG` select another
sampler. For example, `parentbased_traceidratio` with `0.01` keeps the decision of the caller and records 1% of the
traces that the node starts.

## Metrics

All durations are histograms in seconds, with buckets from 0.1 ms to 1 hour. A metric or a series is absent until it has
its first value. A restart of the node resets the counters.

### Calls

| Metric | Type | Labels | Value |
| --- | --- | --- | --- |
| `lamport_calls_total` | Counter | `service`, `method`, `context`, `status` | Ended gRPC calls |
| `lamport_call_duration_seconds` | Histogram | `service`, `method`, `context` | Time from the start of a call to the end of its response |
| `lamport_calls_in_progress` | Gauge | `service`, `method`, `context` | Calls that have not ended |

- **Status**: name of the gRPC status code at the end of the call, such as `OK` or `UNAVAILABLE`. `CANCELLED` if the
  call ends without a status, for example because the client left.
- **Expected outcomes**: [counted as `OK`](./protocol.md#expected-outcomes-in-the-response), such as a condition that
  doesn't hold.
- **Streams**: added to `lamport_calls_total` and timed when they end. The duration of `Handle`, `Consume`,
  `Follow` and `Watch` is the time that the call stays open.
- **Unknown methods**: counted together, with `unknown` as service and method.
- **Context**: `unknown` until a successful call proves to the node that the context exists. `Handle` and
  all methods of `EventsService`, `SnapshotsService` and `SubscriptionsService` prove it. The name of a deleted context
  is kept until the node stops. Empty for `ContextsService`.

### Commands and queries

All metrics have the labels `context` and `name`.

| Metric for commands | Metric for queries | Type | Value |
| --- | --- | --- | --- |
| `lamport_commands_total` | `lamport_queries_total` | Counter | Ended commands or queries, with the additional label `outcome` |
| `lamport_command_duration_seconds` | `lamport_query_duration_seconds` | Histogram | Time from the arrival at the node to the outcome |
| `lamport_commands_queued` | `lamport_queries_queued` | Gauge | Waiting for delivery to a handler |
| `lamport_command_queue_duration_seconds` | `lamport_query_queue_duration_seconds` | Histogram | Time from the arrival to the delivery |
| `lamport_commands_in_progress` | `lamport_queries_in_progress` | Gauge | Delivered to a handler, and not finished |
| `lamport_command_handling_duration_seconds` | `lamport_query_handling_duration_seconds` | Histogram | Time from the delivery to the handler's answer |
| `lamport_command_handlers` | `lamport_query_handlers` | Gauge | Open handler streams that are subscribed to the name |
| None | `lamport_live_queries` | Gauge | Open live queries |
| None | `lamport_live_query_updates_total` | Counter | Updates sent to the senders of live queries |

The label `outcome` has these values:

| Value | Meaning |
| --- | --- |
| `done`, `refused`, `failed` | Answer of the handler |
| `no_handler` | No handler subscribed to the name |
| `too_many_waiting` | Queue full |
| `no_permit_in_time` | Timeout before the delivery |
| `time_up` | Timeout after the delivery |
| `handler_lost` | Handler disconnected |
| `left_unread` | Too many results or updates left unread. Queries only |
| `id_taken` | Identifier in use |
| `cancelled` | Sender left before the outcome, or the node dropped a query at the [limit on unread messages](./flow-control.md#limits-on-unread-messages) |
| `stopping` | Node shutting down |

- **Names without a handler**: counted with `unknown` as context and name. `id_taken` and `stopping` are always counted
  this way.
- **Parts of the duration**: the handler's node measures the queue time and the handling time. The remainder of the
  total duration is internal processing in the server, which has no metric. For a query, it also includes the time until
  the sender reads the outcome.
- **Handling time**: includes network latency and queuing in the application, so it overstates the execution time of the
  handler. For a query, it also includes the time in which the handler has [no room](./queries.md#permit-and-room)
  because the sender doesn't read.
- **Commands and queries without an answer**: absent from the handling time.
- **Commands in progress**: counted until the handler answers or disconnects, also after `time_up` or `cancelled`. At
  the [time limit](./commands.md#identifier), the gauge drops with the next new command.
- **Outcome of a query**: counted when the sender reads it. If the sender leaves before that, the query is counted as
  `cancelled`, also if it has already ended.
- **Live queries**: the duration, the handling time and the progress end with the current results. The outcome is
  counted at the end of the live query, as `cancelled` if the sender ends it.

### Events

| Metric | Type | Labels | Value |
| --- | --- | --- | --- |
| `lamport_events_appended_total` | Counter | `context` | Stored events. A [repeated append](./event-store.md#append-receipts) adds none |
| `lamport_append_conflicts_total` | Counter | `context` | Appends whose [condition](./event-store.md#condition) didn't hold |
| `lamport_append_queue_duration_seconds` | Histogram | `context` | Time from the arrival of an append to the start of its [transaction](./event-store.md#append) |
| `lamport_events_delivered_total` | Counter | `context`, `method` | Events in the responses of `Read`, `Follow` and `Consume` |

- **Wait of appends**: an append waits while an earlier transaction of its context runs. Recorded for successful appends
  and for conflicts, and not for other failed appends.

### Subscriptions

| Metric | Type | Labels | Value |
| --- | --- | --- | --- |
| `lamport_subscription_events_behind` | Gauge | `context`, `subscription`, `segment` | Number of positions between the segment and the head of the context |
| `lamport_subscription_consumers` | Gauge | `context`, `subscription` | Connected consumers |

- **Events behind**: includes events of other segments and events that don't match the criteria, until a consumer has
  [moved past them](./subscriptions.md#consuming). A paused subscription, or one without consumers, falls further
  behind with each append.
- **Update**: each node reads the number of events behind from the database every 10 seconds. The series is absent while
  the database doesn't respond, and after the segment or the subscription is deleted.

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
| `lamport_tls_certificate_expiry_timestamp_seconds` | Gauge | `file` | Expiration of the certificates in use, as a Unix timestamp |
| `lamport_cache_bytes` | Gauge | `cache` | Size of the events in memory |
| `lamport_cache_reads_total` | Counter | `cache`, `result` | Pages of events that the node looked up in a cache. `hit` if the cache served the page, at least in part, otherwise `miss` |
| `lamport_process_cpu_seconds_total` | Counter | None | CPU time, in whole seconds |
| `lamport_process_resident_memory_bytes` | Gauge | None | Resident memory |
| `lamport_process_start_time_seconds` | Gauge | None | Start of the process, as a Unix timestamp |
| `lamport_process_open_fds` | Gauge | None | Open file descriptors, including connections |
| `lamport_process_max_fds` | Gauge | None | Maximum number of open file descriptors |

- **Certificates**: `file` is the path in the settings, `cert_file` or `client_ca_file` of `listen.grpc_tls`. For a file
  with several certificates, the value is the earliest expiration. After a failed renewal, it is still the one of the
  previous file.
- **Caches**: `new_events` for event streams and consumers, `reads` for repeated reads. A hit in `reads` still
  [queries the database](./reading-events.md#memory) for later events. The first page of an event stream always comes
  from the database, and is not counted.
- **Update**: the size of the caches and the metrics of the process are updated every 5 seconds.

## Design decisions

### Only registered names as label values

- **Reason**: a counter is kept until the node stops. If every name that a client sends were a label value, a client
  could create an unlimited number of series.
- **Cost**: labels contain only values known to the node, such as contexts that a call has found and names with a
  handler. All other values share one series, with the value `unknown`.
- **No limit for registered names in `/metrics`**: each new context, each new subscription and each new name that a
  handler subscribes to adds series. Applications must not generate such names, for example with an identifier in them.

| In use | Number of series |
| --- | --- |
| Command or query name | About 75 |
| Context | About 25 for each method that is called in it, and about 25 for appends |
| Subscription | 1 for each segment, and 1 for the consumers |

### Long-lived streams end their span early

- **Reason**: a collector receives a span only when it ends. The span of a handler stream that stays open for days
  would be missing until then.
- **Cost**: the span doesn't show how long the stream stays open. `lamport_call_duration_seconds` does.

### Histograms instead of quantiles

- **Reason**: quantiles from several nodes can't be aggregated, but histogram buckets can.
- **Cost**: the accuracy of quantiles depends on the buckets.

### No metrics for the database itself

- **Reason**: database size, write-ahead log and replication belong to database monitoring.
- **Cost**: operators need a second source of metrics.

## Related reading

- [Configure a server](../admin/configuration.md#export-metrics-and-traces)
- [Health](./health.md)
- [Commands](./commands.md) and [Queries](./queries.md)
- [Event store](./event-store.md) and [Subscriptions](./subscriptions.md)

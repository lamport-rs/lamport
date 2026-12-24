# Observability

## Contents
- What this file does not define
- Choosing a level
- Spans
- Keeping secrets out of logs
- Rate-limiting noisy logs
- Metrics
- Timing slow operations
- Logging in tests

## What this file does not define

The form of a log event (event names, field names, message text) is not specified here. Follow
the host project's logging guideline for that. This file covers when to log, at what level, span context, redaction, rate
limiting, and metrics.

Log an error **once**, at the point where it is handled. Code that returns the error with `?`
does not also log it, or the same failure appears at every level of the stack.

## Choosing a level

| Level | Use for |
| --- | --- |
| `error` | The operation failed and someone should look. The process continues |
| `warn` | Unexpected but handled: fell back, retried, ignored bad input |
| `info` | Lifecycle events an operator wants: startup, config, leader changes, shutdown |
| `debug` | Per-operation detail for diagnosing one component |
| `trace` | Per-row / per-packet detail. Compiled out of release builds in hot crates via the `tracing` feature `release_max_level_debug` |

Nothing at `info` or above belongs in a per-request or per-row path.

## Spans

Attach context once with a span instead of repeating fields on every event:

```rust
let span = info_span!("snapshot", table = %table.name);
async move { /* every event in here carries `table` */ }.instrument(span).await;
```

- Spawned tasks do not inherit the current span. Call `.instrument(span)` (or `.in_current_span()`)
  on the future passed to `tokio::spawn`.
- Do not hold a `span.enter()` guard across an `.await`; the span would leak onto whatever else
  runs on that thread. Use `.instrument`.
- `#[instrument]` is fine on coarse functions. Add `skip(...)` for large or sensitive arguments,
  and avoid it on hot functions because it records every argument on every call.

## Keeping secrets out of logs

Query text, connection strings, and row data can contain user data and credentials. Wrap them in
types whose `Display` and `Debug` print `<redacted>`:

```rust
/// Borrowing wrapper. Redacts only when the `redact_sensitive` feature is on, so developers see
/// values locally and production builds do not.
pub struct Sensitive<'a, T: ?Sized>(pub &'a T);

impl<T: ?Sized + Display> Display for Sensitive<'_, T> {
    #[cfg(not(feature = "redact_sensitive"))]
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result { write!(f, "{}", self.0) }

    #[cfg(feature = "redact_sensitive")]
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result { write!(f, "<redacted>") }
}
// `Debug` is implemented the same way.

/// Owning wrapper that always prints `<redacted>`. For passwords and tokens.
#[derive(Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RedactedString(pub String);
// `Display` and `Debug` both write "<redacted>"; `Deref<Target = str>` reaches the value.
```

```rust
#[error("Set statement disallowed: {}", Sensitive(statement))]
```

Wrap the value at every point it is recorded: as a log field, and in the error type's `#[error]`
string, since errors end up in logs and in responses to clients. A config struct holding a
password uses the always-redacting type for that field so logging the whole struct is safe.

## Rate-limiting noisy logs

A warning inside a loop or per-connection path can produce thousands of lines per second. Route
such logs through a small rate limiter keyed by a constant:

```rust
/// Runs `f` at most once per interval for `key`.
pub fn rate_limit(key: &'static str, f: impl FnOnce()) { /* ... */ }
```

The implementation is a map from key to "next allowed time" behind a mutex; the interval
has a default (a minute is reasonable) and can be overridden per key from the environment. Keys
are `pub const` strings in one module. Because it takes a lock, this is for warm paths, not the
innermost loop; there, count with a metric and log a summary.

## Metrics

Record through the `metrics` crate facade; the binary installs the exporter.

```rust
counter!(metric::SERVER_EXTERNAL_REQUESTS).increment(1);
gauge!(metric::CONTROLLER_IS_LEADER).set(1.0);
histogram!(metric::MIGRATION_TIME, "kind" => "create_cache").record(elapsed.as_micros() as f64);
```

**Metric names are constants in a dedicated crate**, grouped by subsystem, never inline string
literals:

```rust
/// Histogram: The time in microseconds that the controller spent committing a migration to the
/// dataflow graph. Recorded at the controller at the end of the `commit` call.
pub const CONTROLLER_MIGRATION_TIME: &str = "controller.migration_time_us";

/// Counter: The number of times a dataflow node type is added to the dataflow graph.
///
/// | Tag | Description |
/// | --- | ----------- |
/// | ntype | The dataflow node type. |
pub const NODE_ADDED: &str = "dataflow.node_added";
```

The doc comment is the metric's documentation: it opens with the type (`Counter:`, `Gauge:`,
`Histogram:`), then what is measured and where it is recorded, then a table of labels. Put the
unit in the name (`_us`, `_bytes`). Keep label cardinality bounded: a node type or an operation
kind is fine, a query string or user id is not. Keeping names in a leaf crate lets dashboards,
tests, and other binaries refer to the same constants.

## Timing slow operations

For "tell me only when this was slow", use a drop guard: `time_scope(span, limit)` returns an
object that stores `Instant::now()` and, when dropped, logs the elapsed time inside `span` if it
exceeded `limit`.

## Logging in tests

Call an idempotent test-logging initializer at the top of integration tests (it ignores the
"already initialized" error, since many tests share a process). Control verbosity through an
environment variable rather than editing code.

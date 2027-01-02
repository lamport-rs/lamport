//! The names of all metrics. `docs/architecture/observability.md` describes them for operators.

use metrics::{describe_counter, describe_gauge, describe_histogram};

/// Counter: gRPC calls that ended.
///
/// | Label | Values |
/// | --- | --- |
/// | `service`, `method` | Those of the contract, or `unknown` |
/// | `status` | Names of the gRPC codes, such as `OK` |
pub const CALLS: &str = "lamport_calls_total";

/// Histogram: seconds from the start of a gRPC call to the end of its response.
///
/// | Label | Values |
/// | --- | --- |
/// | `service`, `method` | Those of the contract, or `unknown` |
pub const CALL_DURATION: &str = "lamport_call_duration_seconds";

/// Gauge: 1 while the server is subscribed to the changes of the database, and 0 while it isn't.
pub const DATABASE_REACHABLE: &str = "lamport_database_reachable";

/// Gauge: connections to PostgreSQL that an operation uses.
///
/// | Label | Values |
/// | --- | --- |
/// | `pool` | `main`, `appends` |
pub const DATABASE_CONNECTIONS: &str = "lamport_database_connections_in_use";

/// Histogram: seconds until an operation has a connection to PostgreSQL, or gives up.
///
/// | Label | Values |
/// | --- | --- |
/// | `pool` | `main`, `appends` |
pub const DATABASE_CONNECTION_WAIT: &str = "lamport_database_connection_wait_seconds";

/// Histogram: seconds of an operation on the database, with the wait for a connection.
///
/// | Label | Values |
/// | --- | --- |
/// | `operation` | The name of the method of the store, such as `read`. `append` is a transaction of appends |
pub const DATABASE_OPERATION_DURATION: &str = "lamport_database_operation_duration_seconds";

/// Gauge: open connections of gRPC clients.
pub const CLIENT_CONNECTIONS: &str = "lamport_client_connections";

/// Gauge: bytes of the events in memory.
///
/// | Label | Values |
/// | --- | --- |
/// | `cache` | `new_events`, `reads` |
pub const CACHE_BYTES: &str = "lamport_cache_bytes";

/// Counter: reads of events that looked into a cache.
///
/// | Label | Values |
/// | --- | --- |
/// | `cache` | `new_events`, `reads` |
/// | `result` | `hit`, `miss` |
pub const CACHE_READS: &str = "lamport_cache_reads_total";

/// Counter: whole seconds of CPU time of the process.
pub const PROCESS_CPU: &str = "lamport_process_cpu_seconds_total";

/// Gauge: bytes of memory of the process.
pub const PROCESS_MEMORY: &str = "lamport_process_resident_memory_bytes";

/// Gauge: when the process started, in seconds since 1970.
pub const PROCESS_START: &str = "lamport_process_start_time_seconds";

/// Gauge: files and connections that the process has open.
pub const PROCESS_FILES: &str = "lamport_process_open_fds";

/// Gauge: files and connections that the process can have open.
pub const PROCESS_MAX_FILES: &str = "lamport_process_max_fds";

/// Gives each metric the description that Prometheus shows.
pub(crate) fn describe() {
    describe_counter!(CALLS, "gRPC calls that ended, by status");
    describe_histogram!(CALL_DURATION, "Duration of gRPC calls until the end of the response");
    describe_gauge!(DATABASE_REACHABLE, "Whether the database is reachable: 1 or 0");
    describe_gauge!(DATABASE_CONNECTIONS, "Connections to PostgreSQL in use");
    describe_histogram!(DATABASE_CONNECTION_WAIT, "Wait for a connection to PostgreSQL");
    describe_histogram!(
        DATABASE_OPERATION_DURATION,
        "Duration of database operations, including the wait for a connection"
    );
    describe_gauge!(CLIENT_CONNECTIONS, "Open connections of gRPC clients");
    describe_gauge!(CACHE_BYTES, "Bytes of cached events");
    describe_counter!(CACHE_READS, "Reads of events, by cache and result");
    describe_counter!(PROCESS_CPU, "CPU time of the process, in whole seconds");
    describe_gauge!(PROCESS_MEMORY, "Resident memory of the process");
    describe_gauge!(PROCESS_START, "Start of the process, in seconds since 1970");
    describe_gauge!(PROCESS_FILES, "Open file descriptors of the process");
    describe_gauge!(
        PROCESS_MAX_FILES,
        "Maximum number of open file descriptors of the process"
    );
}

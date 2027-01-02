//! The names of all metrics. `docs/architecture/observability.md` describes them for operators.

use metrics::{describe_counter, describe_gauge, describe_histogram};

/// Counter: gRPC calls that ended.
///
/// | Label | Values |
/// | --- | --- |
/// | `service`, `method` | Those of the contract, or `unknown` |
/// | `context` | Names of contexts, or `unknown`. Empty for calls about contexts |
/// | `status` | Names of the gRPC codes, such as `OK` |
pub const CALLS: &str = "lamport_calls_total";

/// Histogram: seconds from the start of a gRPC call to the end of its response.
///
/// | Label | Values |
/// | --- | --- |
/// | `service`, `method` | Those of the contract, or `unknown` |
/// | `context` | Names of contexts, or `unknown`. Empty for calls about contexts |
pub const CALL_DURATION: &str = "lamport_call_duration_seconds";

/// Gauge: gRPC calls that have not ended.
///
/// | Label | Values |
/// | --- | --- |
/// | `service`, `method` | Those of the contract, or `unknown` |
/// | `context` | Names of contexts, or `unknown`. Empty for calls about contexts |
pub const CALLS_IN_PROGRESS: &str = "lamport_calls_in_progress";

/// Counter: commands that ended.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `name` | Those of a handler, or `unknown` |
/// | `outcome` | How it ended, such as `done`, `no_handler` or `cancelled` |
pub const COMMANDS: &str = "lamport_commands_total";

/// Histogram: seconds from the arrival of a command until its sender gets the outcome.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `name` | Those of a handler, or `unknown` |
pub const COMMAND_DURATION: &str = "lamport_command_duration_seconds";

/// Gauge: commands that no handler has received yet.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `name` | Those of a handler |
pub const COMMANDS_QUEUED: &str = "lamport_commands_queued";

/// Histogram: seconds from the arrival of a command until a handler receives it.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `name` | Those of a handler |
pub const COMMAND_QUEUE_DURATION: &str = "lamport_command_queue_duration_seconds";

/// Gauge: commands that a handler received and has not answered.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `name` | Those of a handler |
pub const COMMANDS_IN_PROGRESS: &str = "lamport_commands_in_progress";

/// Histogram: seconds from the delivery of a command until its handler has answered it.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `name` | Those of a handler |
pub const COMMAND_HANDLING_DURATION: &str = "lamport_command_handling_duration_seconds";

/// Gauge: connected handlers that are subscribed to the name.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `name` | Those of a handler |
pub const COMMAND_HANDLERS: &str = "lamport_command_handlers";

/// Counter: queries that ended.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `name` | Those of a handler, or `unknown` |
/// | `outcome` | How it ended, such as `done`, `no_handler` or `cancelled` |
pub const QUERIES: &str = "lamport_queries_total";

/// Histogram: seconds from the arrival of a query to its end, or to the current results of a live one.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `name` | Those of a handler, or `unknown` |
pub const QUERY_DURATION: &str = "lamport_query_duration_seconds";

/// Gauge: queries that no handler has received yet.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `name` | Those of a handler |
pub const QUERIES_QUEUED: &str = "lamport_queries_queued";

/// Histogram: seconds from the arrival of a query until a handler receives it.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `name` | Those of a handler |
pub const QUERY_QUEUE_DURATION: &str = "lamport_query_queue_duration_seconds";

/// Gauge: queries that a handler received and has not completed.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `name` | Those of a handler |
pub const QUERIES_IN_PROGRESS: &str = "lamport_queries_in_progress";

/// Histogram: seconds from the delivery of a query until its handler has completed it.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `name` | Those of a handler |
pub const QUERY_HANDLING_DURATION: &str = "lamport_query_handling_duration_seconds";

/// Gauge: connected handlers that are subscribed to the name.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `name` | Those of a handler |
pub const QUERY_HANDLERS: &str = "lamport_query_handlers";

/// Gauge: live queries that have not ended.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `name` | Those of a handler |
pub const LIVE_QUERIES: &str = "lamport_live_queries";

/// Counter: updates of live queries that were sent to the senders of these.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `name` | Those of a handler |
pub const LIVE_QUERY_UPDATES: &str = "lamport_live_query_updates_total";

/// Counter: events that were stored.
///
/// | Label | Values |
/// | --- | --- |
/// | `context` | Names of contexts |
pub const EVENTS_APPENDED: &str = "lamport_events_appended_total";

/// Counter: appends that stored nothing because their condition didn't hold.
///
/// | Label | Values |
/// | --- | --- |
/// | `context` | Names of contexts |
pub const APPEND_CONFLICTS: &str = "lamport_append_conflicts_total";

/// Histogram: seconds from the arrival of an append in the queue of its context until its transaction begins.
///
/// | Label | Values |
/// | --- | --- |
/// | `context` | Names of contexts |
pub const APPEND_QUEUE_DURATION: &str = "lamport_append_queue_duration_seconds";

/// Counter: events that were sent to clients.
///
/// | Label | Values |
/// | --- | --- |
/// | `context` | Names of contexts |
/// | `method` | `Read`, `Follow`, `Consume` |
pub const EVENTS_DELIVERED: &str = "lamport_events_delivered_total";

/// Gauge: positions from a segment of a subscription to the head of the context.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `subscription` | Names of contexts and of subscriptions in them |
/// | `segment` | Numbers from 0 |
pub const SUBSCRIPTION_EVENTS_BEHIND: &str = "lamport_subscription_events_behind";

/// Gauge: connected consumers of a subscription.
///
/// | Label | Values |
/// | --- | --- |
/// | `context`, `subscription` | Names of contexts and of subscriptions in them |
pub const SUBSCRIPTION_CONSUMERS: &str = "lamport_subscription_consumers";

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

/// Gauge: when the first of the certificates in use expires, in seconds since 1970.
///
/// | Label | Values |
/// | --- | --- |
/// | `file` | The path of the file that the server read them from |
pub const TLS_CERTIFICATE_EXPIRY: &str = "lamport_tls_certificate_expiry_timestamp_seconds";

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
    describe_gauge!(CALLS_IN_PROGRESS, "gRPC calls that have not ended");
    describe_counter!(COMMANDS, "Commands that ended, by outcome");
    describe_histogram!(
        COMMAND_DURATION,
        "Duration of commands until their senders have the outcome"
    );
    describe_gauge!(COMMANDS_QUEUED, "Commands that wait for a handler");
    describe_histogram!(COMMAND_QUEUE_DURATION, "Wait of commands for a handler");
    describe_gauge!(COMMANDS_IN_PROGRESS, "Commands with a handler");
    describe_histogram!(COMMAND_HANDLING_DURATION, "Duration of commands with their handlers");
    describe_gauge!(COMMAND_HANDLERS, "Connected handlers of a command name");
    describe_counter!(QUERIES, "Queries that ended, by outcome");
    describe_histogram!(
        QUERY_DURATION,
        "Duration of queries until their senders have the results"
    );
    describe_gauge!(QUERIES_QUEUED, "Queries that wait for a handler");
    describe_histogram!(QUERY_QUEUE_DURATION, "Wait of queries for a handler");
    describe_gauge!(QUERIES_IN_PROGRESS, "Queries with a handler");
    describe_histogram!(QUERY_HANDLING_DURATION, "Duration of queries with their handlers");
    describe_gauge!(QUERY_HANDLERS, "Connected handlers of a query name");
    describe_gauge!(LIVE_QUERIES, "Open live queries");
    describe_counter!(LIVE_QUERY_UPDATES, "Updates sent to live queries");
    describe_counter!(EVENTS_APPENDED, "Events stored");
    describe_counter!(APPEND_CONFLICTS, "Appends whose condition did not hold");
    describe_histogram!(APPEND_QUEUE_DURATION, "Wait of appends for their transaction");
    describe_counter!(EVENTS_DELIVERED, "Events sent to clients, by method");
    describe_gauge!(
        SUBSCRIPTION_EVENTS_BEHIND,
        "Positions between a segment of a subscription and the head of the context"
    );
    describe_gauge!(SUBSCRIPTION_CONSUMERS, "Connected consumers of a subscription");
    describe_gauge!(DATABASE_REACHABLE, "Whether the database is reachable: 1 or 0");
    describe_gauge!(DATABASE_CONNECTIONS, "Connections to PostgreSQL in use");
    describe_histogram!(DATABASE_CONNECTION_WAIT, "Wait for a connection to PostgreSQL");
    describe_histogram!(
        DATABASE_OPERATION_DURATION,
        "Duration of database operations, including the wait for a connection"
    );
    describe_gauge!(CLIENT_CONNECTIONS, "Open connections of gRPC clients");
    describe_gauge!(
        TLS_CERTIFICATE_EXPIRY,
        "Expiration of the certificates in use, in seconds since 1970"
    );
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

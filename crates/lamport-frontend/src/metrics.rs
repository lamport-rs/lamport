//! The metrics a node records, all of them Lamport's own.
//!
//! Each operation clients ask for (appending, reading an aggregate, sourcing, streaming,
//! storing and reading snapshots, sending commands, asking queries) is a [`Family`]: how long it takes, how many are in
//! progress, how much work it did, and how often it failed. Beside them are the gauges of
//! what is stored, the clients connected, the RPC surface, tracking and persistent streams,
//! change notifications between nodes, the leadership of contexts, and this node's database
//! connections. Some of these overlap (an append is also an RPC call); each answers a
//! question of its own.
//!
//! Rates and maxima are not published: Prometheus derives them from the counters and the
//! durations.
//!
//! What the database already measures about itself (size on disk, write-ahead log, flushes,
//! replication) is deliberately not repeated here; that belongs to PostgreSQL's monitoring.
//!
//! Everything is recorded through the `metrics` facade with the node's name as a label, so
//! several nodes in one process, as in tests, stay apart. `lamport-telemetry` renders the
//! result for Prometheus and exports it over OpenTelemetry.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, Once, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use lamport_eventstore::Leaders;
use lamport_gateway::Queue;
use lamport_persistence::AcceptedCount;
use metrics::{counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram};

use crate::proto::compat::is_error_code;

/// Label naming the node that reports a metric.
pub const NODE_LABEL: &str = "node";

/// Label naming the context a metric is about.
pub const CONTEXT_LABEL: &str = "context";

/// Label naming the client component a metric is about.
pub const COMPONENT_LABEL: &str = "component";

/// Label carrying the gRPC status of a failed operation, such as `CANCELLED`.
pub const STATUS_LABEL: &str = "status";

/// Gauge: events stored in a context.
pub const CONTEXT_EVENTS: &str = "lamport_context_events";

/// Gauge: snapshots stored in a context.
pub const CONTEXT_SNAPSHOTS: &str = "lamport_context_snapshots";

/// Gauge: clients connected to a context on this node.
pub const CLIENTS_CONNECTED: &str = "lamport_clients_connected";

/// Counter: clients that connected, by context and component.
pub const CLIENT_CONNECTS: &str = "lamport_client_connects_total";

/// Counter: clients that disconnected, by context and component.
pub const CLIENT_DISCONNECTS: &str = "lamport_client_disconnects_total";

/// Summary: how long clients stayed connected, in seconds, by context and component.
pub const CLIENT_CONNECTION_DURATION: &str = "lamport_client_connection_duration_seconds";

/// The metrics published for one kind of operation, by node and context. A kind need not
/// have all of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Family {
    /// Summary: how long the operation takes, in seconds.
    pub duration: Option<&'static str>,
    /// Gauge: operations in progress.
    pub active: &'static str,
    /// Counter: units of work done since the node started.
    pub count: Option<&'static str>,
    /// Counter: failed operations, by gRPC status ([`STATUS_LABEL`]).
    pub errors: Option<&'static str>,
}

/// Appending events; the unit of work is an event.
pub const APPEND: Family = Family {
    duration: Some("lamport_events_append_duration_seconds"),
    active: "lamport_events_append_active",
    count: Some("lamport_events_appended_total"),
    errors: Some("lamport_events_append_errors_total"),
};

/// Counter: appends over Lamport's own protocol that were refused because a condition did not
/// hold, which is an answer there. Those of Axon Server's clients are failed appends with the
/// status `CANCELLED`.
pub const APPEND_CONFLICTS: &str = "lamport_events_append_conflicts_total";

/// Reading the events of an aggregate; the unit of work is an aggregate read.
pub const READ_AGGREGATE: Family = Family {
    duration: Some("lamport_aggregate_read_duration_seconds"),
    active: "lamport_aggregate_read_active",
    count: Some("lamport_aggregates_read_total"),
    errors: None,
};

/// Sourcing tagged events; the unit of work is a source request. The events they returned
/// are counted with the events delivered, as the kind `source`.
pub const SOURCE: Family = Family {
    duration: Some("lamport_events_source_duration_seconds"),
    active: "lamport_events_source_active",
    count: Some("lamport_events_source_requests_total"),
    errors: Some("lamport_events_source_errors_total"),
};

/// Streaming tagged events for as long as the client stays.
pub const STREAM: Family = Family {
    duration: None,
    active: "lamport_events_stream_active",
    count: None,
    errors: Some("lamport_events_stream_errors_total"),
};

/// Storing snapshots of aggregates; the unit of work is a snapshot.
pub const SNAPSHOT_APPEND: Family = Family {
    duration: Some("lamport_snapshots_append_duration_seconds"),
    active: "lamport_snapshots_append_active",
    count: Some("lamport_snapshots_appended_total"),
    errors: None,
};

/// Reading snapshots of aggregates; the unit of work is a snapshot read.
pub const SNAPSHOT_READ: Family = Family {
    duration: Some("lamport_snapshots_read_duration_seconds"),
    active: "lamport_snapshots_read_active",
    count: Some("lamport_snapshots_read_total"),
    errors: None,
};

/// Commands sent to this node; the unit of work is a command answered with success.
///
/// All but the commands in progress are by name ([`NAME_LABEL`]). Errors are counted by their
/// code ([`CODE_LABEL`]). A command sent on to a handler of another node is measured by the
/// node it was sent to.
pub const COMMAND: Family = Family {
    duration: Some("lamport_commands_duration_seconds"),
    active: "lamport_commands_active",
    count: Some("lamport_commands_answered_total"),
    errors: Some("lamport_commands_errors_total"),
};

/// Queries asked of this node, by name, as commands are. A query lasts until its handlers
/// have completed it, or its sender left after a response.
pub const QUERY: Family = Family {
    duration: Some("lamport_queries_duration_seconds"),
    active: "lamport_queries_active",
    count: Some("lamport_queries_answered_total"),
    errors: Some("lamport_queries_errors_total"),
};

/// Label naming the command or the query a metric is about.
///
/// It is empty for a name that has no handler: only the names of handlers are labels, so that
/// senders cannot make up series. The context of such a request is empty too if there is no
/// such context, except on the gauge of those in progress, which ages out. [`COMMANDS_ACCEPTED`] alone names commands without a handler, which is what
/// it is there to show.
pub const NAME_LABEL: &str = "name";

/// Label carrying the error code of a command or a query, or `other` for a code that is not
/// one of the protocol's.
pub const CODE_LABEL: &str = "code";

/// Counter: commands answered from the record of the time they were answered before, by
/// context and name. They are among the commands answered.
pub const COMMANDS_RECALLED: &str = "lamport_commands_recalled_total";

/// Gauge: accepted commands that have not ended, on any node, by context and name.
pub const COMMANDS_ACCEPTED: &str = "lamport_commands_accepted";

/// Gauge: handlers of commands connected to this node, by context and name.
pub const COMMAND_HANDLERS: &str = "lamport_command_handlers";

/// Gauge: commands that wait for a permit of a handler connected to this node, by context
/// and name.
pub const COMMANDS_WAITING: &str = "lamport_commands_waiting";

/// Gauge: handlers of queries connected to this node, by context and name.
pub const QUERY_HANDLERS: &str = "lamport_query_handlers";

/// Gauge: queries that wait for a permit of a handler connected to this node, by context and
/// name.
pub const QUERIES_WAITING: &str = "lamport_queries_waiting";

/// Gauge: subscription queries open on this node, by context.
pub const SUBSCRIPTION_QUERIES: &str = "lamport_subscription_queries_active";

/// Counter: gRPC calls answered, by service, method, and status.
const RPC_CALLS: &str = "lamport_rpc_server_calls_total";

/// Histogram: seconds from receiving a gRPC call to starting its response.
const RPC_DURATION: &str = "lamport_rpc_server_duration_seconds";

/// Gauge: tracking streams open on this node, by context.
const TRACKING_STREAMS: &str = "lamport_tracking_streams_active";

/// Counter: events sent to clients, by context and by kind: of stream, or `source`.
pub const EVENTS_DELIVERED: &str = "lamport_events_delivered_total";

/// Counter: bodies of events that reads of tagged events returned, by where they came from
/// ([`RESULT_LABEL`]).
pub const EVENT_CACHE_BODIES: &str = "lamport_event_cache_bodies_total";

/// Gauge: bytes of event bodies this node holds in memory to answer reads with.
pub const EVENT_CACHE_BYTES: &str = "lamport_event_cache_bytes";

/// Label saying where a read got a body: `held` in this node's memory, `read` from the
/// database with the positions, or `missed`, expected in memory and read from the database
/// after all.
pub const RESULT_LABEL: &str = "result";

/// Counter: transactions of appends, by how they were written ([`PATH_LABEL`]). One holds the
/// appends to a context that waited together.
pub const APPEND_TRANSACTIONS: &str = "lamport_append_transactions_total";

/// Label saying how a transaction of appends was written: in one `statement`, from where the
/// node's last append left the context, or `locked`, in several under a lock taken first.
pub const PATH_LABEL: &str = "path";

/// Counter: reads of the streams that follow the head of a context, by where they were
/// answered from ([`SOURCE_LABEL`]).
pub const FOLLOWER_READS: &str = "lamport_follower_reads_total";

/// Counter: reads of the database made once for all streams that follow a context.
pub const SHARED_READS: &str = "lamport_shared_reads_total";

/// Label saying where a stream's read was answered from.
///
/// `appended` are the events this node appended last, and `shared` those of other nodes it read
/// once for all streams, both in its memory. `database` is the replica for a stream that reads
/// from one.
pub const SOURCE_LABEL: &str = "source";

/// Gauge: last confirmed token of a persistent stream segment.
const SEGMENT_POSITION: &str = "lamport_persistent_stream_segment_position";

/// Gauge: events between a persistent stream segment's confirmed position and the head.
const SEGMENT_LAG: &str = "lamport_persistent_stream_segment_lag";

/// Gauge: segments of a persistent stream that a client currently consumes.
const SEGMENTS_CLAIMED: &str = "lamport_persistent_stream_segments_claimed";

/// Gauge: connections to persistent streams served by this node, by context.
const STREAM_CONNECTIONS: &str = "lamport_persistent_stream_connections_active";

/// Counter: times this node lost its subscription to the changes other nodes make.
const SUBSCRIPTION_INTERRUPTIONS: &str = "lamport_change_subscription_interruptions_total";

/// Gauge: contexts this node leads.
const CONTEXTS_LED: &str = "lamport_contexts_led";

/// Gauge: replication groups this node leads.
const GROUPS_LED: &str = "lamport_groups_led";

/// Counter: terms as leader of a replication group this node began.
const LEADER_ELECTIONS: &str = "lamport_leader_elections_total";

/// Counter: terms as leader of a replication group this node lost rather than gave up.
const LEADER_LOSSES: &str = "lamport_leader_losses_total";

/// Counter: replication groups this node handed over to nodes that led fewer.
const LEADER_HANDOVERS: &str = "lamport_leader_handovers_total";

/// Counter: clients this node asked to connect again, to a node that holds fewer of their
/// application, by context.
const CLIENT_RECONNECT_REQUESTS: &str = "lamport_client_reconnect_requests_total";

/// Counter: writes this node sent on to the leader of their context, by context.
const WRITES_FORWARDED: &str = "lamport_writes_forwarded_total";

/// Counter: writes this node sent on again because the call failed on its way to the leader
/// or back, by context.
const WRITES_RESENT: &str = "lamport_writes_resent_total";

/// Counter: writes whose leader this node could not reach, at first or at any time while they
/// waited, by context.
const WRITES_UNREACHED: &str = "lamport_writes_unreached_total";

/// Counter: writes the database refused because this node's term as leader had ended, by
/// context.
const WRITES_FENCED: &str = "lamport_writes_fenced_total";

/// Gauge: this node's database connections, by state (`in_use` or `idle`).
const POOL_CONNECTIONS: &str = "lamport_database_pool_connections";

/// Makes sure the recorder exists and every metric has its description.
fn ready() {
    static DESCRIBED: Once = Once::new();
    lamport_telemetry::prometheus();
    DESCRIBED.call_once(|| {
        describe_gauge!(CONTEXT_EVENTS, "Events stored in the context");
        describe_gauge!(CONTEXT_SNAPSHOTS, "Snapshots stored in the context");
        describe_gauge!(CLIENTS_CONNECTED, "Clients connected to the context on this node");
        describe_counter!(CLIENT_CONNECTS, "Clients that connected");
        describe_counter!(CLIENT_DISCONNECTS, "Clients that disconnected");
        describe_histogram!(
            CLIENT_CONNECTION_DURATION,
            metrics::Unit::Seconds,
            "How long clients stayed connected"
        );
        let families = [
            (&APPEND, "append event requests", "events appended"),
            (&READ_AGGREGATE, "read aggregate requests", "aggregates read"),
            (&SOURCE, "source requests", "source requests served"),
            (&STREAM, "stream requests", "stream requests served"),
            (&SNAPSHOT_APPEND, "append snapshot requests", "snapshots appended"),
            (&SNAPSHOT_READ, "read snapshot requests", "snapshots read"),
            (&COMMAND, "commands", "commands answered with success"),
            (&QUERY, "queries", "queries answered without an error"),
        ];
        for (family, requests, units) in families {
            describe_gauge!(family.active, format!("Number of active {requests}"));
            if let Some(duration) = family.duration {
                describe_histogram!(duration, metrics::Unit::Seconds, format!("Duration of {requests}"));
            }
            if let Some(count) = family.count {
                describe_counter!(count, format!("Number of {units} since start"));
            }
            if let Some(errors) = family.errors {
                describe_counter!(errors, format!("Number of failed {requests}"));
            }
        }
        describe_counter!(RPC_CALLS, "gRPC calls answered, by service, method, and status");
        describe_histogram!(
            RPC_DURATION,
            metrics::Unit::Seconds,
            "Time from receiving a gRPC call to starting its response"
        );
        describe_gauge!(TRACKING_STREAMS, "Tracking event streams open on this node");
        describe_counter!(EVENTS_DELIVERED, "Events sent to clients, by kind of stream");
        describe_gauge!(SEGMENT_POSITION, "Last confirmed token of a persistent stream segment");
        describe_gauge!(
            SEGMENT_LAG,
            "Events between a persistent stream segment's confirmed position and the head"
        );
        describe_gauge!(
            SEGMENTS_CLAIMED,
            "Segments of a persistent stream that a client currently consumes"
        );
        describe_gauge!(
            STREAM_CONNECTIONS,
            "Connections to persistent streams served by this node"
        );
        describe_counter!(
            SUBSCRIPTION_INTERRUPTIONS,
            "Times this node lost its subscription to changes made on other nodes"
        );
        describe_gauge!(POOL_CONNECTIONS, "This node's database connections, by state");
        describe_counter!(
            EVENT_CACHE_BODIES,
            "Bodies of events that reads of tagged events returned, by where they came from"
        );
        describe_gauge!(
            EVENT_CACHE_BYTES,
            metrics::Unit::Bytes,
            "Bytes of event bodies this node holds in memory to answer reads with"
        );
        describe_counter!(
            APPEND_TRANSACTIONS,
            "Transactions of appends, by how they were written: in one statement, or locked"
        );
        describe_counter!(
            FOLLOWER_READS,
            "Reads of the streams that follow the head of a context, by where they were answered from"
        );
        describe_counter!(
            SHARED_READS,
            "Reads of the database made once for all streams that follow a context"
        );
        describe_leadership();
        describe_requests();
    });
}

/// Describes the metrics of commands and queries beside their families.
fn describe_requests() {
    describe_counter!(
        COMMANDS_RECALLED,
        "Commands answered from the record of the time they were answered before"
    );
    describe_gauge!(COMMANDS_ACCEPTED, "Accepted commands that have not ended, on any node");
    describe_gauge!(COMMAND_HANDLERS, "Handlers of commands connected to this node");
    describe_gauge!(
        COMMANDS_WAITING,
        "Commands that wait for a permit of a handler connected to this node"
    );
    describe_gauge!(QUERY_HANDLERS, "Handlers of queries connected to this node");
    describe_gauge!(
        QUERIES_WAITING,
        "Queries that wait for a permit of a handler connected to this node"
    );
    describe_gauge!(SUBSCRIPTION_QUERIES, "Subscription queries open on this node");
}

/// Describes the metrics of the leadership of contexts.
fn describe_leadership() {
    describe_gauge!(CONTEXTS_LED, "Contexts this node leads");
    describe_gauge!(GROUPS_LED, "Replication groups this node leads");
    describe_counter!(
        LEADER_ELECTIONS,
        "Terms as leader of a replication group this node began"
    );
    describe_counter!(
        LEADER_LOSSES,
        "Terms as leader of a replication group this node lost rather than gave up"
    );
    describe_counter!(
        LEADER_HANDOVERS,
        "Replication groups this node handed over to nodes that led fewer"
    );
    describe_counter!(
        CLIENT_RECONNECT_REQUESTS,
        "Clients this node asked to connect again, to a node that holds fewer of their application"
    );
    describe_counter!(
        WRITES_FORWARDED,
        "Writes this node sent on to the leader of their context"
    );
    describe_counter!(
        WRITES_RESENT,
        "Writes this node sent on again because the call failed on its way to the leader or back"
    );
    describe_counter!(WRITES_UNREACHED, "Writes whose leader this node could not reach");
    describe_counter!(
        APPEND_CONFLICTS,
        "Appends over Lamport's own protocol refused because a condition did not hold"
    );
    describe_counter!(
        WRITES_FENCED,
        "Writes the database refused because this node's term as leader had ended"
    );
}

fn labels(node: &str, context: &str) -> [(&'static str, String); 2] {
    [(NODE_LABEL, node.to_owned()), (CONTEXT_LABEL, context.to_owned())]
}

/// The contexts there are, as a node knows them.
///
/// A counter is kept for as long as the node runs, so the name of a context is a label only if
/// there is such a context: a client may name any.
pub(crate) trait Contexts: Send + Sync {
    /// Returns the name of the node.
    fn node(&self) -> &str;

    /// Returns whether `context` exists, as far as the node has heard.
    fn exists(&self, context: &str) -> bool;
}

impl Contexts for Leaders {
    fn node(&self) -> &str {
        Leaders::node(self)
    }

    fn exists(&self, context: &str) -> bool {
        self.knows(context)
    }
}

/// Returns `context`, or no name if there is no such context.
fn existing<'a>(contexts: &dyn Contexts, context: &'a str) -> &'a str {
    if contexts.exists(context) { context } else { "" }
}

/// An operation in progress, measured as one of the matched families.
///
/// The operation counts as active until this is dropped. Call [`Operation::done`] when it
/// succeeds or [`Operation::failed`] when it fails; dropping it without either records
/// nothing more, which is right for a call the client abandoned.
///
/// What is recorded once it ended is recorded under no context if there is none of the name
/// its client gave. The gauge of those in progress carries that name meanwhile, and ages out.
pub(crate) struct Operation {
    family: &'static Family,
    contexts: Arc<dyn Contexts>,
    active: Open,
    started: Instant,
}

impl Operation {
    /// Starts measuring an operation of `family` on `context`.
    pub(crate) fn start(family: &'static Family, contexts: Arc<dyn Contexts>, context: &str) -> Self {
        Self {
            family,
            active: Open::new(family.active, contexts.node(), context),
            contexts,
            started: Instant::now(),
        }
    }

    /// Returns the labels of what is recorded of the operation: asked when it ends, by when a
    /// node that had not heard of its context has looked it up.
    fn labels(&self) -> [(&'static str, String); 2] {
        let (_, node, context) = &self.active.counted;
        labels(node, existing(&*self.contexts, context))
    }

    /// Records that the operation succeeded, having done `units` units of the family's work.
    pub(crate) fn done(self, units: usize) {
        let seconds = self.started.elapsed().as_secs_f64();
        let labels = self.labels();
        let units = u64::try_from(units).unwrap_or(u64::MAX);
        if let Some(duration) = self.family.duration {
            histogram!(duration, &labels).record(seconds);
        }
        if let Some(count) = self.family.count {
            counter!(count, &labels).increment(units);
        }
    }

    /// Records that the command or the query named `name`, which has a handler, was answered
    /// with the error `code`, or without an error if that is empty.
    pub(crate) fn answered(self, name: &str, code: &str) {
        self.settled(name, code);
    }

    /// Records that a command or a query whose name has no handler was answered with the
    /// error `code`, or without an error if that is empty.
    ///
    /// Its name is the sender's own, and is no label of what is recorded here ([`NAME_LABEL`]).
    pub(crate) fn unhandled(self, code: &str) {
        self.settled("", code);
    }

    fn settled(&self, name: &str, code: &str) {
        let [node, context] = self.labels();
        let seconds = self.started.elapsed().as_secs_f64();
        let name = (NAME_LABEL, name.to_owned());
        if code.is_empty() {
            let labels = [node, context, name];
            if let Some(duration) = self.family.duration {
                histogram!(duration, &labels).record(seconds);
            }
            if let Some(count) = self.family.count {
                counter!(count, &labels).increment(1);
            }
        } else if let Some(errors) = self.family.errors {
            let code = (CODE_LABEL, code_label(code).to_owned());
            counter!(errors, &[node, context, name, code]).increment(1);
        }
    }

    /// Records that the operation failed with `status`.
    pub(crate) fn failed(self, status: &tonic::Status) {
        if let Some(errors) = self.family.errors {
            let [node, context] = self.labels();
            let status = (STATUS_LABEL, crate::observe::status_name(status.code()).to_owned());
            counter!(errors, &[node, context, status]).increment(1);
        }
    }

    /// Records the outcome of a write that was made here or sent on to the leader.
    ///
    /// What the leader did is counted by the leader: of a write sent on, this node records
    /// only how long it took, not the units of work nor the leader's refusal.
    pub(crate) fn settle<T>(self, result: &Result<T, tonic::Status>, written: crate::route::Written, units: usize) {
        match (written, result) {
            (crate::route::Written::Here, _) => self.finish(result, units),
            (crate::route::Written::There, Ok(_)) => self.done(0),
            (crate::route::Written::There, Err(_)) => {}
        }
    }

    /// Records that the append was refused because a condition did not hold, for a frontend
    /// that answers so. The leader counts it, and nobody else.
    pub(crate) fn conflicted(self, written: crate::route::Written) {
        if written == crate::route::Written::Here {
            counter!(APPEND_CONFLICTS, &self.labels()).increment(1);
        }
    }

    /// Records the outcome of the operation: `units` units of work if it succeeded.
    pub(crate) fn finish<T>(self, result: &Result<T, tonic::Status>, units: usize) {
        match result {
            Ok(_) => self.done(units),
            Err(status) => self.failed(status),
        }
    }
}

/// Returns `code` if it is an error code of the protocol, and one name for all others: a
/// handler may answer with any text, and each would be a series of its own.
fn code_label(code: &str) -> &str {
    if is_error_code(code) { code } else { "other" }
}

/// Records that `node` answered the command named `name` from its record.
pub(crate) fn recalled(node: &str, context: &str, name: &str) {
    ready();
    let [node, context] = labels(node, context);
    counter!(COMMANDS_RECALLED, &[node, context, (NAME_LABEL, name.to_owned())]).increment(1);
}

/// An application connected to a context. Dropping it records the disconnect.
pub(crate) struct Application {
    _connection: Open,
    labels: [(&'static str, String); 3],
    connected: Instant,
}

impl Application {
    /// Records that the application `component` connected to `context`.
    pub(crate) fn connected(contexts: &dyn Contexts, context: &str, component: &str) -> Self {
        let [node, existing] = labels(contexts.node(), existing(contexts, context));
        let application = Self {
            _connection: Open::new(CLIENTS_CONNECTED, contexts.node(), context),
            labels: [node, (COMPONENT_LABEL, component.to_owned()), existing],
            connected: Instant::now(),
        };
        counter!(CLIENT_CONNECTS, &application.labels).increment(1);
        application
    }
}

impl Drop for Application {
    fn drop(&mut self) {
        counter!(CLIENT_DISCONNECTS, &self.labels).increment(1);
        histogram!(CLIENT_CONNECTION_DURATION, &self.labels).record(self.connected.elapsed().as_secs_f64());
    }
}

/// What a gauge counts as open or in progress: the gauge, the node, and the context.
type Counted = (&'static str, String, String);

/// How many there are of everything counted by an [`Open`].
#[derive(Debug)]
struct Counts {
    of: HashMap<Counted, u32>,
    /// How many of them there may be before those of which nothing is open are forgotten.
    sweep_at: usize,
}

impl Counts {
    /// The fewest there have to be before any is forgotten: more than the contexts of a node.
    const FEWEST: usize = 2_048;

    /// Returns how many there are of `key`, to be changed.
    ///
    /// A client may name any context, and a node that is not scraped forgets none otherwise.
    /// What is forgotten is what a sweep finds at zero; the next is due when twice as many as
    /// were left have come, so sweeping costs each change little.
    fn entry(&mut self, key: Counted) -> &mut u32 {
        if self.of.len() >= self.sweep_at && !self.of.contains_key(&key) {
            self.of.retain(|_, open| *open > 0);
            self.sweep_at = Self::FEWEST.max(2 * self.of.len());
        }
        self.of.entry(key).or_default()
    }
}

/// Returns the counts of the process.
///
/// The recorder forgets a gauge that did not change for a while, and would start it again
/// from zero when what it counts ends. So the gauges are only ever set to what is counted
/// here, when it changes and at every rendering.
fn counted() -> &'static Mutex<Counts> {
    static COUNTED: OnceLock<Mutex<Counts>> = OnceLock::new();
    COUNTED.get_or_init(|| {
        Mutex::new(Counts {
            of: HashMap::new(),
            sweep_at: Counts::FEWEST,
        })
    })
}

/// Something open or in progress on this node for as long as the value lives, counted by a
/// gauge.
pub(crate) struct Open {
    counted: Counted,
}

impl Open {
    fn new(gauge: &'static str, node: &str, context: &str) -> Self {
        ready();
        let open = Self {
            counted: (gauge, node.to_owned(), context.to_owned()),
        };
        open.count(|open| open.saturating_add(1));
        open
    }

    /// Changes how many there are, and sets the gauge to it.
    fn count(&self, change: impl FnOnce(u32) -> u32) {
        let gauge = gauge!(self.counted.0, &self.labels());
        let key = self.counted.clone();
        let mut counted = counted().lock().unwrap_or_else(PoisonError::into_inner);
        let count = counted.entry(key);
        *count = change(*count);
        // Set under the lock, so that the last change is what the gauge is left at.
        gauge.set(f64::from(*count));
    }

    fn labels(&self) -> [(&'static str, String); 2] {
        let (_, node, context) = &self.counted;
        labels(node, context)
    }

    /// Counts a tracking stream as open until the returned value is dropped.
    pub(crate) fn tracking_stream(node: &str, context: &str) -> Self {
        Self::new(TRACKING_STREAMS, node, context)
    }

    /// Counts a subscription query as open until the returned value is dropped.
    pub(crate) fn subscription_query(node: &str, context: &str) -> Self {
        Self::new(SUBSCRIPTION_QUERIES, node, context)
    }

    /// Counts a persistent stream connection as open until the returned value is dropped.
    pub(crate) fn stream_connection(node: &str, context: &str) -> Self {
        Self::new(STREAM_CONNECTIONS, node, context)
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.count(|open| open.saturating_sub(1));
    }
}

/// The kind of stream an event was delivered on.
#[derive(Clone, Copy)]
pub(crate) enum Delivery {
    /// A tracking stream of aggregate-based events.
    Tracking,
    /// A persistent stream segment.
    Persistent,
    /// A stream of tagged events.
    Tagged,
    /// A source of tagged events, which ends at the head.
    Source,
}

/// Counts `events` events sent to a client.
pub(crate) fn delivered(node: &str, context: &str, kind: Delivery, events: u64) {
    let kind = match kind {
        Delivery::Tracking => "tracking",
        Delivery::Persistent => "persistent",
        Delivery::Tagged => "tagged",
        Delivery::Source => "source",
    };
    let labels = [
        (NODE_LABEL, node.to_owned()),
        (CONTEXT_LABEL, context.to_owned()),
        ("kind", kind.to_owned()),
    ];
    counter!(EVENTS_DELIVERED, &labels).increment(events);
}

/// Records one answered gRPC call.
///
/// Only a method the node serves is a label, given as `served` with its service. Calls to any
/// other path share one series, under an empty service and method: a caller may make up any
/// number of paths, before it is known who it is.
pub(crate) fn rpc(node: &str, served: Option<(&str, &str)>, status: &str, elapsed: Duration) {
    ready();
    let (service, method) = served.unwrap_or_default();
    let labels = [
        (NODE_LABEL, node.to_owned()),
        ("service", service.to_owned()),
        ("method", method.to_owned()),
        ("status", status.to_owned()),
    ];
    counter!(RPC_CALLS, &labels).increment(1);
    histogram!(RPC_DURATION, &labels[..3]).record(elapsed.as_secs_f64());
}

/// Records that `node` asked a client of `context` to connect again, to a node that holds
/// fewer clients of its application.
pub(crate) fn reconnect_requested(node: &str, context: &str) {
    ready();
    counter!(CLIENT_RECONNECT_REQUESTS, &labels(node, context)).increment(1);
}

/// Records that `node` sent a write to `context` on to the context's leader.
pub(crate) fn forwarded(node: &str, context: &str) {
    ready();
    counter!(WRITES_FORWARDED, &labels(node, context)).increment(1);
}

/// Records that `node` sends a write to `context` on again, the first call having failed on
/// its way to the leader or back.
pub(crate) fn resent(node: &str, context: &str) {
    ready();
    counter!(WRITES_RESENT, &labels(node, context)).increment(1);
}

/// Records that `node` could not reach the leader of `context` for a write.
pub(crate) fn unreached(node: &str, context: &str) {
    ready();
    counter!(WRITES_UNREACHED, &labels(node, context)).increment(1);
}

/// Records that the database refused a write of `node` to `context` because the node's
/// term as leader had ended.
pub(crate) fn fenced(node: &str, context: &str) {
    ready();
    counter!(WRITES_FENCED, &labels(node, context)).increment(1);
}

/// The progress of one persistent stream segment, as published at scrape time.
pub(crate) struct SegmentProgress {
    pub(crate) context: String,
    pub(crate) stream: String,
    pub(crate) segment: i32,
    pub(crate) position: i64,
    pub(crate) lag: i64,
    pub(crate) claimed: bool,
}

/// What a scrape reads from the database to set the gauges that describe stored state.
pub(crate) struct Snapshot {
    /// Per context: its name, the number of events, and the number of snapshots stored.
    pub(crate) positions: Vec<(String, i64, i64)>,
    pub(crate) segments: Vec<SegmentProgress>,
    /// This node's database connections in use and idle.
    pub(crate) pool: (u32, u32),
    /// How this node's cache of event bodies was used, and what it holds.
    pub(crate) event_cache: lamport_persistence::EventCacheUsage,
    /// How this node's transactions of appends were written.
    pub(crate) append_paths: lamport_persistence::AppendPaths,
    /// Where this node's streams at the head of a context got their events.
    pub(crate) follower_reads: lamport_persistence::FollowerReads,
    /// Times this node lost its subscription to other nodes' changes.
    pub(crate) interruptions: u64,
    /// Contexts and replication groups this node leads, and the terms as leader of a group
    /// it began, lost, and handed over since it started.
    pub(crate) leadership: (usize, usize, u64, u64, u64),
    /// The commands and the queries at the handlers connected to this node.
    pub(crate) commands: Vec<Queue>,
    pub(crate) queries: Vec<Queue>,
    /// The accepted commands of every node.
    pub(crate) accepted: Vec<AcceptedCount>,
}

/// A gauge of a node by context and name: the gauge, the node, the context, and the name.
type NamedGauge = (&'static str, String, String, String);

/// Sets the gauges by name of `node` to `values`, and those it set before and has no value
/// for now to zero, once. They age out of the rendering after that.
fn set_named(node: &str, values: HashMap<NamedGauge, f64>) {
    static SET: OnceLock<Mutex<HashSet<NamedGauge>>> = OnceLock::new();
    let set = |(gauge, node, context, name): &NamedGauge, value: f64| {
        let [node, context] = labels(node, context);
        gauge!(*gauge, &[node, context, (NAME_LABEL, name.clone())]).set(value);
    };
    let mut before = SET
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    before.retain(|named| {
        let gone = named.1 == node && !values.contains_key(named);
        if gone {
            set(named, 0.0);
        }
        !gone
    });
    for (named, value) in values {
        set(&named, value);
        before.insert(named);
    }
}

/// Sets the gauges of the handlers of commands and queries, and of what waits for them.
#[allow(clippy::cast_precision_loss, reason = "counts stay far below 2^53")]
fn set_requests(node: &str, snapshot: &Snapshot) {
    let of = |gauge, context: &str, name: &str| (gauge, node.to_owned(), context.to_owned(), name.to_owned());
    let mut values = HashMap::new();
    for (queues, handlers, waiting) in [
        (&snapshot.commands, COMMAND_HANDLERS, COMMANDS_WAITING),
        (&snapshot.queries, QUERY_HANDLERS, QUERIES_WAITING),
    ] {
        for queue in queues {
            values.insert(of(handlers, &queue.context, &queue.name), queue.handlers as f64);
            values.insert(of(waiting, &queue.context, &queue.name), queue.waiting as f64);
        }
    }
    for accepted in &snapshot.accepted {
        values.insert(
            of(COMMANDS_ACCEPTED, &accepted.context, &accepted.name),
            accepted.commands as f64,
        );
    }
    set_named(node, values);
}

/// Sets the gauges of what is open and in progress, `existing` being the contexts there are.
///
/// A context that exists goes on reporting zero when nothing is. The gauges of one that was
/// deleted, or never was, age out of the rendering once nothing is open in it.
fn refresh_open<'a>(node: &str, existing: impl Iterator<Item = &'a str>) {
    let existing: HashSet<&str> = existing.collect();
    let mut counted = counted().lock().unwrap_or_else(PoisonError::into_inner);
    counted
        .of
        .retain(|(_, of, context), open| *open > 0 || of != node || existing.contains(context.as_str()));
    for ((gauge, of, context), open) in &counted.of {
        gauge!(*gauge, &labels(of, context)).set(f64::from(*open));
    }
}

/// Has the recorder forget what it keeps for the next scrape only.
///
/// Those are the durations it has not summed up yet and the gauges that aged out. A scrape does
/// the same; this is for a node that is not scraped, where both would only grow.
pub fn upkeep() {
    let _rendered = lamport_telemetry::prometheus().render();
}

/// Renders every metric in the Prometheus text format, after refreshing the gauges that
/// describe stored state from `snapshot`.
#[allow(clippy::cast_precision_loss, reason = "tokens and counts stay far below 2^53")]
pub(crate) fn render(node: &str, snapshot: &Snapshot) -> String {
    ready();
    for (context, events, snapshots) in &snapshot.positions {
        let labels = labels(node, context);
        gauge!(CONTEXT_EVENTS, &labels).set(*events as f64);
        gauge!(CONTEXT_SNAPSHOTS, &labels).set(*snapshots as f64);
    }

    let mut claimed: HashMap<(&str, &str), f64> = HashMap::new();
    for segment in &snapshot.segments {
        let labels = [
            (NODE_LABEL, node.to_owned()),
            (CONTEXT_LABEL, segment.context.clone()),
            ("stream", segment.stream.clone()),
            ("segment", segment.segment.to_string()),
        ];
        gauge!(SEGMENT_POSITION, &labels).set(segment.position as f64);
        gauge!(SEGMENT_LAG, &labels).set(segment.lag as f64);
        *claimed.entry((&segment.context, &segment.stream)).or_default() += f64::from(u8::from(segment.claimed));
    }
    for ((context, stream), count) in claimed {
        let labels = [
            (NODE_LABEL, node.to_owned()),
            (CONTEXT_LABEL, context.to_owned()),
            ("stream", stream.to_owned()),
        ];
        gauge!(SEGMENTS_CLAIMED, &labels).set(count);
    }

    let (in_use, idle) = snapshot.pool;
    gauge!(
        POOL_CONNECTIONS,
        &[(NODE_LABEL, node.to_owned()), ("state", "in_use".to_owned())]
    )
    .set(f64::from(in_use));
    gauge!(
        POOL_CONNECTIONS,
        &[(NODE_LABEL, node.to_owned()), ("state", "idle".to_owned())]
    )
    .set(f64::from(idle));

    let cache = snapshot.event_cache;
    for (result, bodies) in [("held", cache.held), ("read", cache.read), ("missed", cache.missed)] {
        counter!(
            EVENT_CACHE_BODIES,
            &[(NODE_LABEL, node.to_owned()), (RESULT_LABEL, result.to_owned())]
        )
        .absolute(bodies);
    }
    gauge!(EVENT_CACHE_BYTES, &[(NODE_LABEL, node.to_owned())]).set(cache.bytes as f64);

    let paths = snapshot.append_paths;
    for (path, count) in [("statement", paths.statement), ("locked", paths.locked)] {
        let labels = [(NODE_LABEL, node.to_owned()), (PATH_LABEL, path.to_owned())];
        counter!(APPEND_TRANSACTIONS, &labels).absolute(count);
    }

    let reads = snapshot.follower_reads;
    for (source, count) in [
        ("appended", reads.appended),
        ("shared", reads.shared),
        ("database", reads.themselves),
    ] {
        let labels = [(NODE_LABEL, node.to_owned()), (SOURCE_LABEL, source.to_owned())];
        counter!(FOLLOWER_READS, &labels).absolute(count);
    }
    counter!(SHARED_READS, &[(NODE_LABEL, node.to_owned())]).absolute(reads.once);

    counter!(SUBSCRIPTION_INTERRUPTIONS, &[(NODE_LABEL, node.to_owned())]).absolute(snapshot.interruptions);

    let (led, groups_led, elections, losses, handovers) = snapshot.leadership;
    gauge!(GROUPS_LED, &[(NODE_LABEL, node.to_owned())]).set(groups_led as f64);
    counter!(LEADER_HANDOVERS, &[(NODE_LABEL, node.to_owned())]).absolute(handovers);
    gauge!(CONTEXTS_LED, &[(NODE_LABEL, node.to_owned())]).set(led as f64);
    counter!(LEADER_ELECTIONS, &[(NODE_LABEL, node.to_owned())]).absolute(elections);
    counter!(LEADER_LOSSES, &[(NODE_LABEL, node.to_owned())]).absolute(losses);

    set_requests(node, snapshot);

    refresh_open(node, snapshot.positions.iter().map(|(context, ..)| context.as_str()));
    lamport_telemetry::prometheus().render()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use metrics_exporter_prometheus::PrometheusBuilder;
    use metrics_util::MetricKindMask;

    use super::{
        Application, CLIENTS_CONNECTED, COMMAND, Contexts, Open, Operation, STREAM_CONNECTIONS, SUBSCRIPTION_QUERIES,
        TRACKING_STREAMS, code_label, counted, refresh_open,
    };

    /// A node by that name, on which every context exists.
    struct Aging;

    impl Contexts for Aging {
        fn node(&self) -> &'static str {
            "aging"
        }

        fn exists(&self, _context: &str) -> bool {
            true
        }
    }

    /// The recorder forgets a gauge that did not change for a while, and would count it from
    /// zero when it changes again.
    #[test]
    fn what_stays_open_for_longer_than_an_unchanged_gauge_is_kept_goes_on_being_counted() {
        let kept = Duration::from_millis(1);
        let recorder = PrometheusBuilder::new()
            .idle_timeout(MetricKindMask::GAUGE, Some(kept))
            .build_recorder();
        let rendered = recorder.handle();
        let gauges = [
            COMMAND.active,
            SUBSCRIPTION_QUERIES,
            TRACKING_STREAMS,
            STREAM_CONNECTIONS,
            CLIENTS_CONNECTED,
        ];
        let read = |existing: &[&str]| {
            for _ in 0..3 {
                refresh_open("aging", existing.iter().copied());
                rendered.render();
                std::thread::sleep(kept * 5);
            }
            refresh_open("aging", existing.iter().copied());
            let text = rendered.render();
            gauges.map(|gauge| {
                let series = format!("{gauge}{{node=\"aging\",context=\"orders\"}} ");
                let value = text.lines().find_map(|line| line.strip_prefix(&series))?;
                value.parse::<f64>().ok()
            })
        };

        metrics::with_local_recorder(&recorder, || {
            let open = (
                Operation::start(&COMMAND, Arc::new(Aging), "orders"),
                Open::subscription_query("aging", "orders"),
                Open::tracking_stream("aging", "orders"),
                Open::stream_connection("aging", "orders"),
                Application::connected(&Aging, "orders", "app"),
            );
            assert_eq!(read(&["orders"]), [Some(1.0); 5]);
            // Its context may be deleted before it ends.
            assert_eq!(read(&[]), [Some(1.0); 5]);
            drop(open);
            assert_eq!(read(&["orders"]), [Some(0.0); 5]);
            assert_eq!(read(&[]), [None; 5]);
        });
    }

    /// Without a scrape nothing else removes what is counted no more.
    #[test]
    fn what_was_open_is_forgotten_though_nobody_scrapes() {
        let of_this_test = || {
            let counted = counted().lock().unwrap();
            counted.of.iter().filter(|((_, node, _), _)| node == "sweeping").count()
        };
        let open: Vec<Open> = (0..100)
            .map(|number| Open::tracking_stream("sweeping", &format!("open-{number}")))
            .collect();
        for number in 0..10_000 {
            drop(Open::tracking_stream("sweeping", &format!("made-up-{number}")));
        }
        assert!(of_this_test() < 2_500, "{} are remembered", of_this_test());
        let counted = counted().lock().unwrap();
        let still_open = counted
            .of
            .iter()
            .filter(|((_, node, _), open)| node == "sweeping" && **open == 1);
        assert_eq!(still_open.count(), open.len());
    }

    #[test]
    fn a_code_that_is_not_the_protocols_shares_one_label_with_all_others() {
        assert_eq!(code_label("AXONIQ-4002"), "AXONIQ-4002");
        assert_eq!(code_label("AXONIQ-11000"), "AXONIQ-11000");
        assert_eq!(code_label("AXONIQ-0001"), "AXONIQ-0001");
        let made_up = [
            "AXONIQ-",
            "AXONIQ-123456",
            "AXONIQ-40x",
            "order-17",
            "4002",
            // Of the form of a code, and no code.
            "AXONIQ-7777",
            "AXONIQ-1",
            "AXONIQ-04002",
            "AXONIQ-+4002",
        ];
        for made_up in made_up {
            assert_eq!(code_label(made_up), "other", "{made_up}");
        }
    }
}

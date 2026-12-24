//! What a run is told: the target to load and the profile of scenarios to run against it.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::Error;

/// Where a target reports its version: a path under its HTTP endpoints that answers with
/// JSON, and where in that JSON the version is.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct VersionSource {
    /// Path under the target's `http`.
    pub(crate) path: String,
    /// JSON pointer to the version in the answer, such as `/version`.
    pub(crate) pointer: String,
}

/// The server under test and how to reach and manage it.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Target {
    /// Short name of the target, used in report file names.
    pub(crate) name: String,
    /// What is being tested, such as an image reference, recorded in the report.
    pub(crate) description: String,
    /// gRPC endpoints of the target's nodes. Connections are spread over them.
    pub(crate) grpc: Vec<String>,
    /// Base URL of one node's HTTP endpoints, for managing contexts.
    pub(crate) http: String,
    /// Path, under `http`, that answers with a success status once the target serves.
    pub(crate) health: String,
    /// Where the target reports its version.
    pub(crate) version: VersionSource,
    /// Name of the node that is to hold the contexts a run creates.
    #[serde(default = "default_node")]
    pub(crate) node: String,
    /// Context every scenario runs in. It is deleted and created anew for each scenario.
    ///
    /// One fixed name is used, not one per scenario, because a target may limit how many
    /// contexts it allows.
    #[serde(default = "default_context")]
    pub(crate) context: String,
    /// Whether the target must be initialized before contexts can be created.
    #[serde(default)]
    pub(crate) initialize: bool,
    /// Token to present on every call, if the target requires one.
    #[serde(default)]
    pub(crate) token: Option<String>,
    /// `PromQL` queries, by label, that describe the target's resource use during a scenario.
    ///
    /// `$window` in a query is replaced by the scenario's measured duration, such as `30s`.
    #[serde(default)]
    pub(crate) resources: BTreeMap<String, String>,
}

fn default_context() -> String {
    "loadtest".to_owned()
}

fn default_node() -> String {
    "node".to_owned()
}

/// A named list of scenarios with the phases they share.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Profile {
    /// Name of the profile, recorded in the report.
    pub(crate) name: String,
    /// Seconds each scenario runs before measuring starts, to let the target warm up.
    pub(crate) warmup_seconds: u64,
    /// Seconds each scenario is measured for.
    pub(crate) measure_seconds: u64,
    /// The scenarios, run one after another, each in a fresh context.
    #[serde(rename = "scenario")]
    pub(crate) scenarios: Vec<Scenario>,
}

/// One scenario: a name and the workload it runs.
///
/// Unknown parameters are rejected by the workload's own parameter struct; this struct
/// cannot reject them itself because it shares its table with the workload.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct Scenario {
    /// Name of the scenario, unique within the profile.
    pub(crate) name: String,
    /// The workload and its parameters.
    #[serde(flatten)]
    pub(crate) workload: Workload,
}

/// A workload and its parameters.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub(crate) enum Workload {
    /// Writers append batches of events.
    Append(Append),
    /// Writers load an aggregate by replaying its events, then append its next event.
    EventSourcing(EventSourcing),
    /// Subscribers read a pre-loaded store from its first event to its last.
    CatchUp(CatchUp),
    /// Writers append at a fixed rate while subscribers tail the stream; measures the time
    /// from appending an event to receiving it.
    LiveStream(LiveStream),
    /// Writers read the tagged events of an entity and append on the condition that none
    /// was added in between.
    TaggedAppend(TaggedAppend),
}

/// Parameters of the append workload.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Append {
    /// Number of concurrent writers.
    pub(crate) writers: usize,
    /// Appends per second across all writers, or absent to append as fast as possible.
    #[serde(default)]
    pub(crate) rate: Option<f64>,
    /// Events per append.
    pub(crate) batch: usize,
    /// Size of each event's payload in bytes.
    pub(crate) payload_bytes: usize,
    /// Whether each writer appends to aggregates of its own, which makes the server check
    /// sequence numbers, or appends events that belong to no aggregate.
    #[serde(default)]
    pub(crate) aggregates: bool,
}

/// Parameters of the event-sourcing workload.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct EventSourcing {
    /// Number of concurrent writers. Each owns its share of the aggregates.
    pub(crate) writers: usize,
    /// Load-and-append cycles per second across all writers, or absent for as fast as possible.
    #[serde(default)]
    pub(crate) rate: Option<f64>,
    /// Number of aggregates.
    pub(crate) aggregates: usize,
    /// Events each aggregate has before measuring starts.
    pub(crate) history: usize,
    /// Size of each event's payload in bytes.
    pub(crate) payload_bytes: usize,
}

/// Parameters of the catch-up workload.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CatchUp {
    /// Events stored before the subscribers start.
    pub(crate) events: usize,
    /// Number of concurrent subscribers, each reading everything.
    pub(crate) subscribers: usize,
    /// Events a subscriber lets the server send before it grants more.
    pub(crate) permits: i64,
    /// Size of each event's payload in bytes.
    pub(crate) payload_bytes: usize,
}

/// Parameters of the live-stream workload.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LiveStream {
    /// Number of concurrent writers.
    pub(crate) writers: usize,
    /// Events appended per second across all writers.
    pub(crate) rate: f64,
    /// Number of subscribers tailing the stream.
    pub(crate) subscribers: usize,
    /// Size of each event's payload in bytes. At least 8, which carry the send time.
    pub(crate) payload_bytes: usize,
}

/// Parameters of the tagged-append workload.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TaggedAppend {
    /// Number of concurrent writers. Each owns its share of the entities.
    pub(crate) writers: usize,
    /// Read-and-append cycles per second across all writers, or absent for as fast as possible.
    #[serde(default)]
    pub(crate) rate: Option<f64>,
    /// Number of entities, each identified by a tag.
    pub(crate) entities: usize,
    /// Events each entity has before load starts. They are stored in turn, an event of every
    /// entity before the next of any, so that an entity's events lie apart in the store.
    #[serde(default)]
    pub(crate) history: usize,
    /// The steps of the cycle that are run and measured.
    #[serde(default)]
    pub(crate) steps: Steps,
    /// Size of each event's payload in bytes.
    pub(crate) payload_bytes: usize,
}

/// The steps of a tagged read-and-append cycle a scenario runs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Steps {
    /// Read the entity's events, then append on the condition that none was added.
    #[default]
    Cycle,
    /// Read only: histories keep the length they were given.
    Source,
    /// Append only, on the condition that none was added since the writer's last append to
    /// the entity, whose answer gives the marker. A writer reads an entity once, unmeasured,
    /// before its first append to it.
    Append,
}

/// Reads and parses a TOML file.
pub(crate) fn load<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<T, Error> {
    let text = std::fs::read_to_string(path).map_err(|source| Error::Read {
        path: path.to_owned(),
        source,
    })?;
    toml::from_str(&text).map_err(|source| Error::Parse {
        path: path.to_owned(),
        source: Box::new(source),
    })
}

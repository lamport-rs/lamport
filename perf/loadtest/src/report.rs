//! The outcome of a run: a JSON document for tools and a Markdown summary for people.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use serde::Serialize;

use crate::config::{Scenario, Target};
use crate::stats::OperationSummary;

/// Everything a run measured, with what is needed to reproduce and compare it.
#[derive(Debug, Serialize)]
pub(crate) struct Report {
    /// Version of the report's layout, raised when fields change meaning.
    pub(crate) format: u32,
    /// When the run started, in UTC.
    pub(crate) started_at: String,
    /// What the run was told about its conditions, such as the image under test.
    pub(crate) conditions: BTreeMap<String, String>,
    pub(crate) target: TargetInfo,
    pub(crate) environment: Environment,
    pub(crate) profile: ProfileInfo,
    pub(crate) scenarios: Vec<ScenarioReport>,
}

#[derive(Debug, Serialize)]
pub(crate) struct TargetInfo {
    pub(crate) name: String,
    pub(crate) description: String,
    /// Version the target reported about itself.
    pub(crate) version: String,
    pub(crate) nodes: usize,
}

impl TargetInfo {
    pub(crate) fn new(target: &Target, version: String) -> Self {
        Self {
            name: target.name.clone(),
            description: target.description.clone(),
            version,
            nodes: target.grpc.len(),
        }
    }
}

/// Where the load generator ran. Results from different environments are not comparable.
#[derive(Debug, Serialize)]
pub(crate) struct Environment {
    pub(crate) os: &'static str,
    pub(crate) architecture: &'static str,
    pub(crate) logical_cpus: usize,
    pub(crate) cpu_model: String,
    pub(crate) memory_mib: u64,
    pub(crate) kernel: String,
    /// The CPUs the load generator was allowed to run on, as the kernel lists them.
    pub(crate) allowed_cpus: String,
    /// The threads the load ran on, which is fewer than the machine's CPUs.
    pub(crate) worker_threads: usize,
    pub(crate) load_generator: &'static str,
}

impl Environment {
    pub(crate) fn detect() -> Self {
        Self {
            os: std::env::consts::OS,
            architecture: std::env::consts::ARCH,
            // Counted from the machine, not from what this process may run on.
            logical_cpus: std::fs::read_to_string("/proc/cpuinfo").map_or(0, |cpus| {
                cpus.lines().filter(|line| line.starts_with("processor")).count()
            }),
            cpu_model: field("/proc/cpuinfo", "model name").unwrap_or_else(unknown),
            memory_mib: field("/proc/meminfo", "MemTotal")
                .and_then(|total| total.split_whitespace().next()?.parse::<u64>().ok())
                .map_or(0, |kib| kib / 1024),
            kernel: std::fs::read_to_string("/proc/sys/kernel/osrelease")
                .map_or_else(|_| unknown(), |release| release.trim().to_owned()),
            allowed_cpus: field("/proc/self/status", "Cpus_allowed_list").unwrap_or_else(unknown),
            worker_threads: crate::WORKER_THREADS,
            load_generator: concat!("lamport-loadtest ", env!("CARGO_PKG_VERSION")),
        }
    }
}

fn unknown() -> String {
    "unknown".to_owned()
}

/// Returns the value of the first `name: value` line of a file under `/proc`.
fn field(path: &str, name: &str) -> Option<String> {
    let text = std::fs::read_to_string(path).ok()?;
    text.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        (key.trim() == name).then(|| value.trim().to_owned())
    })
}

#[derive(Debug, Serialize)]
pub(crate) struct ProfileInfo {
    pub(crate) name: String,
    pub(crate) warmup_seconds: u64,
    pub(crate) measure_seconds: u64,
}

/// What one scenario measured.
#[derive(Debug, Serialize)]
pub(crate) struct ScenarioReport {
    /// The scenario as configured, so the report says exactly what was run.
    pub(crate) scenario: Scenario,
    pub(crate) operations: Vec<OperationSummary>,
    /// The target's resource use over the measuring window, by label, where it could be read.
    pub(crate) resources: BTreeMap<String, f64>,
}

impl Report {
    /// Renders the title and the table of what was run, where, and under which conditions.
    fn heading(&self) -> String {
        let mut text = String::new();
        // Writing to a `String` cannot fail.
        let _ = writeln!(text, "# Performance baseline: {}\n", self.target.name);
        let _ = writeln!(text, "| | |\n| --- | --- |");
        let _ = writeln!(text, "| Target | {} |", self.target.description);
        let _ = writeln!(text, "| Target version | {} |", self.target.version);
        let _ = writeln!(text, "| Nodes | {} |", self.target.nodes);
        let _ = writeln!(text, "| Started | {} |", self.started_at);
        let _ = writeln!(
            text,
            "| Profile | {} ({} s warm-up, {} s measured per scenario) |",
            self.profile.name, self.profile.warmup_seconds, self.profile.measure_seconds
        );
        let _ = writeln!(
            text,
            "| Load generator | {}, {} worker threads on CPUs {} |",
            self.environment.load_generator, self.environment.worker_threads, self.environment.allowed_cpus
        );
        let _ = writeln!(
            text,
            "| Machine | {}, {} logical CPUs, {} MiB, {}/{} {} |",
            self.environment.cpu_model,
            self.environment.logical_cpus,
            self.environment.memory_mib,
            self.environment.os,
            self.environment.architecture,
            self.environment.kernel
        );
        for (name, value) in &self.conditions {
            let _ = writeln!(text, "| {name} | {value} |");
        }
        text.push('\n');
        text
    }

    /// Renders the report as a Markdown summary.
    pub(crate) fn markdown(&self) -> String {
        let mut text = self.heading();
        let _ = writeln!(
            text,
            "Latencies are in milliseconds. For scenarios with a fixed rate they are measured from when \
             an operation was due, so they include any time it waited behind earlier ones.\n"
        );

        let _ = writeln!(
            text,
            "| Scenario | Operation | ops/s | units/s | p50 | p90 | p99 | p99.9 | max | errors |"
        );
        let _ = writeln!(
            text,
            "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
        );
        for scenario in &self.scenarios {
            for operation in &scenario.operations {
                let errors: u64 = operation.errors.values().sum();
                let latency = &operation.latency_ms;
                let _ = writeln!(
                    text,
                    "| {} | {} | {:.0} | {:.0} | {:.2} | {:.2} | {:.2} | {:.2} | {:.2} | {} |",
                    scenario.scenario.name,
                    operation.operation,
                    operation.per_second,
                    operation.units_per_second,
                    latency.p50,
                    latency.p90,
                    latency.p99,
                    latency.p999,
                    latency.max,
                    errors
                );
            }
        }

        let rows: Vec<(&str, &BTreeMap<String, f64>)> = self
            .scenarios
            .iter()
            .map(|scenario| (scenario.scenario.name.as_str(), &scenario.resources))
            .collect();
        text.push_str(&resource_tables(&rows));

        let _ = writeln!(text, "\n## Scenarios\n");
        for scenario in &self.scenarios {
            let parameters = toml::to_string(&scenario.scenario).unwrap_or_default();
            let _ = writeln!(text, "### {}\n\n```toml\n{}```\n", scenario.scenario.name, parameters);
        }
        text
    }
}

/// Separates the group from the name in a resource's label, as in `Database / log bytes`.
pub(crate) const GROUP_SEPARATOR: &str = " / ";

/// Renders what the scenarios in `rows` used, each row a scenario's name and its resources.
///
/// A resource whose label names a group, as in `Database / log bytes`, is shown in a table
/// of that group, under the rest of its label. The others share one table.
fn resource_tables(rows: &[(&str, &BTreeMap<String, f64>)]) -> String {
    // The columns of each table by group, the resources without a group first.
    let mut groups: BTreeMap<&str, BTreeMap<&str, &str>> = BTreeMap::new();
    for label in rows.iter().flat_map(|(_, resources)| resources.keys()) {
        let (group, name) = label.split_once(GROUP_SEPARATOR).unwrap_or(("", label));
        groups.entry(group).or_default().insert(name, label);
    }
    let mut text = String::new();
    for (group, columns) in &groups {
        let title = if group.is_empty() {
            "Resource use".to_owned()
        } else {
            (*group).to_owned()
        };
        let names: Vec<&str> = columns.keys().copied().collect();
        // Writing to a `String` cannot fail.
        let _ = writeln!(text, "\n## {title} while measuring\n");
        let _ = writeln!(text, "| Scenario | {} |", names.join(" | "));
        let _ = writeln!(text, "| --- |{}", " ---: |".repeat(names.len()));
        for (scenario, resources) in rows {
            let cells: Vec<String> = columns
                .values()
                .map(|label| {
                    resources
                        .get(*label)
                        .map_or_else(|| "–".to_owned(), |value| format!("{value:.2}"))
                })
                .collect();
            let _ = writeln!(text, "| {scenario} | {} |", cells.join(" | "));
        }
    }
    text
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::resource_tables;

    #[test]
    fn resources_named_with_a_group_get_a_table_of_their_group() {
        let resources = |entries: &[(&str, f64)]| -> BTreeMap<String, f64> {
            entries
                .iter()
                .map(|(label, value)| ((*label).to_owned(), *value))
                .collect()
        };
        let append = resources(&[
            ("target CPU (cores, avg)", 1.5),
            ("Database / log (MiB per s)", 12.25),
            ("Database / checkpoints requested", 1.0),
        ]);
        let read = resources(&[("target CPU (cores, avg)", 0.5), ("Database / log (MiB per s)", 0.0)]);

        assert_eq!(
            resource_tables(&[("append", &append), ("read", &read)]),
            "\n## Resource use while measuring\n\n\
             | Scenario | target CPU (cores, avg) |\n\
             | --- | ---: |\n\
             | append | 1.50 |\n\
             | read | 0.50 |\n\
             \n## Database while measuring\n\n\
             | Scenario | checkpoints requested | log (MiB per s) |\n\
             | --- | ---: | ---: |\n\
             | append | 1.00 | 12.25 |\n\
             | read | – | 0.00 |\n"
        );
    }

    #[test]
    fn scenarios_that_used_nothing_get_no_table() {
        assert_eq!(resource_tables(&[("append", &BTreeMap::new())]), "");
    }
}

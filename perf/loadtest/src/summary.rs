//! Several runs of one target and profile, read back and put side by side.
//!
//! One run can be off by whatever else the machine did meanwhile. The summary gives the
//! median of every figure over the runs and how far the runs lie apart, which says how
//! much of a difference between two targets is worth believing.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::Error;

/// The figures of one operation of one scenario, one entry per run.
#[derive(Debug, Default)]
struct Samples {
    per_second: Vec<f64>,
    units_per_second: Vec<f64>,
    p50: Vec<f64>,
    p99: Vec<f64>,
    max: Vec<f64>,
    errors: u64,
}

fn read(path: &Path) -> Result<Value, Error> {
    let text = std::fs::read_to_string(path).map_err(|source| Error::Read {
        path: path.to_owned(),
        source,
    })?;
    serde_json::from_str(&text).map_err(|error| Error::Report {
        path: path.to_owned(),
        reason: error.to_string(),
    })
}

/// Returns the middle value, or the mean of the two middle values.
fn median(values: &[f64]) -> f64 {
    let mut sorted = values.to_vec();
    sorted.sort_by(f64::total_cmp);
    let middle = sorted.len() / 2;
    match sorted.len() {
        0 => 0.0,
        length if length % 2 == 1 => sorted[middle],
        _ => f64::midpoint(sorted[middle - 1], sorted[middle]),
    }
}

fn least(values: &[f64]) -> f64 {
    values.iter().copied().fold(f64::INFINITY, f64::min)
}

fn most(values: &[f64]) -> f64 {
    values.iter().copied().fold(f64::NEG_INFINITY, f64::max)
}

/// Returns how far the runs lie apart, as a percentage of their median.
fn spread(values: &[f64]) -> f64 {
    let median = median(values);
    if median > 0.0 {
        (most(values) - least(values)) / median * 100.0
    } else {
        0.0
    }
}

/// Scenario and operation, which is what a row of the summary is about.
type Key = (String, String);

/// The figures of every operation over the runs.
#[derive(Debug, Default)]
struct Gathered {
    /// The operations in the order of the first report, which is the order of the profile.
    order: Vec<Key>,
    samples: BTreeMap<Key, Samples>,
    /// Cores the load generator used, by scenario, one entry per run.
    own_cpu: BTreeMap<String, Vec<f64>>,
    /// Cores the target's containers used, by container and scenario, one entry per run.
    container_cpu: BTreeMap<String, BTreeMap<String, Vec<f64>>>,
    /// The resources whose label names a group, by group, name and scenario, one entry per run.
    grouped: BTreeMap<String, BTreeMap<String, BTreeMap<String, Vec<f64>>>>,
}

/// Gathers the figures of every operation over the runs.
fn collect(reports: &[(&PathBuf, Value)]) -> Gathered {
    let mut order: Vec<Key> = Vec::new();
    let mut samples: BTreeMap<Key, Samples> = BTreeMap::new();
    let mut own_cpu: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    let mut container_cpu: BTreeMap<String, BTreeMap<String, Vec<f64>>> = BTreeMap::new();
    let mut grouped: BTreeMap<String, BTreeMap<String, BTreeMap<String, Vec<f64>>>> = BTreeMap::new();
    for (_, report) in reports {
        for scenario in report["scenarios"].as_array().into_iter().flatten() {
            let name = scenario["scenario"]["name"].as_str().unwrap_or_default();
            if let Some(cores) = scenario["resources"][crate::OWN_CPU].as_f64() {
                own_cpu.entry(name.to_owned()).or_default().push(cores);
            }
            for (label, value) in scenario["resources"].as_object().into_iter().flatten() {
                if let Some((group, resource)) = label.split_once(crate::report::GROUP_SEPARATOR)
                    && let Some(value) = value.as_f64()
                {
                    let resources = grouped.entry(group.to_owned()).or_default();
                    let scenarios = resources.entry(resource.to_owned()).or_default();
                    scenarios.entry(name.to_owned()).or_default().push(value);
                }
                let Some(container) = label.strip_suffix(crate::container::CPU) else {
                    continue;
                };
                if let Some(cores) = value.as_f64() {
                    let scenarios = container_cpu.entry(container.trim_end().to_owned()).or_default();
                    scenarios.entry(name.to_owned()).or_default().push(cores);
                }
            }
            for operation in scenario["operations"].as_array().into_iter().flatten() {
                let key = (
                    name.to_owned(),
                    operation["operation"].as_str().unwrap_or_default().to_owned(),
                );
                if !order.contains(&key) {
                    order.push(key.clone());
                }
                let entry = samples.entry(key).or_default();
                let figure = |value: &Value| value.as_f64().unwrap_or_default();
                entry.per_second.push(figure(&operation["per_second"]));
                entry.units_per_second.push(figure(&operation["units_per_second"]));
                entry.p50.push(figure(&operation["latency_ms"]["p50"]));
                entry.p99.push(figure(&operation["latency_ms"]["p99"]));
                entry.max.push(figure(&operation["latency_ms"]["max"]));
                entry.errors += operation["errors"]
                    .as_object()
                    .into_iter()
                    .flatten()
                    .filter_map(|(_, count)| count.as_u64())
                    .sum::<u64>();
            }
        }
    }
    Gathered {
        order,
        samples,
        own_cpu,
        container_cpu,
        grouped,
    }
}

/// Writes the table of operations, the CPU use of the load generator and the target, and the
/// resources that name a group.
fn table(summary: &mut String, gathered: &Gathered) {
    let Gathered {
        order,
        samples,
        own_cpu,
        container_cpu,
        grouped,
    } = gathered;
    let mut scenarios: Vec<&String> = Vec::new();
    for (scenario, _) in order {
        if !scenarios.contains(&scenario) {
            scenarios.push(scenario);
        }
    }
    // Writing to a `String` cannot fail.
    let _ = writeln!(
        summary,
        "| Scenario | Operation | ops/s | ops/s range | spread | units/s | p50 | p99 | p99 range | max | errors |"
    );
    let _ = writeln!(
        summary,
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    );
    for key in order {
        let Some(entry) = samples.get(key) else { continue };
        let _ = writeln!(
            summary,
            "| {} | {} | {:.0} | {:.0}–{:.0} | {:.1}% | {:.0} | {:.2} | {:.2} | {:.2}–{:.2} | {:.2} | {} |",
            key.0,
            key.1,
            median(&entry.per_second),
            least(&entry.per_second),
            most(&entry.per_second),
            spread(&entry.per_second),
            median(&entry.units_per_second),
            median(&entry.p50),
            median(&entry.p99),
            least(&entry.p99),
            most(&entry.p99),
            most(&entry.max),
            entry.errors
        );
    }

    if !own_cpu.is_empty() {
        let _ = writeln!(
            summary,
            "\n## Load generator CPU\n\nCores the load generator used, of the {} it runs on. Where this \
             comes close to all of them, the load generator set the pace and the figure is a lower \
             bound on what the target can do.\n",
            crate::WORKER_THREADS
        );
        let _ = writeln!(
            summary,
            "| Scenario | cores, median | highest run |\n| --- | ---: | ---: |"
        );
        for scenario in &scenarios {
            if let Some(cores) = own_cpu.get(*scenario) {
                let _ = writeln!(summary, "| {scenario} | {:.2} | {:.2} |", median(cores), most(cores));
            }
        }
    }

    if !container_cpu.is_empty() {
        let _ = writeln!(
            summary,
            "\n## Target CPU\n\nCores each container of the target used, median over the runs. Where this \
             comes close to what the container is limited to, its CPU set the pace.\n"
        );
        let names: Vec<&str> = container_cpu.keys().map(String::as_str).collect();
        let _ = writeln!(summary, "| Scenario | {} |", names.join(" | "));
        let _ = writeln!(summary, "| --- |{}", " ---: |".repeat(names.len()));
        for scenario in &scenarios {
            let cells: Vec<String> = container_cpu
                .values()
                .map(|cores| {
                    cores
                        .get(*scenario)
                        .map_or_else(|| "–".to_owned(), |cores| format!("{:.2}", median(cores)))
                })
                .collect();
            let _ = writeln!(summary, "| {scenario} | {} |", cells.join(" | "));
        }
    }

    for (group, resources) in grouped {
        let _ = writeln!(summary, "\n## {group} while measuring\n\nMedian over the runs.\n");
        let names: Vec<&str> = resources.keys().map(String::as_str).collect();
        let _ = writeln!(summary, "| Scenario | {} |", names.join(" | "));
        let _ = writeln!(summary, "| --- |{}", " ---: |".repeat(names.len()));
        for scenario in &scenarios {
            let cells: Vec<String> = resources
                .values()
                .map(|values| {
                    values
                        .get(*scenario)
                        .map_or_else(|| "–".to_owned(), |values| format!("{:.2}", median(values)))
                })
                .collect();
            let _ = writeln!(summary, "| {scenario} | {} |", cells.join(" | "));
        }
    }
}

/// Renders the summary of the reports at `paths` as Markdown.
pub(crate) fn of(paths: &[PathBuf]) -> Result<String, Error> {
    let mut reports = Vec::with_capacity(paths.len());
    for path in paths {
        reports.push((path, read(path)?));
    }
    let Some((first_path, first)) = reports.first() else {
        return Err(Error::Usage("there is no report to summarize".to_owned()));
    };
    // Runs of different targets or profiles do not measure the same thing.
    for (path, report) in &reports {
        for key in ["target", "profile"] {
            if report[key] != first[key] {
                return Err(Error::Report {
                    path: (*path).clone(),
                    reason: format!("its {key} differs from that of {}", first_path.display()),
                });
            }
        }
    }

    let gathered = collect(&reports);

    let text = |value: &Value| value.as_str().unwrap_or("unknown").to_owned();
    let mut summary = String::new();
    // Writing to a `String` cannot fail.
    let _ = writeln!(
        summary,
        "# Performance summary: {}, {} runs\n",
        text(&first["target"]["name"]),
        reports.len()
    );
    let _ = writeln!(summary, "| | |\n| --- | --- |");
    let _ = writeln!(summary, "| Target | {} |", text(&first["target"]["description"]));
    let _ = writeln!(summary, "| Target version | {} |", text(&first["target"]["version"]));
    let _ = writeln!(
        summary,
        "| Profile | {} ({} s warm-up, {} s measured per scenario) |",
        text(&first["profile"]["name"]),
        first["profile"]["warmup_seconds"],
        first["profile"]["measure_seconds"]
    );
    let environment = &first["environment"];
    let _ = writeln!(
        summary,
        "| Load generator | {}, {} worker threads on CPUs {} |",
        text(&environment["load_generator"]),
        environment["worker_threads"],
        text(&environment["allowed_cpus"])
    );
    let _ = writeln!(
        summary,
        "| Machine | {}, {} logical CPUs, {} MiB, {}/{} {} |",
        text(&environment["cpu_model"]),
        environment["logical_cpus"],
        environment["memory_mib"],
        text(&environment["os"]),
        text(&environment["architecture"]),
        text(&environment["kernel"])
    );
    for (name, value) in first["conditions"].as_object().into_iter().flatten() {
        // What differs from run to run is in the runs' own reports.
        if reports.iter().all(|(_, report)| &report["conditions"][name] == value) {
            let _ = writeln!(summary, "| {name} | {} |", text(value));
        }
    }
    let _ = writeln!(summary, "\nRuns:\n");
    for (path, report) in &reports {
        let file = path
            .file_name()
            .map_or_else(|| path.display().to_string(), |name| name.display().to_string());
        let _ = writeln!(summary, "- `{file}`, started {}", text(&report["started_at"]));
    }
    let _ = writeln!(
        summary,
        "\nEvery figure is the median over the runs; ranges are the lowest and the highest run. \
         Spread is that range of ops/s as a percentage of the median: a difference between two \
         targets that is smaller than their spreads is not a finding. Latencies are in \
         milliseconds; max is the worst of all runs.\n"
    );
    table(&mut summary, &gathered);
    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn median_of_an_odd_and_an_even_number_of_runs() {
        assert!((median(&[3.0, 1.0, 2.0]) - 2.0).abs() < f64::EPSILON);
        assert!((median(&[4.0, 1.0, 2.0, 3.0]) - 2.5).abs() < f64::EPSILON);
    }

    #[test]
    fn spread_is_the_range_as_a_share_of_the_median() {
        assert!((spread(&[90.0, 100.0, 110.0]) - 20.0).abs() < 1e-9);
        assert!(spread(&[0.0, 0.0]).abs() < f64::EPSILON);
    }

    #[test]
    fn the_summary_gives_the_cpu_of_every_container() {
        let report = |lamport: f64, database: f64| {
            serde_json::json!({"scenarios": [{
                "scenario": {"name": "append"},
                "operations": [{"operation": "append"}],
                "resources": {
                    "lamport container CPU (cores, avg)": lamport,
                    "database container CPU (cores, avg)": database,
                },
            }]})
        };
        let path = PathBuf::from("report.json");
        let reports = [
            (&path, report(1.0, 0.5)),
            (&path, report(1.2, 0.7)),
            (&path, report(1.1, 1.9)),
        ];
        let mut summary = String::new();
        table(&mut summary, &collect(&reports));
        assert!(
            summary.contains("| Scenario | database | lamport |\n| --- | ---: | ---: |\n| append | 0.70 | 1.10 |"),
            "{summary}"
        );
    }

    #[test]
    fn the_summary_gives_the_median_of_every_resource_that_names_a_group() {
        let report = |bytes: f64, checkpoints: f64| {
            serde_json::json!({"scenarios": [
                {
                    "scenario": {"name": "append"},
                    "operations": [{"operation": "append"}],
                    "resources": {
                        "Database / log (bytes per event)": bytes,
                        "Database / checkpoints": checkpoints,
                        "database size (MiB, max)": 10.0,
                    },
                },
                {
                    "scenario": {"name": "read"},
                    "operations": [{"operation": "source"}],
                    "resources": {"Database / checkpoints": 0.0},
                },
            ]})
        };
        let path = PathBuf::from("report.json");
        let reports = [
            (&path, report(1500.0, 1.0)),
            (&path, report(1700.0, 3.0)),
            (&path, report(1600.0, 2.0)),
        ];
        let mut summary = String::new();
        table(&mut summary, &collect(&reports));
        assert!(
            summary.contains(
                "\n## Database while measuring\n\nMedian over the runs.\n\n\
                 | Scenario | checkpoints | log (bytes per event) |\n\
                 | --- | ---: | ---: |\n\
                 | append | 2.00 | 1600.00 |\n\
                 | read | 0.00 | – |\n"
            ),
            "{summary}"
        );
        assert!(!summary.contains("database size"), "{summary}");
    }
}

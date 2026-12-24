//! Load generator for the event-side client protocol.
//!
//! Runs a profile of scenarios against a target, one after another, each in a fresh
//! context. While it runs it serves its own metrics for Prometheus; when it ends it writes
//! a JSON report and a Markdown summary.
//!
//! ```text
//! lamport-loadtest --target perf/targets/<target>.toml --profile perf/profiles/baseline.toml
//! ```

mod config;
mod container;
mod report;
mod stats;
mod summary;
mod target;
mod workload;

use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use metrics_exporter_prometheus::PrometheusBuilder;

use crate::config::{Profile, Scenario, Target};
use crate::container::Container;
use crate::report::{Environment, ProfileInfo, Report, ScenarioReport, TargetInfo};
use crate::stats::Stats;
use crate::target::Server;

/// Upper bounds, in seconds, of the latency buckets served to Prometheus.
///
/// Spaced roughly 2.5x apart from 100 microseconds to 10 seconds, which covers a local
/// append at the low end and a stalled target at the high end.
const LATENCY_BUCKETS: [f64; 16] = [
    0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// How long after a scenario its metrics are left for Prometheus to scrape before the
/// target's resource use is queried.
const SCRAPE_SETTLE: Duration = Duration::from_secs(6);

/// How many threads run the load, whatever the machine has.
///
/// A fixed number keeps the load generator's own capacity the same from one machine to the
/// next, and leaves the other cores to the target it shares the machine with.
pub(crate) const WORKER_THREADS: usize = 4;

/// Failure of a run.
#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("cannot read {path}: {source}")]
    Read { path: PathBuf, source: std::io::Error },
    #[error("cannot parse {path}: {source}")]
    Parse {
        path: PathBuf,
        source: Box<toml::de::Error>,
    },
    #[error("cannot write {path}: {source}")]
    Write { path: PathBuf, source: std::io::Error },
    #[error("cannot manage contexts: {0}")]
    Context(String),
    #[error("the target's HTTP endpoint failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("cannot connect to the target: {0}")]
    Connect(#[from] tonic::transport::Error),
    #[error("the target rejected a call: {0}")]
    Call(#[from] tonic::Status),
    #[error("a workload failed: {0}")]
    Workload(String),
    #[error("cannot serve metrics: {0}")]
    Metrics(#[from] metrics_exporter_prometheus::BuildError),
    #[error("{path} is not a report of a run: {reason}")]
    Report { path: PathBuf, reason: String },
    #[error("{0}")]
    Usage(String),
}

/// Runs a profile of load scenarios against a target and writes a report.
#[derive(Debug, Parser)]
#[command(version)]
struct Arguments {
    /// File describing the server under test.
    #[arg(long, required_unless_present = "summarize")]
    target: Option<PathBuf>,
    /// File listing the scenarios to run.
    #[arg(long, required_unless_present = "summarize")]
    profile: Option<PathBuf>,
    /// Directory the report is written to.
    #[arg(long, default_value = "perf/baselines")]
    out: PathBuf,
    /// Port on which this process serves its own metrics for Prometheus.
    #[arg(long, default_value_t = 9464)]
    metrics_port: u16,
    /// Base URL of a Prometheus that scrapes the target, to read its resource use from.
    #[arg(long)]
    prometheus: Option<String>,
    /// Run only the scenarios whose name contains this text.
    #[arg(long)]
    only: Option<String>,
    /// A shell command run before each scenario, such as one that starts the target anew
    /// with empty storage. The scenario then waits for the target to be healthy.
    #[arg(long, value_name = "COMMAND")]
    before_scenario: Option<String>,
    /// A shell command run after each scenario, such as one that keeps the log of the target's
    /// database. It finds the path that the scenario's own files start with, in the directory
    /// named after the report, in the variable `PERF_SCENARIO_FILES`.
    #[arg(long, value_name = "COMMAND")]
    after_scenario: Option<String>,
    /// Seconds to wait after the target is healthy again, before a scenario is prepared.
    #[arg(long, default_value_t = 0)]
    settle_seconds: u64,
    /// A condition of this run to record in the report, as `name=value`; may be repeated.
    ///
    /// For what the load generator cannot see for itself, such as the image under test and
    /// the cores it was given.
    #[arg(long = "label", value_name = "NAME=VALUE")]
    labels: Vec<String>,
    /// A container of the target whose CPU use to measure, as `name=command`; may be repeated.
    ///
    /// The command prints the `cpu.stat` of the container's control group, such as
    /// `docker exec perf-target-1 cat /sys/fs/cgroup/cpu.stat`.
    #[arg(long = "container-cpu", value_name = "NAME=COMMAND", value_parser = Container::parse)]
    containers: Vec<Container>,
    /// Instead of running, print a summary of these JSON reports of the same target and
    /// profile: the median and the spread of every operation over the runs.
    #[arg(long, value_name = "REPORT", num_args = 1.., conflicts_with_all = ["target", "profile"])]
    summarize: Vec<PathBuf>,
}

/// Label of the load generator's own CPU use among a scenario's resources.
pub(crate) const OWN_CPU: &str = "load generator CPU (cores, avg)";

/// Clock ticks per second in which Linux reports a process's CPU time, on every architecture.
const TICKS_PER_SECOND: f64 = 100.0;

/// Returns the CPU time this process has used so far, in seconds, where the system tells.
fn cpu_seconds() -> Option<f64> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    // The fields after the command name, which is in parentheses and may contain spaces.
    // User and system time are the 14th and 15th field of the line, the 12th and 13th here.
    let mut fields = stat.rsplit_once(')')?.1.split_whitespace().skip(11);
    let user: f64 = fields.next()?.parse().ok()?;
    let system: f64 = fields.next()?.parse().ok()?;
    Some((user + system) / TICKS_PER_SECOND)
}

/// Splits the `name=value` labels of the command line.
fn conditions(labels: &[String]) -> Result<BTreeMap<String, String>, Error> {
    labels
        .iter()
        .map(|label| {
            label
                .split_once('=')
                .map(|(name, value)| (name.trim().to_owned(), value.trim().to_owned()))
                .ok_or_else(|| Error::Usage(format!("label `{label}` is not of the form name=value")))
        })
        .collect()
}

/// Reads the target's resource use over the `window` that ended at `ended` from Prometheus.
async fn resources(
    prometheus: Option<&str>,
    target: &Target,
    window: Duration,
    ended: std::time::SystemTime,
) -> BTreeMap<String, f64> {
    let mut values = BTreeMap::new();
    let Some(prometheus) = prometheus else { return values };
    let client = reqwest::Client::new();
    for (label, query) in &target.resources {
        let query = query.replace("$window", &format!("{}s", window.as_secs()));
        let at = ended
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
            .to_string();
        let answer = client
            .get(format!("{prometheus}/api/v1/query"))
            .query(&[("query", &query), ("time", &at)])
            .send()
            .await;
        let Ok(answer) = answer else { continue };
        let body: serde_json::Value = answer.json().await.unwrap_or_default();
        let value = body["data"]["result"][0]["value"][1]
            .as_str()
            .and_then(|value| value.parse::<f64>().ok());
        if let Some(value) = value.filter(|value| value.is_finite()) {
            values.insert(label.clone(), value);
        }
    }
    values
}

/// Runs one scenario in a fresh context and returns what it measured, with its timeline as CSV.
async fn run_scenario(
    server: &Server,
    profile: &Profile,
    scenario: &Scenario,
    prometheus: Option<&str>,
    containers: &[Container],
) -> Result<(ScenarioReport, String), Error> {
    let context = server.target().context.clone();
    println!("== {}: preparing", scenario.name);
    server.fresh_context(&context).await?;

    let (warmup, measure) = (
        Duration::from_secs(profile.warmup_seconds),
        Duration::from_secs(profile.measure_seconds),
    );
    // Preparation is not load: the clock for warm-up and measuring starts after it.
    let preparing = workload::Run {
        server,
        context: &context,
        stats: Arc::new(Stats::new(&scenario.name, Instant::now(), Instant::now())),
        started: Instant::now(),
    };
    workload::prepare(&scenario.workload, &preparing).await?;

    let started = Instant::now();
    let measuring_from = time::OffsetDateTime::now_utc() + warmup;
    let cpu_before = cpu_seconds();
    let stats = Arc::new(Stats::new(&scenario.name, started + warmup, started + warmup + measure));
    println!(
        "== {}: running ({} s warm-up, {} s measured)",
        scenario.name,
        warmup.as_secs(),
        measure.as_secs()
    );
    let run = workload::Run {
        server,
        context: &context,
        stats: Arc::clone(&stats),
        started,
    };
    let mut reading = tokio::task::JoinSet::new();
    for container in containers {
        let container = container.clone();
        reading.spawn(async move {
            let cores = container.cores(started + warmup, started + warmup + measure).await;
            (container.label(), cores)
        });
    }
    workload::run(&scenario.workload, &run).await?;
    let ended = std::time::SystemTime::now();
    // Over warm-up and measuring together: close to all of `WORKER_THREADS` means the load
    // generator, not the target, set the pace.
    let own_cpu = cpu_before
        .zip(cpu_seconds())
        .map(|(before, after)| (after - before) / started.elapsed().as_secs_f64());

    let operations = stats.summarize(measure);
    for operation in &operations {
        println!(
            "   {:<10} {:>9.0} ops/s {:>10.0} units/s   p50 {:>8.2} ms  p99 {:>8.2} ms  max {:>8.2} ms  errors {}",
            operation.operation,
            operation.per_second,
            operation.units_per_second,
            operation.latency_ms.p50,
            operation.latency_ms.p99,
            operation.latency_ms.max,
            operation.errors.values().sum::<u64>()
        );
    }
    let mut resources = if prometheus.is_some() {
        tokio::time::sleep(SCRAPE_SETTLE).await;
        resources(prometheus, server.target(), measure, ended).await
    } else {
        BTreeMap::new()
    };
    if let Some(own_cpu) = own_cpu.filter(|cores| cores.is_finite()) {
        resources.insert(OWN_CPU.to_owned(), own_cpu);
    }
    while let Some(read) = reading.join_next().await {
        let (label, cores) = read.map_err(|error| Error::Workload(error.to_string()))?;
        match cores {
            Ok(cores) => {
                println!("   {label}: {cores:.2}");
                resources.insert(label, cores);
            }
            // What was measured stands without it.
            Err(reason) => eprintln!("lamport-loadtest: no {label}: {reason}"),
        }
    }
    let report = ScenarioReport {
        scenario: scenario.clone(),
        operations,
        resources,
    };
    Ok((report, stats::csv(&stats.timeline(), measuring_from)))
}

/// The variable in which the command run after a scenario finds where the scenario's files go.
const SCENARIO_FILES: &str = "PERF_SCENARIO_FILES";

/// Writes a scenario's timeline to `<files>.timeline.csv`, then runs the command given for
/// after a scenario, which may add files of its own beside it.
///
/// What a scenario measured stands without either, so a failure is said and not returned.
async fn keep(files: &Path, timeline: &str, command: Option<&str>) {
    let mut path = files.as_os_str().to_owned();
    path.push(".timeline.csv");
    let written = files
        .parent()
        .map_or(Ok(()), std::fs::create_dir_all)
        .and_then(|()| std::fs::write(&path, timeline));
    if let Err(error) = written {
        eprintln!(
            "lamport-loadtest: no timeline at {}: {error}",
            Path::new(&path).display()
        );
    }
    if let Some(command) = command
        && let Err(error) = shell(command, &[(SCENARIO_FILES, files.as_os_str())]).await
    {
        eprintln!("lamport-loadtest: {error}");
    }
}

/// Runs `command` in a shell, with `variables` added to its environment.
async fn shell(command: &str, variables: &[(&str, &std::ffi::OsStr)]) -> Result<(), Error> {
    let status = tokio::process::Command::new("sh")
        .arg("-c")
        .arg(command)
        .envs(variables.iter().copied())
        .status()
        .await
        .map_err(|error| Error::Workload(format!("cannot run `{command}`: {error}")))?;
    if !status.success() {
        return Err(Error::Workload(format!("`{command}` failed: {status}")));
    }
    Ok(())
}

/// How long a target may take to be healthy after the command run before a scenario.
const HEALTHY_PATIENCE: Duration = Duration::from_secs(180);

/// Runs `command`, waits for the target to be healthy, lets it settle, and prepares it.
async fn restart(server: &Server, command: &str, settle: Duration) -> Result<(), Error> {
    println!("== restarting the target");
    shell(command, &[]).await?;
    server.wait_until_healthy(HEALTHY_PATIENCE).await?;
    tokio::time::sleep(settle).await;
    server.prepare().await
}

fn write(path: &PathBuf, contents: &str) -> Result<(), Error> {
    std::fs::write(path, contents).map_err(|source| Error::Write {
        path: path.clone(),
        source,
    })
}

async fn run(arguments: Arguments) -> Result<(), Error> {
    if !arguments.summarize.is_empty() {
        print!("{}", summary::of(&arguments.summarize)?);
        return Ok(());
    }
    let (Some(target), Some(profile)) = (&arguments.target, &arguments.profile) else {
        return Err(Error::Usage("a run needs --target and --profile".to_owned()));
    };
    let target: Target = config::load(target)?;
    let profile: Profile = config::load(profile)?;
    let conditions = conditions(&arguments.labels)?;

    PrometheusBuilder::new()
        .with_http_listener(SocketAddr::from((Ipv4Addr::UNSPECIFIED, arguments.metrics_port)))
        .set_buckets(&LATENCY_BUCKETS)?
        .install()?;

    let server = Server::new(target);
    server.prepare().await?;
    let version = server.version().await;
    let now = time::OffsetDateTime::now_utc();
    let started_at = now
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_default();
    println!(
        "Target {} ({}), version {version}",
        server.target().name,
        server.target().description
    );

    let stamp = format!(
        "{:04}{:02}{:02}-{:02}{:02}{:02}",
        now.year(),
        u8::from(now.month()),
        now.day(),
        now.hour(),
        now.minute(),
        now.second()
    );
    // The report's files, and the directory of what each scenario keeps beside them.
    let base = arguments
        .out
        .join(format!("{}-{}-{stamp}", server.target().name, profile.name));

    let mut scenarios = Vec::new();
    for scenario in &profile.scenarios {
        if arguments
            .only
            .as_ref()
            .is_some_and(|only| !scenario.name.contains(only.as_str()))
        {
            continue;
        }
        if let Some(command) = &arguments.before_scenario {
            restart(&server, command, Duration::from_secs(arguments.settle_seconds)).await?;
        }
        let prometheus = arguments.prometheus.as_deref();
        let (report, timeline) = run_scenario(&server, &profile, scenario, prometheus, &arguments.containers).await?;
        keep(
            &base.join(&scenario.name),
            &timeline,
            arguments.after_scenario.as_deref(),
        )
        .await;
        scenarios.push(report);
    }

    let report = Report {
        format: 2,
        started_at,
        conditions,
        target: TargetInfo::new(server.target(), version),
        environment: Environment::detect(),
        profile: ProfileInfo {
            name: profile.name.clone(),
            warmup_seconds: profile.warmup_seconds,
            measure_seconds: profile.measure_seconds,
        },
        scenarios,
    };
    std::fs::create_dir_all(&arguments.out).map_err(|source| Error::Write {
        path: arguments.out.clone(),
        source,
    })?;
    let json = serde_json::to_string_pretty(&report).unwrap_or_default();
    write(&base.with_extension("json"), &json)?;
    write(&base.with_extension("md"), &report.markdown())?;
    println!("Report written to {}.json and .md", base.display());
    Ok(())
}

fn main() -> std::process::ExitCode {
    let _ignored = rustls::crypto::ring::default_provider().install_default();
    let arguments = Arguments::parse();
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(WORKER_THREADS)
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("lamport-loadtest: cannot start the runtime: {error}");
            return std::process::ExitCode::FAILURE;
        }
    };
    match runtime.block_on(run(arguments)) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("lamport-loadtest: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;

    use super::{SCENARIO_FILES, shell};

    #[tokio::test]
    async fn a_command_sees_the_variables_it_is_given_and_its_failure_is_an_error() {
        let files = [(SCENARIO_FILES, OsStr::new("/reports/run/append"))];
        let seen = shell(r#"test "$PERF_SCENARIO_FILES" = /reports/run/append"#, &files).await;
        assert!(seen.is_ok(), "{seen:?}");
        assert!(shell("exit 3", &[]).await.is_err(), "a failed command is an error");
    }
}

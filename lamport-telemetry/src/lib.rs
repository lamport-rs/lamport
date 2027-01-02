//! The metrics, the traces and the log of a Lamport server.
//!
//! Each crate records through the facade of the crate `metrics`, under a name of [`names`]. Without a recorder, which
//! [`prometheus`] or [`export`] installs, this costs nothing and collects nothing. Spans are in [`trace`]. Each crate logs through the facade
//! `tracing`, and [`log`] writes the lines.

mod bridge;
pub mod log;
pub mod names;
mod otlp;
pub mod trace;

use std::sync::OnceLock;

use metrics::{Gauge, Histogram};
pub use metrics_exporter_prometheus::PrometheusHandle;
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusRecorder};
use metrics_util::layers::FanoutBuilder;
use opentelemetry::metrics::Meter;
use tokio::time::Instant;

pub use crate::otlp::{Error, Exporters, Headers, Otlp, export};

/// The upper bounds of the buckets of every histogram, in seconds: from a tenth of a millisecond, which a statement on
/// a local database takes, to an hour, which a handler stays connected for. Each bound adds a series to each histogram.
const SECONDS: [f64; 20] = [
    0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
    300.0, 3600.0,
];

/// What renders the metrics of this process for Prometheus, once they are collected for it.
static COLLECTED: OnceLock<PrometheusHandle> = OnceLock::new();

/// Collects the metrics of this process from now on, and returns what renders them for Prometheus.
///
/// All servers of a process share them. [`PrometheusHandle::run_upkeep`] has to run every few seconds, because the
/// values of histograms use memory until then.
///
/// # Panics
///
/// Never, because the buckets of the histograms are fixed.
pub fn prometheus() -> PrometheusHandle {
    let collected = COLLECTED.get_or_init(|| {
        let (recorder, collected) = recorder();
        // Fails only if the program installed a recorder of its own.
        let _other = metrics::set_global_recorder(recorder);
        names::describe();
        collected
    });
    collected.clone()
}

/// Returns a recorder for Prometheus, and what renders its metrics.
fn recorder() -> (PrometheusRecorder, PrometheusHandle) {
    let builder = PrometheusBuilder::new()
        .set_buckets(&SECONDS)
        .expect("there are buckets");
    let recorder = builder.build_recorder();
    let collected = recorder.handle();
    (recorder, collected)
}

/// Collects the metrics of this process from now on for `meter`, and also for Prometheus if `with_prometheus`.
fn collect_for(meter: Meter, with_prometheus: bool) {
    let mut recorders = FanoutBuilder::default().add_recorder(bridge::Recorder::new(meter));
    if with_prometheus {
        let (recorder, collected) = recorder();
        recorders = recorders.add_recorder(recorder);
        let _already_collected = COLLECTED.set(collected);
    }
    // Fails only if the program installed a recorder before.
    let _other = metrics::set_global_recorder(recorders.build());
    names::describe();
}

/// The value of a gauge that has none any more, such as one of a deleted subscription. [`render`] leaves it out.
pub const ABSENT: f64 = f64::NAN;

/// Returns what `collected` has for Prometheus.
#[must_use]
pub fn render(collected: &PrometheusHandle) -> String {
    let rendered = collected.render();
    // The library can't remove a series, and has no other way to leave one out.
    let lines = rendered.split_inclusive('\n').filter(|line| !line.ends_with(" NaN\n"));
    lines.collect()
}

/// Returns `number` as the value of a gauge.
#[must_use]
#[allow(clippy::cast_precision_loss, reason = "bytes, seconds and files stay far below 2^53")]
pub fn whole(number: u64) -> f64 {
    number as f64
}

/// One more in a gauge, until this is dropped.
#[derive(Debug)]
pub struct Counted(Gauge);

impl Counted {
    /// Adds one to `gauge`.
    #[must_use]
    pub fn new(gauge: Gauge) -> Self {
        gauge.increment(1);
        Self(gauge)
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.decrement(1);
    }
}

/// Records in a histogram how long something takes, once this is dropped.
#[derive(Debug)]
pub struct Timer {
    histogram: Histogram,
    began: Instant,
}

impl Timer {
    /// Starts to measure for `histogram`.
    #[must_use]
    pub fn start(histogram: Histogram) -> Self {
        Self {
            histogram,
            began: Instant::now(),
        }
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        self.histogram.record(self.began.elapsed());
    }
}

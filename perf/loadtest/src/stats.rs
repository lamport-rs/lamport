//! What a scenario measures: latency distributions, throughput, and errors per operation.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;
use metrics::{counter, histogram};
use serde::Serialize;

/// Longest latency a histogram distinguishes, in microseconds. Anything slower counts as this.
const MAX_LATENCY_MICROS: u64 = 120_000_000;

/// Significant decimal digits kept by the latency histograms.
///
/// Three digits bound the error of every reported percentile to 0.1 % of its value.
const SIGNIFICANT_DIGITS: u8 = 3;

/// The measurements of one kind of operation.
struct Operation {
    latency: Histogram<u64>,
    /// Units of work done by successful operations, such as events appended.
    units: u64,
    errors: BTreeMap<String, u64>,
}

impl Operation {
    fn new() -> Self {
        let latency = Histogram::new_with_bounds(1, MAX_LATENCY_MICROS, SIGNIFICANT_DIGITS)
            .unwrap_or_else(|_| unreachable!("the histogram bounds are valid constants"));
        Self {
            latency,
            units: 0,
            errors: BTreeMap::new(),
        }
    }
}

/// What one kind of operation did in one second.
#[derive(Default)]
struct Beat {
    done: u64,
    units: u64,
    slowest_micros: u64,
    errors: u64,
}

/// What a scenario measured so far, kept under one lock.
#[derive(Default)]
struct Measured {
    /// The measuring window, by operation.
    operations: BTreeMap<&'static str, Operation>,
    /// Every second of the scenario, warm-up included, by second and operation.
    seconds: BTreeMap<(i64, &'static str), Beat>,
}

/// Returns the whole seconds from `from` to `at`, rounded down: the second before `from` is -1.
fn second(from: Instant, at: Instant) -> i64 {
    let whole = |duration: Duration| i64::try_from(duration.as_secs()).unwrap_or(i64::MAX);
    if let Some(since) = at.checked_duration_since(from) {
        whole(since)
    } else {
        let before = from.duration_since(at);
        -whole(before) - i64::from(before.subsec_nanos() > 0)
    }
}

/// Collects the measurements of one scenario.
///
/// Everything is always exported as live metrics. Only what happens inside the measuring
/// window is kept for the report; the timeline keeps every second.
pub(crate) struct Stats {
    scenario: String,
    measure_from: Instant,
    measure_until: Instant,
    measured: Mutex<Measured>,
    /// Operations started so far, for pacing at a fixed rate.
    issued: AtomicU64,
}

impl Stats {
    /// Creates the collector for a scenario measured from `measure_from` to `measure_until`.
    pub(crate) fn new(scenario: &str, measure_from: Instant, measure_until: Instant) -> Self {
        Self {
            scenario: scenario.to_owned(),
            measure_from,
            measure_until,
            measured: Mutex::new(Measured::default()),
            issued: AtomicU64::new(0),
        }
    }

    /// Returns the instant the measuring window ends, which is when workers stop.
    pub(crate) fn until(&self) -> Instant {
        self.measure_until
    }

    /// Returns the ordinal of the next operation, for pacing.
    pub(crate) fn issue(&self) -> u64 {
        self.issued.fetch_add(1, Ordering::Relaxed)
    }

    fn measuring(&self, at: Instant) -> bool {
        at >= self.measure_from && at < self.measure_until
    }

    /// Records a successful operation that took `latency` and did `units` units of work.
    pub(crate) fn succeeded(&self, operation: &'static str, latency: Duration, units: u64) {
        self.succeeded_at(Instant::now(), operation, latency, units);
    }

    /// Records a successful operation that ended at `at`.
    fn succeeded_at(&self, at: Instant, operation: &'static str, latency: Duration, units: u64) {
        let labels = [("scenario", self.scenario.clone()), ("operation", operation.to_owned())];
        histogram!("loadtest_operation_duration_seconds", &labels).record(latency.as_secs_f64());
        counter!("loadtest_units_total", &labels).increment(units);
        counter!("loadtest_operations_total", &outcome(&self.scenario, operation, "ok")).increment(1);
        let micros = u64::try_from(latency.as_micros())
            .unwrap_or(u64::MAX)
            .clamp(1, MAX_LATENCY_MICROS);
        let mut measured = self.measured.lock().unwrap_or_else(PoisonError::into_inner);
        let beat = measured
            .seconds
            .entry((second(self.measure_from, at), operation))
            .or_default();
        beat.done += 1;
        beat.units += units;
        beat.slowest_micros = beat.slowest_micros.max(micros);
        if self.measuring(at) {
            let entry = measured.operations.entry(operation).or_insert_with(Operation::new);
            // The value was clamped to the histogram's bounds, so recording cannot fail.
            let _recorded = entry.latency.record(micros);
            entry.units += units;
        }
    }

    /// Records a failed operation under its error code.
    pub(crate) fn failed(&self, operation: &'static str, code: &str) {
        self.failed_at(Instant::now(), operation, code);
    }

    /// Records an operation that failed at `at`.
    fn failed_at(&self, at: Instant, operation: &'static str, code: &str) {
        counter!("loadtest_operations_total", &outcome(&self.scenario, operation, code)).increment(1);
        let mut measured = self.measured.lock().unwrap_or_else(PoisonError::into_inner);
        measured
            .seconds
            .entry((second(self.measure_from, at), operation))
            .or_default()
            .errors += 1;
        if self.measuring(at) {
            let entry = measured.operations.entry(operation).or_insert_with(Operation::new);
            *entry.errors.entry(code.to_owned()).or_default() += 1;
        }
    }

    /// Returns what every operation did in every second, in the order of the seconds.
    ///
    /// An operation belongs to the second it ended in. Seconds in which nothing ended are
    /// left out, so a stall shows as a gap followed by a second with a long operation.
    #[allow(clippy::cast_precision_loss, reason = "microseconds stay far below 2^53")]
    pub(crate) fn timeline(&self) -> Vec<Tick> {
        let measured = self.measured.lock().unwrap_or_else(PoisonError::into_inner);
        measured
            .seconds
            .iter()
            .map(|((second, operation), beat)| Tick {
                second: *second,
                operation: (*operation).to_owned(),
                done: beat.done,
                units: beat.units,
                slowest_ms: beat.slowest_micros as f64 / 1000.0,
                errors: beat.errors,
            })
            .collect()
    }

    /// Summarizes what was measured over `measured`, the length of the measuring window.
    #[allow(clippy::cast_precision_loss, reason = "counts and microseconds stay far below 2^53")]
    pub(crate) fn summarize(&self, measured: Duration) -> Vec<OperationSummary> {
        let seconds = measured.as_secs_f64().max(f64::EPSILON);
        let measured = self.measured.lock().unwrap_or_else(PoisonError::into_inner);
        measured
            .operations
            .iter()
            .map(|(name, operation)| {
                let millis = |micros: u64| micros as f64 / 1000.0;
                let count = operation.latency.len();
                OperationSummary {
                    operation: (*name).to_owned(),
                    count,
                    per_second: count as f64 / seconds,
                    units: operation.units,
                    units_per_second: operation.units as f64 / seconds,
                    errors: operation.errors.clone(),
                    latency_ms: Latency {
                        mean: operation.latency.mean() / 1000.0,
                        p50: millis(operation.latency.value_at_quantile(0.50)),
                        p90: millis(operation.latency.value_at_quantile(0.90)),
                        p99: millis(operation.latency.value_at_quantile(0.99)),
                        p999: millis(operation.latency.value_at_quantile(0.999)),
                        max: millis(operation.latency.max()),
                    },
                }
            })
            .collect()
    }
}

/// What one kind of operation did in one second of a scenario.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Tick {
    /// Whole seconds since measuring started. The seconds of the warm-up are negative.
    pub(crate) second: i64,
    /// Name of the operation.
    pub(crate) operation: String,
    /// Operations that succeeded and ended in this second.
    pub(crate) done: u64,
    /// Units of work those operations did.
    pub(crate) units: u64,
    /// The longest of them, in milliseconds.
    pub(crate) slowest_ms: f64,
    /// Operations that failed in this second.
    pub(crate) errors: u64,
}

/// Renders a timeline as CSV, one line per second and operation.
///
/// `measuring_from` is the time of day at which second 0 started.
pub(crate) fn csv(ticks: &[Tick], measuring_from: time::OffsetDateTime) -> String {
    use std::fmt::Write as _;

    // Whole seconds, so that every line's time is the start of its second.
    let zero = measuring_from.replace_nanosecond(0).unwrap_or(measuring_from);
    let mut text = String::from("second,time,operation,done,units,slowest_ms,errors\n");
    for tick in ticks {
        let time = (zero + time::Duration::seconds(tick.second))
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap_or_default();
        // Writing to a `String` cannot fail.
        let _ = writeln!(
            text,
            "{},{time},{},{},{},{:.3},{}",
            tick.second, tick.operation, tick.done, tick.units, tick.slowest_ms, tick.errors
        );
    }
    text
}

fn outcome(scenario: &str, operation: &str, outcome: &str) -> [(&'static str, String); 3] {
    [
        ("scenario", scenario.to_owned()),
        ("operation", operation.to_owned()),
        ("outcome", outcome.to_owned()),
    ]
}

/// Latency percentiles in milliseconds.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct Latency {
    pub(crate) mean: f64,
    pub(crate) p50: f64,
    pub(crate) p90: f64,
    pub(crate) p99: f64,
    pub(crate) p999: f64,
    pub(crate) max: f64,
}

/// What was measured for one kind of operation in a scenario.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct OperationSummary {
    /// Name of the operation.
    pub(crate) operation: String,
    /// Successful operations inside the measuring window.
    pub(crate) count: u64,
    /// Successful operations per second.
    pub(crate) per_second: f64,
    /// Units of work done, such as events appended or delivered.
    pub(crate) units: u64,
    /// Units of work per second.
    pub(crate) units_per_second: f64,
    /// Failed operations by error code.
    pub(crate) errors: BTreeMap<String, u64>,
    /// Latency of the successful operations.
    pub(crate) latency_ms: Latency,
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::{Stats, Tick, csv};

    #[test]
    fn only_the_measuring_window_reaches_the_summary() {
        let now = Instant::now();
        let warming = Stats::new("s", now + Duration::from_secs(60), now + Duration::from_secs(120));
        warming.succeeded("append", Duration::from_millis(5), 10);
        assert!(
            warming.summarize(Duration::from_secs(60)).is_empty(),
            "warm-up is not reported"
        );

        let measuring = Stats::new("s", now, now + Duration::from_secs(60));
        for millis in 1..=100 {
            measuring.succeeded("append", Duration::from_millis(millis), 2);
        }
        measuring.failed("append", "OUT_OF_RANGE");
        let summary = &measuring.summarize(Duration::from_secs(10))[0];
        assert_eq!(
            (summary.count, summary.units, summary.errors["OUT_OF_RANGE"]),
            (100, 200, 1)
        );
        assert!((summary.per_second - 10.0).abs() < 1e-9);
        assert!(
            (summary.latency_ms.p50 - 50.0).abs() < 1.0,
            "{}",
            summary.latency_ms.p50
        );
        assert!(
            (summary.latency_ms.p99 - 99.0).abs() < 1.0,
            "{}",
            summary.latency_ms.p99
        );
        assert!(
            (summary.latency_ms.max - 100.0).abs() < 1.0,
            "{}",
            summary.latency_ms.max
        );
    }

    fn tick(second: i64, operation: &str, done: u64, units: u64, slowest_ms: f64, errors: u64) -> Tick {
        Tick {
            second,
            operation: operation.to_owned(),
            done,
            units,
            slowest_ms,
            errors,
        }
    }

    #[test]
    fn the_timeline_gives_every_second_what_each_operation_did_and_its_slowest() {
        let from = Instant::now();
        let stats = Stats::new("s", from, from + Duration::from_secs(60));
        let at = |millis: u64| from + Duration::from_millis(millis);
        stats.succeeded_at(at(100), "append", Duration::from_millis(4), 10);
        stats.succeeded_at(at(900), "append", Duration::from_millis(250), 10);
        stats.succeeded_at(at(950), "source", Duration::from_millis(2), 50);
        stats.failed_at(at(999), "append", "ABORTED");
        stats.succeeded_at(at(2000), "append", Duration::from_millis(7), 10);

        assert_eq!(
            stats.timeline(),
            [
                tick(0, "append", 2, 20, 250.0, 1),
                tick(0, "source", 1, 50, 2.0, 0),
                tick(2, "append", 1, 10, 7.0, 0),
            ]
        );
    }

    #[test]
    fn the_timeline_counts_the_warm_up_back_from_zero_and_goes_on_after_the_window() {
        // Measuring starts 30 seconds in, and lasts a second.
        let started = Instant::now();
        let from = started + Duration::from_secs(30);
        let stats = Stats::new("s", from, from + Duration::from_secs(1));
        let at = |millis: u64| started + Duration::from_millis(millis);
        stats.succeeded_at(at(29_999), "append", Duration::from_millis(1), 1);
        stats.succeeded_at(at(29_000), "append", Duration::from_millis(3), 1);
        stats.succeeded_at(at(28_500), "append", Duration::from_millis(2), 1);
        stats.succeeded_at(at(31_200), "append", Duration::from_millis(9), 1);

        assert_eq!(
            stats.timeline(),
            [
                tick(-2, "append", 1, 1, 2.0, 0),
                tick(-1, "append", 2, 2, 3.0, 0),
                tick(1, "append", 1, 1, 9.0, 0),
            ],
            "what ends outside the measuring window is on the timeline"
        );
        assert!(
            stats.summarize(Duration::from_secs(1)).is_empty(),
            "and still not in the summary"
        );
    }

    #[test]
    fn a_timeline_is_written_as_csv_with_the_time_of_day_of_every_second() {
        let measuring_from = time::OffsetDateTime::from_unix_timestamp(1_798_000_000).expect("a valid time");
        let ticks = [tick(-1, "append", 3, 30, 1.5, 0), tick(0, "append", 2, 20, 250.0, 1)];
        assert_eq!(
            csv(&ticks, measuring_from),
            "second,time,operation,done,units,slowest_ms,errors\n\
             -1,2026-12-23T04:26:39Z,append,3,30,1.500,0\n\
             0,2026-12-23T04:26:40Z,append,2,20,250.000,1\n"
        );
    }
}

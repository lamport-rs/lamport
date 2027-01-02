//! Passes the metrics that are recorded through the crate `metrics` on to OpenTelemetry.
//!
//! Counters and gauges are read at each export, and not passed on with each change. OpenTelemetry can't change a gauge
//! by an amount, and would export the last value of one that is [`ABSENT`](crate::ABSENT) forever.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use metrics::{Counter, Gauge, Histogram, HistogramFn, Key, KeyName, Metadata, SharedString, Unit};
use metrics_util::registry::{Registry, Storage};
use opentelemetry::KeyValue;
use opentelemetry::metrics::{AsyncInstrument, Meter};

use crate::SECONDS;

/// The series of a counter or a gauge: their labels and values.
type Series = Arc<Mutex<Vec<(Vec<KeyValue>, Arc<AtomicU64>)>>>;

/// Keeps the metrics of a process for OpenTelemetry. Only a metric with a description is exported.
pub(crate) struct Recorder(Registry<Key, Instruments>);

struct Instruments {
    meter: Meter,
    /// The counters and the gauges, by name.
    numbers: RwLock<HashMap<String, Series>>,
    histograms: RwLock<HashMap<String, opentelemetry::metrics::Histogram<f64>>>,
}

/// A series of a histogram.
struct Timed {
    histogram: Option<opentelemetry::metrics::Histogram<f64>>,
    labels: Vec<KeyValue>,
}

impl HistogramFn for Timed {
    fn record(&self, value: f64) {
        if let Some(histogram) = &self.histogram {
            histogram.record(value, &self.labels);
        }
    }
}

impl Recorder {
    pub(crate) fn new(meter: Meter) -> Self {
        Self(Registry::new(Instruments {
            meter,
            numbers: RwLock::default(),
            histograms: RwLock::default(),
        }))
    }
}

impl Instruments {
    /// Returns the series of `name`, which are exported from now on.
    fn describe(&self, name: &KeyName) -> Series {
        let mut numbers = self.numbers.write().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(numbers.entry(name.as_str().to_owned()).or_default())
    }

    /// Adds a series with the value 0.
    fn number(&self, key: &Key) -> Arc<AtomicU64> {
        let value = Arc::new(AtomicU64::new(0));
        let numbers = self.numbers.read().unwrap_or_else(PoisonError::into_inner);
        if let Some(series) = numbers.get(key.name()) {
            let mut series = series.lock().unwrap_or_else(PoisonError::into_inner);
            series.push((labels(key), Arc::clone(&value)));
        }
        value
    }
}

fn labels(key: &Key) -> Vec<KeyValue> {
    let labels = key.labels();
    labels
        .map(|label| KeyValue::new(label.key().to_owned(), label.value().to_owned()))
        .collect()
}

/// Returns what passes the values of `series` on, each as `value` has it.
fn observe<T>(series: Series, value: fn(u64) -> Option<T>) -> impl Fn(&dyn AsyncInstrument<T>) + Send + Sync {
    move |instrument| {
        for (labels, bits) in series.lock().unwrap_or_else(PoisonError::into_inner).iter() {
            if let Some(value) = value(bits.load(Ordering::Relaxed)) {
                instrument.observe(value, labels);
            }
        }
    }
}

impl Storage<Key> for Instruments {
    type Counter = Arc<AtomicU64>;
    type Gauge = Arc<AtomicU64>;
    type Histogram = Arc<Timed>;

    fn counter(&self, key: &Key) -> Self::Counter {
        self.number(key)
    }

    fn gauge(&self, key: &Key) -> Self::Gauge {
        self.number(key)
    }

    fn histogram(&self, key: &Key) -> Self::Histogram {
        let histograms = self.histograms.read().unwrap_or_else(PoisonError::into_inner);
        Arc::new(Timed {
            histogram: histograms.get(key.name()).cloned(),
            labels: labels(key),
        })
    }
}

impl metrics::Recorder for Recorder {
    fn describe_counter(&self, key: KeyName, _unit: Option<Unit>, description: SharedString) {
        let instruments = self.0.storage();
        let counter = instruments.meter.u64_observable_counter(key.as_str().to_owned());
        counter
            .with_description(description.into_owned())
            .with_callback(observe(instruments.describe(&key), Some))
            .build();
    }

    fn describe_gauge(&self, key: KeyName, _unit: Option<Unit>, description: SharedString) {
        let instruments = self.0.storage();
        let present = |bits| Some(f64::from_bits(bits)).filter(|value| !value.is_nan());
        let gauge = instruments.meter.f64_observable_gauge(key.as_str().to_owned());
        gauge
            .with_description(description.into_owned())
            .with_callback(observe(instruments.describe(&key), present))
            .build();
    }

    /// Every histogram has durations in seconds.
    fn describe_histogram(&self, key: KeyName, _unit: Option<Unit>, description: SharedString) {
        let instruments = self.0.storage();
        let histogram = instruments.meter.f64_histogram(key.as_str().to_owned());
        let histogram = histogram
            .with_unit("s")
            .with_description(description.into_owned())
            .with_boundaries(SECONDS.to_vec())
            .build();
        let mut histograms = instruments.histograms.write().unwrap_or_else(PoisonError::into_inner);
        histograms.insert(key.as_str().to_owned(), histogram);
    }

    fn register_counter(&self, key: &Key, _metadata: &Metadata<'_>) -> Counter {
        self.0.get_or_create_counter(key, |counter| Arc::clone(counter).into())
    }

    fn register_gauge(&self, key: &Key, _metadata: &Metadata<'_>) -> Gauge {
        self.0.get_or_create_gauge(key, |gauge| Arc::clone(gauge).into())
    }

    fn register_histogram(&self, key: &Key, _metadata: &Metadata<'_>) -> Histogram {
        self.0
            .get_or_create_histogram(key, |histogram| Arc::clone(histogram).into())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use metrics::{counter, gauge, histogram};
    use opentelemetry::metrics::MeterProvider as _;
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics, ScopeMetrics};
    use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};

    use super::Recorder;
    use crate::{ABSENT, SECONDS, names, otlp};

    /// A process whose metrics are exported into memory.
    struct Exported {
        recorder: Recorder,
        provider: SdkMeterProvider,
        exporter: InMemoryMetricExporter,
    }

    impl Exported {
        fn new() -> Self {
            let exporter = InMemoryMetricExporter::default();
            let reader = PeriodicReader::builder(exporter.clone()).build();
            let provider = otlp::meters().with_reader(reader).build();
            let recorder = Recorder::new(provider.meter("test"));
            metrics::with_local_recorder(&recorder, names::describe);
            Self {
                recorder,
                provider,
                exporter,
            }
        }

        /// Exports what `record` and the calls before it recorded. Returns the values of the counters and gauges by
        /// name and labels, and the number, the sum and the buckets of each histogram.
        fn after(&self, record: impl FnOnce()) -> BTreeMap<String, String> {
            metrics::with_local_recorder(&self.recorder, record);
            self.exporter.reset();
            self.provider.force_flush().unwrap();
            let mut values = BTreeMap::new();
            let exported = self.exporter.get_finished_metrics().unwrap();
            let scopes = exported.iter().flat_map(ResourceMetrics::scope_metrics);
            for metric in scopes.flat_map(ScopeMetrics::metrics) {
                let name = metric.name();
                let mut add = |labels: Vec<String>, value| values.insert(format!("{name}{labels:?}"), value);
                macro_rules! labels {
                    ($point:expr) => {
                        $point
                            .attributes()
                            .map(|label| label.value.to_string())
                            .collect()
                    };
                }
                match metric.data() {
                    AggregatedMetrics::U64(MetricData::Sum(sum)) => {
                        assert!(sum.is_monotonic(), "{name} is a counter");
                        for point in sum.data_points() {
                            add(labels!(point), point.value().to_string());
                        }
                    }
                    AggregatedMetrics::F64(MetricData::Gauge(gauge)) => {
                        for point in gauge.data_points() {
                            add(labels!(point), point.value().to_string());
                        }
                    }
                    AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
                        assert_eq!(metric.unit(), "s", "{name}");
                        for point in histogram.data_points() {
                            assert_eq!(point.bounds().collect::<Vec<_>>(), SECONDS, "{name}");
                            add(labels!(point), format!("{} in {}", point.count(), point.sum()));
                        }
                    }
                    other => panic!("{name}: {other:?}"),
                }
            }
            values
        }
    }

    fn values(expected: &[(&str, &str)]) -> BTreeMap<String, String> {
        let owned = expected
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()));
        owned.collect()
    }

    #[test]
    fn each_kind_of_metric_is_exported_with_its_latest_value() {
        let exported = Exported::new();
        let counted = exported.after(|| {
            counter!(names::EVENTS_APPENDED, "context" => "a").increment(2);
            counter!(names::EVENTS_APPENDED, "context" => "a").increment(3);
            counter!(names::EVENTS_APPENDED, "context" => "b").increment(1);
            counter!(names::PROCESS_CPU).absolute(7);
            // Each call looks the gauge up again.
            gauge!(names::LIVE_QUERIES).increment(1);
            gauge!(names::LIVE_QUERIES).increment(1);
            gauge!(names::LIVE_QUERIES).decrement(1);
            histogram!(names::APPEND_QUEUE_DURATION).record(0.25);
            histogram!(names::APPEND_QUEUE_DURATION).record(0.5);
        });
        let expected = [
            ("lamport_append_queue_duration_seconds[]", "2 in 0.75"),
            ("lamport_events_appended_total[\"a\"]", "5"),
            ("lamport_events_appended_total[\"b\"]", "1"),
            ("lamport_live_queries[]", "1"),
            ("lamport_process_cpu_seconds_total[]", "7"),
        ];
        assert_eq!(counted, values(&expected));
        let later = exported.after(|| counter!(names::PROCESS_CPU).absolute(9));
        assert_eq!(later["lamport_process_cpu_seconds_total[]"], "9");
        assert_eq!(later["lamport_events_appended_total[\"a\"]"], "5");
    }

    #[test]
    fn a_gauge_without_a_value_is_left_out_until_it_has_one_again() {
        let exported = Exported::new();
        let set = |value: f64| gauge!(names::SUBSCRIPTION_EVENTS_BEHIND, "segment" => "0").set(value);
        let (shown, hidden) = ([("lamport_subscription_events_behind[\"0\"]", "4")], []);
        assert_eq!(exported.after(|| set(4.0)), values(&shown));
        assert_eq!(exported.after(|| set(ABSENT)), values(&hidden));
        assert_eq!(exported.after(|| set(4.0)), values(&shown));
    }

    /// The SDK puts all series of a metric beyond 2,000 into one, unless it is told otherwise.
    #[test]
    fn a_metric_can_have_thousands_of_series() {
        let exported = Exported::new();
        let counted = exported.after(|| {
            for name in 0..5_000 {
                counter!(names::COMMANDS, "name" => name.to_string()).increment(1);
                histogram!(names::COMMAND_DURATION, "name" => name.to_string()).record(1.0);
            }
        });
        assert_eq!(counted.len(), 10_000);
    }
}

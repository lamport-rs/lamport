//! A `metrics` recorder that forwards to OpenTelemetry instruments.
//!
//! The `metrics` facade is where code records; this recorder mirrors each metric into an
//! OpenTelemetry instrument of the same name, with the metric's labels as attributes, so
//! the OpenTelemetry SDK can export it.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use metrics::{Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Metadata, SharedString, Unit};
use opentelemetry::KeyValue;
use opentelemetry::metrics::Meter;

/// Forwards every metric recorded through the `metrics` facade to an OpenTelemetry meter.
pub(crate) struct Recorder {
    meter: Meter,
    /// Descriptions registered so far, applied to instruments created later.
    descriptions: Mutex<Vec<(String, String)>>,
}

impl Recorder {
    pub(crate) fn new(meter: &Meter) -> Self {
        Self {
            meter: meter.clone(),
            descriptions: Mutex::new(Vec::new()),
        }
    }

    fn describe(&self, name: &KeyName, description: &SharedString) {
        let mut descriptions = self.descriptions.lock().unwrap_or_else(PoisonError::into_inner);
        descriptions.push((name.as_str().to_owned(), description.to_string()));
    }

    fn description(&self, name: &str) -> String {
        let descriptions = self.descriptions.lock().unwrap_or_else(PoisonError::into_inner);
        descriptions
            .iter()
            .find(|(described, _)| described == name)
            .map(|(_, text)| text.clone())
            .unwrap_or_default()
    }
}

fn attributes(key: &Key) -> Vec<KeyValue> {
    key.labels()
        .map(|label| KeyValue::new(label.key().to_owned(), label.value().to_owned()))
        .collect()
}

struct CounterBridge {
    counter: opentelemetry::metrics::Counter<u64>,
    attributes: Vec<KeyValue>,
    /// Last absolute value seen, so an absolute update can be forwarded as its increase.
    last_absolute: AtomicU64,
}

impl CounterFn for CounterBridge {
    fn increment(&self, value: u64) {
        self.counter.add(value, &self.attributes);
    }

    fn absolute(&self, value: u64) {
        let previous = self.last_absolute.fetch_max(value, Ordering::Relaxed);
        if value > previous {
            self.counter.add(value - previous, &self.attributes);
        }
    }
}

struct GaugeBridge {
    gauge: opentelemetry::metrics::Gauge<f64>,
    attributes: Vec<KeyValue>,
    /// Current value as bits, because an OpenTelemetry gauge can be set but not adjusted.
    value: AtomicU64,
}

impl GaugeBridge {
    fn update(&self, change: impl Fn(f64) -> f64) {
        let mut current = self.value.load(Ordering::Relaxed);
        loop {
            let next = change(f64::from_bits(current));
            match self
                .value
                .compare_exchange_weak(current, next.to_bits(), Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => {
                    self.gauge.record(next, &self.attributes);
                    return;
                }
                Err(actual) => current = actual,
            }
        }
    }
}

impl GaugeFn for GaugeBridge {
    fn increment(&self, value: f64) {
        self.update(|current| current + value);
    }

    fn decrement(&self, value: f64) {
        self.update(|current| current - value);
    }

    fn set(&self, value: f64) {
        self.update(|_| value);
    }
}

struct HistogramBridge {
    histogram: opentelemetry::metrics::Histogram<f64>,
    attributes: Vec<KeyValue>,
}

impl HistogramFn for HistogramBridge {
    fn record(&self, value: f64) {
        self.histogram.record(value, &self.attributes);
    }
}

impl metrics::Recorder for Recorder {
    fn describe_counter(&self, key: KeyName, _unit: Option<Unit>, description: SharedString) {
        self.describe(&key, &description);
    }

    fn describe_gauge(&self, key: KeyName, _unit: Option<Unit>, description: SharedString) {
        self.describe(&key, &description);
    }

    fn describe_histogram(&self, key: KeyName, _unit: Option<Unit>, description: SharedString) {
        self.describe(&key, &description);
    }

    fn register_counter(&self, key: &Key, _metadata: &Metadata<'_>) -> Counter {
        let counter = self
            .meter
            .u64_counter(key.name().to_owned())
            .with_description(self.description(key.name()))
            .build();
        Counter::from_arc(Arc::new(CounterBridge {
            counter,
            attributes: attributes(key),
            last_absolute: AtomicU64::new(0),
        }))
    }

    fn register_gauge(&self, key: &Key, _metadata: &Metadata<'_>) -> Gauge {
        let gauge = self
            .meter
            .f64_gauge(key.name().to_owned())
            .with_description(self.description(key.name()))
            .build();
        Gauge::from_arc(Arc::new(GaugeBridge {
            gauge,
            attributes: attributes(key),
            value: AtomicU64::new(0.0_f64.to_bits()),
        }))
    }

    fn register_histogram(&self, key: &Key, _metadata: &Metadata<'_>) -> Histogram {
        let histogram = self
            .meter
            .f64_histogram(key.name().to_owned())
            .with_description(self.description(key.name()))
            .build();
        Histogram::from_arc(Arc::new(HistogramBridge {
            histogram,
            attributes: attributes(key),
        }))
    }
}

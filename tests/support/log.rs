//! What the servers of a test write to the log.

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::{Arc, Mutex, PoisonError};

use tracing::Dispatch;
use tracing::field::{Field, Visit};
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::layer::{Context, SubscriberExt as _};

/// The fields of one line of the log, by name. The text of the line is `message`.
#[derive(Debug, Clone, Default)]
pub struct Line(HashMap<&'static str, String>);

impl Line {
    /// Returns the field `name`, or an empty text if the line has none.
    pub fn field(&self, name: &str) -> &str {
        self.0.get(name).map_or("", String::as_str)
    }
}

impl Visit for Line {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name(), value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.0.insert(field.name(), format!("{value:?}"));
    }
}

type Lines = Arc<Mutex<Vec<(&'static str, Line)>>>;

struct Collector(Lines);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Collector {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let mut line = Line::default();
        event.record(&mut line);
        let mut lines = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        lines.push((event.metadata().name(), line));
    }
}

/// Collects what this thread logs, for as long as it lives.
///
/// The servers of a test run on the thread of the test, unless the test asks for more than
/// one, so this is their log and no other test's.
pub struct Log {
    lines: Lines,
    /// Whether an event is wanted is asked once and remembered for all threads. While there is
    /// one collector, only the thread that logs the event first is asked, and that may be
    /// another test's, which collects nothing. With two, both are.
    _second: Dispatch,
    _collecting: DefaultGuard,
}

impl Log {
    /// Starts to collect.
    pub fn collect() -> Self {
        let lines = Lines::default();
        let collector = tracing_subscriber::registry().with(Collector(Arc::clone(&lines)));
        Self {
            lines,
            _second: Dispatch::new(tracing_subscriber::registry()),
            _collecting: tracing::subscriber::set_default(collector),
        }
    }

    /// Returns the lines logged so far for the event `name`.
    pub fn named(&self, name: &str) -> Vec<Line> {
        let lines = self.lines.lock().unwrap_or_else(PoisonError::into_inner);
        let named = lines.iter().filter(|(event, _)| *event == name);
        named.map(|(_, line)| line.clone()).collect()
    }
}

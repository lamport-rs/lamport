//! Counts and times commands and queries, from their arrival to the outcome that their senders get.

use lamport_telemetry::names;
use tokio::time::Instant;

/// The outcomes for which the name can have no handler. A sender can invent names, and each would add series.
const WITHOUT_HANDLER: [&str; 3] = ["no_handler", "id_taken", "stopping"];

/// The outcome if the sender leaves before another one.
const CANCELLED: &str = "cancelled";

/// A command or a query that has arrived. It counts as [`CANCELLED`] if this is dropped before its end.
pub(crate) struct Sent {
    /// The names of the metrics.
    total: &'static str,
    duration: &'static str,
    context: String,
    name: String,
    began: Instant,
    /// Whether the name is known to have a handler.
    pub(crate) has_handler: bool,
    is_timed: bool,
    is_over: bool,
}

impl Sent {
    pub(crate) fn command(context: &str, name: &str) -> Self {
        let mut sent = Self::begin((names::COMMANDS, names::COMMAND_DURATION), context, name);
        // The bus answers a command without a handler at once, so the sender can't leave before.
        sent.has_handler = true;
        sent
    }

    pub(crate) fn query(context: &str, name: &str) -> Self {
        Self::begin((names::QUERIES, names::QUERY_DURATION), context, name)
    }

    fn begin((total, duration): (&'static str, &'static str), context: &str, name: &str) -> Self {
        Self {
            total,
            duration,
            context: context.to_owned(),
            name: name.to_owned(),
            began: Instant::now(),
            has_handler: false,
            is_timed: false,
            is_over: false,
        }
    }

    /// Records the duration of a live query, whose sender has the current results.
    pub(crate) fn is_current(&mut self) {
        self.time(&self.context, &self.name);
        self.is_timed = true;
    }

    /// Counts an update that the sender of a live query takes.
    pub(crate) fn update(&self) {
        let labels = [("context", self.context.clone()), ("name", self.name.clone())];
        metrics::counter!(names::LIVE_QUERY_UPDATES, &labels).increment(1);
    }

    /// Records the outcome, and the duration unless that was done.
    pub(crate) fn end(&mut self, outcome: &'static str) {
        self.is_over = true;
        let is_invented = WITHOUT_HANDLER.contains(&outcome) || (outcome == CANCELLED && !self.has_handler);
        let (context, name) = if is_invented {
            ("unknown", "unknown")
        } else {
            (&*self.context, &*self.name)
        };
        if !self.is_timed {
            self.time(context, name);
        }
        let labels = [("context", context), ("name", name), ("outcome", outcome)];
        let labels = labels.map(|(label, value)| (label, value.to_owned()));
        metrics::counter!(self.total, &labels).increment(1);
    }

    fn time(&self, context: &str, name: &str) {
        let labels = [("context", context.to_owned()), ("name", name.to_owned())];
        metrics::histogram!(self.duration, &labels).record(self.began.elapsed());
    }
}

impl Drop for Sent {
    fn drop(&mut self) {
        if !self.is_over {
            self.end(CANCELLED);
        }
    }
}

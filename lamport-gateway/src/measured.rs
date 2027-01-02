//! What is measured of commands and queries: how many are queued and in progress, and for how long.

use std::sync::{Arc, OnceLock};

use lamport_telemetry::trace::Span;
use lamport_telemetry::{Counted, names};
use metrics::{Gauge, Histogram, gauge, histogram};
use tokio::time::Instant;

/// The names of the metrics of a bus.
pub(crate) struct Names {
    /// What a span calls a message.
    message: &'static str,
    handlers: &'static str,
    queued: &'static str,
    queue_duration: &'static str,
    in_progress: &'static str,
    handling_duration: &'static str,
}

pub(crate) const COMMANDS: Names = Names {
    message: "command",
    handlers: names::COMMAND_HANDLERS,
    queued: names::COMMANDS_QUEUED,
    queue_duration: names::COMMAND_QUEUE_DURATION,
    in_progress: names::COMMANDS_IN_PROGRESS,
    handling_duration: names::COMMAND_HANDLING_DURATION,
};

pub(crate) const QUERIES: Names = Names {
    message: "query",
    handlers: names::QUERY_HANDLERS,
    queued: names::QUERIES_QUEUED,
    queue_duration: names::QUERY_QUEUE_DURATION,
    in_progress: names::QUERIES_IN_PROGRESS,
    handling_duration: names::QUERY_HANDLING_DURATION,
};

/// A subscription of a handler to a name, and the metrics of what the handler is given for it.
pub(crate) struct Subscription {
    /// Looked up with the first message, so that a name without messages has no histograms.
    stages: OnceLock<Arc<Stages>>,
    _handler: Counted,
}

/// The metrics of the messages with one name in a context.
struct Stages {
    queued: Gauge,
    queue_duration: Histogram,
    in_progress: Gauge,
    handling_duration: Histogram,
}

/// A command or query with a handler, which counts as queued or in progress until this is dropped.
pub(crate) struct Measured {
    stages: Arc<Stages>,
    stage: Counted,
    /// When the stage began.
    since: Instant,
    /// The span in the queue, as a part of the sender's call.
    waiting: Option<Span>,
}

impl Subscription {
    pub(crate) fn new(names: &Names, context: &str, name: &str) -> Self {
        let handlers = gauge!(names.handlers, "context" => context.to_owned(), "name" => name.to_owned());
        Self {
            stages: OnceLock::new(),
            _handler: Counted::new(handlers),
        }
    }

    /// Begins to measure a message with this name, which is queued.
    pub(crate) fn queue(&self, names: &Names, context: &str, name: &str) -> Measured {
        let stages = self.stages.get_or_init(|| {
            let labels = [("context", context.to_owned()), ("name", name.to_owned())];
            Arc::new(Stages {
                queued: gauge!(names.queued, &labels),
                queue_duration: histogram!(names.queue_duration, &labels),
                in_progress: gauge!(names.in_progress, &labels),
                handling_duration: histogram!(names.handling_duration, &labels),
            })
        });
        Measured {
            stage: Counted::new(stages.queued.clone()),
            stages: Arc::clone(stages),
            since: Instant::now(),
            waiting: Span::begin("queue", names.message),
        }
    }
}

impl Measured {
    /// Records that the handler received the message.
    pub(crate) fn delivered(&mut self) {
        self.stages.queue_duration.record(self.since.elapsed());
        self.stage = Counted::new(self.stages.in_progress.clone());
        self.since = Instant::now();
        self.waiting = None;
    }

    /// Records that the handler has answered the message that it received.
    pub(crate) fn answered(&self) {
        self.stages.handling_duration.record(self.since.elapsed());
    }
}

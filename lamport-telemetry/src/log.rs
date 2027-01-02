//! The log of the process, on the standard error stream.

use std::backtrace::{Backtrace, BacktraceStatus};
use std::io::{self, IsTerminal as _};
use std::sync::{Mutex, OnceLock, PoisonError};
use std::{panic, thread};

pub use tracing::level_filters::LevelFilter;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;
use tracing_subscriber::{Registry, reload};

/// The target of the audit log, which every level contains.
pub const AUDIT: &str = "lamport::audit";

/// Every level, from the most detailed one. With the last one, only the audit log is left.
pub const LEVELS: [LevelFilter; 6] = [
    LevelFilter::TRACE,
    LevelFilter::DEBUG,
    LevelFilter::INFO,
    LevelFilter::WARN,
    LevelFilter::ERROR,
    LevelFilter::OFF,
];

/// The level of the log, once the log has started. Locked during a change, so that the log has each one in order.
static LEVEL: OnceLock<Mutex<reload::Handle<Targets, Registry>>> = OnceLock::new();

/// Logs what this process does from now on, up to `level`. With `json`, each line is a JSON object.
///
/// Does nothing if the process has a subscriber of `tracing` already.
pub fn start(level: LevelFilter, json: bool) {
    let (filter, handle) = reload::Layer::new(up_to(level));
    let registry = tracing_subscriber::registry().with(filter);
    let lines = tracing_subscriber::fmt::layer().with_writer(io::stderr);
    let started = if json {
        registry.with(lines.json().flatten_event(true)).try_init()
    } else {
        // https://no-color.org
        let no_color = std::env::var_os("NO_COLOR").is_some_and(|value| !value.is_empty());
        registry
            .with(lines.with_ansi(io::stderr().is_terminal() && !no_color))
            .try_init()
    };
    if started.is_ok() {
        let _first = LEVEL.set(Mutex::new(handle));
    }
}

/// Returns what the log contains at `level`.
fn up_to(level: LevelFilter) -> Targets {
    Targets::new().with_default(level).with_target(AUDIT, LevelFilter::INFO)
}

/// Returns the level of the log, if [`start`] has started it.
pub fn level() -> Option<LevelFilter> {
    let handle = LEVEL.get()?.lock().unwrap_or_else(PoisonError::into_inner);
    handle.clone_current()?.default_level()
}

/// Changes the level of the log, if [`start`] has started it.
///
/// The change is logged whatever the two levels are, because it can hide what happens next.
pub fn change(to: LevelFilter) {
    let Some(handle) = LEVEL.get() else { return };
    let handle = handle.lock().unwrap_or_else(PoisonError::into_inner);
    let Some(from) = handle.clone_current().and_then(|current| current.default_level()) else {
        return;
    };
    // Fails only without the subscriber, which lives as long as the process.
    let _changed = handle.reload(up_to(from.max(LevelFilter::INFO)));
    tracing::info!(name: "log.level.changed", %from, %to, "the log level changed");
    let _changed = handle.reload(up_to(to));
}

/// Logs each panic from now on, as one error with its thread and place.
///
/// What reported panics before reports those that the log leaves out.
pub fn panics() {
    let before = panic::take_hook();
    panic::set_hook(Box::new(move |info| {
        if !tracing::enabled!(tracing::Level::ERROR) {
            return before(info);
        }
        // Only if RUST_BACKTRACE asks for it.
        let backtrace = Backtrace::capture();
        let backtrace = (backtrace.status() == BacktraceStatus::Captured).then(|| tracing::field::display(backtrace));
        tracing::error!(
            name: "thread.panicked",
            thread = thread::current().name(),
            location = info.location().map(tracing::field::display),
            backtrace,
            "a thread panicked: {}",
            info.payload_as_str().unwrap_or("without a text"),
        );
    }));
}

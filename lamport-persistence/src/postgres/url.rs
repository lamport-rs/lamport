//! Reading the connection URL without its secrets in the log.
//!
//! The driver logs a parameter of the URL that it doesn't know, and a line of the password file that it can't read, both
//! with the whole value.

use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use sqlx::postgres::PgConnectOptions;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Metadata, Subscriber, span};

/// Reads the connection `url`. Logs the warnings of the driver without values.
pub(super) fn parse(url: &str) -> sqlx::Result<PgConnectOptions> {
    let warnings = Warnings::default();
    let options = tracing::subscriber::with_default(warnings.clone(), || url.parse());
    for Warning { message, key } in warnings.0.lock().unwrap_or_else(PoisonError::into_inner).iter() {
        tracing::warn!(name: "store.database.url", key, "{message}");
    }
    options
}

/// A log that keeps only what contains no value.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<Warning>>>);

#[derive(Default)]
struct Warning {
    message: String,
    /// The name of a parameter.
    key: Option<String>,
}

impl Visit for Warning {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        match field.name() {
            "message" => self.message = format!("{value:?}"),
            "key" => self.key = Some(format!("{value:?}")),
            _ => {}
        }
    }
}

impl Subscriber for Warnings {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() <= Level::WARN
    }

    fn event(&self, event: &Event<'_>) {
        let mut warning = Warning::default();
        event.record(&mut warning);
        self.0.lock().unwrap_or_else(PoisonError::into_inner).push(warning);
    }

    fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}

    fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}

    fn enter(&self, _span: &span::Id) {}

    fn exit(&self, _span: &span::Id) {}
}

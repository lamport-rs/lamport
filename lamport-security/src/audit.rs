//! The audit log: who asked to change the system, what they asked for, and whether they were allowed to.
//!
//! An entry is written before the change begins, so that there is also one for a caller that doesn't wait for the
//! result. It doesn't say whether the change succeeded. Entries are part of the log of the process, at every level.

use lamport_telemetry::log::AUDIT;

use crate::authorization::{Claims, Scope};

/// A change that someone asked for.
#[derive(Debug, Clone, Copy)]
pub struct Entry<'a> {
    /// Who asked.
    pub caller: &'a Claims,
    /// The call or the request.
    pub action: &'a str,
    /// What it applies to.
    pub scope: Scope<'a>,
    /// The subscription that it changes, if it is about one and was allowed.
    pub subscription: Option<&'a str>,
}

impl Entry<'_> {
    /// Writes that the caller was allowed to make the change.
    pub fn allowed(&self) {
        self.write("allowed");
    }

    /// Writes that the change was refused.
    pub fn denied(&self) {
        self.write("denied");
    }

    fn write(&self, outcome: &'static str) {
        let context = match self.scope {
            Scope::System => None,
            Scope::Context(context) => Some(context),
        };
        tracing::info!(
            name: "audit.action",
            target: AUDIT,
            subject = self.caller.subject,
            authentication = self.caller.authentication,
            action = self.action,
            context,
            subscription = self.subscription,
            outcome,
            "a change was requested",
        );
    }
}

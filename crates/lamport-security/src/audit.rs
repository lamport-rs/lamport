//! The audit log: who changed the system, what they asked for, and what came of it.
//!
//! An entry is a log event at level `info` under the target [`TARGET`], so that it goes
//! wherever the logs go (standard output, and the OTLP collector when one is configured)
//! and can be routed apart from the other logs by its target. Each entry names the caller
//! by its subject and how it was identified, the action, the context it applies to, if
//! one, and the outcome: `denied`, `allowed` when the outcome is not known when the entry
//! is written, or the status the call ended with.

use crate::authorization::{Access, Claims, Scope};

/// Target of every audit log event.
pub const TARGET: &str = "lamport::audit";

/// Who asked, as the audit log names a caller without claims.
const NOBODY: &str = "";

/// One action someone asked for.
#[derive(Debug, Clone, Copy)]
pub struct Entry<'a> {
    /// Who asked, if anyone could be identified.
    pub caller: Option<&'a Claims>,
    /// What was asked for: the call or the request.
    pub action: &'a str,
    /// What it applies to.
    pub scope: Scope<'a>,
    /// What it needs.
    pub access: Access,
}

impl Entry<'_> {
    /// Records the entry with its outcome.
    pub fn record(&self, outcome: &str) {
        let (subject, auth_type) = self
            .caller
            .map_or((NOBODY, NOBODY), |caller| (caller.subject.as_str(), caller.auth_type));
        let context = match self.scope {
            Scope::Cluster => NOBODY,
            Scope::Context(context) => context,
        };
        tracing::info!(
            name: "audit.action",
            target: TARGET,
            subject,
            auth_type,
            action = self.action,
            context,
            access = self.access.name(),
            outcome,
            "{{subject}} asked for {{action}}: {{outcome}}",
        );
    }
}

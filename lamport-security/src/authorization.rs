//! The roles of a caller, and what they allow.
//!
//! A caller has roles for the whole system and for single contexts. A call needs an [`Access`] to a [`Scope`], which
//! one of the general roles `read`, `write` and `admin` allows. Each includes the ones before it. This is the model of
//! Temporal, with contexts in place of namespaces.
//!
//! The other roles allow no access. Each opens single calls, which the protocol chooses with [`Role::has_any`].

use std::collections::HashMap;
use std::ops::BitOr;
use std::time::Duration;

use tokio_rustls::rustls::pki_types::UnixTime;

/// The name that a permission for the whole system has in place of a context.
pub const SYSTEM: &str = "lamport-system";

/// A set of roles, as a bit mask.
///
/// The general roles are the highest bits, so a set allows an access if it is at least the role for it, as a number.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Role(u16);

impl Role {
    /// No role.
    pub const NONE: Self = Self(0);
    /// Sends commands.
    pub const DISPATCH_COMMANDS: Self = Self(1);
    /// Handles commands.
    pub const SUBSCRIBE_COMMAND_HANDLER: Self = Self(1 << 1);
    /// Sends queries.
    pub const DISPATCH_QUERY: Self = Self(1 << 2);
    /// Handles queries.
    pub const SUBSCRIBE_QUERY_HANDLER: Self = Self(1 << 3);
    /// Reads events and snapshots.
    pub const READ_EVENTS: Self = Self(1 << 4);
    /// Appends events and stores snapshots.
    pub const PUBLISH_EVENTS: Self = Self(1 << 5);
    /// Reads.
    pub const READER: Self = Self(1 << 6);
    /// Reads and writes.
    pub const WRITER: Self = Self(1 << 7);
    /// Does everything.
    pub const ADMIN: Self = Self(1 << 8);

    /// Each role with its name.
    const NAMES: [(&'static str, Self); 9] = [
        ("dispatch_commands", Self::DISPATCH_COMMANDS),
        ("subscribe_command_handler", Self::SUBSCRIBE_COMMAND_HANDLER),
        ("dispatch_query", Self::DISPATCH_QUERY),
        ("subscribe_query_handler", Self::SUBSCRIBE_QUERY_HANDLER),
        ("read_events", Self::READ_EVENTS),
        ("publish_events", Self::PUBLISH_EVENTS),
        ("read", Self::READER),
        ("write", Self::WRITER),
        ("admin", Self::ADMIN),
    ];

    /// Returns the role with this `name`, in upper or lower case.
    #[must_use]
    pub fn named(name: &str) -> Option<Self> {
        let known = Self::NAMES.iter().find(|(known, _)| known.eq_ignore_ascii_case(name));
        known.map(|(_, role)| *role)
    }

    /// Returns the names of the roles in this set.
    pub fn names(self) -> impl Iterator<Item = &'static str> {
        let roles = Self::NAMES.iter();
        roles
            .filter(move |(_, role)| self.has_any(*role))
            .map(|(name, _)| *name)
    }

    /// Whether this set contains one of `roles`, whatever access it allows.
    #[must_use]
    pub const fn has_any(self, roles: Self) -> bool {
        self.0 & roles.0 != 0
    }

    /// Whether this set allows `access`.
    #[must_use]
    pub fn allows(self, access: Access) -> bool {
        self >= access.role()
    }
}

impl BitOr for Role {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

/// What a call does, and so which general role it needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Access {
    /// Changes nothing.
    Read,
    /// Writes data.
    Write,
    /// Administers the system or a context.
    Admin,
}

impl Access {
    /// The lowest general role that allows this access.
    #[must_use]
    pub const fn role(self) -> Role {
        match self {
            Self::Read => Role::READER,
            Self::Write => Role::WRITER,
            Self::Admin => Role::ADMIN,
        }
    }
}

/// What a call applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Scope<'a> {
    /// The whole system.
    System,
    /// One context, by its name.
    Context(&'a str),
}

/// Who a caller is, and its roles.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Claims {
    /// The identity of the caller. Empty if the server is open.
    pub subject: String,
    /// How the caller was identified.
    pub authentication: &'static str,
    /// The roles for the whole system, which apply to every context too.
    system: Role,
    /// The roles for single contexts.
    contexts: HashMap<String, Role>,
    /// Until when the claims are valid, as the time since 1970. Absent if they don't expire.
    until: Option<Duration>,
}

impl Claims {
    /// Returns the claims of the caller `subject` without a role. `authentication` says how it was identified.
    #[must_use]
    pub fn new(subject: impl Into<String>, authentication: &'static str) -> Self {
        Self {
            subject: subject.into(),
            authentication,
            ..Self::default()
        }
    }

    /// Adds `role` for the context `scope`, or for the whole system if that is [`SYSTEM`].
    #[must_use]
    pub fn with(mut self, scope: &str, role: Role) -> Self {
        let roles = if scope == SYSTEM {
            &mut self.system
        } else {
            self.contexts.entry(scope.to_owned()).or_default()
        };
        *roles = *roles | role;
        self
    }

    /// Limits the claims to the time before `until`, as the time since 1970.
    #[must_use]
    pub fn until(mut self, until: Duration) -> Self {
        self.until = Some(until);
        self
    }

    /// Returns how long the claims are still valid, unless they don't expire.
    #[must_use]
    pub fn left(&self) -> Option<Duration> {
        self.until.map(|until| until.saturating_sub(now()))
    }

    /// Returns the roles that apply to `scope`.
    #[must_use]
    pub fn roles_in(&self, scope: Scope<'_>) -> Role {
        match scope {
            Scope::System => self.system,
            Scope::Context(context) => self.system | self.contexts.get(context).copied().unwrap_or_default(),
        }
    }

    /// Whether the caller has `access` to `scope`.
    #[must_use]
    pub fn allow(&self, scope: Scope<'_>, access: Access) -> bool {
        self.roles_in(scope).allows(access)
    }
}

/// Returns the time since 1970, to the second.
pub(crate) fn now() -> Duration {
    Duration::from_secs(UnixTime::now().as_secs())
}

#[cfg(test)]
mod tests {
    use super::{Access, Claims, Role, SYSTEM, Scope};

    const ALL: [Access; 3] = [Access::Read, Access::Write, Access::Admin];

    /// The roles that open single calls.
    const SINGLE: [Role; 6] = [
        Role::DISPATCH_COMMANDS,
        Role::SUBSCRIBE_COMMAND_HANDLER,
        Role::DISPATCH_QUERY,
        Role::SUBSCRIBE_QUERY_HANDLER,
        Role::READ_EVENTS,
        Role::PUBLISH_EVENTS,
    ];

    fn claims(permissions: &[(&str, Role)]) -> Claims {
        let claims = Claims::new("alice", "test");
        permissions
            .iter()
            .fold(claims, |claims, (scope, role)| claims.with(scope, *role))
    }

    #[test]
    fn a_general_role_includes_the_lower_ones() {
        let allowed = |role: Role| ALL.map(|access| role.allows(access));
        assert_eq!(allowed(Role::NONE), [false, false, false]);
        assert_eq!(allowed(Role::READER), [true, false, false]);
        assert_eq!(allowed(Role::WRITER), [true, true, false]);
        assert_eq!(allowed(Role::ADMIN), [true, true, true]);
    }

    #[test]
    fn roles_for_single_calls_allow_no_access_even_together() {
        let all = SINGLE.into_iter().fold(Role::NONE, |roles, role| roles | role);
        for access in ALL {
            assert!(!all.allows(access), "{access:?}");
        }
        assert!((all | Role::READER).allows(Access::Read));
        assert!(!(all | Role::READER).allows(Access::Write));
        assert!(!(all | Role::WRITER).allows(Access::Admin));
    }

    #[test]
    fn each_role_has_one_name() {
        let all = [Role::READER, Role::WRITER, Role::ADMIN].into_iter().chain(SINGLE);
        for role in all {
            let names: Vec<_> = role.names().collect();
            let [name] = names[..] else {
                panic!("{role:?} has the names {names:?}");
            };
            assert_eq!(Role::named(name), Some(role));
            assert_eq!(Role::named(&name.to_uppercase()), Some(role));
        }
    }

    #[test]
    fn other_names_are_no_role() {
        for name in ["", "worker", "read ", "read,write"] {
            assert_eq!(Role::named(name), None, "{name:?}");
        }
    }

    #[test]
    fn a_role_for_a_context_applies_only_to_it() {
        let claims = claims(&[("orders", Role::WRITER), ("billing", Role::READER)]);
        assert!(claims.allow(Scope::Context("orders"), Access::Write));
        assert!(!claims.allow(Scope::Context("orders"), Access::Admin));
        assert!(!claims.allow(Scope::Context("billing"), Access::Write));
        assert!(!claims.allow(Scope::Context("shipping"), Access::Read));
        assert!(!claims.allow(Scope::System, Access::Read));
    }

    #[test]
    fn a_role_for_the_system_applies_to_every_context() {
        let claims = claims(&[(SYSTEM, Role::READER), ("orders", Role::WRITER)]);
        assert!(claims.allow(Scope::System, Access::Read));
        assert!(!claims.allow(Scope::System, Access::Write));
        assert!(claims.allow(Scope::Context("anything"), Access::Read));
        assert!(claims.allow(Scope::Context("orders"), Access::Write));
    }

    #[test]
    fn roles_for_one_context_add_up() {
        let claims = claims(&[("orders", Role::PUBLISH_EVENTS), ("orders", Role::READER)]);
        let roles = claims.roles_in(Scope::Context("orders"));
        assert_eq!(roles, Role::PUBLISH_EVENTS | Role::READER);
    }
}

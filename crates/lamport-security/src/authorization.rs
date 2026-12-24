//! Roles, claims, and the decision whether a caller may do something.
//!
//! This is the model of Temporal's default authorizer, with contexts in place of
//! namespaces:
//!
//! - A caller holds a [`Role`] for the whole system and one for each context it is given
//!   rights in. A role is a set of `worker`, `read`, `write`, and `admin`.
//! - An operation needs [`Access`] in a [`Scope`]: read-only, write, or admin, on the
//!   cluster or on one context.
//! - The role that counts for a context is the caller's role for the system together with
//!   its role for that context; for the cluster, the role for the system alone. It allows
//!   the access if, as a number, it is at least the role the access needs: `read` for
//!   read-only, `write` for write, `admin` for admin. So `admin` allows everything,
//!   `write` allows reading, and `worker` alone allows nothing.

use std::collections::HashMap;
use std::ops::{BitOr, BitOrAssign};

/// Name that a permission gives instead of a context to grant a role for the whole system.
pub const SYSTEM_SCOPE: &str = "lamport-system";

/// A set of roles, as a bit mask.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Role(u8);

impl Role {
    /// No role.
    pub const NONE: Self = Self(0);
    /// Runs work for a context. Allows nothing on its own.
    pub const WORKER: Self = Self(1);
    /// Reads.
    pub const READER: Self = Self(1 << 1);
    /// Reads and writes.
    pub const WRITER: Self = Self(1 << 2);
    /// Does everything.
    pub const ADMIN: Self = Self(1 << 3);

    /// Returns the role a permission names: `read`, `write`, `worker`, or `admin`, in any
    /// case. Anything else names no role.
    #[must_use]
    pub fn named(permission: &str) -> Self {
        match permission.to_ascii_lowercase().as_str() {
            "read" => Self::READER,
            "write" => Self::WRITER,
            "worker" => Self::WORKER,
            "admin" => Self::ADMIN,
            _ => Self::NONE,
        }
    }

    /// Whether this role allows `access`.
    #[must_use]
    pub fn allows(self, access: Access) -> bool {
        self >= access.needs()
    }
}

impl BitOr for Role {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

impl BitOrAssign for Role {
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}

/// What an operation does, and so which role it needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Access {
    /// Reads and changes nothing.
    ReadOnly,
    /// Writes data.
    Write,
    /// Administers the system or a context.
    Admin,
}

impl Access {
    /// The least role that allows this access.
    #[must_use]
    pub fn needs(self) -> Role {
        match self {
            Self::ReadOnly => Role::READER,
            Self::Write => Role::WRITER,
            Self::Admin => Role::ADMIN,
        }
    }

    /// The name of this access in the audit log and in refusals.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::ReadOnly => "read",
            Self::Write => "write",
            Self::Admin => "admin",
        }
    }
}

/// What an operation applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Scope<'a> {
    /// The cluster as a whole: its nodes, or every context.
    Cluster,
    /// One context, by name.
    Context(&'a str),
}

/// Who a caller is and the roles it holds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Claims {
    /// The caller's identity: the subject of its token.
    pub subject: String,
    /// The caller's role for the whole system, which holds in every context too.
    pub system: Role,
    /// The caller's roles for single contexts.
    pub contexts: HashMap<String, Role>,
    /// How the caller was identified, such as `jwt` or `token`.
    pub auth_type: &'static str,
}

impl Claims {
    /// Returns the claims of a caller that holds `role` for the whole system.
    #[must_use]
    pub fn system(subject: impl Into<String>, role: Role, auth_type: &'static str) -> Self {
        Self {
            subject: subject.into(),
            system: role,
            contexts: HashMap::new(),
            auth_type,
        }
    }

    /// Adds the role a permission grants: `<context>:<role>`, or [`SYSTEM_SCOPE`] in place
    /// of the context for the whole system.
    pub fn grant(&mut self, scope: &str, role: Role) {
        if scope == SYSTEM_SCOPE {
            self.system |= role;
        } else {
            *self.contexts.entry(scope.to_owned()).or_default() |= role;
        }
    }

    /// Returns the role that counts in `scope`.
    #[must_use]
    pub fn role_in(&self, scope: Scope<'_>) -> Role {
        match scope {
            Scope::Cluster => self.system,
            Scope::Context(context) => self.system | self.contexts.get(context).copied().unwrap_or_default(),
        }
    }

    /// Whether these claims allow `access` in `scope`.
    #[must_use]
    pub fn allow(&self, scope: Scope<'_>, access: Access) -> bool {
        self.role_in(scope).allows(access)
    }
}

/// Decides whether a caller with `claims`, or none, may do what needs `access` in `scope`.
///
/// A caller without claims may do nothing.
#[must_use]
pub fn authorize(claims: Option<&Claims>, scope: Scope<'_>, access: Access) -> bool {
    claims.is_some_and(|claims| claims.allow(scope, access))
}

#[cfg(test)]
mod tests {
    use super::{Access, Claims, Role, SYSTEM_SCOPE, Scope, authorize};

    fn claims(permissions: &[(&str, &str)]) -> Claims {
        let mut claims = Claims::default();
        for (scope, role) in permissions {
            claims.grant(scope, Role::named(role));
        }
        claims
    }

    #[test]
    fn a_role_allows_the_access_it_needs_and_less() {
        let cases = [
            (Role::NONE, [false, false, false]),
            (Role::WORKER, [false, false, false]),
            (Role::READER, [true, false, false]),
            (Role::WRITER, [true, true, false]),
            (Role::ADMIN, [true, true, true]),
            (Role::WORKER | Role::READER, [true, false, false]),
            (Role::WORKER | Role::WRITER, [true, true, false]),
        ];
        for (role, allowed) in cases {
            let decided = [Access::ReadOnly, Access::Write, Access::Admin].map(|access| role.allows(access));
            assert_eq!(decided, allowed, "{role:?}");
        }
    }

    #[test]
    fn permissions_name_roles_in_any_case() {
        assert_eq!(Role::named("READ"), Role::READER);
        assert_eq!(Role::named("Write"), Role::WRITER);
        assert_eq!(Role::named("worker"), Role::WORKER);
        assert_eq!(Role::named("admin"), Role::ADMIN);
        assert_eq!(Role::named("owner"), Role::NONE);
    }

    #[test]
    fn a_context_role_holds_in_its_context_only() {
        let claims = claims(&[("orders", "write"), ("billing", "read")]);
        assert!(claims.allow(Scope::Context("orders"), Access::Write));
        assert!(!claims.allow(Scope::Context("orders"), Access::Admin));
        assert!(claims.allow(Scope::Context("billing"), Access::ReadOnly));
        assert!(!claims.allow(Scope::Context("billing"), Access::Write));
        assert!(!claims.allow(Scope::Context("shipping"), Access::ReadOnly));
        assert!(!claims.allow(Scope::Cluster, Access::ReadOnly));
    }

    #[test]
    fn a_system_role_holds_in_every_context_and_for_the_cluster() {
        let claims = claims(&[(SYSTEM_SCOPE, "read"), ("orders", "write")]);
        assert!(claims.allow(Scope::Cluster, Access::ReadOnly));
        assert!(!claims.allow(Scope::Cluster, Access::Write));
        assert!(claims.allow(Scope::Context("anything"), Access::ReadOnly));
        assert!(claims.allow(Scope::Context("orders"), Access::Write));

        let admin = claims_of_admin();
        for scope in [Scope::Cluster, Scope::Context("orders")] {
            assert!(admin.allow(scope, Access::Admin));
        }
    }

    fn claims_of_admin() -> Claims {
        Claims::system("operator", Role::ADMIN, "test")
    }

    #[test]
    fn roles_granted_twice_add_up() {
        let claims = claims(&[("orders", "worker"), ("orders", "read")]);
        assert_eq!(claims.role_in(Scope::Context("orders")), Role::WORKER | Role::READER);
    }

    #[test]
    fn a_caller_without_claims_may_do_nothing() {
        assert!(!authorize(None, Scope::Context("orders"), Access::ReadOnly));
        assert!(authorize(
            Some(&claims_of_admin()),
            Scope::Context("orders"),
            Access::ReadOnly
        ));
    }
}

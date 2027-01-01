//! Where a store keeps its data, and how it signs in.

use std::fmt;
use std::path::PathBuf;

/// Where a store keeps its data, with what the engine needs to reach it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Database {
    /// PostgreSQL, for every deployment.
    Postgres(PostgresServer),
    /// Turso, inside this process, for development.
    Embedded {
        /// The database file, which no other process can open at the same time. `None` keeps the data in memory.
        path: Option<PathBuf>,
    },
}

/// A PostgreSQL server, and how to connect to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresServer {
    /// The name or IP address of the host, or the absolute path of the folder with its Unix socket. `localhost` by
    /// default.
    pub host: String,
    /// The port, also of a Unix socket. 5432 by default.
    pub port: u16,
    /// The name of the database. `lamport` by default.
    pub name: String,
    /// The user that owns the tables. `lamport` by default.
    pub user: String,
    /// How the password is found. None by default.
    pub password: Password,
    /// Encryption of the connections.
    pub tls: Tls,
    /// Maximum number of connections in the pool. 12 by default.
    ///
    /// Few on purpose: excess statements wait in this process instead of competing for the CPU of the database.
    pub connections: u32,
}

impl Default for PostgresServer {
    fn default() -> Self {
        Self {
            host: "localhost".to_owned(),
            port: 5432,
            name: "lamport".to_owned(),
            user: "lamport".to_owned(),
            password: Password::default(),
            tls: Tls::default(),
            connections: 12,
        }
    }
}

/// How the password of the database is found.
#[derive(Clone, Default, PartialEq, Eq)]
pub enum Password {
    /// The database doesn't ask for one.
    #[default]
    None,
    /// This one.
    Fixed(String),
    /// A program prints it. The store runs the program when it opens, every 5 minutes, and when the database refuses
    /// the password, which can be a token that expires. Each new connection uses the latest password.
    Command {
        /// The name or the path of the program.
        program: String,
        /// Its arguments.
        args: Vec<String>,
    },
}

impl fmt::Debug for Password {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("None"),
            Self::Fixed(_) => f.write_str("Fixed(<redacted>)"),
            // An argument can be a secret.
            Self::Command { program, .. } => f
                .debug_struct("Command")
                .field("program", program)
                .finish_non_exhaustive(),
        }
    }
}

/// Encryption of the connections to PostgreSQL.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Tls {
    /// Whether TLS is used.
    pub mode: TlsMode,
    /// The file with further certificate authorities to trust, for [`TlsMode::VerifyFull`]. Those of the system are
    /// always trusted.
    pub ca_file: Option<PathBuf>,
    /// The file with the certificate that the store presents to the database.
    pub cert_file: Option<PathBuf>,
    /// The file with the private key of that certificate.
    pub key_file: Option<PathBuf>,
}

/// Whether the connections to PostgreSQL use TLS.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TlsMode {
    /// Never.
    Disable,
    /// If the database supports it.
    #[default]
    Prefer,
    /// Always, without a check of the certificate.
    Require,
    /// Always, with a check of the certificate and of the host name in it.
    VerifyFull,
}

#[cfg(test)]
mod tests {
    use super::Password;

    #[test]
    fn a_password_is_redacted() {
        let fixed = Password::Fixed("hunter2".to_owned());
        let command = Password::Command {
            program: "print".to_owned(),
            args: vec!["hunter2".to_owned()],
        };
        for password in [fixed, command] {
            let shown = format!("{password:?}");
            assert!(!shown.contains("hunter2"), "{shown}");
        }
    }
}

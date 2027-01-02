//! The schema of the PostgreSQL database.
//!
//! An operator creates and updates it with a command, and a server only checks it. So the nodes of a cluster can be
//! replaced one by one, and the user of a server needs no right to change the schema.

use std::collections::BTreeMap;
use std::sync::LazyLock;

use sqlx::PgConnection;
use sqlx::migrate::{MigrateError, Migrator};

use crate::postgres::{open, sign_in};
use crate::{DatabaseError, Error, PostgresServer, Result};

/// The migrations of this version.
static MIGRATIONS: LazyLock<Migrator> = LazyLock::new(|| {
    let mut migrations = sqlx::migrate!("./migrations");
    // A newer version can have added some. A deployment that goes back to this one runs its update as well.
    migrations.set_ignore_missing(true);
    migrations
});

/// More settings of the session that updates the schema.
///
/// A migration can take long, and an operator can have limited statements and transactions.
const UPDATE_SETTINGS: &str = "\
    SET statement_timeout = 0; \
    SET transaction_timeout = 0";

/// The schema in a PostgreSQL database, as the migrations that it was made with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schema {
    /// The checksum of each migration, by its version.
    applied: BTreeMap<i64, Vec<u8>>,
}

impl Schema {
    /// Creates the schema in the database of `server`, or updates it to this version, and returns it.
    ///
    /// Servers can use the database in the meantime. If two updates run at once, one waits for the other. A newer
    /// schema stays as it is.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is unreachable or refuses the user, if the user can't change the schema, or if
    /// the schema isn't one that this version can update.
    pub async fn update(server: &PostgresServer) -> Result<Self> {
        let mut connection = connect(server).await?;
        match MIGRATIONS.run_direct(&mut connection).await {
            Ok(()) => Self::of(&mut connection).await,
            Err(MigrateError::VersionMismatch(version)) => Err(different(version)),
            Err(error) => Err(Error::Schema(DatabaseError::new(error))),
        }
    }

    /// Reads the schema in the database of `server`.
    ///
    /// # Errors
    ///
    /// Returns an error if the database is unreachable, or refuses the user.
    pub async fn read(server: &PostgresServer) -> Result<Self> {
        Self::of(&mut connect(server).await?).await
    }

    /// Reads the schema on `connection`.
    pub(super) async fn of(connection: &mut PgConnection) -> Result<Self> {
        let exists = sqlx::query_scalar("SELECT to_regclass('_sqlx_migrations') IS NOT NULL");
        if !exists.fetch_one(&mut *connection).await? {
            return Ok(Self {
                applied: BTreeMap::new(),
            });
        }
        let applied = sqlx::query_as("SELECT version, checksum FROM _sqlx_migrations WHERE success");
        let applied: Vec<(i64, Vec<u8>)> = applied.fetch_all(connection).await.map_err(unreadable)?;
        Ok(Self {
            applied: applied.into_iter().collect(),
        })
    }

    /// The version of the schema. Absent in a database without one.
    #[must_use]
    pub fn version(&self) -> Option<i64> {
        self.applied.keys().next_back().copied()
    }

    /// The version that a server of this version needs.
    #[must_use]
    pub fn required() -> i64 {
        MIGRATIONS.iter().map(|migration| migration.version).max().unwrap_or(0)
    }

    /// Checks that a server of this version can use the schema, which can be newer.
    ///
    /// # Errors
    ///
    /// Returns an error that says what to do if the schema is missing, too old, or not the one of this version.
    pub fn check(&self) -> Result<()> {
        let required = Self::required();
        for migration in MIGRATIONS.iter() {
            match self.applied.get(&migration.version) {
                Some(checksum) if *checksum == *migration.checksum => {}
                Some(_) => return Err(different(migration.version)),
                None => {
                    let found = match self.version() {
                        Some(version) => format!("the schema of the database has version {version}"),
                        // Also if the user has no right to look for it.
                        None => "the database has no schema that the user can access".to_owned(),
                    };
                    return Err(Error::Schema(DatabaseError::message(format!(
                        "{found}, and version {required} is required. Run `lamport schema update`"
                    ))));
                }
            }
        }
        Ok(())
    }
}

/// Opens a connection that ends with the value, and with it a lock that a failed update leaves.
async fn connect(server: &PostgresServer) -> Result<PgConnection> {
    let options = sign_in::options(server).await?;
    let pool = open(server, &options, 1, UPDATE_SETTINGS).await?;
    Ok(pool.acquire().await?.detach())
}

fn different(version: i64) -> Error {
    Error::Schema(DatabaseError::message(format!(
        "version {version} of the schema in the database is not the one of this version of Lamport. Before the first \
         beta, a changed schema requires an empty database"
    )))
}

/// Says which rights a user needs that can't read the schema of another one.
fn unreadable(error: sqlx::Error) -> Error {
    const INSUFFICIENT_PRIVILEGE: &str = "42501";

    match &error {
        sqlx::Error::Database(refused) if refused.code().as_deref() == Some(INSUFFICIENT_PRIVILEGE) => {
            Error::Schema(DatabaseError::message(format!(
                "{}. The user of a server needs SELECT, INSERT, UPDATE and DELETE on all tables of the schema",
                refused.message()
            )))
        }
        _ => error.into(),
    }
}

//! What the tests of several crates share.

mod certificates;
mod collector;
mod keycloak;
mod relay;

use std::net::{Ipv4Addr, TcpListener};
use std::sync::atomic::{AtomicU32, Ordering};

use testcontainers_modules::postgres::Postgres as Image;
use testcontainers_modules::testcontainers::core::IntoContainerPort as _;
use testcontainers_modules::testcontainers::runners::AsyncRunner as _;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt as _};

pub use crate::certificates::{Authority, Folder, Identity};
pub use crate::collector::Collector;
pub use crate::keycloak::{Application, Keycloak};
pub use crate::relay::Relay;

/// The password of the user `lamport` in a [`Postgres`].
pub const PASSWORD: &str = "p@ss/word";

/// PostgreSQL in a container of its own, which is removed when this is dropped. Its database and user are `lamport`.
#[derive(Debug)]
pub struct Postgres {
    container: ContainerAsync<Image>,
    port: u16,
}

impl Postgres {
    /// Starts an empty database.
    ///
    /// # Panics
    ///
    /// Panics if Docker can't start the container.
    pub async fn start() -> Self {
        let port = free_port();
        let container = Image::default()
            .with_user("lamport")
            .with_password(PASSWORD)
            .with_db_name("lamport")
            .with_tag("18.7")
            .with_mapped_port(port, 5432.tcp())
            .start()
            .await
            .expect("PostgreSQL starts");
        Self { container, port }
    }

    /// The port on 127.0.0.1, also after a restart.
    #[must_use]
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Stops PostgreSQL, which closes its connections.
    ///
    /// # Panics
    ///
    /// Panics if Docker can't stop the container.
    pub async fn stop(&self) {
        self.container.stop().await.expect("PostgreSQL stops");
    }

    /// Starts PostgreSQL again after [`Self::stop`], with its data.
    ///
    /// # Panics
    ///
    /// Panics if Docker can't start the container.
    pub async fn start_again(&self) {
        self.container.start().await.expect("PostgreSQL starts again");
    }
}

/// Returns a free port that the system doesn't assign by itself.
///
/// Docker can publish a container on a port that another program uses on 127.0.0.1, if the system assigned both. The
/// test would then reach the other program.
///
/// # Panics
///
/// Never panics, because every candidate is below 30,000.
pub fn free_port() -> u16 {
    static TAKEN: AtomicU32 = AtomicU32::new(0);

    loop {
        // Tests that run at the same time in processes of their own get different ports.
        let port = 20_000 + (std::process::id() * 8 + TAKEN.fetch_add(1, Ordering::Relaxed)) % 10_000;
        let port = u16::try_from(port).expect("below 30,000");
        let free = |address| TcpListener::bind((address, port)).is_ok();
        if free(Ipv4Addr::LOCALHOST) && free(Ipv4Addr::UNSPECIFIED) {
            return port;
        }
    }
}

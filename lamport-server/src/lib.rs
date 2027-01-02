//! The Lamport server.

mod health;
mod listener;
mod metrics;
mod settings;
mod tls;

use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use lamport_eventstore::EventStore;
use lamport_frontend::Frontend;
use lamport_persistence::Store;
use lamport_telemetry::PrometheusHandle;
use tokio::net::TcpListener;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

pub use lamport_frontend::EventLimits;
pub use lamport_persistence::{Database, Durability, Password, PostgresServer, Schema, StoreSettings, Tls, TlsMode};
use lamport_security::Authentication;
pub use lamport_security::{AccessControl, IdentityProvider};

use crate::health::Health;
pub use crate::settings::{Config, GrpcTls, Keepalive, access, postgres};
use crate::tls::Certificates;
pub use crate::tls::FileError;

/// The version of this server, as `lamport --version` prints it.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Bytes that the clients of a connection can send before the server reads them.
///
/// The library closes a connection once small unread messages use half of this, and counts each as up to
/// 256 bytes. This is enough for about 8,000 messages, such as the answers of a handler.
const CONNECTION_WINDOW: u32 = 4 * 1024 * 1024;

/// Calls that can run at once on a connection. The library sets no limit by itself, and each call can hold
/// a message that the client doesn't complete.
const CONNECTION_CALLS: u32 = 1_000;

/// Time for the last responses after the handlers have finished.
const LAST_RESPONSES: Duration = Duration::from_secs(1);

/// Why a server did not start, or ended without being asked to.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The settings of an identity provider can't be used.
    #[error(transparent)]
    Access(#[from] lamport_security::SettingsError),
    /// The database is unreachable, or can't be used.
    #[error("cannot open the database")]
    Database(#[from] lamport_persistence::Error),
    /// The address can't be used, for example because another process listens on it.
    #[error("cannot listen on {address}")]
    Listen {
        /// The address.
        address: SocketAddr,
        /// The error of the operating system.
        source: io::Error,
    },
    /// A certificate or a key can't be used.
    #[error(transparent)]
    Tls(#[from] FileError),
    /// The gRPC server failed.
    #[error("the gRPC server failed")]
    Serve(#[from] tonic::transport::Error),
    /// Another server took the database, after this one lost its connection to it.
    #[error("another Lamport server took the database while this one had no connection to it")]
    Replaced,
    /// The gRPC server ended by itself.
    #[error("the gRPC server ended unexpectedly")]
    Ended,
}

/// A server that listens and doesn't answer yet.
#[derive(Debug)]
pub struct Server {
    config: Config,
    authentication: Arc<Authentication>,
    store: Store,
    listener: TcpListener,
    address: SocketAddr,
    health: Health,
    metrics_address: SocketAddr,
    /// Absent if they are turned off.
    metrics: Option<PrometheusHandle>,
    /// Absent without TLS.
    certificates: Option<Certificates>,
}

impl Server {
    /// Opens the database of `config`, and then listens on its address. The health checks and the metrics
    /// respond before that.
    ///
    /// While the port of the database refuses connections, or PostgreSQL is starting, it is tried for 30 seconds.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Access`] if the identity provider can't be used, [`Error::Tls`] if a certificate or a key
    /// can't be used, [`Error::Database`] if the database can't be opened, and [`Error::Listen`] if an address can't
    /// be used.
    pub async fn bind(config: Config) -> Result<Self, Error> {
        let authentication = Arc::new(Authentication::new(config.access.clone())?);
        let (metrics_listener, metrics_address) = listen(config.metrics_address).await?;
        let metrics = config.prometheus.then(lamport_telemetry::prometheus);
        let health = Health::serve(metrics_listener, metrics.clone(), Arc::clone(&authentication));
        // Before the database, which can take long.
        let certificates = match config.tls.clone() {
            Some(files) => Some(Certificates::read(files).await?),
            None => None,
        };
        authentication.read_keys().await;
        let store = Store::open(&config.database, config.store).await?;
        let (listener, address) = listen(config.address).await?;
        Ok(Self {
            config,
            authentication,
            store,
            listener,
            address,
            health,
            metrics_address,
            metrics,
            certificates,
        })
    }

    /// The address that clients connect to. It has the assigned port if the port in [`Config`] is 0.
    #[must_use]
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// The address of the health checks and the metrics. It has the assigned port if the port in [`Config`] is 0.
    #[must_use]
    pub fn metrics_address(&self) -> SocketAddr {
        self.metrics_address
    }

    /// Serves clients until `stop` completes, and shuts down.
    ///
    /// A shutdown takes at most the drain of [`Config`] and one second. Connections that are still open
    /// then stay open until the runtime is dropped.
    ///
    /// # Errors
    ///
    /// Returns an error if the server ends before `stop` completes, for example because another one took its database, or
    /// fails while it shuts down.
    pub async fn run(self, stop: impl Future<Output = ()>) -> Result<(), Error> {
        let Config {
            connections,
            limits,
            queries,
            drain,
            keepalive,
            receive,
            sending_bytes,
            events: event_limits,
            reclaim_rows,
            otlp,
            ..
        } = self.config;
        let events = Arc::new(EventStore::new(self.store));
        let frontend = Frontend::new(
            Arc::clone(&self.authentication),
            Arc::clone(&events),
            limits,
            queries,
            event_limits,
            receive,
            sending_bytes,
        );
        let accept = listener::Limits {
            connections,
            timeout: keepalive.timeout,
        };
        let tls = self.certificates.as_ref().map(Certificates::config);
        // Two signals: the library tells clients to make no further calls once it shuts down, but the
        // handlers of a node that closed its listener can still make them.
        let (close, leave) = (CancellationToken::new(), CancellationToken::new());
        let serving = tonic::transport::Server::builder()
            .initial_connection_window_size(CONNECTION_WINDOW)
            .max_concurrent_streams(CONNECTION_CALLS)
            .http2_keepalive_interval(Some(keepalive.interval))
            .http2_keepalive_timeout(Some(keepalive.timeout))
            .add_routes(frontend.routes())
            .serve_with_incoming_shutdown(
                listener::connections(self.listener, accept, tls, close.clone()),
                leave.clone().cancelled_owned(),
            );
        let renewal = async {
            match self.certificates {
                Some(certificates) => certificates.renew().await,
                None => std::future::pending().await,
            }
        };
        // Nobody would see them otherwise.
        let collected = self.metrics.is_some() || otlp.metrics;
        // Until the last connection ends, because handlers stay connected while the server shuts down.
        let mut serving = pin!(async {
            tokio::select! {
                ended = serving => ended.map_err(Error::Serve),
                () = events.follow(reclaim_rows) => Ok(()),
                () = events.store().replaced() => Err(Error::Replaced),
                () = renewal => Ok(()),
                () = self.authentication.renew_keys() => Ok(()),
                () = metrics::read(events.store(), self.metrics.as_ref()), if collected => Ok(()),
            }
        });
        self.health.set_ready(true);
        tokio::select! {
            ended = &mut serving => return Err(ended.err().unwrap_or(Error::Ended)),
            () = stop => {}
        }
        self.health.set_ready(false);
        tracing::info!(name: "server.stopping", drain = ?drain, "the server is shutting down");
        close.cancel();
        tokio::select! {
            ended = &mut serving => return Err(ended.err().unwrap_or(Error::Ended)),
            () = frontend.stop(Instant::now() + drain) => {}
        }
        leave.cancel();
        match tokio::time::timeout(LAST_RESPONSES, serving).await {
            Ok(ended) => ended?,
            Err(_elapsed) => tracing::warn!(
                name: "server.connections.open",
                "closing the connections with calls that are still open",
            ),
        }
        Ok(())
    }
}

/// Listens on `address`, and returns the address with the port that it got.
async fn listen(address: SocketAddr) -> Result<(TcpListener, SocketAddr), Error> {
    let failed = |source| Error::Listen { address, source };
    let listener = TcpListener::bind(address).await.map_err(failed)?;
    let address = listener.local_addr().map_err(failed)?;
    Ok((listener, address))
}

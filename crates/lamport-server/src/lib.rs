//! Assembly of the Lamport server.
//!
//! [`start`] opens the database, binds the gRPC, HTTP, and metrics listeners, starts the node's
//! background work (change relay, event processor control, leader election, spreading of
//! clients, health), and returns a
//! [`Running`] handle. The `lamport` binary is a thin wrapper around it, and tests use it to
//! run a server in-process on ephemeral ports.
//!
//! Its listeners speak TLS where [`Config::tls`] says so ([`Tls`]).
//!
//! A node reports its health at `GET /health` and over the gRPC health service
//! ([`health`]). Asked to stop, it first reports that it does not serve, for
//! [`Config::shutdown_delay`], and only then closes its listeners and asks its clients to
//! leave. Those that have not left [`Config::shutdown_drain`] later are left behind.

mod appends;
mod health;
mod tls;

use std::convert::Infallible;
use std::future::pending;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Request, State};
use axum::middleware::Next;
use axum::response::{IntoResponse as _, Response};
use axum::serve::{Listener as _, ListenerExt as _};
use futures_util::Stream;
pub use lamport_eventstore::ReclaimSettings;
use lamport_eventstore::health::Health;
use lamport_eventstore::{EventStore, Leaders, SessionFailure, claim_name};
pub use lamport_frontend::{ClientSettings, CommandSettings, LeaderSettings, Limits, ProcessorSettings, QuerySettings};
use lamport_frontend::{Clients, Control, Gateway, Node, grpc_routes, http_router, metrics_router, observed};
use lamport_frontend_native as native;
pub use lamport_persistence::{Database, Durability};
use lamport_persistence::{LeaderSession, Store};
pub use lamport_security as security;
/// Who may call the server, through every frontend.
pub use lamport_security::authentication::Authentication as Access;
use lamport_security::jwt::KeyProvider;
use lamport_security::tls::{TlsError, TlsListener};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tonic::service::Routes;
use tonic::transport::{ClientTlsConfig, Server, ServerTlsConfig};
use tonic_health::pb::health_server::{Health as HealthService, HealthServer};
use tonic_health::server::HealthReporter;
use tower::ServiceExt as _;

use crate::appends::ThroughLeader;
pub use crate::tls::Tls;
#[cfg(feature = "ui")]
pub use lamport_ui::SsoSettings;

/// How often the recorder of metrics is tidied, whether or not the node is scraped.
const METRICS_UPKEEP: Duration = Duration::from_secs(60);

/// How long the connection of a client may be silent before the client is asked for a sign
/// of life.
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// How long the client may take to answer. Its commands are answered as lost and its
/// segments go to others then, so it is longer than a Java client pauses to collect its
/// garbage. Axon Server gives a silent client up after about 14 seconds.
const KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// How many bytes a client may send over one connection ahead of what is read.
///
/// The transport closes a connection, with all its calls, once small messages that wait to be
/// read use up half as much, and counts each as up to 256 bytes. This is room for about 8,000
/// of them: the confirmations of a stream wait while the node waits for the database.
const CONNECTION_WINDOW: u32 = 4 * 1024 * 1024;

/// Failure to start or run the server.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The database could not be reached or migrated.
    #[error("cannot open the database: {0}")]
    Storage(#[source] lamport_persistence::Error),
    /// The database did not say whether another node has the name of this one.
    #[error("cannot open the leader session: {0}")]
    Session(#[source] SessionFailure),
    /// The TLS settings cannot be used.
    #[error("cannot use the TLS settings: {0}")]
    Tls(#[from] TlsError),
    /// A listener could not be bound.
    #[error("cannot bind a listener: {0}")]
    Bind(#[from] std::io::Error),
    /// The gRPC server failed.
    #[error("the gRPC server failed: {0}")]
    Grpc(#[from] tonic::transport::Error),
    /// Another node of the database has this one's name.
    #[error(
        "another node of this database is named {0}: give each node a LAMPORT_NODE_NAME of its own. If \
         none has that name, a Lamport in another schema of the database does, or a connection pooler \
         that kept the session of one that is gone"
    )]
    NameTaken(String),
    /// A server task panicked.
    #[error("a server task failed: {0}")]
    Task(#[from] tokio::task::JoinError),
    /// A server task ended while the server was still to run.
    #[error("a server task ended before the server was asked to stop")]
    Ended,
}

impl From<lamport_persistence::Error> for Error {
    fn from(error: lamport_persistence::Error) -> Self {
        match error {
            lamport_persistence::Error::NameTaken(name) => Self::NameTaken(name),
            error => Self::Storage(error),
        }
    }
}

impl From<SessionFailure> for Error {
    fn from(failure: SessionFailure) -> Self {
        match failure {
            SessionFailure::Storage(lamport_persistence::Error::NameTaken(name)) => Self::NameTaken(name),
            failure => Self::Session(failure),
        }
    }
}

/// What a server needs to start.
#[derive(Debug, Clone)]
pub struct Config {
    /// Where the server keeps its data.
    pub database: Database,
    /// Address the gRPC services listen on. Port 0 picks a free port.
    pub grpc_addr: SocketAddr,
    /// Address the HTTP endpoints listen on. Port 0 picks a free port.
    pub http_addr: SocketAddr,
    /// Address the metrics endpoint (`/metrics`) listens on, with `/health` beside it, both
    /// without TLS. Port 0 picks a free port.
    pub metrics_addr: SocketAddr,
    /// Name of this node.
    pub node_name: String,
    /// Host name clients are told to connect to.
    pub host_name: String,
    /// Host name the other nodes reach this node's gRPC services at, to send it the appends
    /// to the contexts it leads. It differs from `host_name` wherever clients and nodes see
    /// the node under different names, as behind a port mapping.
    pub internal_host_name: String,
    /// Port the other nodes reach this node's gRPC services at, if not the port they listen
    /// on: the outside of a port mapping between the nodes.
    pub internal_grpc_port: Option<u16>,
    /// Who may call the server.
    pub access: Access,
    /// How the node speaks TLS.
    pub tls: Tls,
    /// How the web UI the node serves signs its users in, if with an identity provider.
    #[cfg(feature = "ui")]
    pub sso: Option<SsoSettings>,
    /// How event processors are administered.
    pub processors: ProcessorSettings,
    /// How the node takes part in the leadership of contexts.
    pub leaders: LeaderSettings,
    /// How the node spreads clients over the nodes.
    pub clients: ClientSettings,
    /// How the node remembers the commands that were answered.
    pub commands: CommandSettings,
    /// How long queries may take.
    pub queries: QuerySettings,
    /// How much a client may send before it is refused.
    pub limits: Limits,
    /// When an append of events is confirmed.
    pub append_durability: Durability,
    /// How the node removes what deleted contexts stored.
    pub reclaim: ReclaimSettings,
    /// How long a node that is asked to stop reports that it does not serve before it stops
    /// taking calls: the time load balancers and clients take to notice and turn elsewhere.
    pub shutdown_delay: Duration,
    /// How long a node that has stopped taking calls waits for its clients to finish and
    /// leave before it stops without them. Clients keep streams open for as long as they
    /// run, so a node with clients takes this long to stop.
    pub shutdown_drain: Duration,
}

/// A started server.
#[derive(Debug)]
pub struct Running {
    /// Address the gRPC services are listening on.
    pub grpc_addr: SocketAddr,
    /// Address the HTTP endpoints are listening on.
    pub http_addr: SocketAddr,
    /// Address the metrics endpoint is listening on.
    pub metrics_addr: SocketAddr,
    stop: watch::Sender<bool>,
    /// Set once the server has stopped taking calls.
    draining: watch::Receiver<bool>,
    shutdown_drain: Duration,
    tasks: JoinSet<Result<(), Error>>,
}

impl Running {
    /// Asks the server to stop. [`Running::wait`] returns once it has.
    pub fn stop(&self) {
        let _ignored = self.stop.send(true);
    }

    /// Runs the server until `stop` completes or one of its tasks ends, then stops it and
    /// waits as [`Running::wait`] does.
    ///
    /// Every task runs for as long as the server does. Without one of them the server would
    /// go on with a part missing, and might still report that it serves. So it stops as a
    /// whole, and whoever runs it starts it again.
    ///
    /// # Errors
    ///
    /// Returns the first failure of a server task, or [`Error::Ended`] if one ended without
    /// a failure before `stop` completed.
    pub async fn run_until(mut self, stop: impl Future<Output = ()>) -> Result<(), Error> {
        let ended = tokio::select! {
            () = stop => {
                tracing::info!(name: "server.stopping", "stop requested");
                None
            }
            ended = self.tasks.join_next() => {
                let failure = ended.map_or(Ok(()), outcome).err().unwrap_or(Error::Ended);
                tracing::error!(name: "server.task.ended", error = %failure, "a server task ended; stopping the server");
                Some(failure)
            }
        };
        self.stop();
        let stopped = self.wait().await;
        match ended {
            // A task that fails can end others, and those may be heard of first.
            None | Some(Error::Ended) if stopped.is_err() => stopped,
            Some(failure) => Err(failure),
            None => stopped,
        }
    }

    /// Waits until every server task has ended.
    ///
    /// Once the server has stopped taking calls, it waits no longer than
    /// [`Config::shutdown_drain`] for clients to finish theirs. The connections of those that
    /// have not are left open; they close when the process ends. A task that fails meanwhile
    /// leaves the others their time to finish.
    ///
    /// # Errors
    ///
    /// Returns the first failure of a server task. Every failure is logged.
    pub async fn wait(mut self) -> Result<(), Error> {
        let (draining, drain) = (self.draining, self.shutdown_drain);
        let expired = async move {
            stopped(draining).await;
            tokio::time::sleep(drain).await;
        };
        tokio::pin!(expired);
        let mut stopped = Ok(());
        loop {
            tokio::select! {
                ended = self.tasks.join_next() => match ended.map(outcome) {
                    Some(Ok(())) => {}
                    Some(Err(failure)) => {
                        tracing::error!(name: "server.task.failed", error = %failure, "a server task failed");
                        stopped = stopped.and(Err(failure));
                    }
                    None => return stopped,
                },
                () = &mut expired => {
                    tracing::info!(
                        name: "server.drain.expired",
                        drain_ms = u64::try_from(drain.as_millis()).unwrap_or(u64::MAX),
                        "clients or background work are not done after {{drain_ms}} ms; stopping without them",
                    );
                    self.tasks.shutdown().await;
                    return stopped;
                }
            }
        }
    }
}

/// What came of a server task that ended.
fn outcome(ended: Result<Result<(), Error>, tokio::task::JoinError>) -> Result<(), Error> {
    ended?
}

/// Completes when `stopping` has been set.
async fn stopped(mut stopping: watch::Receiver<bool>) {
    let _ignored = stopping.wait_for(|stop| *stop).await;
}

/// Returns the connections made to `listener` until `draining` is set, and closes it then.
///
/// A client that is told to leave connects anew at once, to the same address. The kernel would
/// take that connection for as long as the listener is there, and nobody would answer on it.
///
/// Failing to take a connection, as with too many files open, is logged and paused after
/// ([`axum::serve::Listener::accept`]).
fn connections(
    listener: TcpListener,
    draining: &watch::Receiver<bool>,
) -> impl Stream<Item = Result<TcpStream, Infallible>> + Send + 'static {
    // Replies are small frames written one after another. Left to coalesce them, the kernel
    // holds each one back until the client acknowledges the one before, which a client that
    // delays its acknowledgements turns into tens of milliseconds per call.
    let listener = listener.tap_io(|connection| {
        let _ignored = connection.set_nodelay(true);
    });
    let done = Box::pin(stopped(draining.clone()));
    futures_util::stream::unfold((listener, done), async |(mut listener, mut done)| {
        tokio::select! {
            biased;
            () = &mut done => None,
            (connection, _peer) = listener.accept() => Some((Ok(connection), (listener, done))),
        }
    })
}

/// Serves `routes` on `listener` until `draining` is set, over TLS with `tls` if given.
///
/// The connection of a client that went silent is given up, which ends its calls: a
/// handler or a stream has no other way to learn that its client is gone.
fn serve_grpc(
    tasks: &mut JoinSet<Result<(), Error>>,
    listener: TcpListener,
    tls: Option<ServerTlsConfig>,
    routes: Routes,
    draining: &watch::Receiver<bool>,
) -> Result<(), Error> {
    let connections = connections(listener, draining);
    let mut server = Server::builder()
        .initial_connection_window_size(CONNECTION_WINDOW)
        .http2_keepalive_interval(Some(KEEP_ALIVE_INTERVAL))
        .http2_keepalive_timeout(Some(KEEP_ALIVE_TIMEOUT));
    if let Some(tls) = tls {
        server = server.tls_config(tls)?;
    }
    tasks.spawn(async move {
        server
            .add_routes(routes)
            // The end of the connections is what begins the shutdown. Without a signal beside
            // it, the clients that are left would neither be told nor waited for.
            .serve_with_incoming_shutdown(connections, pending())
            .await?;
        Ok(())
    });
    Ok(())
}

/// Returns the gRPC health service and what reports to it. Until the first check, the node
/// does not serve.
async fn health_reporting() -> (HealthReporter, HealthServer<impl HealthService>) {
    let (reporter, service) = tonic_health::server::health_reporter();
    reporter
        .set_service_status("", tonic_health::ServingStatus::NotServing)
        .await;
    (reporter, service)
}

/// Builds the services of Lamport's own protocol, traced and measured as those of the other.
///
/// Its appends reach the leader of their context over TLS with `internode`, if given.
fn native_router(
    events: &Arc<EventStore>,
    leaders: &Arc<Leaders>,
    internode: Option<ClientTlsConfig>,
    access: &Access,
    limits: Limits,
) -> axum::Router {
    let leader = Arc::new(ThroughLeader::new(leaders, internode));
    let limits = native::Limits {
        criteria_terms: limits.criteria_terms,
        append_events: limits.append_events,
        append_bytes: limits.append_bytes,
        segments: limits.stream_segments,
    };
    let services = native::router(events, leader, access.clone(), limits);
    observed(services, leaders.node(), native::CONTEXT_METADATA_KEY, native::serves)
}

/// Returns `routes` with the calls of Lamport's own protocol answered by `native`.
///
/// Its calls are told apart by their path and not by the services there are, so that one to a
/// service this version does not have is refused as that protocol refuses it.
fn with_native(routes: Routes, native: axum::Router) -> Routes {
    async fn choose(State(native): State<axum::Router>, request: Request, next: Next) -> Response {
        if request.uri().path().starts_with(native::PATHS) {
            native.oneshot(request).await.into_response()
        } else {
            next.run(request).await
        }
    }
    let choosing = axum::middleware::from_fn_with_state(native, choose);
    Routes::from(routes.prepare().into_axum_router().layer(choosing))
}

/// Serves `router` on `listener` until `draining` is set, over TLS with `tls` if given.
fn serve_http(
    tasks: &mut JoinSet<Result<(), Error>>,
    listener: TcpListener,
    tls: Option<Arc<rustls::ServerConfig>>,
    router: axum::Router,
    draining: &watch::Receiver<bool>,
) -> Result<(), Error> {
    let done = stopped(draining.clone());
    match tls {
        None => tasks.spawn(async move {
            axum::serve(listener, router).with_graceful_shutdown(done).await?;
            Ok(())
        }),
        Some(tls) => {
            let listener = TlsListener::new(listener, tls)?;
            tasks.spawn(async move {
                axum::serve(listener, router).with_graceful_shutdown(done).await?;
                Ok(())
            })
        }
    };
    Ok(())
}

/// The node's background work.
struct Background {
    node: Node,
    events: Arc<EventStore>,
    reclaim: ReclaimSettings,
    control: Arc<Control>,
    clients: Arc<Clients>,
    gateway: Gateway,
    leaders: Arc<Leaders>,
    /// The leader session that came with the node's name.
    session: LeaderSession,
    /// The identity provider's keys, if calls are authorized by its tokens.
    keys: Option<Arc<KeyProvider>>,
    /// How long the server waits for its clients to leave.
    drain: Duration,
}

impl Background {
    /// Runs every part of the work as a server task until `draining` is set.
    fn spawn(self, tasks: &mut JoinSet<Result<(), Error>>, draining: &watch::Receiver<bool>) {
        let Self {
            node,
            events,
            reclaim,
            control,
            clients,
            gateway,
            leaders,
            session,
            keys,
            drain,
        } = self;
        let done = stopped(draining.clone());
        tasks.spawn(async move {
            control.run(done).await;
            Ok(())
        });
        let (deleted, done) = (Arc::clone(&events), stopped(draining.clone()));
        tasks.spawn(async move {
            deleted.reclaim_deleted(reclaim, done).await;
            Ok(())
        });
        // The node keeps its name until those have ended that remove what is kept under it.
        let (cleans, mut cleaned) = mpsc::channel::<()>(1);
        let (removes, done) = (cleans.clone(), stopped(draining.clone()));
        tasks.spawn(async move {
            events.run(&node, done, drain).await;
            drop(removes);
            Ok(())
        });
        let done = stopped(draining.clone());
        tasks.spawn(async move {
            clients.run(done).await;
            Ok(())
        });
        let done = stopped(draining.clone());
        tasks.spawn(async move {
            gateway.run(done).await;
            drop(cleans);
            Ok(())
        });
        let done = stopped(draining.clone());
        tasks.spawn(async move {
            let cleaned = async {
                let _none_is_left = cleaned.recv().await;
            };
            Ok(leaders.run(session, done, cleaned).await?)
        });
        let done = stopped(draining.clone());
        tasks.spawn(async move {
            tokio::pin!(done);
            let mut due = tokio::time::interval(METRICS_UPKEEP);
            loop {
                tokio::select! {
                    _ = due.tick() => lamport_frontend::metrics::upkeep(),
                    () = &mut done => return Ok(()),
                }
            }
        });
        if let Some(keys) = keys {
            let done = stopped(draining.clone());
            tasks.spawn(async move {
                keys.run(done).await;
                Ok(())
            });
        }
    }
}

/// Returns where the other nodes reach this node's gRPC services.
fn internal_endpoint(host_name: &str, port: u16, tls: bool) -> String {
    let scheme = if tls { "https" } else { "http" };
    format!("{scheme}://{host_name}:{port}")
}

/// Logs where the server is reached.
fn announce(grpc: SocketAddr, http: SocketAddr, metrics: SocketAddr) {
    tracing::info!(
        name: "server.started",
        grpc_address = %grpc,
        http_address = %http,
        metrics_address = %metrics,
        "serving gRPC on {{grpc_address}}, HTTP on {{http_address}}, and metrics on {{metrics_address}}",
    );
}

/// Opens the database, and takes the name of the node before anything is written under it or
/// anybody reaches the node.
async fn open(config: &Config) -> Result<(Store, LeaderSession), Error> {
    let store = Store::open(&config.database)
        .await?
        .with_durability(config.append_durability)
        .with_waiting_appends(config.limits.waiting_append_bytes);
    let session = claim_name(&store, &config.node_name, &config.leaders).await?;
    Ok((store, session))
}

/// Starts a server and returns once it is accepting connections.
///
/// # Errors
///
/// Returns an error if the TLS settings cannot be used, the database cannot be opened, another
/// node has the name of this one or may have it, or a listener cannot be bound.
pub async fn start(config: Config) -> Result<Running, Error> {
    lamport_security::tls::install_default_provider();
    let (grpc_tls, http_tls) = (config.tls.grpc_config()?, config.tls.http_config()?);
    let internode_tls = config.tls.internode_config()?;
    let (store, session) = open(&config).await?;
    let events = Arc::new(EventStore::new(store));
    let grpc_listener = TcpListener::bind(config.grpc_addr).await?;
    let http_listener = TcpListener::bind(config.http_addr).await?;
    let metrics_listener = TcpListener::bind(config.metrics_addr).await?;
    let (grpc_addr, http_addr) = (grpc_listener.local_addr()?, http_listener.local_addr()?);
    let metrics_addr = metrics_listener.local_addr()?;
    let node = Node {
        name: config.node_name,
        host_name: config.host_name,
        grpc_port: i32::from(grpc_addr.port()),
        http_port: i32::from(http_addr.port()),
    };

    // Asked to stop, the node first reports that it does not serve; the listeners and the
    // background work stop once it has done so for the shutdown delay.
    let (stop, stopping) = watch::channel(false);
    let (drain, draining) = watch::channel(false);
    let mut tasks = JoinSet::new();
    let control = Arc::new(Control::new(Arc::clone(&events), config.processors));
    // Where the other nodes send appends to the contexts this node leads, and requests for
    // the handlers connected to it.
    let internal_port = config.internal_grpc_port.unwrap_or(grpc_addr.port());
    let endpoint = internal_endpoint(&config.internal_host_name, internal_port, internode_tls.is_some());
    let leaders = Arc::new(Leaders::new(
        Arc::clone(&events),
        node.name.clone(),
        endpoint.clone(),
        config.leaders,
    ));
    let clients = Arc::new(Clients::new(Arc::clone(&events), node.clone(), config.clients));
    let gateway = Gateway::new(
        Arc::clone(&events),
        &leaders,
        endpoint,
        internode_tls.clone(),
        config.commands,
        config.queries,
        config.limits,
    );
    let native = native_router(&events, &leaders, internode_tls.clone(), &config.access, config.limits);
    let health = Arc::new(Health::new(Arc::clone(&events), Arc::clone(&leaders)));
    let (reporter, health_service) = health_reporting().await;
    // The health service is added after access control is laid over the frontend's
    // services, so it stays open.
    let routes = grpc_routes(
        &events,
        &control,
        &leaders,
        &clients,
        &gateway,
        node.clone(),
        config.access.clone(),
        internode_tls,
        config.limits,
    )
    .add_service(health_service);
    let routes = with_native(routes, native);
    serve_grpc(&mut tasks, grpc_listener, grpc_tls, routes, &draining)?;
    let router = http_router(Arc::clone(&events), &control, &leaders, config.access.clone())
        .merge(health::router(Arc::clone(&health), &node.name));
    #[cfg(feature = "ui")]
    let router = router.merge(lamport_ui::assets_with(
        config.sso.map(lamport_ui::Sso::new).transpose()?.map(Arc::new),
    ));
    serve_http(&mut tasks, http_listener, http_tls, router, &draining)?;
    let metrics = metrics_router(Arc::clone(&events), &leaders, &gateway, &node)
        .merge(health::report_router(Arc::clone(&health), &node.name));
    serve_http(&mut tasks, metrics_listener, None, metrics, &draining)?;
    let background = Background {
        node,
        events: Arc::clone(&events),
        reclaim: config.reclaim,
        control,
        clients,
        gateway,
        leaders,
        session,
        keys: config.access.keys(),
        drain: config.shutdown_drain,
    };
    background.spawn(&mut tasks, &draining);
    tasks.spawn(async move {
        health::report_until_stopped(&health, &reporter, stopping, config.shutdown_delay, events.replaced()).await;
        let _ignored = drain.send(true);
        Ok(())
    });

    announce(grpc_addr, http_addr, metrics_addr);
    Ok(Running {
        grpc_addr,
        http_addr,
        metrics_addr,
        stop,
        draining,
        shutdown_drain: config.shutdown_drain,
        tasks,
    })
}

#[cfg(test)]
mod tests {
    use std::future::ready;
    use std::net::Ipv4Addr;

    use super::*;

    /// How long a server may take to end once one of its tasks has.
    const SOON: Duration = Duration::from_secs(5);

    /// A server of two tasks: `task`, and one that ends when it is asked to, as `then` says.
    fn running(
        task: impl Future<Output = Result<(), Error>> + Send + 'static,
        then: impl FnOnce() -> Result<(), Error> + Send + 'static,
    ) -> Running {
        let (stop, stopping) = watch::channel(false);
        let (drain, draining) = watch::channel(false);
        let mut tasks = JoinSet::new();
        tasks.spawn(task);
        tasks.spawn(async move {
            stopped(stopping).await;
            let _ignored = drain.send(true);
            then()
        });
        let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        Running {
            grpc_addr: addr,
            http_addr: addr,
            metrics_addr: addr,
            stop,
            draining,
            shutdown_drain: Duration::from_secs(1),
            tasks,
        }
    }

    async fn ended(running: Running) -> Result<(), Error> {
        tokio::time::timeout(SOON, running.run_until(pending()))
            .await
            .expect("the server ends with its task")
    }

    fn broken() -> Error {
        Error::Bind(std::io::Error::other("broken"))
    }

    #[tokio::test]
    async fn a_task_that_panics_ends_the_server() {
        let failure = ended(running(async { panic!("a fault") }, || Ok(()))).await;
        assert!(
            matches!(&failure, Err(Error::Task(task)) if task.is_panic()),
            "{failure:?}"
        );
    }

    #[tokio::test]
    async fn a_task_that_fails_ends_the_server() {
        let failure = ended(running(ready(Err(broken())), || Ok(()))).await;
        assert!(matches!(failure, Err(Error::Bind(_))), "{failure:?}");
    }

    #[tokio::test]
    async fn a_task_that_ends_before_it_is_asked_to_ends_the_server() {
        let failure = ended(running(ready(Ok(())), || Ok(()))).await;
        assert!(matches!(failure, Err(Error::Ended)), "{failure:?}");
    }

    #[tokio::test]
    async fn the_failure_behind_a_task_that_ended_is_the_one_told() {
        let failure = ended(running(ready(Ok(())), || Err(broken()))).await;
        assert!(matches!(failure, Err(Error::Bind(_))), "{failure:?}");
    }

    #[tokio::test]
    async fn a_failure_while_stopping_leaves_the_other_tasks_their_time() {
        let (done, finished) = tokio::sync::oneshot::channel();
        let slow = async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let _ignored = done.send(());
            Ok(())
        };
        let failure = running(slow, || Err(broken())).run_until(ready(())).await;
        assert!(matches!(failure, Err(Error::Bind(_))), "{failure:?}");
        assert!(finished.await.is_ok(), "the slower task was left to finish");
    }

    #[tokio::test]
    async fn a_server_that_is_asked_to_stop_ends_well() {
        let (stop, stopping) = watch::channel(false);
        let task = async move {
            stopped(stopping).await;
            Ok(())
        };
        let stopped = running(task, || Ok(()))
            .run_until(async move {
                let _ignored = stop.send(true);
            })
            .await;
        assert!(stopped.is_ok(), "{stopped:?}");
    }
}

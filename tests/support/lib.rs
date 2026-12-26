//! Shared fixture of the integration tests.
//!
//! [`Fixture`] is a PostgreSQL container with one or more Lamport servers running in this
//! process on top of it, or, with `LAMPORT_TEST_ENGINE=turso`, one server on the Turso engine
//! a development server runs on, with no container. [`Target`] is what the connector scenarios run against: by default
//! a [`Fixture`], or, when `LAMPORT_TEST_SERVER` names one, a server that is already
//! running, which is how the scenarios are checked against Axon Server. [`connector`] reads
//! a stream of events the way the connector does.

#![allow(
    clippy::missing_panics_doc,
    clippy::must_use_candidate,
    missing_debug_implementations,
    reason = "a test fixture: it panics to fail the test, and its values are for tests to use"
)]

pub mod commands;
pub mod connector;
pub mod identity;
pub mod log;
pub mod native;
pub mod pki;
pub mod queries;

use std::fmt::Debug;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use lamport_frontend::proto::compat::{ACCESS_TOKEN_METADATA_KEY, CONTEXT_METADATA_KEY, SINGLE_NODE_NAME};
use lamport_frontend::proto::grpc::SerializedObject;
use lamport_frontend::proto::grpc::event::Event;
use lamport_server::{
    Access, ClientSettings, CommandSettings, Config, Database, Durability, LeaderSettings, Limits, ProcessorSettings,
    ReclaimSettings, Running, SsoSettings, Tls,
};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::bollard::Docker;
use testcontainers_modules::testcontainers::bollard::models::NetworkDisconnectRequest;
use testcontainers_modules::testcontainers::core::{ExecCommand, IntoContainerPort as _, WaitFor};
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, GenericImage, Image, ImageExt};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::sync::mpsc;
use tokio_stream::StreamExt;
use tonic::metadata::MetadataValue;
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Request, Response, Status, Streaming};

/// How long a stream may stay silent before a test concludes nothing more is coming.
pub const QUIET: Duration = Duration::from_millis(500);

/// How long a test waits for something that must eventually happen.
pub const EVENTUALLY: Duration = Duration::from_secs(10);

/// How long the nodes may take to notice that a client or one of them went silent.
///
/// A connection is given up 15 seconds after it was last heard on; a node's registration
/// goes stale after 10, and the others look every 5.
pub const DEATH_NOTICED: Duration = Duration::from_secs(25);

/// How long the servers of a fixture wait for a client to answer an instruction: short, so
/// that a test of an unanswered one is quick.
pub const INSTRUCTION_TIMEOUT: Duration = Duration::from_secs(2);

/// How long after a processor's instances changed the servers of a fixture rebalance it.
pub const AUTO_BALANCE_DELAY: Duration = Duration::from_secs(1);

/// How often the servers of a fixture stand for the contexts they do not lead: short, so
/// that a test of a leader that died is quick.
pub const ELECTION_INTERVAL: Duration = Duration::from_millis(250);

/// How the servers of a fixture reclaim deleted contexts: small batches and no waiting, so
/// that a test sees a deletion through to its end quickly and in several steps.
pub const RECLAIM: ReclaimSettings = ReclaimSettings {
    batch_rows: 100,
    pause: Duration::ZERO,
    interval: Duration::from_millis(200),
};

/// Name of the network the container runtime puts the database on.
const DATABASE_NETWORK: &str = "bridge";

/// Adds the context every call must name, and the token of who makes it, if there is one.
#[derive(Debug, Clone)]
pub struct InContext {
    context: MetadataValue<tonic::metadata::Ascii>,
    token: Option<MetadataValue<tonic::metadata::Ascii>>,
}

impl Interceptor for InContext {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        let metadata = request.metadata_mut();
        metadata.insert(CONTEXT_METADATA_KEY, self.context.clone());
        if let Some(token) = &self.token {
            metadata.insert(ACCESS_TOKEN_METADATA_KEY, token.clone());
        }
        Ok(request)
    }
}

/// A channel whose calls all apply to one context.
pub type ContextChannel = InterceptedService<Channel, InContext>;

/// Name of the environment variable that chooses the engine the fixtures' servers run on:
/// `turso` for the engine of a development server, PostgreSQL otherwise.
pub const TEST_ENGINE: &str = "LAMPORT_TEST_ENGINE";

/// Whether the fixtures' servers run on the Turso engine, one server each, in memory.
pub fn embedded() -> bool {
    std::env::var(TEST_ENGINE).is_ok_and(|engine| engine.eq_ignore_ascii_case("turso"))
}

/// A PostgreSQL container and the servers running against it, or one server on the Turso
/// engine.
pub struct Fixture {
    /// The URL of the database, on PostgreSQL.
    database_url: Option<String>,
    access: Access,
    /// How the servers started from now on speak TLS.
    tls: Tls,
    /// How the fixture's own gRPC channels speak TLS to the servers, if they do.
    client_tls: Option<ClientTlsConfig>,
    /// The client of the fixture's own HTTP calls.
    http_client: reqwest::Client,
    /// How the web UI of the servers started from now on signs its users in.
    sso: Option<SsoSettings>,
    prefix: String,
    /// The index of the server whose name the next one gets, if not its own.
    named_after: Option<usize>,
    /// How the servers started from now on spread clients over the nodes.
    clients: ClientSettings,
    /// How the servers started from now on remember answered commands.
    commands: CommandSettings,
    /// How much a client of the servers started from now on may send.
    limits: Limits,
    /// How long the servers started from now on wait for their clients to leave.
    shutdown_drain: Duration,
    /// The replica of the database the servers started from now on read streams from.
    replica: Option<Replica>,
    /// Where the servers started from now on reach the database, if not at its own URL.
    relayed_url: Option<String>,
    /// How long the servers started from now on report that they do not serve once they are
    /// asked to stop, before they stop taking calls.
    shutdown_delay: Duration,
    /// The servers in the order they were started; `None` once stopped or crashed.
    servers: Vec<Option<Running>>,
    /// The gRPC, HTTP, and metrics addresses of every server that was started.
    addresses: Vec<(SocketAddr, SocketAddr, SocketAddr)>,
    /// The database, on PostgreSQL.
    postgres: Option<ContainerAsync<Postgres>>,
}

/// A replica of a fixture's database.
struct Replica {
    url: String,
    container: ContainerAsync<GenericImage>,
}

impl Fixture {
    /// Starts PostgreSQL and one server that lets every call through.
    pub async fn start() -> Self {
        Self::start_as("node", Access::open()).await
    }

    /// Starts PostgreSQL and one server with the given access control.
    pub async fn start_with(access: Access) -> Self {
        Self::start_as("node", access).await
    }

    /// Starts PostgreSQL and one server whose nodes are named `<prefix>-<index>`.
    ///
    /// Metrics are recorded process-wide and labelled by node, so a test that reads them
    /// needs node names no other test in its binary uses.
    pub async fn start_as(prefix: &str, access: Access) -> Self {
        let mut fixture = Self::without_servers(prefix, access).await;
        fixture.add_server().await;
        fixture
    }

    /// Starts PostgreSQL and no server, for a test of the storage layer or one that starts
    /// its servers itself. The schema is created by the first server, or the first
    /// connection of the storage layer. On the Turso engine there is nothing to start.
    pub async fn without_servers(prefix: &str, access: Access) -> Self {
        lamport_server::security::tls::install_default_provider();
        let (postgres, database_url) = if embedded() {
            (None, None)
        } else {
            let postgres = Postgres::default()
                .with_tag("18.7")
                .start()
                .await
                .expect("PostgreSQL starts");
            let address = mapped_address(&postgres, 5432).await;
            (
                Some(postgres),
                Some(format!("postgres://postgres:postgres@{address}/postgres")),
            )
        };
        Self {
            database_url,
            access,
            tls: Tls::default(),
            client_tls: None,
            http_client: reqwest::Client::new(),
            sso: None,
            prefix: prefix.to_owned(),
            named_after: None,
            // Clients stay with the server a test connects them to, unless the test says
            // otherwise.
            clients: ClientSettings {
                auto_balancing: false,
                ..ClientSettings::default()
            },
            commands: CommandSettings::default(),
            limits: Limits::default(),
            shutdown_drain: Duration::from_secs(1),
            replica: None,
            relayed_url: None,
            shutdown_delay: Duration::ZERO,
            servers: Vec::new(),
            addresses: Vec::new(),
            postgres,
        }
    }

    /// Returns how the servers of a fixture take part in the leadership of contexts unless a
    /// test says otherwise: they stand for election often, and keep what they lead, so that
    /// a test decides who leads what.
    pub fn leader_settings() -> LeaderSettings {
        LeaderSettings {
            election_interval: ELECTION_INTERVAL,
            // The tests that end a leader end its session with it, so its successor is there soon.
            leader_wait: Duration::from_secs(3),
            balance: false,
            ..LeaderSettings::default()
        }
    }

    /// Has the servers started from now on spread clients over the nodes, each asking one
    /// client to connect again every `rate` while it holds too many.
    pub fn balance_clients(&mut self, rate: Duration) {
        self.clients = ClientSettings {
            auto_balancing: true,
            balancing_rate: rate,
        };
    }

    /// Has the servers started from now on keep the answer of a command for `retention`.
    pub fn remember_commands_for(&mut self, retention: Duration) {
        self.commands = CommandSettings { retention };
    }

    /// Has the servers started from now on refuse a client that sends more than `limits` allow.
    pub fn limit_clients(&mut self, limits: Limits) {
        self.limits = limits;
    }

    /// Has the servers started from now on report for `delay` that they do not serve once they
    /// are asked to stop, before they stop taking calls.
    pub fn delay_shutdown(&mut self, delay: Duration) {
        self.shutdown_delay = delay;
    }

    /// Has the servers started from now on reach the database through `relay`, or at its own
    /// address with `None`.
    pub fn reach_database_through(&mut self, relay: Option<&Proxy>) {
        self.relayed_url = relay.map(|relay| {
            let (_, address) = self.database_url().split_once('@').expect("the URL names a user");
            let (_, database) = address.split_once('/').expect("the URL names a database");
            format!("postgres://postgres:postgres@127.0.0.1:{}/{database}", relay.port())
        });
    }

    /// Returns where the database's port is, as [`Proxy`] takes it.
    pub fn database_address(&self) -> String {
        let (_, address) = self.database_url().split_once('@').expect("the URL names a user");
        format!("http://{}", address.split('/').next().expect("an address"))
    }

    /// Starts a replica of the database, a hot standby that follows it, and has the servers
    /// started from now on read streams of events from it.
    pub async fn add_replica(&mut self) {
        // The database lets its own kind in to copy and follow it.
        let allowed = ExecCommand::new([
            "bash",
            "-c",
            "echo 'host replication all all scram-sha-256' >> \"$PGDATA/pg_hba.conf\" \
             && psql --username postgres --command 'SELECT pg_reload_conf()'",
        ]);
        self.postgres()
            .exec(allowed)
            .await
            .expect("the database allows replication");
        let primary = self
            .postgres()
            .get_bridge_ip_address()
            .await
            .expect("the database has an address on the network");
        let follow = format!(
            "until pg_basebackup --host {primary} --username postgres --pgdata \"$PGDATA\" \
             --write-recovery-conf --wal-method stream; do sleep 1; done; \
             chmod 0700 \"$PGDATA\"; exec postgres"
        );
        let container = GenericImage::new("postgres", "18.7")
            .with_exposed_port(5432.tcp())
            .with_wait_for(WaitFor::message_on_stderr(
                "database system is ready to accept read-only connections",
            ))
            .with_entrypoint("bash")
            .with_env_var("PGPASSWORD", "postgres")
            .with_user("postgres")
            .with_cmd(["-c", follow.as_str()])
            .start()
            .await
            .expect("the replica starts");
        let address = mapped_address(&container, 5432).await;
        self.replica = Some(Replica {
            url: format!("postgres://postgres:postgres@{address}/postgres"),
            container,
        });
    }

    /// Runs `sql` inside the replica's container and returns what it printed.
    pub async fn in_replica(&self, sql: &str) -> String {
        let replica = self.replica.as_ref().expect("the fixture has a replica");
        let command = ExecCommand::new([
            "psql",
            "--username",
            "postgres",
            "--no-align",
            "--tuples-only",
            "--command",
            sql,
        ]);
        let mut ran = replica
            .container
            .exec(command)
            .await
            .expect("the query runs in the replica");
        let printed = ran.stdout_to_vec().await.expect("the query prints its rows");
        String::from_utf8_lossy(&printed).trim().to_owned()
    }

    /// Has the replica stop following the database: it keeps showing what it shows now.
    pub async fn pause_replica(&self) {
        self.in_replica("SELECT pg_wal_replay_pause()").await;
        // That was a request: the replica may still show what it is about to.
        let deadline = tokio::time::Instant::now() + EVENTUALLY;
        while self.in_replica("SELECT pg_get_wal_replay_pause_state()").await != "paused" {
            assert!(tokio::time::Instant::now() < deadline, "the replica does not pause");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Has the replica follow the database again.
    pub async fn resume_replica(&self) {
        self.in_replica("SELECT pg_wal_replay_resume()").await;
    }

    /// Starts another server on the same database and returns its index.
    pub async fn add_server(&mut self) -> usize {
        self.add_server_with(Self::leader_settings(), None).await
    }

    /// Starts another server under the name of `server`, which has ended, as a node that is
    /// started again is, and returns its index.
    pub async fn start_again(&mut self, server: usize) -> usize {
        assert!(self.servers[server].is_none(), "the server has ended");
        self.named_after = Some(server);
        self.add_server().await
    }

    /// Starts another server under the name of `server`, which has not ended, and returns its
    /// index.
    ///
    /// # Errors
    ///
    /// Returns why it did not start.
    pub async fn start_beside(
        &mut self,
        server: usize,
        leaders: LeaderSettings,
    ) -> Result<usize, lamport_server::Error> {
        self.named_after = Some(server);
        self.try_add_server_with(leaders, None).await
    }

    /// Waits until a server ends by itself.
    ///
    /// # Errors
    ///
    /// Returns why it did.
    pub async fn ended(&mut self, server: usize) -> Result<(), lamport_server::Error> {
        let running = self.servers[server].take().expect("the server is running");
        running.run_until(std::future::pending()).await
    }

    /// Has the servers started from now on wait this long for their clients to leave when they
    /// are stopped, instead of a second.
    pub fn drain_for(&mut self, drain: Duration) {
        self.shutdown_drain = drain;
    }

    /// Has the web UI of the servers started from now on sign its users in as `sso` says.
    pub fn sign_in_with(&mut self, sso: SsoSettings) {
        self.sso = Some(sso);
    }

    /// Has the servers started from now on speak TLS as `tls` says, and the fixture's own
    /// gRPC channels and HTTP calls to them as `client` and `http` do.
    pub fn speak_tls(&mut self, tls: Tls, client: ClientTlsConfig, http: reqwest::Client) {
        self.tls = tls;
        self.client_tls = Some(client);
        self.http_client = http;
    }

    /// Starts another server on the same database, taking part in the leadership of
    /// contexts as `leaders` says, and returns its index.
    ///
    /// With `internal_grpc_port`, the other servers reach this one at that port, where a
    /// test has put something between them.
    pub async fn add_server_with(&mut self, leaders: LeaderSettings, internal_grpc_port: Option<u16>) -> usize {
        self.try_add_server_with(leaders, internal_grpc_port)
            .await
            .expect("server starts")
    }

    async fn try_add_server_with(
        &mut self,
        leaders: LeaderSettings,
        internal_grpc_port: Option<u16>,
    ) -> Result<usize, lamport_server::Error> {
        let index = self.servers.len();
        let named_after = self.named_after.take().unwrap_or(index);
        let node_name = self.node(named_after);
        let database = if let Some(url) = &self.database_url {
            Database::Postgres {
                url: self.relayed_url.as_ref().unwrap_or(url).clone(),
                replica_url: self.replica.as_ref().map(|replica| replica.url.clone()),
                connections: None,
                event_cache: None,
            }
        } else {
            assert_eq!(index, 0, "the Turso engine serves one node, not a cluster");
            Database::Embedded { path: None }
        };
        let config = Config {
            database,
            grpc_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            http_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            metrics_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            node_name,
            host_name: "localhost".to_owned(),
            internal_host_name: "localhost".to_owned(),
            internal_grpc_port,
            access: self.access.clone(),
            tls: self.tls.clone(),
            sso: self.sso.clone(),
            processors: ProcessorSettings {
                instruction_timeout: INSTRUCTION_TIMEOUT,
                auto_balance_delay: AUTO_BALANCE_DELAY,
            },
            leaders,
            clients: self.clients,
            commands: self.commands,
            limits: self.limits,
            append_durability: append_durability(),
            reclaim: RECLAIM,
            shutdown_delay: self.shutdown_delay,
            shutdown_drain: self.shutdown_drain,
        };
        let server = lamport_server::start(config).await?;
        self.addresses
            .push((server.grpc_addr, server.http_addr, server.metrics_addr));
        self.servers.push(Some(server));
        self.until_serving(index).await;
        Ok(index)
    }

    /// Waits until a server reports that it serves, as a deployment waits for a node to be
    /// ready before it sends it clients.
    async fn until_serving(&self, server: usize) {
        let health = format!("{}/health", self.http(server));
        for _ in 0..200 {
            let answer = self.http_client.get(&health).send().await;
            if answer.is_ok_and(|answer| answer.status().is_success()) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("server {server} does not report that it serves");
    }

    /// Returns the name of a server's node.
    pub fn node(&self, server: usize) -> String {
        format!("{}-{server}", self.prefix)
    }

    /// Returns the index of the server whose node is named `node`.
    pub fn server_named(&self, node: &str) -> usize {
        (0..self.servers.len())
            .find(|server| self.node(*server) == node)
            .expect("a server of this fixture has that name")
    }

    /// Stops a server the way a deployment does, and waits until it has stopped.
    pub async fn stop(&mut self, server: usize) {
        let running = self.servers[server].take().expect("the server is running");
        running.stop();
        running.wait().await.expect("the server stops cleanly");
    }

    /// Ends a server without letting it clean up, as a process that is killed ends: its
    /// tasks are dropped where they stand and its connections close without a goodbye.
    pub fn crash(&mut self, server: usize) {
        drop(self.servers[server].take().expect("the server is running"));
    }

    /// Takes the database off the network the way a host that loses power leaves it: nothing
    /// is closed, and nothing it sends arrives anywhere any more. Every session it has goes
    /// unanswered from then on, and nothing outside can reach it; [`Fixture::in_database`]
    /// still can.
    pub async fn isolate_database(&self) {
        let docker = Docker::connect_with_local_defaults().expect("the container runtime is reachable");
        let request = NetworkDisconnectRequest {
            container: self.postgres().id().to_owned(),
            force: Some(true),
        };
        docker
            .disconnect_network(DATABASE_NETWORK, request)
            .await
            .expect("the database is taken off the network");
    }

    /// Returns a URL of the database on which a session is left alone when the database
    /// leaves the network: nothing closes it, as nothing closes the session of a host that
    /// vanishes. A test of [`Fixture::isolate_database`] connects here.
    ///
    /// Where the host reaches the container's own address, that is the one: there the
    /// runtime closes the connections through the port it maps when the container leaves
    /// the network. Where the host does not reach it, as with a runtime that keeps its
    /// containers in a virtual machine, the mapped port is the only way in, and the
    /// connections through it are left alone. A test that depends on the difference checks
    /// it: a session that asked for nothing must still be there afterwards.
    pub async fn direct_database_url(&self) -> String {
        let address = self
            .postgres()
            .get_bridge_ip_address()
            .await
            .expect("the database has an address on the network");
        let reached =
            tokio::time::timeout(Duration::from_secs(1), tokio::net::TcpStream::connect((address, 5432))).await;
        if matches!(reached, Ok(Ok(_))) {
            format!("postgres://postgres:postgres@{address}:5432/postgres")
        } else {
            self.database_url().to_owned()
        }
    }

    /// Runs `sql` inside the database container, where no network is needed, and returns
    /// what it printed: one row per line, columns separated by `|`.
    pub async fn in_database(&self, sql: &str) -> String {
        let command = ExecCommand::new([
            "psql",
            "--username",
            "postgres",
            "--no-align",
            "--tuples-only",
            "--command",
            sql,
        ]);
        let mut ran = self
            .postgres()
            .exec(command)
            .await
            .expect("the query runs in the container");
        let printed = ran.stdout_to_vec().await.expect("the query prints its rows");
        String::from_utf8_lossy(&printed).trim().to_owned()
    }

    /// Sends `signal`, `STOP` or `CONT`, to the oldest process of the database that serves a
    /// session of the application `name`. One that is stopped keeps its locks, whatever becomes
    /// of its client.
    pub async fn signal_session(&self, name: &str, signal: &str) {
        let script = r#"
            pid=$(psql --username postgres --no-align --tuples-only --command "SELECT pid
                FROM pg_stat_activity WHERE application_name = '$1' ORDER BY backend_start LIMIT 1")
            kill "-$2" "$pid" && echo signalled
        "#;
        let command = ExecCommand::new(["bash", "-c", script, "signal", name, signal]);
        let mut ran = self
            .postgres()
            .exec(command)
            .await
            .expect("the script runs in the container");
        let printed = ran.stdout_to_vec().await.expect("the script prints its outcome");
        assert_eq!(String::from_utf8_lossy(&printed), "signalled\n");
    }

    /// Has the database present the certificate of `pki`'s nodes and accept only connections
    /// that speak TLS, as Amazon RDS does by default. The servers started from now on reach
    /// it as `localhost`, a name the certificate is for.
    pub async fn encrypt_database(&mut self, pki: &pki::Pki) {
        let script = r#"
            set -e
            cd "$PGDATA"
            printf '%s' "$1" > node.pem
            printf '%s' "$2" > node.key
            chown postgres node.pem node.key
            chmod 0600 node.key
            printf 'local all all trust\nhostssl all all all scram-sha-256\n' > pg_hba.conf
            psql --username postgres --quiet \
                --command "ALTER SYSTEM SET ssl_cert_file = 'node.pem'" \
                --command "ALTER SYSTEM SET ssl_key_file = 'node.key'" \
                --command "ALTER SYSTEM SET ssl = on" \
                --command "SELECT pg_reload_conf()"
            for attempt in $(seq 100); do
                if psql "host=localhost user=postgres password=postgres sslmode=require" --command "SELECT 1"; then
                    echo encrypted
                    exit
                fi
                sleep 0.1
            done
        "#;
        let read = |name| std::fs::read_to_string(pki.path(name)).expect("a PEM file is read");
        let (certificate, key) = (read("node.pem"), read("node.key"));
        let command = ExecCommand::new(["bash", "-c", script, "encrypt", certificate.as_str(), key.as_str()]);
        let mut ran = self
            .postgres()
            .exec(command)
            .await
            .expect("the script runs in the container");
        let printed = ran.stdout_to_vec().await.expect("the script prints its outcome");
        assert!(
            String::from_utf8_lossy(&printed).ends_with("encrypted\n"),
            "the database accepts connections that speak TLS"
        );
        let url = self.database_url();
        let url = url.replace("[::1]", "localhost").replace("127.0.0.1", "localhost");
        self.database_url = Some(url);
    }

    /// Returns the URL of the database the servers share.
    pub fn database_url(&self) -> &str {
        self.database_url
            .as_deref()
            .expect("the test needs PostgreSQL, not the Turso engine")
    }

    /// Fails the test unless the servers run on PostgreSQL, for a test of what only
    /// PostgreSQL does.
    pub fn require_postgres(&self) {
        self.postgres();
    }

    /// Returns the database container.
    fn postgres(&self) -> &ContainerAsync<Postgres> {
        self.postgres
            .as_ref()
            .expect("the test needs PostgreSQL, not the Turso engine")
    }

    /// Returns the base URL of a server's HTTP endpoints.
    pub fn http(&self, server: usize) -> String {
        let scheme = if self.tls.http.is_some() { "https" } else { "http" };
        format!("{scheme}://{}", self.addresses[server].1)
    }

    /// Returns the URL of a server's metrics endpoint.
    pub fn metrics(&self, server: usize) -> String {
        format!("http://{}/metrics", self.addresses[server].2)
    }

    /// Returns the base URL of a server's gRPC services.
    pub fn grpc(&self, server: usize) -> String {
        let scheme = if self.tls.grpc.is_some() { "https" } else { "http" };
        format!("{scheme}://{}", self.addresses[server].0)
    }

    /// Returns a channel to a server whose calls apply to `context`.
    pub async fn channel_to(&self, server: usize, context: &str) -> ContextChannel {
        self.channel_through(&self.grpc(server), context).await
    }

    /// Returns a channel to a server whose calls apply to `context` and present `token` in the
    /// client protocol's token header.
    pub async fn channel_presenting(&self, server: usize, context: &str, token: &str) -> ContextChannel {
        let context = MetadataValue::try_from(context).expect("context is ASCII");
        let token = MetadataValue::try_from(token).expect("a token is ASCII");
        let interceptor = InContext {
            context,
            token: Some(token),
        };
        InterceptedService::new(self.connect(&self.grpc(server)).await, interceptor)
    }

    /// Returns a channel through `endpoint`, such as a [`Proxy`] in front of a server, whose
    /// calls apply to `context`.
    pub async fn channel_through(&self, endpoint: &str, context: &str) -> ContextChannel {
        let endpoint = Channel::from_shared(endpoint.to_owned()).expect("valid endpoint");
        self.connect_in(endpoint, context).await
    }

    /// Returns a channel to the first server whose client holds little of what it did not
    /// read yet: 64 KiB, where the transport's default is megabytes.
    pub async fn narrow_channel(&self, context: &str) -> ContextChannel {
        let endpoint = Channel::from_shared(self.grpc(0)).expect("valid endpoint");
        let narrow = endpoint
            .initial_stream_window_size(65_535)
            .initial_connection_window_size(65_535);
        self.connect_in(narrow, context).await
    }

    async fn connect_in(&self, endpoint: Endpoint, context: &str) -> ContextChannel {
        let channel = self.open(endpoint).await;
        let context = MetadataValue::try_from(context).expect("context is ASCII");
        InterceptedService::new(channel, InContext { context, token: None })
    }

    /// Connects to `endpoint` as this fixture's clients do, over TLS if they speak it.
    pub async fn connect(&self, endpoint: &str) -> Channel {
        self.open(Channel::from_shared(endpoint.to_owned()).expect("valid endpoint"))
            .await
    }

    async fn open(&self, mut endpoint: Endpoint) -> Channel {
        if let Some(tls) = &self.client_tls {
            endpoint = endpoint.tls_config(tls.clone()).expect("usable TLS settings");
        }
        endpoint.connect().await.expect("server accepts")
    }

    /// Returns a channel to the first server whose calls apply to `context`.
    pub async fn channel(&self, context: &str) -> ContextChannel {
        self.channel_to(0, context).await
    }

    /// Creates a context through the first server's HTTP endpoint and returns a channel to it.
    pub async fn context(&self, name: &str) -> ContextChannel {
        self.context_of(name, true).await
    }

    /// Creates a context the way Axon Server's clients ask for a DCB context (`dcb`) or for a
    /// classic one, and returns a channel to it.
    async fn context_of(&self, name: &str, dcb: bool) -> ContextChannel {
        let created = self
            .http_client
            .post(format!("{}/v1/context", self.http(0)))
            .json(&serde_json::json!({ "context": name, "dcbContext": dcb }))
            .send()
            .await
            .expect("create request is sent");
        assert_eq!(created.status(), 202);
        self.channel(name).await
    }

    /// Creates a context in the replication group `group` through the HTTP endpoint of
    /// `server` and returns a channel to it on the first server.
    pub async fn context_in(&self, server: usize, name: &str, group: &str) -> ContextChannel {
        let created = self
            .http_client
            .post(format!("{}/v1/context", self.http(server)))
            .json(&serde_json::json!({ "context": name, "replicationGroup": group, "dcbContext": true }))
            .send()
            .await
            .expect("create request is sent");
        assert_eq!(created.status(), 202);
        self.channel(name).await
    }
}

/// Returns the address on this host, as `host:port`, that leads to `port` of a container.
///
/// It is the IPv6 loopback address wherever the container runtime maps the port there. The
/// servers of the tests listen on `127.0.0.1` on ports the system picks, and the system may
/// pick the number the runtime mapped for a container: a listener on one address and a
/// mapping on all of them share a port without complaint. From then on `127.0.0.1` with
/// that port is the test server, not the container. Nothing in the tests listens on `::1`.
///
/// The container runtime occasionally reports a started container before its port mapping
/// is visible, so the lookup is retried briefly.
pub async fn mapped_address<I: Image>(container: &ContainerAsync<I>, port: u16) -> String {
    for attempt in 0..50 {
        if let Ok(mapped) = container.get_host_port_ipv6(port).await {
            let connecting = tokio::net::TcpStream::connect((Ipv6Addr::LOCALHOST, mapped));
            if matches!(
                tokio::time::timeout(Duration::from_secs(1), connecting).await,
                Ok(Ok(_))
            ) {
                return format!("[::1]:{mapped}");
            }
        }
        // A runtime without IPv6 leaves the address every test server could come to share.
        if attempt >= 20
            && let Ok(mapped) = container.get_host_port_ipv4(port).await
        {
            return format!("127.0.0.1:{mapped}");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("port {port} of the container is not mapped");
}

/// Builds an event that belongs to no aggregate.
pub fn event(payload: &str, timestamp: i64) -> Event {
    Event {
        message_identifier: format!("id-{payload}"),
        timestamp,
        payload: Some(SerializedObject {
            r#type: "string".to_owned(),
            revision: String::new(),
            data: payload.as_bytes().to_vec(),
        }),
        ..Event::default()
    }
}

/// When the servers of a test confirm appends: `LAMPORT_TEST_APPEND_DURABILITY=deferred`
/// runs a suite with appends confirmed before they are flushed.
fn append_durability() -> Durability {
    match std::env::var("LAMPORT_TEST_APPEND_DURABILITY").as_deref() {
        Ok("deferred") => Durability::Deferred,
        _ => Durability::Flushed,
    }
}

/// Builds an event of the aggregate `aggregate` at `sequence`.
pub fn domain_event(payload: &str, aggregate: &str, sequence: i64) -> Event {
    Event {
        aggregate_identifier: aggregate.to_owned(),
        aggregate_sequence_number: sequence,
        aggregate_type: "Aggregate".to_owned(),
        ..event(payload, 1_000)
    }
}

/// Returns the payload of an event as text.
pub fn payload(event: &Event) -> String {
    String::from_utf8_lossy(&event.payload.as_ref().expect("event has a payload").data).into_owned()
}

/// Reads the next message of a stream, failing the test if none arrives in time.
pub async fn next<T: Debug>(stream: &mut Streaming<T>) -> T {
    tokio::time::timeout(EVENTUALLY, stream.next())
        .await
        .expect("a message arrives in time")
        .expect("the stream is still open")
        .expect("the message is not an error")
}

/// Reads `count` messages of a stream.
pub async fn take<T: Debug>(stream: &mut Streaming<T>, count: usize) -> Vec<T> {
    let mut messages = Vec::with_capacity(count);
    for _ in 0..count {
        messages.push(next(stream).await);
    }
    messages
}

/// Reads a stream to its end, failing the test if it does not end in time.
pub async fn drain<T: Debug>(stream: &mut Streaming<T>) -> Vec<T> {
    let mut messages = Vec::new();
    loop {
        match tokio::time::timeout(EVENTUALLY, stream.next())
            .await
            .expect("the stream ends in time")
        {
            Some(message) => messages.push(message.expect("the message is not an error")),
            None => return messages,
        }
    }
}

/// Asserts that a stream stays open without producing a message.
pub async fn assert_quiet<T: Debug>(stream: &mut Streaming<T>) {
    if let Ok(message) = tokio::time::timeout(QUIET, stream.next()).await {
        panic!("expected the stream to stay quiet, got {message:?}");
    }
}

/// Asserts that a stream ends without another message.
pub async fn assert_ends<T: Debug>(stream: &mut Streaming<T>) {
    let ended = tokio::time::timeout(EVENTUALLY, stream.next())
        .await
        .expect("the stream ends in time");
    assert!(ended.is_none(), "expected the stream to end, got {ended:?}");
}

/// Name of the environment variable that points the connector scenarios at a running server,
/// as `<grpc url>,<http url>`, for example `http://localhost:8124,http://localhost:8024`.
pub const TEST_SERVER: &str = "LAMPORT_TEST_SERVER";

/// The context the connector scenarios use, as the connector's own tests do.
const SCENARIO_CONTEXT: &str = "default";

/// Lets one scenario at a time use a running server, which has only the one context.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The server a connector scenario runs against, with an empty context.
pub struct Target {
    grpc: String,
    http: String,
    fixture: Option<Fixture>,
    _turn: Option<tokio::sync::MutexGuard<'static, ()>>,
}

impl Target {
    /// Starts Lamport, or takes a turn on the server named by [`TEST_SERVER`] and purges its
    /// context the way the connector's tests do before each scenario. The context is a DCB
    /// context.
    pub async fn start() -> Self {
        Self::start_on(true).await
    }

    /// Does what [`Target::start`] does, with a classic context: one that stores aggregate
    /// events, which is what the connector's own tests ask for outside its DCB classes.
    ///
    /// Lamport is asked for it the way Axon Server is, with `dcbContext` false. Until Lamport
    /// has that kind of context it answers with a DCB context, so a scenario that starts
    /// here fails on Lamport and is marked `#[ignore]` with the step that makes it pass.
    pub async fn start_classic() -> Self {
        Self::start_on(false).await
    }

    async fn start_on(dcb: bool) -> Self {
        lamport_server::security::tls::install_default_provider();
        let Ok(server) = std::env::var(TEST_SERVER) else {
            let fixture = Fixture::start().await;
            fixture.context_of(SCENARIO_CONTEXT, dcb).await;
            return Self {
                grpc: fixture.grpc(0),
                http: fixture.http(0),
                fixture: Some(fixture),
                _turn: None,
            };
        };
        let (grpc, http) = server
            .split_once(',')
            .expect("LAMPORT_TEST_SERVER is <grpc url>,<http url>");
        let turn = ONE_AT_A_TIME.lock().await;
        let target = Self {
            grpc: grpc.to_owned(),
            http: http.to_owned(),
            fixture: None,
            _turn: Some(turn),
        };
        target.purge(dcb).await;
        target
    }

    /// Returns whether the scenarios run against Lamport started by this process.
    pub fn in_process(&self) -> bool {
        self.fixture.is_some()
    }

    /// Returns the base URL of the server's HTTP endpoints.
    pub fn http(&self) -> &str {
        &self.http
    }

    /// Returns the base URL of the server's gRPC services.
    pub fn grpc(&self) -> &str {
        &self.grpc
    }

    async fn contexts(&self) -> Vec<String> {
        let listed: serde_json::Value = reqwest::Client::new()
            .get(format!("{}/internal/raft/contexts", self.http))
            .send()
            .await
            .expect("contexts are listed")
            .json()
            .await
            .expect("the listing is JSON");
        listed
            .as_array()
            .expect("the listing is an array")
            .iter()
            .filter_map(|context| context["context"].as_str().map(str::to_owned))
            .collect()
    }

    async fn until_listed(&self, wanted: bool) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        while self.contexts().await.iter().any(|name| name == SCENARIO_CONTEXT) != wanted {
            assert!(tokio::time::Instant::now() < deadline, "the context list settles");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Deletes the scenario context and creates it again, as a DCB context (`dcb`) or as a
    /// classic one.
    async fn purge(&self, dcb: bool) {
        let client = reqwest::Client::new();
        let _absent_is_fine = client
            .delete(format!("{}/v1/context/{SCENARIO_CONTEXT}", self.http))
            .send()
            .await
            .expect("the delete request is sent");
        self.until_listed(false).await;
        let created = client
            .post(format!("{}/v1/context", self.http))
            .json(&serde_json::json!({
                "context": SCENARIO_CONTEXT,
                "dcbContext": dcb,
                "replicationGroup": SCENARIO_CONTEXT,
                "roles": [{ "node": SINGLE_NODE_NAME, "role": "PRIMARY" }],
            }))
            .send()
            .await
            .expect("the create request is sent");
        assert_eq!(created.status(), 202);
        self.until_listed(true).await;
        // A context is listed a moment before it serves calls.
        tokio::time::sleep(Duration::from_secs(1)).await;
    }

    /// Returns a channel whose calls apply to the scenario context, through `endpoint`.
    pub async fn channel_through(&self, endpoint: &str) -> ContextChannel {
        let channel = Channel::from_shared(endpoint.to_owned())
            .expect("valid endpoint")
            .connect()
            .await
            .expect("server accepts");
        let context = MetadataValue::try_from(SCENARIO_CONTEXT).expect("context is ASCII");
        InterceptedService::new(channel, InContext { context, token: None })
    }

    /// Returns a channel whose calls apply to the scenario context.
    pub async fn channel(&self) -> ContextChannel {
        self.channel_through(&self.grpc).await
    }
}

/// A server stream read in the background.
///
/// A stream of events sends nothing, not even response headers, until it has a first event,
/// so opening one does not return until then. A subscription opens the stream on a task of
/// its own and hands the messages over as they come.
pub struct Subscription<T> {
    messages: mpsc::UnboundedReceiver<Result<T, Status>>,
    task: tokio::task::JoinHandle<()>,
}

/// Opens a server stream in the background.
pub fn subscribe<T, F>(open: F) -> Subscription<T>
where
    T: Send + 'static,
    F: Future<Output = Result<Response<Streaming<T>>, Status>> + Send + 'static,
{
    let (sender, messages) = mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        let mut stream = match open.await {
            Ok(response) => response.into_inner(),
            Err(status) => {
                let _gone = sender.send(Err(status));
                return;
            }
        };
        while let Some(message) = stream.next().await {
            let failed = message.is_err();
            if sender.send(message).is_err() || failed {
                return;
            }
        }
    });
    Subscription { messages, task }
}

impl<T: Debug> Subscription<T> {
    /// Reads the next message, failing the test if none arrives in time.
    pub async fn next(&mut self) -> T {
        tokio::time::timeout(EVENTUALLY, self.messages.recv())
            .await
            .expect("a message arrives in time")
            .expect("the stream is still open")
            .expect("the message is not an error")
    }

    /// Reads on until the stream fails, and returns its status. Fails the test if the stream
    /// ends well or says nothing more in time.
    pub async fn failure(&mut self) -> Status {
        loop {
            let message = tokio::time::timeout(EVENTUALLY, self.messages.recv())
                .await
                .expect("the stream fails in time")
                .expect("the stream does not end well");
            if let Err(status) = message {
                return status;
            }
        }
    }

    /// Reads the next message if one arrives within `wait`. `None` also covers a stream that
    /// has ended or failed.
    pub async fn next_within(&mut self, wait: Duration) -> Option<T> {
        tokio::time::timeout(wait, self.messages.recv())
            .await
            .ok()
            .flatten()
            .and_then(Result::ok)
    }

    /// Reads `count` messages.
    pub async fn take(&mut self, count: usize) -> Vec<T> {
        let mut messages = Vec::with_capacity(count);
        for _ in 0..count {
            messages.push(self.next().await);
        }
        messages
    }

    /// Reads to the end of the stream, failing the test if it does not end in time.
    pub async fn drain(&mut self) -> Vec<T> {
        let mut messages = Vec::new();
        loop {
            match tokio::time::timeout(EVENTUALLY, self.messages.recv())
                .await
                .expect("the stream ends in time")
            {
                Some(message) => messages.push(message.expect("the message is not an error")),
                None => return messages,
            }
        }
    }

    /// Asserts that the stream stays open without producing a message.
    pub async fn assert_quiet(&mut self) {
        match tokio::time::timeout(QUIET, self.messages.recv()).await {
            Err(_) => {}
            Ok(message) => panic!("expected the stream to stay quiet, got {message:?}"),
        }
    }

    /// Waits for the stream to end, with a failure or without, and returns the failure.
    pub async fn ended(&mut self) -> Option<Status> {
        loop {
            match tokio::time::timeout(EVENTUALLY, self.messages.recv())
                .await
                .expect("the stream ends in time")
            {
                Some(Ok(_)) => {}
                Some(Err(status)) => return Some(status),
                None => return None,
            }
        }
    }

    /// Closes the stream from the client's side.
    pub fn close(self) {
        self.task.abort();
    }
}

impl<T> Drop for Subscription<T> {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// What a [`Proxy`] does with the connections through it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Relay {
    /// Passes everything on.
    Open,
    /// Passes everything on, what the client sends at 2 MiB a second at most.
    Slow,
    /// Passes on what the client sends and drops what the server answers, as a network on
    /// which answers get lost.
    Mute,
    /// Keeps the connections open and passes nothing on, as a network that drops packets.
    Stalled,
    /// Does that to the connections there are, and passes on those made from now on.
    Stranded,
    /// Does that too, but ends with a reset the connection a node hears of changes on.
    Forgotten,
    /// Closes the connections and those made from now on.
    Cut,
}

/// A TCP relay in front of a server that can be cut, stalled, muted, and restored, to stand
/// in for a network that fails between a client and the server.
pub struct Proxy {
    address: SocketAddr,
    relay: tokio::sync::watch::Sender<Relay>,
    upstream: tokio::sync::watch::Sender<String>,
    task: tokio::task::JoinHandle<()>,
    upstream_is: Upstream,
    /// Holds the relay's port while it refuses connections, or another test could get it.
    reserved: Option<tokio::net::TcpSocket>,
}

/// What a [`Proxy`] knows of the server it relays to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Upstream {
    /// Nothing: it treats all connections alike.
    Any,
    /// PostgreSQL, for which it stands in as a connection pooler; see [`Proxy::pooler`].
    Pooled,
    /// PostgreSQL, of whose connections only some are to fail; see [`Proxy::leader_sessions`].
    LeaderSessions,
}

/// How the name begins under which a node opens the connection it holds its leadership on.
const LEADER_SESSION: &[u8] = b"lamport-leader/";

/// Returns `message` of a client of PostgreSQL without the `options` it starts its session
/// with, if it is the message that does.
fn without_options(message: &[u8]) -> Vec<u8> {
    /// Version 3.0 of the protocol, which follows the length of a message that starts a session.
    const STARTS_SESSION: [u8; 4] = [0, 3, 0, 0];

    let Some((head, parameters)) = message.split_at_checked(8) else {
        return message.to_vec();
    };
    if head[4..] != STARTS_SESSION {
        return message.to_vec();
    }
    // Names and values by turns, each with a zero at its end, and one more zero after the last.
    let strings: Vec<&[u8]> = parameters.split(|byte| *byte == 0).collect();
    let mut kept = STARTS_SESSION.to_vec();
    for pair in strings.as_chunks::<2>().0 {
        if !pair[0].is_empty() && pair[0] != b"options" {
            kept.extend_from_slice(&[pair[0], b"\0", pair[1], b"\0"].concat());
        }
    }
    kept.push(0);
    let length = u32::try_from(kept.len() + 4).expect("a short message");
    [&length.to_be_bytes(), kept.as_slice()].concat()
}

/// Relays one connection until either end closes it or the relay is cut.
async fn relay_connection(
    client: tokio::net::TcpStream,
    upstream: String,
    mut relay: tokio::sync::watch::Receiver<Relay>,
    upstream_is: Upstream,
) {
    let Ok(server) = tokio::net::TcpStream::connect(&upstream).await else {
        return;
    };
    let (mut from_client, mut to_client) = client.into_split();
    let (mut from_server, mut to_server) = server.into_split();
    let (mut sent, mut answered) = (vec![0_u8; 16 * 1024], vec![0_u8; 16 * 1024]);
    let since = *relay.borrow();
    let mut listens = false;
    let mut fails = upstream_is != Upstream::LeaderSessions;
    loop {
        let now = match *relay.borrow_and_update() {
            _ if !fails => Relay::Open,
            now @ (Relay::Stranded | Relay::Forgotten) if since == now => Relay::Open,
            now => now,
        };
        match now {
            Relay::Cut => return,
            Relay::Forgotten if listens => {
                // Dropped apart, the halves would end the connection in order first.
                let client = from_client.reunite(to_client).expect("they are of one connection");
                let _closed_already = client.set_zero_linger();
                return;
            }
            // Both ends stay open and unread until the relay changes; what was on its way
            // is lost, so the connection ends then.
            Relay::Stalled | Relay::Stranded | Relay::Forgotten => {
                let _changed_or_dropped = relay.changed().await;
                return;
            }
            Relay::Open | Relay::Slow | Relay::Mute => {
                tokio::select! {
                    read = from_client.read(&mut sent) => match read {
                        Ok(length) if length > 0 => {
                            let sends = |word: &[u8]| sent[..length].windows(word.len()).any(|sent| sent == word);
                            listens |= sends(b"LISTEN");
                            if !fails && sends(LEADER_SESSION) {
                                fails = true;
                                if matches!(*relay.borrow(), Relay::Cut | Relay::Stalled) {
                                    continue;
                                }
                            }
                            let passed_on = if upstream_is == Upstream::Pooled {
                                to_server.write_all(&without_options(&sent[..length])).await
                            } else {
                                to_server.write_all(&sent[..length]).await
                            };
                            if passed_on.is_err() {
                                return;
                            }
                            if now == Relay::Slow {
                                // A buffer of 16 KiB every 8 ms.
                                tokio::time::sleep(Duration::from_millis(8)).await;
                            }
                        }
                        _ => return,
                    },
                    read = from_server.read(&mut answered) => match read {
                        Ok(length) if length > 0 => {
                            if now != Relay::Mute && to_client.write_all(&answered[..length]).await.is_err() {
                                return;
                            }
                        }
                        _ => return,
                    },
                    changed = relay.changed() => if changed.is_err() { return },
                }
            }
        }
    }
}

/// Relays the connections made to `listener`.
async fn accept(
    listener: tokio::net::TcpListener,
    state: tokio::sync::watch::Sender<Relay>,
    target: tokio::sync::watch::Sender<String>,
    upstream_is: Upstream,
) {
    loop {
        let Ok((client, _)) = listener.accept().await else {
            return;
        };
        let relay = state.subscribe();
        if *relay.borrow() == Relay::Cut && upstream_is != Upstream::LeaderSessions {
            continue;
        }
        let upstream = target.borrow().clone();
        tokio::spawn(relay_connection(client, upstream, relay, upstream_is));
    }
}

impl Proxy {
    /// Starts relaying to the server at `upstream`, given as `http://host:port`.
    pub async fn start(upstream: &str) -> Self {
        let proxy = Self::unbound().await;
        proxy.forward_to(upstream);
        proxy
    }

    /// Starts relaying to the PostgreSQL at `upstream`, given as `http://host:port`, as a
    /// connection pooler in session mode does: what a client asks for as it connects does not
    /// reach the database.
    pub async fn pooler(upstream: &str) -> Self {
        let proxy = Self::bind(Upstream::Pooled).await;
        proxy.forward_to(upstream);
        proxy
    }

    /// Starts relaying to the PostgreSQL at `upstream`, given as `http://host:port`. What is
    /// done to the relay is done to the connections on which nodes hold their leadership only.
    /// All others are passed on.
    pub async fn leader_sessions(upstream: &str) -> Self {
        let proxy = Self::bind(Upstream::LeaderSessions).await;
        proxy.forward_to(upstream);
        proxy
    }

    /// Starts a relay that is told later where to relay to, for a server that has to know
    /// the relay's address before it starts.
    pub async fn unbound() -> Self {
        Self::bind(Upstream::Any).await
    }

    async fn bind(upstream_is: Upstream) -> Self {
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .expect("the relay binds");
        let address = listener.local_addr().expect("the relay has an address");
        let (relay, _) = tokio::sync::watch::channel(Relay::Open);
        let (upstream, _) = tokio::sync::watch::channel(String::new());
        let task = tokio::spawn(accept(listener, relay.clone(), upstream.clone(), upstream_is));
        Self {
            address,
            relay,
            upstream,
            task,
            upstream_is,
            reserved: None,
        }
    }

    /// Relays the connections made from now on to the server at `upstream`, given as
    /// `http://host:port`.
    pub fn forward_to(&self, upstream: &str) {
        self.upstream
            .send_replace(upstream.trim_start_matches("http://").to_owned());
    }

    /// Returns the URL clients connect to.
    pub fn url(&self) -> String {
        format!("http://{}", self.address)
    }

    /// Returns the port clients connect to.
    pub fn port(&self) -> u16 {
        self.address.port()
    }

    /// Cuts every connection and refuses new ones.
    pub fn disable(&self) {
        self.relay.send_replace(Relay::Cut);
    }

    /// Goes on passing to the server what clients send, and drops what the server answers.
    pub fn mute(&self) {
        self.relay.send_replace(Relay::Mute);
    }

    /// Passes on what clients send at 2 MiB a second at most, as a slow network does.
    pub fn slow_down(&self) {
        self.relay.send_replace(Relay::Slow);
    }

    /// Keeps every connection open, and those made from now on, but passes nothing on.
    pub fn stall(&self) {
        self.relay.send_replace(Relay::Stalled);
    }

    /// Keeps the connections there are open and passes nothing on, but relays those made from
    /// now on, as when another server takes over the address of one that vanished.
    pub fn strand(&self) {
        self.relay.send_replace(Relay::Stranded);
    }

    /// Does what [`Proxy::strand`] does, but ends the connection a node hears of changes on
    /// with a reset: the first to be used again after a host came back that knows none of them.
    pub fn forget(&self) {
        self.relay.send_replace(Relay::Forgotten);
    }

    /// Refuses the connections made from now on, as a host does on which no database runs.
    /// Those there are stay.
    pub async fn refuse(&mut self) {
        self.task.abort();
        while !self.task.is_finished() {
            tokio::task::yield_now().await;
        }
        let socket = tokio::net::TcpSocket::new_v4().expect("there is a socket");
        socket.set_reuseaddr(true).expect("the port may be taken again");
        socket.bind(self.address).expect("the port is free");
        self.reserved = Some(socket);
    }

    /// Takes connections again after [`Proxy::refuse`].
    pub fn admit(&mut self) {
        let reserved = self.reserved.take().expect("the relay refuses connections");
        let listener = reserved.listen(1024).expect("the relay listens again");
        self.task = tokio::spawn(accept(
            listener,
            self.relay.clone(),
            self.upstream.clone(),
            self.upstream_is,
        ));
    }

    /// Accepts connections again. The connections that were stalled are closed.
    pub fn enable(&self) {
        self.relay.send_replace(Relay::Open);
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

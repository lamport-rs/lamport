//! Routing of writes to the leader of their context.
//!
//! One node at a time leads a context and writes to it: events, snapshots, and the tags of
//! events. A write that reaches the leader is made there, in the leader's term; one that
//! reaches another node is sent on to the leader over gRPC, as the call the client made,
//! and the leader's answer is the client's. Reads are not routed: every node reads the same
//! database. Nor are persistent streams: a client's connection to one stays with the node
//! it was made to, and the database divides the segments among the connections.
//!
//! A call that was sent on says so in its metadata, and is never sent on again: a node that
//! receives one and does not lead the context refuses it, and the node that sent it looks
//! the leader up anew.
//!
//! A write that did not get an answer is made again, with whoever leads the context by
//! then, until the time writes wait for a leader is up. That is safe because no write is
//! made twice. The database refuses a write of a term that has ended, a node that does not
//! lead refuses without writing, and a connection that could not be made carried nothing.
//! What is left is a call that failed on its way to the leader or back, or that was given up
//! because another node leads the context by now, of which the leader
//! may have made the write: such a call carries an identifier, and an append made again
//! under its identifier is answered as the first time instead of written again. A client
//! can do the same for the call it makes itself, which no node can repeat for it once the
//! node it called is gone: it names the write (`crate::proto::WRITE_ID_METADATA_KEY`) and
//! repeats the call under that name, to any node. Snapshots
//! and tags need no such thing; storing or removing them twice is storing or removing them
//! once.
//!
//! A connection that broke is made anew by the call that finds it broken. Whether that
//! failed, or the connection broke under the call, is told by the failure's cause
//! ([`never_sent`]): only the latter counts as a write that may have been made.

use std::collections::HashMap;
use std::io::IoSlice;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use crate::proto::compat::{
    ACCESS_TOKEN_METADATA_KEY, CLIENT_ID_METADATA_KEY, CONTEXT_METADATA_KEY, ERROR_CODE_METADATA_KEY, NO_LEADER_CODE,
    OTHER_ERROR_CODE,
};
use crate::proto::{COMMAND_ID_METADATA_KEY, WRITE_ID_MAX_LENGTH, WRITE_ID_METADATA_KEY};
use hyper_util::rt::TokioIo;
use lamport_eventstore::{Leaders, Located};
use lamport_persistence::Error;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::{OnceCell, watch};
use tokio::time::Instant;
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint, Uri};
use tonic::{Code, Status};
use uuid::Uuid;

use crate::reach::Reach;
use crate::{coded, no_leader, status};

/// Request metadata key of a call one node sent on to another. The value is the name of
/// the node that sent it on.
pub(crate) const FORWARDED_BY_KEY: &str = "lamport-forwarded-by";

/// Response metadata key of the refusal of a call that was sent to a node that does not
/// lead the context. The value is the name of the node that refuses. Nothing was written.
const NOT_LEADER_KEY: &str = "lamport-not-leader";

/// Response metadata key of the refusal of an append that was sent to a leader without room
/// for it. The value is the name of the leader. It did not look whether the append is stored
/// already, from an earlier call.
const NO_ROOM_KEY: &str = "lamport-no-room";

/// Request metadata passed on with a call, besides the keys the client protocol defines:
/// the bearer form of the access token, the trace the call belongs to, and the command an
/// append belongs to.
const PASSED_ON: [&str; 4] = ["authorization", "traceparent", "tracestate", COMMAND_ID_METADATA_KEY];

/// How long a write that found no leader to take it waits for news before it looks at the
/// registry itself. Twice as long each time, up to [`LONGEST_RETRY_DELAY`].
const RETRY_DELAY: Duration = Duration::from_millis(100);

/// The longest a write waits for news. A leader whose connection broke for a moment makes
/// none, so this is also how much longer than that a write can take.
const LONGEST_RETRY_DELAY: Duration = Duration::from_millis(500);

/// The least time a look at the registry gets, for a write that is made once more after its
/// time to wait is up.
const LOOK_TIMEOUT: Duration = Duration::from_secs(1);

/// How long connecting to another node may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// How long the TLS handshake with another node may take after that.
///
/// As long as a probe may go unanswered on a connection that is made: a node too busy to
/// shake hands is given no less time, because a command or a query that finds no connection goes
/// to another handler, or fails if there is none.
const HANDSHAKE_TIMEOUT: Duration = KEEP_ALIVE;

/// How long a call sent on to another node may take.
const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// How often an idle connection to another node is probed, and how long a probe may go
/// unanswered before the connection counts as broken.
const KEEP_ALIVE: Duration = Duration::from_secs(5);

/// Port of an `http` endpoint that does not name one.
const DEFAULT_PORT: u16 = 80;

/// Port of an `https` endpoint that does not name one.
const DEFAULT_TLS_PORT: u16 = 443;

/// How long after its connection ended a call may still be answered.
///
/// What the connection knew of the call was settled before it ended, so this only lets the
/// tasks that pass it on have their turn.
const LOST_AFTER: Duration = Duration::from_secs(1);

/// Connects to the node at `endpoint`.
async fn dial(endpoint: Uri) -> std::io::Result<TcpStream> {
    let address = (
        endpoint.host().unwrap_or_default().to_owned(),
        endpoint
            .port_u16()
            .unwrap_or(if endpoint.scheme_str() == Some("https") {
                DEFAULT_TLS_PORT
            } else {
                DEFAULT_PORT
            }),
    );
    let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(address)).await??;
    // Calls are small frames written one after another; see the server's listener.
    stream.set_nodelay(true)?;
    Ok(stream)
}

/// A stream to another node whose end is noticed by the [`Connection`] made on it, because
/// the transport drops it then.
#[derive(Debug)]
struct Watched {
    stream: TcpStream,
    _open: watch::Sender<()>,
}

impl AsyncRead for Watched {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Watched {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }
}

/// A connection to another node.
#[derive(Debug, Clone)]
pub(crate) struct Connection {
    /// Makes calls on the connection. It does not connect again once that has ended.
    channel: Channel,
    /// Closed once the connection has ended.
    open: watch::Receiver<()>,
    /// The node it was made to.
    endpoint: Arc<str>,
    reach: Arc<Reach>,
}

impl Connection {
    fn has_ended(&self) -> bool {
        self.open.has_changed().is_err()
    }

    /// Makes a call on this connection, and waits for its answer or for the end of the
    /// connection.
    ///
    /// The transport loses a call that is made in the moment its connection ends: nobody
    /// answers it or fails it, so without this it would wait for ever. It may have been
    /// received, as far as this node can tell.
    pub(crate) async fn call<T, C>(&self, make: impl FnOnce(Channel) -> C) -> Result<T, Status>
    where
        C: Future<Output = Result<T, Status>>,
    {
        let call = make(self.channel.clone());
        let mut open = self.open.clone();
        let lost = async {
            while open.changed().await.is_ok() {}
            tokio::time::sleep(LOST_AFTER).await;
        };
        let answer = tokio::select! {
            biased;
            answer = call => answer,
            () = lost => Err(Status::unavailable("the connection between the nodes ended before the call was answered")),
        };
        // A refusal is an answer as well.
        if !matches!(&answer, Err(failure) if broke(failure)) {
            self.reach.answered(&self.endpoint);
        }
        answer
    }
}

/// Whether `failure` is that of a call for which no connection could be made, the TLS
/// handshake included, so that nothing of it was sent.
pub(crate) fn never_sent(failure: &Status) -> bool {
    caused_by::<tonic::ConnectError>(failure)
}

/// Whether an error of the type `E` is among the causes of `failure`.
fn caused_by<E: std::error::Error + 'static>(failure: &Status) -> bool {
    std::iter::successors(std::error::Error::source(failure), |error| error.source())
        .any(<dyn std::error::Error>::is::<E>)
}

/// What became of a write that was sent on to the leader of its context.
enum Sent<T> {
    /// The leader made it or refused it.
    Answered(Result<T, Status>),
    /// Nobody made it: the node does not lead the context, or a connection had ended before.
    Untaken,
    /// Nobody made it: the leader cannot be reached, or its address leads to another node.
    Unreached,
    /// The call failed on its way there or back, or was given up. The leader may have made it.
    Broken(Status),
}

/// Where a write was decided: made, or refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Written {
    /// On this node.
    Here,
    /// On the leader, which this node sent the write on to.
    There,
}

/// Whether `failure`, which carries no error code and so is not an answer of the leader,
/// is that of a call that failed on its way there or back.
fn in_transit(failure: &Status) -> bool {
    matches!(
        failure.code(),
        Code::Unavailable | Code::Unknown | Code::Internal | Code::Cancelled | Code::DeadlineExceeded | Code::Aborted
    )
}

/// Whether `failure` is that of a call that broke, and not what the node answered: an answer
/// carries an error code.
pub(crate) fn broke(failure: &Status) -> bool {
    !failure.metadata().contains_key(ERROR_CODE_METADATA_KEY) && in_transit(failure)
}

/// An attempt to connect to a node, whose outcome all who wait for it share.
type Attempt = Arc<OnceCell<Result<Connection, Arc<tonic::transport::Error>>>>;

/// Connections to other nodes, by endpoint.
#[derive(Debug)]
pub(crate) struct Nodes {
    dialer: Arc<Dialer>,
    connections: Mutex<HashMap<String, Attempt>>,
}

/// Makes the connections to other nodes.
#[derive(Debug)]
struct Dialer {
    /// How calls to other nodes speak TLS, if they do.
    tls: Option<ClientTlsConfig>,
    /// How long a call may take, if that is limited.
    call_timeout: Option<Duration>,
    reach: Arc<Reach>,
}

impl Nodes {
    pub(crate) fn new(tls: Option<ClientTlsConfig>, call_timeout: Option<Duration>) -> Self {
        Self {
            dialer: Arc::new(Dialer {
                tls,
                call_timeout,
                reach: Arc::default(),
            }),
            connections: Mutex::new(HashMap::new()),
        }
    }

    fn attempts(&self) -> std::sync::MutexGuard<'_, HashMap<String, Attempt>> {
        self.connections.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns a connection to the node at `endpoint`, making one if there is none.
    ///
    /// Calls that find none at the same time wait for one attempt and share what comes of
    /// it, a failure too: each on its own, they would make a connection each, or wait for a
    /// silent node one after another. The attempt goes on without a caller that is dropped:
    /// where each leaves sooner than a silent node is given up, none would ever learn, or log,
    /// that it is silent.
    pub(crate) async fn connection(&self, endpoint: &str) -> Result<Connection, Arc<tonic::transport::Error>> {
        let attempt = {
            let mut attempts = self.attempts();
            let attempt = attempts.entry(endpoint.to_owned()).or_default();
            // One that failed, or whose connection has ended, is followed by another.
            let over = |made: &Result<Connection, _>| made.as_ref().map_or(true, Connection::has_ended);
            if attempt.get().is_some_and(over) {
                *attempt = Attempt::default();
            }
            Arc::clone(attempt)
        };
        if let Some(made) = attempt.get() {
            return made.clone();
        }
        let _made_or_ended = tokio::spawn({
            let (attempt, dialer, endpoint) = (Arc::clone(&attempt), Arc::clone(&self.dialer), endpoint.to_owned());
            async move {
                attempt.get_or_init(|| dialer.attempt(&endpoint)).await;
            }
        })
        .await;
        // It is made by now, unless the task was ended with the runtime.
        attempt.get_or_init(|| self.dialer.attempt(endpoint)).await.clone()
    }

    /// Has the next call to the node that `connection` was made to make a new one, if
    /// `failure`, with which a call on it ended, is that of a call that broke. A refusal says
    /// that the connection is good, and one made since then stays.
    pub(crate) fn disconnect(&self, connection: &Connection, failure: &Status) {
        // A connection that ended while nobody used it says nothing about the node.
        if broke(failure) && self.forget(connection) && !never_sent(failure) {
            self.dialer.reach.silent(&connection.endpoint, failure);
        }
    }

    /// Has the next call to the node that `connection` was made to make a new one, unless
    /// there is a newer one already. Returns whether there was none.
    fn forget(&self, connection: &Connection) -> bool {
        let mut attempts = self.attempts();
        let current = attempts.get(&*connection.endpoint).and_then(|attempt| attempt.get());
        let is_current = matches!(current, Some(Ok(current)) if current.open.same_channel(&connection.open));
        if is_current {
            attempts.remove(&*connection.endpoint);
        }
        is_current
    }
}

impl Dialer {
    /// Connects to the node at `endpoint`, and reports it if that fails.
    async fn attempt(&self, endpoint: &str) -> Result<Connection, Arc<tonic::transport::Error>> {
        self.connect(endpoint).await.map_err(|failure| {
            self.reach.silent(endpoint, &failure);
            Arc::new(failure)
        })
    }

    /// Connects to the node at `endpoint`.
    async fn connect(&self, endpoint: &str) -> Result<Connection, tonic::transport::Error> {
        let mut configured = Endpoint::from_shared(endpoint.to_owned())?;
        if let Some(tls) = &self.tls {
            // The node presents its own certificate: that is what it is known by.
            configured = configured.tls_config(tls.clone().timeout(HANDSHAKE_TIMEOUT))?;
        }
        if let Some(timeout) = self.call_timeout {
            configured = configured.timeout(timeout);
        }
        let (sender, open) = watch::channel(());
        let mut sender = Some(sender);
        let speaks_tls = self.tls.is_some();
        // The transport connects again when it finds its connection ended. This one refuses,
        // so that a channel is one connection, whose end is the end of the calls made on it.
        let connect_once = tower::service_fn(move |endpoint: Uri| {
            let sender = sender.take();
            async move {
                let open = sender.ok_or(std::io::ErrorKind::NotConnected)?;
                match (speaks_tls, endpoint.scheme_str() == Some("https")) {
                    // The transport would send everything in plain text: tokens and events.
                    (true, false) => return Err(std::io::Error::other("it speaks no TLS, and this node does")),
                    (false, true) => return Err(std::io::Error::other("it speaks TLS, and this node does not")),
                    _ => {}
                }
                let stream = dial(endpoint).await?;
                std::io::Result::Ok(TokioIo::new(Watched { stream, _open: open }))
            }
        });
        let channel = configured
            .http2_keep_alive_interval(KEEP_ALIVE)
            .keep_alive_timeout(KEEP_ALIVE)
            .keep_alive_while_idle(true)
            .connect_with_connector(connect_once)
            .await?;
        Ok(Connection {
            channel,
            open,
            endpoint: Arc::from(endpoint),
            reach: Arc::clone(&self.reach),
        })
    }
}

/// Returns the metadata of `inbound` that goes with the call it came with when another node
/// makes that call for its client: the context, who calls, and the trace.
pub(crate) fn passed_on(inbound: &MetadataMap) -> MetadataMap {
    let mut outbound = MetadataMap::new();
    let keys = [CONTEXT_METADATA_KEY, ACCESS_TOKEN_METADATA_KEY, CLIENT_ID_METADATA_KEY];
    for key in keys.into_iter().chain(PASSED_ON) {
        if let Some(value) = inbound.get(key) {
            outbound.insert(key, value.clone());
        }
    }
    outbound
}

/// The leader of a context, as this node knows it: another node.
#[derive(Debug, Clone, Copy)]
struct Leader<'a> {
    node: &'a str,
    endpoint: &'a str,
    /// The term it leads in, as this node knows it.
    term: &'a Located,
}

/// Sends writes where they are made.
#[derive(Debug)]
pub(crate) struct Routing {
    leaders: Arc<Leaders>,
    nodes: Nodes,
}

impl Routing {
    pub(crate) fn new(leaders: Arc<Leaders>, tls: Option<ClientTlsConfig>) -> Self {
        Self {
            leaders,
            nodes: Nodes::new(tls, Some(CALL_TIMEOUT)),
        }
    }

    /// Returns this node's part in the leadership of contexts, which knows the contexts there are.
    pub(crate) fn leaders(&self) -> Arc<Leaders> {
        Arc::clone(&self.leaders)
    }

    /// Returns the metadata of the call this node makes on behalf of the call it received,
    /// under the identifier `id`.
    fn outbound(&self, inbound: &MetadataMap, id: &str) -> MetadataMap {
        let mut outbound = passed_on(inbound);
        if let Ok(node) = MetadataValue::try_from(self.leaders.node()) {
            outbound.insert(FORWARDED_BY_KEY, node);
        }
        if let Ok(id) = MetadataValue::try_from(id) {
            outbound.insert(WRITE_ID_METADATA_KEY, id);
        }
        outbound
    }

    /// Sends a write to `context` on to `leader`, under the identifier `id`, which it gets here
    /// if it has none.
    ///
    /// The node may be silent, and its connection is found broken only seconds after that.
    /// So the write is given up as soon as another term has a leader: nobody waits for a node
    /// that was replaced. While there is no leader it goes on, because a leader that gave up
    /// its term still answers.
    async fn send_on<T, R, RF>(
        &self,
        context: &str,
        inbound: &MetadataMap,
        id: &mut Option<String>,
        leader: Leader<'_>,
        remote: &R,
    ) -> Sent<T>
    where
        R: Fn(Channel, MetadataMap) -> RF,
        RF: Future<Output = Result<T, Status>>,
    {
        let succeeded = self.leaders.succeeded(context, leader.term);
        tokio::pin!(succeeded);
        let connected = tokio::select! {
            biased;
            connected = self.nodes.connection(leader.endpoint) => connected,
            () = &mut succeeded => return Sent::Untaken,
        };
        let Ok(connection) = connected else {
            return Sent::Unreached;
        };
        let id = id.get_or_insert_with(|| Uuid::new_v4().to_string());
        let metadata = self.outbound(inbound, id);
        let answer = tokio::select! {
            biased;
            answer = connection.call(|channel| remote(channel, metadata)) => answer,
            () = &mut succeeded => {
                return Sent::Broken(Status::unavailable("another node leads the context before the call was answered"));
            }
        };
        if let Err(refusal) = &answer
            && let Some(answered) = refusal.metadata().get(NOT_LEADER_KEY)
        {
            if answered == leader.node {
                return Sent::Untaken;
            }
            // As when every node calls itself `localhost`: the call came back here. The address
            // is asked anew next time, because it may lead elsewhere by then.
            self.nodes.forget(&connection);
            let answered = answered.to_str().unwrap_or_default();
            self.nodes.dialer.reach.astray(leader.endpoint, leader.node, answered);
            return Sent::Unreached;
        }
        match answer {
            // The connection had ended since it was last used: the node got nothing of this call.
            Err(unsent) if never_sent(&unsent) => {
                self.nodes.disconnect(&connection, &unsent);
                Sent::Untaken
            }
            // Neither an answer of the leader nor a refusal.
            Err(broken) if broke(&broken) => {
                self.nodes.disconnect(&connection, &broken);
                Sent::Broken(broken)
            }
            answer => Sent::Answered(answer),
        }
    }

    /// Writes to `context` where its leader is, and says where the outcome was decided.
    ///
    /// `local` makes the write on this node in the term with the epoch it is given, under
    /// the identifier it is given if there is one; `remote` makes the client's call on a
    /// connection to the leader, with the metadata it is given. Either may run more than
    /// once. `inbound` is the metadata of the client's call.
    ///
    /// The outcome is that of the write if it was made or refused; the status for an
    /// unknown context; or, if no leader accepted the write within the time writes wait for
    /// one, the status for a context without a leader, or the failure of the last attempt
    /// to reach one. A write that broke on its way is made once more even if that time is up,
    /// so it takes at most that time, two calls, and a look at the registry. What a leader
    /// without room for it says then is no outcome, because the write may be stored.
    pub(crate) async fn write<T, L, LF, R, RF>(
        &self,
        context: &str,
        inbound: &MetadataMap,
        local: L,
        remote: R,
    ) -> (Result<T, Status>, Written)
    where
        L: Fn(i64, Option<String>) -> LF,
        LF: Future<Output = Result<T, Error>>,
        R: Fn(Channel, MetadataMap) -> RF,
        RF: Future<Output = Result<T, Status>>,
    {
        let node = self.leaders.node();
        let forwarded = inbound.contains_key(FORWARDED_BY_KEY);
        // The identifier the client or the sending node gave the write, or the one this node
        // gives it when it first sends it on. A write that never leaves this node and whose
        // client did not name it needs none.
        let mut id = match named(inbound) {
            Ok(id) => id,
            Err(refusal) => return (Err(refusal), Written::Here),
        };
        let mut unanswered: Option<Status> = None;
        // Whether a leader could not be reached, which counts once for a write.
        let mut missed = false;
        // Whether the write is made again although its time to wait is up.
        let mut once_more = false;
        let mut pause = RETRY_DELAY;
        let wait = self.leaders.settings().leader_wait;
        let deadline = Instant::now() + wait;
        // The database may be silent, and then nothing would end a look at the registry. Of a
        // context that is new the node may hear while it looks, on another connection.
        let mut located = tokio::select! {
            biased;
            looked = self.leaders.locate(context) => match looked {
                Ok(located) => located,
                Err(error) => return (Err(status(error)), Written::Here),
            },
            heard = self.leaders.heard_within(context, &Located::Unknown, wait.max(LOOK_TIMEOUT)) => match heard {
                Some(heard) => heard,
                None if forwarded => return (Err(not_leader(node, context)), Written::Here),
                None => return (Err(no_leader(context)), Written::Here),
            },
        };
        loop {
            // The leader, if it could not be reached this time.
            let mut unreached: Option<String> = None;
            match &located {
                Located::Unknown => {
                    return (Err(status(Error::UnknownContext(context.to_owned()))), Written::Here);
                }
                Located::Here { epoch } => match local(*epoch, id.clone()).await {
                    Err(Error::NotLeader { .. }) => {
                        crate::metrics::fenced(node, context);
                        self.leaders.renounce(context, *epoch);
                    }
                    Err(Error::TooManyAppends) if unanswered.is_some() => {}
                    Err(Error::TooManyAppends) if forwarded => return (Err(no_room(node)), Written::Here),
                    outcome => return (outcome.map_err(status), Written::Here),
                },
                term @ Located::There {
                    node: leading,
                    endpoint,
                    ..
                } if !forwarded => {
                    let began = Instant::now();
                    let leader = Leader {
                        node: leading,
                        endpoint,
                        term,
                    };
                    match self.send_on(context, inbound, &mut id, leader, &remote).await {
                        Sent::Answered(Ok(reply)) => {
                            crate::metrics::forwarded(node, context);
                            return (Ok(reply), Written::There);
                        }
                        Sent::Answered(Err(answer))
                            if unanswered.is_some() && answer.metadata().contains_key(NO_ROOM_KEY) => {}
                        Sent::Answered(Err(answer)) => return refused(&answer, unanswered),
                        Sent::Untaken => {}
                        Sent::Unreached => {
                            if !std::mem::replace(&mut missed, true) {
                                crate::metrics::unreached(node, context);
                            }
                            unreached = Some(leading.clone());
                        }
                        Sent::Broken(failure) => {
                            crate::metrics::resent(node, context);
                            // The time a write waits is for a leader, not for an answer. A
                            // leader that had its time to answer does not get it again.
                            once_more = began < deadline && !caused_by::<tonic::TimeoutExpired>(&failure);
                            unanswered = Some(may_be_stored(context));
                        }
                    }
                }
                Located::There { .. } | Located::Vacant { .. } => {}
            }
            if forwarded {
                return (Err(not_leader(node, context)), Written::Here);
            }
            if Instant::now() >= deadline && !std::mem::take(&mut once_more) {
                return (Err(given_up(context, unanswered, unreached)), Written::Here);
            }
            self.leaders.changed_within(context, &located, pause).await;
            pause = (pause * 2).min(LONGEST_RETRY_DELAY);
            let left = deadline.saturating_duration_since(Instant::now()).max(LOOK_TIMEOUT);
            located = tokio::select! {
                biased;
                looked = self.leaders.refresh(context) => match looked {
                    Ok(located) => located,
                    Err(error) => {
                        // `status` logs it, whatever the client is told.
                        let failed = status(error);
                        return (Err(unanswered.unwrap_or(failed)), Written::Here);
                    }
                },
                // The node may hear of the next leader while it looks, on another connection.
                heard = self.leaders.heard_within(context, &located, left) => match heard {
                    Some(heard) => heard,
                    None => return (Err(given_up(context, unanswered, unreached)), Written::Here),
                },
            };
        }
    }
}

/// The status of a write to `context` whose call to the leader broke, so that nobody knows
/// here whether it was made. However it broke, the client hears the same: what the transport
/// says could be taken for a refusal, which stores nothing.
fn may_be_stored(context: &str) -> Status {
    coded(
        Status::unavailable(format!(
            "the leader of the context {context} did not answer: the write may be stored"
        )),
        OTHER_ERROR_CODE,
    )
}

/// What a write comes to that the leader refused with `answer`, after an earlier call of it
/// broke if there is an `unanswered`.
///
/// The caller's token may have expired since that call. It is refused before anybody looks
/// whether the write is stored, so then the refusal says nothing of the earlier call.
fn refused<T>(answer: &Status, unanswered: Option<Status>) -> (Result<T, Status>, Written) {
    match unanswered {
        Some(unanswered) if matches!(answer.code(), Code::PermissionDenied | Code::Unauthenticated) => {
            (Err(unanswered), Written::Here)
        }
        _ => (Err(relayed(answer)), Written::There),
    }
}

/// The status of a write to `context` that no leader answered in time.
///
/// `unanswered` is that of a call that broke on its way, which may have been made. Otherwise
/// nothing was, and `unreached` is the leader that could not be reached, if there is one.
fn given_up(context: &str, unanswered: Option<Status>, unreached: Option<String>) -> Status {
    match (unanswered, unreached) {
        (Some(unanswered), _) => unanswered,
        (None, Some(leader)) => coded(
            Status::not_found(format!(
                "{leader}, which leads the context {context}, cannot be reached"
            )),
            NO_LEADER_CODE,
        ),
        (None, None) => no_leader(context),
    }
}

/// Returns the identifier the caller gave the write, if it gave one.
fn named(inbound: &MetadataMap) -> Result<Option<String>, Status> {
    let Some(id) = inbound.get(WRITE_ID_METADATA_KEY) else {
        return Ok(None);
    };
    match id.to_str() {
        Ok(id) if !id.is_empty() && id.len() <= WRITE_ID_MAX_LENGTH => Ok(Some(id.to_owned())),
        _ => Err(crate::coded(
            Status::invalid_argument(format!(
                "{WRITE_ID_METADATA_KEY} must be 1 to {WRITE_ID_MAX_LENGTH} visible ASCII characters"
            )),
            crate::proto::compat::OTHER_ERROR_CODE,
        )),
    }
}

/// The refusal of a call that was sent on to this node, which does not lead the context.
fn not_leader(node: &str, context: &str) -> Status {
    marked(
        Status::unavailable(format!("{node} does not lead {context}")),
        NOT_LEADER_KEY,
        node,
    )
}

/// The refusal of a call that was sent on to this node, which has no room for the append.
fn no_room(node: &str) -> Status {
    marked(status(Error::TooManyAppends), NO_ROOM_KEY, node)
}

/// Returns `refusal` with the name of the node that refuses under `key`, for the node that
/// sent the call on.
fn marked(mut refusal: Status, key: &'static str, node: &str) -> Status {
    if let Ok(node) = MetadataValue::try_from(node) {
        refusal.metadata_mut().insert(key, node);
    }
    refusal
}

/// The leader's failure of a call as this node gives it to the client: the same code,
/// message, and error code, without what belongs to the connection between the nodes.
fn relayed(failure: &Status) -> Status {
    let mut status = Status::new(failure.code(), failure.message());
    if let Some(code) = failure.metadata().get(ERROR_CODE_METADATA_KEY) {
        status.metadata_mut().insert(ERROR_CODE_METADATA_KEY, code.clone());
    }
    status
}

#[cfg(test)]
mod tests {
    use crate::proto::compat::{ERROR_CODE_METADATA_KEY, OTHER_ERROR_CODE};
    use crate::proto::grpc::event::GetLastTokenRequest;
    use crate::proto::grpc::event::event_store_client::EventStoreClient;
    use std::time::Duration;

    use hyper_util::rt::TokioIo;
    use tonic::metadata::MetadataValue;
    use tonic::transport::ClientTlsConfig;
    use tonic::{Code, Status};

    use super::{NOT_LEADER_KEY, Nodes, caused_by, dial, in_transit, named, never_sent, not_leader, relayed};

    #[test]
    fn a_write_is_named_by_what_its_caller_sent_or_not_at_all() {
        let mut metadata = tonic::metadata::MetadataMap::new();
        assert_eq!(named(&metadata).unwrap(), None);
        metadata.insert(
            crate::proto::WRITE_ID_METADATA_KEY,
            MetadataValue::from_static("order-17"),
        );
        assert_eq!(named(&metadata).unwrap().as_deref(), Some("order-17"));

        for unusable in [String::new(), "x".repeat(crate::proto::WRITE_ID_MAX_LENGTH + 1)] {
            metadata.insert(
                crate::proto::WRITE_ID_METADATA_KEY,
                MetadataValue::try_from(unusable).unwrap(),
            );
            let refusal = named(&metadata).unwrap_err();
            assert_eq!(refusal.code(), Code::InvalidArgument);
            assert_eq!(
                refusal.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(),
                OTHER_ERROR_CODE
            );
        }
    }

    /// What lets an append go to the next leader instead of failing.
    #[tokio::test]
    async fn a_connection_that_cannot_be_made_is_told_from_one_that_broke() {
        // A port nothing listens on: bound, then given back.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);

        // A channel that is to connect on first use reports the failure of that connection as
        // the failure of the call.
        let channel = tonic::transport::Endpoint::from_shared(endpoint)
            .unwrap()
            .connect_with_connector_lazy(tower::service_fn(async |endpoint| {
                dial(endpoint).await.map(TokioIo::new)
            }));
        let failure = EventStoreClient::new(channel)
            .get_last_token(GetLastTokenRequest {})
            .await
            .unwrap_err();
        assert!(never_sent(&failure), "{failure:?}");

        assert!(!never_sent(&Status::unavailable("connection reset by peer")));
    }

    /// A listener that nobody accepts from: the kernel takes the connection, and then nothing
    /// is said on it, as with a node that froze.
    #[tokio::test]
    async fn a_node_that_takes_a_connection_and_says_nothing_is_given_up() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("https://{}", listener.local_addr().unwrap());

        let nodes = Nodes::new(Some(ClientTlsConfig::new()), None);
        let connected = tokio::time::timeout(Duration::from_secs(9), nodes.connection(&endpoint)).await;
        connected.expect("the node is given up").unwrap_err();
    }

    /// Many calls find at once that there is no connection, as when a node comes back.
    #[tokio::test]
    async fn calls_that_wait_for_a_node_share_one_connection() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let nodes = Nodes::new(None, None);
        let connected = tokio::join!(
            nodes.connection(&endpoint),
            nodes.connection(&endpoint),
            nodes.connection(&endpoint),
        );
        let (first, second, third) = (connected.0.unwrap(), connected.1.unwrap(), connected.2.unwrap());
        assert!(first.open.same_channel(&second.open) && first.open.same_channel(&third.open));
    }

    /// They fail together as well, and the next call tries again.
    #[tokio::test]
    async fn calls_that_wait_for_a_node_share_its_failure() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("https://{}", listener.local_addr().unwrap());
        let accepted = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = std::sync::Arc::clone(&accepted);
        // Takes a connection and ends it in the handshake, one after another.
        let closing = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(100)).await;
                drop(stream);
            }
        });
        let nodes = Nodes::new(Some(ClientTlsConfig::new()), None);
        let connected = tokio::join!(
            nodes.connection(&endpoint),
            nodes.connection(&endpoint),
            nodes.connection(&endpoint),
        );
        for outcome in [connected.0, connected.1, connected.2] {
            outcome.unwrap_err();
        }
        assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 1);
        nodes.connection(&endpoint).await.unwrap_err();
        assert_eq!(accepted.load(std::sync::atomic::Ordering::SeqCst), 2);
        closing.abort();
    }

    /// Several calls break with one connection, and each says so after the next was made.
    #[tokio::test]
    async fn a_broken_call_takes_no_newer_connection_away() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let nodes = Nodes::new(None, None);
        let first = nodes.connection(&endpoint).await.unwrap();
        let failure = Status::unavailable("the connection ended");
        nodes.disconnect(&first, &failure);
        let second = nodes.connection(&endpoint).await.unwrap();
        assert!(!second.open.same_channel(&first.open));

        nodes.disconnect(&first, &failure);
        let third = nodes.connection(&endpoint).await.unwrap();
        assert!(third.open.same_channel(&second.open));
    }

    /// A refusal came over the connection, so the calls of everybody else can go on using it.
    #[tokio::test]
    async fn a_call_that_was_refused_takes_no_connection_away() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let nodes = Nodes::new(None, None);
        let first = nodes.connection(&endpoint).await.unwrap();
        let mut refusal = Status::unauthenticated("the token has expired");
        refusal
            .metadata_mut()
            .insert(ERROR_CODE_METADATA_KEY, MetadataValue::from_static(OTHER_ERROR_CODE));
        nodes.disconnect(&first, &refusal);
        nodes.disconnect(&first, &Status::invalid_argument("the query cannot be read"));
        let second = nodes.connection(&endpoint).await.unwrap();
        assert!(second.open.same_channel(&first.open));
    }

    /// A leader that had its time to answer is not sent the write once more, which would let
    /// its client wait as long again.
    #[tokio::test]
    async fn a_call_that_took_too_long_is_told_from_one_that_broke() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());

        let nodes = Nodes::new(None, Some(Duration::from_millis(100)));
        let connection = nodes.connection(&endpoint).await.unwrap();
        let call = async |channel| {
            EventStoreClient::new(channel)
                .get_last_token(GetLastTokenRequest {})
                .await
        };
        let failure = connection.call(call).await.unwrap_err();
        assert!(caused_by::<tonic::TimeoutExpired>(&failure), "{failure:?}");
        assert!(in_transit(&failure) && !never_sent(&failure), "{failure:?}");
    }

    /// The handshake comes before the call, so a write whose connection fails in it was not made.
    #[tokio::test]
    async fn a_call_whose_connection_fails_in_the_handshake_was_never_sent() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("https://{}", listener.local_addr().unwrap());
        // Takes each connection and closes it.
        let closing = tokio::spawn(async move { while listener.accept().await.is_ok() {} });

        let channel = tonic::transport::Endpoint::from_shared(endpoint)
            .unwrap()
            .tls_config(ClientTlsConfig::new())
            .unwrap()
            .connect_with_connector_lazy(tower::service_fn(async |endpoint| {
                dial(endpoint).await.map(TokioIo::new)
            }));
        let failure = EventStoreClient::new(channel)
            .get_last_token(GetLastTokenRequest {})
            .await
            .unwrap_err();
        closing.abort();
        assert!(never_sent(&failure), "{failure:?}");
    }

    /// A listener that takes each connection and closes it at once, and its endpoint.
    async fn closing() -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        (
            endpoint,
            tokio::spawn(async move { while listener.accept().await.is_ok() {} }),
        )
    }

    /// The call here is one that the transport lost: nothing ever becomes of it.
    #[tokio::test]
    async fn a_call_that_is_never_answered_ends_with_its_connection() {
        let (endpoint, closing) = closing().await;
        let nodes = Nodes::new(None, None);
        let connection = nodes.connection(&endpoint).await.unwrap();

        let call = connection.call(|_| std::future::pending::<Result<(), Status>>());
        let answer = tokio::time::timeout(Duration::from_secs(3), call).await;
        let failure = answer.expect("the call ends").unwrap_err();
        assert!(in_transit(&failure) && !never_sent(&failure), "{failure:?}");

        // The next call gets a connection of its own, not the one that ended.
        assert!(connection.has_ended());
        assert!(
            !nodes
                .connection(&endpoint)
                .await
                .unwrap()
                .open
                .same_channel(&connection.open)
        );
        closing.abort();
    }

    /// Searches for calls that the transport loses, which happens by chance: about one in
    /// 2,300 here when only the call itself was waited for.
    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    #[ignore = "a search by chance that takes all processors for 20 seconds"]
    async fn every_call_ends_when_its_connection_does() {
        let (endpoint, closing) = closing().await;
        let until = tokio::time::Instant::now() + Duration::from_secs(20);
        let callers: Vec<_> = (0..32)
            .map(|_| {
                let endpoint = endpoint.clone();
                tokio::spawn(async move {
                    let (mut calls, mut lost) = (0, 0);
                    while tokio::time::Instant::now() < until {
                        let nodes = Nodes::new(None, None);
                        let Ok(connection) = nodes.connection(&endpoint).await else {
                            continue;
                        };
                        let call = connection.call(async |channel| {
                            EventStoreClient::new(channel)
                                .get_last_token(GetLastTokenRequest {})
                                .await
                        });
                        calls += 1;
                        lost += i32::from(tokio::time::timeout(Duration::from_secs(5), call).await.is_err());
                    }
                    (calls, lost)
                })
            })
            .collect();
        let (mut calls, mut lost) = (0, 0);
        for caller in callers {
            let (made, unanswered) = caller.await.unwrap();
            calls += made;
            lost += unanswered;
        }
        closing.abort();
        assert_eq!(lost, 0, "of {calls} calls");
        println!("{calls} calls");
    }

    #[test]
    fn a_refusal_names_the_node_that_does_not_lead() {
        let refusal = not_leader("node-1", "orders");
        assert_eq!(refusal.code(), Code::Unavailable);
        assert_eq!(refusal.metadata().get(NOT_LEADER_KEY).unwrap(), "node-1");
    }

    #[test]
    fn the_leaders_failure_reaches_the_client_with_its_error_code_only() {
        let mut failure = Status::cancelled("condition not met");
        failure
            .metadata_mut()
            .insert(ERROR_CODE_METADATA_KEY, MetadataValue::from_static(OTHER_ERROR_CODE));
        failure
            .metadata_mut()
            .insert("date", MetadataValue::from_static("today"));

        let relayed = relayed(&failure);

        assert_eq!(
            (relayed.code(), relayed.message()),
            (Code::Cancelled, "condition not met")
        );
        assert_eq!(
            relayed.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(),
            OTHER_ERROR_CODE
        );
        assert_eq!(relayed.metadata().len(), 1);
    }
}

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
//! What is left is a call that failed on its way to the leader or back, of which the leader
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
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use crate::proto::compat::{
    ACCESS_TOKEN_METADATA_KEY, CLIENT_ID_METADATA_KEY, CONTEXT_METADATA_KEY, ERROR_CODE_METADATA_KEY,
};
use crate::proto::{COMMAND_ID_METADATA_KEY, WRITE_ID_MAX_LENGTH, WRITE_ID_METADATA_KEY};
use hyper_util::rt::TokioIo;
use lamport_eventstore::{Leaders, Located};
use lamport_persistence::Error;
use tokio::net::TcpStream;
use tokio::time::Instant;
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint, Uri};
use tonic::{Code, Status};
use uuid::Uuid;

use crate::{no_leader, status};

/// Request metadata key of a call one node sent on to another. The value is the name of
/// the node that sent it on.
pub(crate) const FORWARDED_BY_KEY: &str = "lamport-forwarded-by";

/// Response metadata key of the refusal of a call that was sent to a node that does not
/// lead the context. The value is the name of the node that refuses. Nothing was written.
const NOT_LEADER_KEY: &str = "lamport-not-leader";

/// Request metadata passed on with a call, besides the keys the client protocol defines:
/// the bearer form of the access token, the trace the call belongs to, and the command an
/// append belongs to.
const PASSED_ON: [&str; 4] = ["authorization", "traceparent", "tracestate", COMMAND_ID_METADATA_KEY];

/// How long a write that found no leader to take it waits for news before it looks at the
/// registry itself.
const RETRY_DELAY: Duration = Duration::from_millis(100);

/// How long connecting to another node may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// How long the TLS handshake with another node may take after that.
///
/// As long as a probe may go unanswered on a connection that is made: a node too busy to
/// shake hands is given no less time, because a command that finds no connection is lost.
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

/// Connects to the node at `endpoint`.
async fn dial(endpoint: Uri) -> std::io::Result<TokioIo<TcpStream>> {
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
    Ok(TokioIo::new(stream))
}

/// Whether `failure` is that of a call for which no connection could be made, the TLS
/// handshake included, so that nothing of it was sent.
fn never_sent(failure: &Status) -> bool {
    let mut cause = std::error::Error::source(failure);
    while let Some(error) = cause {
        if error.is::<tonic::ConnectError>() {
            return true;
        }
        cause = error.source();
    }
    false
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

/// Connections to other nodes, by endpoint.
#[derive(Debug)]
pub(crate) struct Nodes {
    /// How calls to other nodes speak TLS, if they do.
    tls: Option<ClientTlsConfig>,
    /// How long a call may take, if that is limited.
    call_timeout: Option<Duration>,
    channels: Mutex<HashMap<String, Channel>>,
}

impl Nodes {
    pub(crate) fn new(tls: Option<ClientTlsConfig>, call_timeout: Option<Duration>) -> Self {
        Self {
            tls,
            call_timeout,
            channels: Mutex::new(HashMap::new()),
        }
    }

    /// Returns a connection to the node at `endpoint`, making one if there is none.
    pub(crate) async fn channel(&self, endpoint: &str) -> Result<Channel, tonic::transport::Error> {
        let connected = self
            .channels
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(endpoint)
            .cloned();
        if let Some(channel) = connected {
            return Ok(channel);
        }
        let mut configured = Endpoint::from_shared(endpoint.to_owned())?;
        if let Some(tls) = &self.tls {
            // The node presents its own certificate: that is what it is known by.
            configured = configured.tls_config(tls.clone().timeout(HANDSHAKE_TIMEOUT))?;
        }
        if let Some(timeout) = self.call_timeout {
            configured = configured.timeout(timeout);
        }
        let channel = configured
            .http2_keep_alive_interval(KEEP_ALIVE)
            .keep_alive_timeout(KEEP_ALIVE)
            .keep_alive_while_idle(true)
            .connect_with_connector(tower::service_fn(dial))
            .await?;
        self.channels
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(endpoint.to_owned(), channel.clone());
        Ok(channel)
    }

    pub(crate) fn disconnect(&self, endpoint: &str) {
        self.channels
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(endpoint);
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
    /// to reach one.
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
        let deadline = Instant::now() + self.leaders.settings().leader_wait;
        let mut located = match self.leaders.locate(context).await {
            Ok(located) => located,
            Err(error) => return (Err(status(error)), Written::Here),
        };
        loop {
            match &located {
                Located::Unknown => {
                    return (Err(status(Error::UnknownContext(context.to_owned()))), Written::Here);
                }
                Located::Here { epoch } => match local(*epoch, id.clone()).await {
                    Err(Error::NotLeader { .. }) => {
                        crate::metrics::fenced(node, context);
                        self.leaders.renounce(context, *epoch);
                    }
                    outcome => return (outcome.map_err(status), Written::Here),
                },
                Located::There { endpoint, .. } if !forwarded => match self.nodes.channel(endpoint).await {
                    Ok(channel) => {
                        let id = id.get_or_insert_with(|| Uuid::new_v4().to_string()).clone();
                        match remote(channel, self.outbound(inbound, &id)).await {
                            Ok(reply) => {
                                crate::metrics::forwarded(node, context);
                                return (Ok(reply), Written::There);
                            }
                            Err(refusal) if refusal.metadata().contains_key(NOT_LEADER_KEY) => {}
                            // The connection had broken since it was last used and could not
                            // be made again: the leader is gone, and got nothing of this call.
                            Err(unreachable) if never_sent(&unreachable) => self.nodes.disconnect(endpoint),
                            // Neither an answer of the leader, which would carry an error
                            // code, nor a refusal: the call failed on its way. The write may
                            // have been made, and is made again under the same identifier.
                            Err(broken)
                                if !broken.metadata().contains_key(ERROR_CODE_METADATA_KEY) && in_transit(&broken) =>
                            {
                                crate::metrics::resent(node, context);
                                self.nodes.disconnect(endpoint);
                                unanswered = Some(relayed(&broken));
                            }
                            Err(answer) => return (Err(relayed(&answer)), Written::There),
                        }
                    }
                    Err(error) => {
                        tracing::debug!(
                            name: "route.leader.unreachable",
                            context,
                            endpoint,
                            error = %error,
                            "cannot connect to the leader of {{context}}",
                        );
                    }
                },
                Located::There { .. } | Located::Vacant { .. } => {}
            }
            if forwarded {
                return (Err(not_leader(node, context)), Written::Here);
            }
            if Instant::now() >= deadline {
                return (Err(unanswered.unwrap_or_else(|| no_leader(context))), Written::Here);
            }
            self.leaders.changed_within(context, &located, RETRY_DELAY).await;
            located = match self.leaders.refresh(context).await {
                Ok(located) => located,
                Err(error) => return (Err(status(error)), Written::Here),
            };
        }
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
    let mut refusal = Status::unavailable(format!("{node} does not lead {context}"));
    if let Ok(node) = MetadataValue::try_from(node) {
        refusal.metadata_mut().insert(NOT_LEADER_KEY, node);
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

    use tonic::metadata::MetadataValue;
    use tonic::transport::ClientTlsConfig;
    use tonic::{Code, Status};

    use super::{NOT_LEADER_KEY, Nodes, dial, named, never_sent, not_leader, relayed};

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
            .connect_with_connector_lazy(tower::service_fn(dial));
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
        let connected = tokio::time::timeout(Duration::from_secs(9), nodes.channel(&endpoint)).await;
        connected.expect("the node is given up").unwrap_err();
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
            .connect_with_connector_lazy(tower::service_fn(dial));
        let failure = EventStoreClient::new(channel)
            .get_last_token(GetLastTokenRequest {})
            .await
            .unwrap_err();
        closing.abort();
        assert!(never_sent(&failure), "{failure:?}");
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

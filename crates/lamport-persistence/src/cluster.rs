//! What nodes sharing a database need from it: change notifications and a node registry.

use std::sync::Arc;

use async_trait::async_trait;

use crate::tail::Tail;

/// Seconds without a refreshed registration after which a node is taken for gone: its
/// handlers get no more requests, and others take what it had under way.
///
/// Doing that to a node that lives loses or repeats work, so it waits longer than
/// [`NODE_SERVING_SECONDS`].
pub(crate) const NODE_TIMEOUT_SECONDS: f64 = 10.0;

/// Seconds without a refreshed registration after which a node that is there again counts as
/// having been away, more than two refreshes.
///
/// What kept it from refreshing may have kept the others as well, as a database that was away
/// does. So it takes over nothing that another node has under way until it refreshed for
/// [`NODE_TIMEOUT_SECONDS`] without such a gap, in which the others are back too.
pub(crate) const NODE_GAP_SECONDS: f64 = 5.0;

/// Seconds without a refreshed registration after which no more clients are sent to a node.
///
/// A node refreshes every 2 seconds, so this is two refreshes missed, and about the time
/// leaders are spread by. Being wrong costs little here: a node that lives gets no new
/// clients for a moment.
pub(crate) const NODE_SERVING_SECONDS: f64 = 5.0;

/// Something another connection, possibly on another node, did to a context.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    /// Events were appended to the context.
    Appended(String),
    /// Events were appended to the context, which this node shares ([`Store::share`]). Its
    /// streams are not to be woken for them: [`Store::fill`] does that once it has read them.
    ///
    /// [`Store::share`]: crate::Store::share
    /// [`Store::fill`]: crate::Store::fill
    Shared(String),
    /// The tags of the event at the position in the context may have changed.
    Tagged(String, i64),
    /// The context was deleted.
    Deleted(String),
    /// The context was created.
    Created(String),
    /// The replication group got a leader, or lost the one it had.
    Leader(String),
    /// A persistent stream, given as `context/stream`, or its connections changed.
    Stream(String),
    /// An instruction waits for the client of the platform connection with this identifier.
    Instruction(String),
    /// A client answered the instruction with this identifier, or left without answering.
    InstructionResult(String),
    /// The handlers of commands and queries connected to the node of this name changed.
    Handlers(String),
    /// The feed of changes was interrupted and is over, so changes may have been missed.
    Interrupted,
}

/// A change as an engine hears of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Heard {
    pub(crate) change: Change,
    /// For [`Change::Appended`], the position the appends left the context at, if the
    /// announcement says.
    pub(crate) head: Option<i64>,
}

impl From<Change> for Heard {
    fn from(change: Change) -> Self {
        Self { change, head: None }
    }
}

/// Where an engine's changes come from.
#[async_trait]
pub(crate) trait ChangeFeed: std::fmt::Debug + Send {
    /// Waits for the next change. A feed that missed changes, or can hear no more, says so
    /// with [`Change::Interrupted`], and is not asked again.
    async fn next(&mut self) -> Heard;
}

/// A subscription to the changes made through any connection to the database.
///
/// While one is open, the store keeps the last events this node appended to each context in
/// memory and serves reads from them; what it hears tells it when those are no longer the
/// last.
#[derive(Debug)]
pub struct Changes {
    feed: Box<dyn ChangeFeed>,
    tail: Arc<Tail>,
}

impl Changes {
    pub(crate) fn new(feed: Box<dyn ChangeFeed>, tail: Arc<Tail>) -> Self {
        tail.listen();
        Self { feed, tail }
    }

    /// Waits for the next change.
    ///
    /// [`Change::Interrupted`] is the last one: the subscription is over then, and whoever
    /// wants to hear more opens another.
    pub async fn next(&mut self) -> Change {
        let heard = self.feed.next().await;
        // Before anyone hears of it, and reads.
        let for_the_reader = self.tail.heard(&heard.change, heard.head);
        match heard.change {
            Change::Appended(context) if for_the_reader => Change::Shared(context),
            change => change,
        }
    }
}

impl Drop for Changes {
    fn drop(&mut self) {
        self.tail.unlisten();
    }
}

/// What a handler handles.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HandlerKind {
    /// Commands.
    Command,
    /// Queries.
    Query,
}

impl HandlerKind {
    /// How the database names the kind.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Command => "command",
            Self::Query => "query",
        }
    }

    pub(crate) fn parse(kind: &str) -> Self {
        if kind == "query" { Self::Query } else { Self::Command }
    }
}

/// The subscription of a connected handler to the commands or queries of one name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandlerRecord {
    /// Identifies the handler's connection among those of every node.
    pub connection: String,
    /// What it handles.
    pub kind: HandlerKind,
    /// The context it handles them in.
    pub context: String,
    /// The name of the commands or queries.
    pub name: String,
    /// The handler, as it named itself.
    pub client_id: String,
    /// The application the handler is an instance of.
    pub component: String,
    /// Its share of the commands, relative to the other handlers of the name.
    pub load: i32,
}

/// A handler with the node it is connected to, as another node sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandlerElsewhere {
    /// The node it is connected to.
    pub node: String,
    /// Where other nodes reach that node.
    pub endpoint: String,
    /// What it subscribed to.
    pub handler: HandlerRecord,
}

/// A node serving the database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeRecord {
    /// Name of the node.
    pub name: String,
    /// Host name clients use to reach the node.
    pub host_name: String,
    /// Port of the node's gRPC services.
    pub grpc_port: i32,
    /// Port of the node's HTTP endpoints.
    pub http_port: i32,
    /// Seconds since the node last refreshed its registration.
    pub seconds_since_seen: i64,
}

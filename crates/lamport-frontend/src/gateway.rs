//! The buses of a node and its part in the registry of handlers: the other nodes are told
//! of the handlers connected here, and the buses of the handlers connected to them.
//!
//! The registry is a table of the database. A node writes all its handlers at once, when
//! they change and every so often, so whatever loses them (a failed write, a database
//! failover, another node that took this one for gone) is made good by the next write. It
//! reads those of the others the same way: when they are announced to have changed, and
//! every so often, which is how it notices a node that died without a word.
//!
//! A database that crashed has lost the table, and one that was away takes every node for
//! gone, until each node has written again. So for a while after this node lost sight of
//! the others, it keeps the handlers it knew of those that have none in the table ([`Others`]).

use std::collections::HashSet;
use std::mem;
use std::sync::Arc;
use std::time::{Duration, Instant};

use lamport_eventstore::{EventStore, Leaders};
use lamport_gateway::{Elsewhere, QuerySubscription, Subscription};
use lamport_persistence::{HandlerElsewhere, HandlerKind, HandlerRecord};
use tokio::sync::watch;
use tokio::time::MissedTickBehavior;
use tonic::Status;
use tonic::transport::ClientTlsConfig;

use crate::commands::{CommandSettings, Commands};
use crate::limits::Limits;
use crate::proto::compat::{OTHER_ERROR_CODE, UNSUPPORTED_INSTRUCTION_CODE};
use crate::proto::grpc::{ErrorMessage, InstructionAck};
use crate::queries::Queries;

/// How often the handlers are written and read when nothing is known to have changed.
const REFRESH_INTERVAL: Duration = Duration::from_secs(5);

/// How long a node may be gone before the others remove its registration and its handlers.
/// Until then it is listed as one that was not seen for a while.
const NODE_FORGOTTEN: Duration = Duration::from_secs(600);

/// How often nodes that are gone for so long are looked for.
const FORGET_INTERVAL: Duration = Duration::from_secs(60);

/// How long the handlers of a node that is missing in the registry stay known, from the first
/// look at the registry after this node lost sight of its changes or hears of them again.
///
/// Every node writes its handlers within [`REFRESH_INTERVAL`], if its first try works. It is
/// also what a node that died is given while the database is there.
const KEPT_FOR: Duration = Duration::from_secs(10);

/// Largest message of the protocol between nodes. A request or an answer a client may send
/// is at most half of it, so one is never too large to be sent on.
pub(crate) const MAX_BETWEEN_NODES: usize = 8 * 1024 * 1024;

/// The command bus and the query bus of a node, which reach the handlers of every node.
#[derive(Debug)]
pub struct Gateway {
    pub(crate) commands: Arc<Commands>,
    pub(crate) queries: Arc<Queries>,
    events: Arc<EventStore>,
    node: String,
    endpoint: String,
}

impl Gateway {
    /// Creates the buses of a node, which remembers answered commands in the
    /// database of `events` as `settings` says.
    ///
    /// `leaders` is this node's part in the leadership of contexts, which knows the contexts
    /// there are. The other nodes reach this one at `endpoint`, and this one speaks TLS to them with
    /// `internode`, if given. A handler that names more than `limits` allow is refused.
    #[must_use]
    pub fn new(
        events: Arc<EventStore>,
        leaders: &Arc<Leaders>,
        endpoint: String,
        internode: Option<ClientTlsConfig>,
        settings: CommandSettings,
        limits: Limits,
    ) -> Self {
        let node = leaders.node();
        Self {
            commands: Arc::new(Commands::new(
                Arc::clone(&events),
                Arc::clone(leaders),
                internode.clone(),
                settings,
                limits,
            )),
            queries: Arc::new(Queries::new(Arc::clone(leaders), internode, limits)),
            events,
            node: node.to_owned(),
            endpoint,
        }
    }

    /// Keeps the handlers of this node and those of the others known to each other, claims
    /// the accepted commands of nodes that are gone, and removes old records of commands and
    /// nodes that have long been gone, until `shutdown` completes.
    pub async fn run(&self, shutdown: impl Future<Output = ()>) {
        let (stop, stopped) = watch::channel(false);
        let stopping = |mut stopped: watch::Receiver<bool>| async move {
            // The sender lives until this function returns.
            let _stopped = stopped.wait_for(|stopped| *stopped).await;
        };
        tokio::join!(
            async {
                shutdown.await;
                stop.send_replace(true);
            },
            self.follow(stopping(stopped.clone())),
            self.forget(stopping(stopped.clone())),
            self.commands.prune(stopping(stopped.clone())),
            self.commands.claim(stopping(stopped.clone())),
        );
    }

    /// Removes nodes that have long been gone, with their handlers, until `shutdown` completes.
    async fn forget(&self, shutdown: impl Future<Output = ()>) {
        let mut look = tokio::time::interval(FORGET_INTERVAL);
        look.set_missed_tick_behavior(MissedTickBehavior::Delay);
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                () = &mut shutdown => return,
                _ = look.tick() => {}
            }
            if let Err(error) = self.events.store().forget_nodes(NODE_FORGOTTEN).await {
                tracing::warn!(name: "nodes.forget.failed", error = %error, "cannot remove the nodes that are gone");
            }
        }
    }

    /// Keeps the buses and the registry in step until `shutdown` completes.
    async fn follow(&self, shutdown: impl Future<Output = ()>) {
        let (commands, queries) = (self.commands.bus(), self.queries.bus());
        let mut command_handlers = commands.subscription_changes();
        let mut query_handlers = queries.subscription_changes();
        let mut elsewhere = self.events.handler_changes();
        let mut refresh = tokio::time::interval(REFRESH_INTERVAL);
        refresh.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut others = Others::default();
        tokio::pin!(shutdown);
        loop {
            // Changes that come while the database is asked are taken together the next time.
            let (publish, read) = tokio::select! {
                () = &mut shutdown => break,
                _ = refresh.tick() => (true, true),
                Ok(()) = command_handlers.changed() => (true, false),
                Ok(()) = query_handlers.changed() => (true, false),
                Ok(()) = elsewhere.changed() => (false, true),
            };
            if publish {
                command_handlers.mark_unchanged();
                query_handlers.mark_unchanged();
                let handlers: Vec<HandlerRecord> = commands
                    .subscriptions()
                    .into_iter()
                    .map(command_record)
                    .chain(queries.subscriptions().into_iter().map(query_record))
                    .collect();
                self.publish(&handlers).await;
            }
            if read {
                elsewhere.mark_unchanged();
                match self.events.store().handlers_elsewhere(&self.node).await {
                    Ok(handlers) => {
                        others.take(handlers, self.events.listening_since(), Instant::now());
                        let (for_commands, for_queries) = sorted(others.handlers.clone());
                        commands.know(for_commands);
                        queries.know(for_queries);
                    }
                    Err(error) => {
                        others.unread = true;
                        tracing::warn!(name: "handlers.read.failed", error = %error, "cannot read the handlers connected to the other nodes");
                    }
                }
            }
        }
        // Without the name, what is published under it may be another node's.
        if self.events.had_name_at_stop().await {
            self.publish(&[]).await;
        }
    }

    async fn publish(&self, handlers: &[HandlerRecord]) {
        let store = self.events.store();
        if let Err(error) = store.publish_handlers(&self.node, &self.endpoint, handlers).await {
            tracing::warn!(name: "handlers.publish.failed", error = %error, "cannot tell the other nodes which handlers are connected here");
        }
    }
}

/// Returns the acknowledgement of the instruction `id` of a handler, which was `done` or
/// refused, or `None` if the handler asked for none by giving the instruction no identifier.
///
/// # Errors
///
/// Returns the refusal of an instruction whose handler asked for no acknowledgement.
pub(crate) fn acknowledgement(
    id: String,
    done: Result<(), Status>,
    node: &str,
) -> Result<Option<InstructionAck>, Status> {
    if id.is_empty() {
        return done.map(|()| None);
    }
    let error = done.err().map(|refusal| ErrorMessage {
        message: refusal.message().to_owned(),
        location: node.to_owned(),
        details: Vec::new(),
        error_code: OTHER_ERROR_CODE.to_owned(),
    });
    Ok(Some(InstructionAck {
        instruction_id: id,
        success: error.is_none(),
        error,
    }))
}

/// Returns the acknowledgement of an instruction `id` this server does not know, if its
/// handler asked for one.
pub(crate) fn unknown_instruction(id: String, node: &str) -> Option<InstructionAck> {
    (!id.is_empty()).then(|| InstructionAck {
        instruction_id: id,
        success: false,
        error: Some(ErrorMessage {
            message: "the instruction is none this server knows".to_owned(),
            location: node.to_owned(),
            details: Vec::new(),
            error_code: UNSUPPORTED_INSTRUCTION_CODE.to_owned(),
        }),
    })
}

fn command_record(subscription: Subscription) -> HandlerRecord {
    HandlerRecord {
        connection: subscription.connection,
        kind: HandlerKind::Command,
        context: subscription.context,
        name: subscription.name,
        client_id: subscription.client,
        // Commands are shared among handlers, whatever application they are of.
        component: String::new(),
        load: i32::try_from(subscription.load).unwrap_or(i32::MAX),
    }
}

fn query_record(subscription: QuerySubscription) -> HandlerRecord {
    HandlerRecord {
        connection: subscription.connection,
        kind: HandlerKind::Query,
        context: subscription.context,
        name: subscription.name,
        client_id: subscription.client,
        component: subscription.component,
        // The instances of an application take turns, whatever each could take.
        load: 0,
    }
}

/// The handlers of other nodes this node goes by.
#[derive(Default)]
struct Others {
    handlers: Vec<HandlerElsewhere>,
    /// Since when this node heard of changes when it last read the registry.
    listening_since: Option<Instant>,
    /// Whether the registry could not be read since.
    unread: bool,
    /// The nodes whose handlers were known before this node lost sight of the others, and that
    /// have had none in the registry since.
    awaited: HashSet<String>,
    /// Until when they are awaited.
    awaited_until: Option<Instant>,
}

impl Others {
    /// Takes `read`, the handlers the registry has `now`, and keeps those it had before of the
    /// nodes that are awaited. `listening_since` is since when this node hears of changes.
    ///
    /// A node writes all its handlers at once, so one that has some in the registry has all, and
    /// its word counts from then on: when they are gone, they have left. A node that has had
    /// none for [`KEPT_FOR`] has none, or is gone.
    fn take(&mut self, read: Vec<HandlerElsewhere>, listening_since: Option<Instant>, now: Instant) {
        // A database that crashes ends the way changes are heard of. While there is none, only
        // looks that fail can tell that it crashed again.
        let unread = mem::take(&mut self.unread) && listening_since.is_none();
        if unread || listening_since != self.listening_since {
            self.awaited = self.handlers.iter().map(|handler| handler.node.clone()).collect();
            self.awaited_until = Some(now + KEPT_FOR);
            self.listening_since = listening_since;
        }
        if self.awaited_until.is_some_and(|until| now >= until) {
            self.awaited.clear();
        }
        for handler in &read {
            self.awaited.remove(&handler.node);
        }
        self.handlers.retain(|handler| self.awaited.contains(&handler.node));
        self.handlers.extend(read);
    }
}

/// Returns the handlers of commands and those of queries among `handlers`, as each bus is
/// told of them.
fn sorted(handlers: Vec<HandlerElsewhere>) -> (Vec<Elsewhere>, Vec<Elsewhere<QuerySubscription>>) {
    let (mut commands, mut queries) = (Vec::new(), Vec::new());
    for HandlerElsewhere { endpoint, handler, .. } in handlers {
        match handler.kind {
            HandlerKind::Command => commands.push(Elsewhere {
                endpoint,
                subscription: Subscription {
                    connection: handler.connection,
                    context: handler.context,
                    name: handler.name,
                    client: handler.client_id,
                    load: u32::try_from(handler.load).unwrap_or(0),
                },
            }),
            HandlerKind::Query => queries.push(Elsewhere {
                endpoint,
                subscription: QuerySubscription {
                    connection: handler.connection,
                    context: handler.context,
                    name: handler.name,
                    client: handler.client_id,
                    component: handler.component,
                },
            }),
        }
    }
    (commands, queries)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use lamport_persistence::{HandlerElsewhere, HandlerKind, HandlerRecord};

    use super::{KEPT_FOR, Others};

    fn handler(node: &str, connection: &str) -> HandlerElsewhere {
        HandlerElsewhere {
            node: node.to_owned(),
            endpoint: format!("http://{node}"),
            handler: HandlerRecord {
                connection: connection.to_owned(),
                kind: HandlerKind::Query,
                context: "default".to_owned(),
                name: "orders.find".to_owned(),
                client_id: String::new(),
                component: String::new(),
                load: 0,
            },
        }
    }

    /// The connections of the handlers `others` holds.
    fn connections(others: &Others) -> Vec<&str> {
        let handlers = others.handlers.iter();
        let mut connections: Vec<_> = handlers.map(|known| known.handler.connection.as_str()).collect();
        connections.sort_unstable();
        connections
    }

    #[test]
    fn handlers_that_a_crashed_database_lost_stay_known_until_their_node_had_time_to_write_them() {
        let started = Instant::now();
        let mut others = Others::default();
        let all = || vec![handler("one", "one-1"), handler("two", "two-1")];
        others.take(all(), Some(started), started);
        assert_eq!(connections(&others), ["one-1", "two-1"]);

        // The registry is empty, whether this node hears of changes by then or not.
        let back = started + Duration::from_secs(60);
        others.take(Vec::new(), None, back);
        assert_eq!(connections(&others), ["one-1", "two-1"]);
        others.take(Vec::new(), Some(back), back);
        assert_eq!(connections(&others), ["one-1", "two-1"]);
        // One node has written again. What it left out has gone.
        others.take(vec![handler("one", "one-2")], Some(back), back + KEPT_FOR / 2);
        assert_eq!(connections(&others), ["one-2", "two-1"]);
        // From then on its word counts.
        others.take(Vec::new(), Some(back), back + KEPT_FOR / 2);
        assert_eq!(connections(&others), ["two-1"]);
        // By now the other would have written as well.
        others.take(Vec::new(), Some(back), back + KEPT_FOR);
        assert_eq!(connections(&others), Vec::<&str>::new());
    }

    #[test]
    fn handlers_that_leave_are_forgotten_also_while_this_node_hears_of_no_changes() {
        let started = Instant::now();
        let mut others = Others::default();
        others.take(
            vec![handler("one", "one-1"), handler("two", "two-1")],
            Some(started),
            started,
        );

        // The database is back, and has no connection to spare for the changes.
        let back = started + Duration::from_secs(60);
        others.take(vec![handler("one", "one-1")], None, back);
        assert_eq!(connections(&others), ["one-1", "two-1"]);
        others.take(Vec::new(), None, back + KEPT_FOR / 2);
        assert_eq!(connections(&others), ["two-1"]);
        others.take(vec![handler("one", "one-2")], None, back + KEPT_FOR);
        assert_eq!(connections(&others), ["one-2"]);

        // It is away once more, and may have crashed.
        others.unread = true;
        others.take(Vec::new(), None, back + KEPT_FOR * 2);
        assert_eq!(connections(&others), ["one-2"]);
        others.take(Vec::new(), None, back + KEPT_FOR * 3);
        assert_eq!(connections(&others), Vec::<&str>::new());
    }

    #[test]
    fn handlers_that_leave_are_forgotten_at_once_also_right_after_the_start() {
        let started = Instant::now();
        let mut others = Others::default();
        others.take(Vec::new(), None, started);
        others.take(vec![handler("one", "one-1")], Some(started), started);
        others.take(Vec::new(), Some(started), started);
        assert_eq!(connections(&others), Vec::<&str>::new());
    }
}

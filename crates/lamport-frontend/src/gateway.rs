//! The buses of a node and its part in the registry of handlers: the other nodes are told
//! of the handlers connected here, and the buses of the handlers connected to them.
//!
//! The registry is a table of the database. A node writes all its handlers at once, when
//! they change and every so often, so whatever loses them (a failed write, a database
//! failover, another node that took this one for gone) is made good by the next write. It
//! reads those of the others the same way: when they are announced to have changed, and
//! every so often, which is how it notices a node that died without a word.

use std::sync::Arc;
use std::time::Duration;

use lamport_eventstore::{EventStore, Leaders};
use lamport_gateway::{Elsewhere, QuerySubscription, Subscription};
use lamport_persistence::{HandlerElsewhere, HandlerKind, HandlerRecord};
use tokio::sync::watch;
use tokio::time::MissedTickBehavior;
use tonic::transport::ClientTlsConfig;

use crate::commands::{CommandSettings, Commands};
use crate::queries::Queries;

/// How often the handlers are written and read when nothing is known to have changed.
const REFRESH_INTERVAL: Duration = Duration::from_secs(5);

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
    /// `internode`, if given.
    #[must_use]
    pub fn new(
        events: Arc<EventStore>,
        leaders: &Arc<Leaders>,
        endpoint: String,
        internode: Option<ClientTlsConfig>,
        settings: CommandSettings,
    ) -> Self {
        let node = leaders.node();
        Self {
            commands: Arc::new(Commands::new(
                Arc::clone(&events),
                Arc::clone(leaders),
                internode.clone(),
                settings,
            )),
            queries: Arc::new(Queries::new(Arc::clone(leaders), internode)),
            events,
            node: node.to_owned(),
            endpoint,
        }
    }

    /// Keeps the handlers of this node and those of the others known to each other, claims
    /// the accepted commands of nodes that are gone, and removes old records of commands,
    /// until `shutdown` completes.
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
            self.commands.prune(stopping(stopped.clone())),
            self.commands.claim(stopping(stopped.clone())),
        );
    }

    /// Keeps the buses and the registry in step until `shutdown` completes.
    async fn follow(&self, shutdown: impl Future<Output = ()>) {
        let (commands, queries) = (self.commands.bus(), self.queries.bus());
        let mut command_handlers = commands.subscription_changes();
        let mut query_handlers = queries.subscription_changes();
        let mut elsewhere = self.events.handler_changes();
        let mut refresh = tokio::time::interval(REFRESH_INTERVAL);
        refresh.set_missed_tick_behavior(MissedTickBehavior::Delay);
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
                        let (for_commands, for_queries) = sorted(handlers);
                        commands.know(for_commands);
                        queries.know(for_queries);
                    }
                    Err(error) => {
                        tracing::warn!(name: "handlers.read.failed", error = %error, "cannot read the handlers connected to the other nodes");
                    }
                }
            }
        }
        self.publish(&[]).await;
    }

    async fn publish(&self, handlers: &[HandlerRecord]) {
        let store = self.events.store();
        if let Err(error) = store.publish_handlers(&self.node, &self.endpoint, handlers).await {
            tracing::warn!(name: "handlers.publish.failed", error = %error, "cannot tell the other nodes which handlers are connected here");
        }
    }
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

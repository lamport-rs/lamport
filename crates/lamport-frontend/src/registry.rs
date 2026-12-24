//! This node's part in the registry of handlers: the other nodes are told of the handlers
//! connected here, and the bus of the handlers connected to them.
//!
//! The registry is a table of the database. A node writes all its handlers at once, when
//! they change and every so often, so whatever loses them (a failed write, a database
//! failover, another node that took this one for gone) is made good by the next write. It
//! reads those of the others the same way: when they are announced to have changed, and
//! every so often, which is how it notices a node that died without a word.

use std::sync::Arc;
use std::time::Duration;

use lamport_eventstore::EventStore;
use lamport_gateway::{Elsewhere, Subscription};
use lamport_persistence::{HandlerElsewhere, HandlerKind, HandlerRecord};
use tokio::time::MissedTickBehavior;

use crate::commands::Bus;

/// How often the handlers are written and read when nothing is known to have changed.
const REFRESH_INTERVAL: Duration = Duration::from_secs(5);

/// Keeps `commands`, the command bus of the node `node`, and the registry in the database
/// of `events` in step until `shutdown` completes. Other nodes reach this one at `endpoint`.
pub(crate) async fn follow(
    events: &EventStore,
    node: &str,
    endpoint: &str,
    commands: &Arc<Bus>,
    shutdown: impl Future<Output = ()>,
) {
    let store = events.store();
    let mut here = commands.subscription_changes();
    let mut elsewhere = events.handler_changes();
    let mut refresh = tokio::time::interval(REFRESH_INTERVAL);
    refresh.set_missed_tick_behavior(MissedTickBehavior::Delay);
    tokio::pin!(shutdown);
    loop {
        // Changes that come while the database is asked are taken together the next time.
        let (publish, read) = tokio::select! {
            () = &mut shutdown => break,
            _ = refresh.tick() => (true, true),
            Ok(()) = here.changed() => (true, false),
            Ok(()) = elsewhere.changed() => (false, true),
        };
        if publish {
            here.mark_unchanged();
            let handlers: Vec<HandlerRecord> = commands.subscriptions().into_iter().map(record).collect();
            if let Err(error) = store.publish_handlers(node, endpoint, &handlers).await {
                tracing::warn!(name: "handlers.publish.failed", error = %error, "cannot tell the other nodes of the handlers connected here");
            }
        }
        if read {
            elsewhere.mark_unchanged();
            match store.handlers_elsewhere(node).await {
                Ok(handlers) => commands.know(handlers.into_iter().filter_map(command_handler).collect()),
                Err(error) => {
                    tracing::warn!(name: "handlers.read.failed", error = %error, "cannot read the handlers connected to the other nodes");
                }
            }
        }
    }
    if let Err(error) = store.publish_handlers(node, endpoint, &[]).await {
        tracing::warn!(name: "handlers.withdraw.failed", error = %error, "cannot tell the other nodes that the handlers connected here are gone");
    }
}

fn record(subscription: Subscription) -> HandlerRecord {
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

fn command_handler(known: HandlerElsewhere) -> Option<Elsewhere> {
    let HandlerElsewhere { endpoint, handler, .. } = known;
    (handler.kind == HandlerKind::Command).then(|| Elsewhere {
        endpoint,
        subscription: Subscription {
            connection: handler.connection,
            context: handler.context,
            name: handler.name,
            client: handler.client_id,
            load: u32::try_from(handler.load).unwrap_or(0),
        },
    })
}

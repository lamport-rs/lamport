//! Where clients connect: spreading the clients of an application over the nodes.
//!
//! A client asks a node which node to use before it opens its platform connection, and the
//! answer is the node that holds fewest clients of the same application in the same
//! context. Connections last, so that alone does not keep the clients spread: a node that
//! comes back finds its clients on the others. Every balancing interval a node that holds
//! more clients of an application than another node asks one of them to connect again, and
//! the client's question on its way back is answered as above.
//!
//! How the clients are spread is read from the registrations the platform connections keep
//! in the database, so nodes need not tell each other.

use std::hash::{DefaultHasher, Hash as _, Hasher as _};
use std::sync::Arc;
use std::time::Duration;

use crate::proto::grpc::control::platform_outbound_instruction::Request as Outbound;
use crate::proto::grpc::control::{ClientIdentification, NodeInfo, PlatformOutboundInstruction, RequestReconnect};
use lamport_eventstore::EventStore;
use lamport_persistence::{ApplicationLoad, NewInstruction, NodeLoad};
use prost::Message as _;
use tokio::time::MissedTickBehavior;

use crate::Node;

/// How a node spreads clients over the nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientSettings {
    /// Whether the node sends clients to the node that holds fewest of their application.
    /// Without it every client is told to stay where it asked, and none is asked to move.
    ///
    /// Clients are sent to the host name and gRPC port a node gives for itself, so both
    /// must be what clients reach the node at.
    pub auto_balancing: bool,
    /// How often the node asks one client of an application it holds too many of to
    /// connect again.
    pub balancing_rate: Duration,
}

impl Default for ClientSettings {
    fn default() -> Self {
        Self {
            auto_balancing: true,
            balancing_rate: Duration::from_secs(15),
        }
    }
}

/// Returns the node a client of an application is to connect to, given how many clients of
/// that application each node holds: `None` for the node that is asked, `here`.
///
/// The client stays here if no node holds fewer. Otherwise it goes to a node that holds
/// fewest; among several, `client_id` decides, so that clients arriving together do not all
/// go to the same one.
fn placement<'a>(loads: &'a [NodeLoad], here: &str, client_id: &str) -> Option<&'a NodeLoad> {
    let mine = loads.iter().find(|load| load.node == here)?;
    let fewest = loads.iter().map(|load| load.clients).min()?;
    if mine.clients == fewest {
        return None;
    }
    let lightest: Vec<&NodeLoad> = loads.iter().filter(|load| load.clients == fewest).collect();
    let mut hasher = DefaultHasher::new();
    client_id.hash(&mut hasher);
    let chosen = usize::try_from(hasher.finish() % lightest.len() as u64).unwrap_or_default();
    lightest.get(chosen).copied()
}

/// Returns the application, as context and component, that the node `here` holds most
/// clients too many of, if it holds too many of any.
///
/// A node holds too many when moving one client to the node with fewest leaves the two
/// closer than they were: a difference of two or more.
fn crowded<'a>(loads: &'a [ApplicationLoad], here: &str) -> Option<(&'a str, &'a str)> {
    let mut worst: Option<(i64, &ApplicationLoad)> = None;
    for mine in loads.iter().filter(|load| load.node == here) {
        let same = |load: &&ApplicationLoad| load.context == mine.context && load.component == mine.component;
        let Some(fewest) = loads.iter().filter(same).map(|load| load.clients).min() else {
            continue;
        };
        let excess = mine.clients - fewest;
        if excess >= 2 && worst.is_none_or(|(most, _)| excess > most) {
            worst = Some((excess, mine));
        }
    }
    worst.map(|(_, load)| (load.context.as_str(), load.component.as_str()))
}

/// This node's part in spreading clients over the nodes.
#[derive(Debug)]
pub struct Clients {
    events: Arc<EventStore>,
    node: Node,
    settings: ClientSettings,
}

impl Clients {
    /// Creates the part of `node` in spreading clients over the nodes serving `events`.
    #[must_use]
    pub fn new(events: Arc<EventStore>, node: Node, settings: ClientSettings) -> Self {
        Self { events, node, settings }
    }

    /// Returns the node the client `client` of `context` is to connect to.
    ///
    /// It is this node if clients are not spread, if the client does not say who it is, or
    /// if the database cannot be asked: a client is rather kept than sent somewhere on a
    /// guess.
    pub(crate) async fn place(&self, context: &str, client: &ClientIdentification) -> NodeInfo {
        let here = NodeInfo {
            host_name: self.node.host_name.clone(),
            grpc_port: self.node.grpc_port,
            http_port: self.node.http_port,
            version: 0,
            node_name: self.node.name.clone(),
        };
        if !self.settings.auto_balancing || client.client_id.is_empty() {
            return here;
        }
        let loads = match self.events.store().client_load(context, &client.component_name).await {
            Ok(loads) => loads,
            Err(error) => {
                tracing::warn!(name: "clients.place.failed", error = %error, "cannot look up where clients are connected");
                return here;
            }
        };
        match placement(&loads, &self.node.name, &client.client_id) {
            Some(lighter) => NodeInfo {
                host_name: lighter.host_name.clone(),
                grpc_port: lighter.grpc_port,
                http_port: lighter.http_port,
                version: 0,
                node_name: lighter.node.clone(),
            },
            None => here,
        }
    }

    /// Asks, every balancing interval until `shutdown` completes, one client of an
    /// application this node holds too many of to connect again.
    pub async fn run(self: Arc<Self>, shutdown: impl Future<Output = ()>) {
        if !self.settings.auto_balancing {
            return shutdown.await;
        }
        tokio::pin!(shutdown);
        let mut balance = tokio::time::interval(self.settings.balancing_rate);
        balance.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = balance.tick() => {
                    if let Err(error) = self.rebalance().await {
                        tracing::warn!(name: "clients.rebalance.failed", error = %error, "cannot spread clients over the nodes");
                    }
                }
                () = &mut shutdown => return,
            }
        }
    }

    /// Asks one client of the application this node holds most clients too many of to
    /// connect again, if there is such an application.
    async fn rebalance(&self) -> lamport_persistence::Result<()> {
        let store = self.events.store();
        let loads = store.application_loads(&self.node.name).await?;
        let Some((context, component)) = crowded(&loads, &self.node.name) else {
            return Ok(());
        };
        let Some(stream_id) = store.client_of(&self.node.name, context, component).await? else {
            return Ok(());
        };
        let request = PlatformOutboundInstruction {
            instruction_id: String::new(),
            request: Some(Outbound::RequestReconnect(RequestReconnect {})),
        };
        store
            .send_instructions(&[NewInstruction {
                instruction_id: String::new(),
                stream_id,
                body: request.encode_to_vec(),
                awaited: false,
            }])
            .await?;
        crate::metrics::reconnect_requested(&self.node.name, context);
        tracing::info!(
            name: "clients.reconnect.requested",
            context,
            component,
            "asked a client of {{component}} in {{context}} to connect again, to a node that holds fewer",
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(name: &str, clients: i64) -> NodeLoad {
        NodeLoad {
            node: name.to_owned(),
            host_name: format!("{name}.example"),
            grpc_port: 8124,
            http_port: 9024,
            clients,
        }
    }

    fn application(component: &str, node: &str, clients: i64) -> ApplicationLoad {
        ApplicationLoad {
            context: "orders".to_owned(),
            component: component.to_owned(),
            node: node.to_owned(),
            clients,
        }
    }

    #[test]
    fn a_client_stays_where_no_node_holds_fewer() {
        assert_eq!(placement(&[node("a", 1), node("b", 1)], "a", "client"), None);
        assert_eq!(placement(&[node("a", 0), node("b", 3)], "a", "client"), None);
        assert_eq!(placement(&[node("a", 4)], "a", "client"), None);
    }

    #[test]
    fn a_client_goes_to_the_node_that_holds_fewest() {
        let loads = [node("a", 2), node("b", 0), node("c", 1)];
        assert_eq!(
            placement(&loads, "a", "client").map(|load| load.node.as_str()),
            Some("b")
        );
        assert_eq!(
            placement(&loads, "c", "client").map(|load| load.node.as_str()),
            Some("b")
        );
    }

    #[test]
    fn clients_are_divided_among_the_nodes_that_hold_fewest() {
        let loads = [node("a", 2), node("b", 0), node("c", 0)];
        let chosen: std::collections::HashSet<&str> = (0..32)
            .filter_map(|client| placement(&loads, "a", &format!("client-{client}")))
            .map(|load| load.node.as_str())
            .collect();
        assert_eq!(chosen, ["b", "c"].into_iter().collect());
    }

    #[test]
    fn a_client_stays_with_a_node_the_registry_does_not_list() {
        assert_eq!(placement(&[node("b", 0)], "a", "client"), None);
        assert_eq!(placement(&[], "a", "client"), None);
    }

    #[test]
    fn a_node_is_crowded_when_moving_a_client_brings_it_closer_to_another() {
        let even = [application("shop", "a", 2), application("shop", "b", 1)];
        assert_eq!(crowded(&even, "a"), None);
        let uneven = [application("shop", "a", 3), application("shop", "b", 1)];
        assert_eq!(crowded(&uneven, "a"), Some(("orders", "shop")));
        assert_eq!(crowded(&uneven, "b"), None);
        assert_eq!(crowded(&[application("shop", "a", 5)], "a"), None);
    }

    #[test]
    fn the_application_with_most_clients_too_many_is_relieved_first() {
        let loads = [
            application("billing", "a", 2),
            application("billing", "b", 0),
            application("shop", "a", 6),
            application("shop", "b", 1),
        ];
        assert_eq!(crowded(&loads, "a"), Some(("orders", "shop")));
    }
}

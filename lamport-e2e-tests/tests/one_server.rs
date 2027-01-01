//! Only one server at a time uses a PostgreSQL database.

mod support;

use std::time::Duration;

use lamport_server::Error;
use lamport_testing::{Postgres, Relay};
use support::Node;
use support::contexts::Contexts;
use support::events::postgres_on;
use tokio::time::timeout;

/// Takes 20 seconds, because the first server tries that long to take its lock again.
#[tokio::test]
async fn postgres_a_server_ends_if_another_one_took_its_database() {
    let postgres = Postgres::start().await;
    let mut relay = Relay::start(postgres.port()).await;
    let first = Node::with(|config| config.database = postgres_on(relay.port())).await;

    // Only the first server loses the database, and its lock.
    relay.refuse().await;
    relay.close();
    let second = Node::without_contexts(|config| config.database = postgres_on(postgres.port())).await;
    relay.admit().await;

    let ended = timeout(Duration::from_secs(40), first.ended()).await;
    let ended = ended.expect("the first server ends");
    assert!(matches!(ended, Err(Error::Replaced)), "{ended:?}");
    let mut contexts = Contexts::of(&second).await;
    assert_eq!(contexts.list().await.unwrap(), ["default"]);
}

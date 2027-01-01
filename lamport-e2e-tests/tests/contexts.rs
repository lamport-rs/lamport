//! Creating, listing and deleting contexts.

mod support;

use std::path::PathBuf;
use std::time::Duration;

use lamport_frontend::proto::admin::contexts_service_client::ContextsServiceClient;
use lamport_frontend::proto::admin::create_context_response::Outcome;
use lamport_frontend::proto::admin::{CreateContextRequest, DeleteContextRequest, ListContextsRequest};
use lamport_frontend::proto::commands::answer::Outcome as Answered;
use lamport_frontend::proto::commands::invoke_response;
use lamport_server::{Database, Password, PostgresServer};
use lamport_testing::{PASSWORD, Postgres};
use support::{Handler, Node, answer, channel, command, done, outcome, reason, send, soon};
use tokio::time::timeout;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic::{Code, Request, Status};

/// A client of `ContextsService`.
#[derive(Clone)]
struct Contexts(ContextsServiceClient<Channel>);

impl Contexts {
    async fn of(node: &Node) -> Self {
        Self(ContextsServiceClient::new(channel(node.address).await))
    }

    async fn create(&mut self, name: &str) -> Result<Outcome, Status> {
        let request = CreateContextRequest { name: name.to_owned() };
        Ok(self.0.create_context(request).await?.into_inner().outcome())
    }

    async fn list(&mut self) -> Result<Vec<String>, Status> {
        let listed = self.0.list_contexts(ListContextsRequest {}).await?.into_inner();
        Ok(listed.contexts.into_iter().map(|context| context.name).collect())
    }

    async fn delete(&mut self, name: &str) -> Result<bool, Status> {
        let request = DeleteContextRequest { name: name.to_owned() };
        Ok(self.0.delete_context(request).await?.into_inner().deleted)
    }
}

async fn start_on(database: &Database) -> Node {
    Node::with(|config| config.database = database.clone()).await
}

fn on(postgres: &Postgres) -> Database {
    Database::Postgres(PostgresServer {
        host: "127.0.0.1".to_owned(),
        port: postgres.port(),
        password: Password::Fixed(PASSWORD.to_owned()),
        ..PostgresServer::default()
    })
}

/// Creates, lists and deletes contexts, and leaves `orders`.
async fn manage_contexts(node: &Node) {
    let mut contexts = Contexts::of(node).await;
    assert_eq!(contexts.list().await.unwrap(), [""; 0], "a new database has no context");
    for (name, expected) in [
        ("orders", Outcome::Created),
        ("orders", Outcome::Exists),
        ("Billing", Outcome::Created),
        ("default", Outcome::Created),
    ] {
        assert_eq!(contexts.create(name).await.unwrap(), expected, "{name}");
    }
    assert_eq!(contexts.list().await.unwrap(), ["Billing", "default", "orders"]);

    for name in ["Billing", "default"] {
        assert!(contexts.delete(name).await.unwrap(), "{name}");
    }
    assert!(!contexts.delete("default").await.unwrap(), "it is deleted already");
    assert_eq!(contexts.create("Billing").await.unwrap(), Outcome::Created);
    assert!(contexts.delete("Billing").await.unwrap());
    assert_eq!(contexts.list().await.unwrap(), ["orders"]);
}

/// Checks that the contexts of [`manage_contexts`] are there after a restart of the server on `database`.
async fn contexts_survive_a_restart(database: &Database) {
    let node = start_on(database).await;
    manage_contexts(&node).await;
    soon(node.stop()).await.unwrap().unwrap();

    let node = start_on(database).await;
    let mut contexts = Contexts::of(&node).await;
    assert_eq!(contexts.list().await.unwrap(), ["orders"]);
}

#[tokio::test]
async fn turso_contexts_in_memory_are_managed() {
    manage_contexts(&Node::start().await).await;
}

#[tokio::test]
async fn turso_contexts_in_a_file_survive_a_restart() {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("contexts-{}", std::process::id()));
    std::fs::create_dir_all(&path).unwrap();
    let file = Some(path.join("lamport.db"));
    contexts_survive_a_restart(&Database::Embedded { path: file }).await;
    std::fs::remove_dir_all(&path).unwrap();
}

#[tokio::test]
async fn postgres_contexts_survive_a_restart() {
    let postgres = Postgres::start().await;
    contexts_survive_a_restart(&on(&postgres)).await;
}

/// A call without the metadata is about `default` in the services for commands and queries.
#[tokio::test]
async fn a_request_without_a_valid_name_changes_nothing() {
    let node = Node::start().await;
    let mut contexts = Contexts::of(&node).await;
    contexts.create("default").await.unwrap();
    let invalid = (Code::InvalidArgument, "REQUEST_INVALID".to_owned());
    for name in ["", "two words", "lamport-system"] {
        assert_eq!(reason(&contexts.create(name).await.unwrap_err()), invalid, "{name}");
        let mut request = Request::new(DeleteContextRequest { name: name.to_owned() });
        let named = MetadataValue::from_static("default");
        request.metadata_mut().insert("lamport-context", named);
        let refused = contexts.0.delete_context(request).await.unwrap_err();
        assert_eq!(reason(&refused), invalid, "{name}");
    }
    assert_eq!(contexts.list().await.unwrap(), ["default"]);
}

/// Takes 30 seconds, because a node waits that long for its database.
#[tokio::test]
async fn postgres_that_stops_fails_only_calls_about_contexts() {
    let postgres = Postgres::start().await;
    let node = start_on(&on(&postgres)).await;
    let mut contexts = Contexts::of(&node).await;
    contexts.create("orders").await.unwrap();
    let client = node.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;

    postgres.stop().await;
    // From here on, a connection is checked before it is used.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let [mut creating, mut listing, mut deleting] = [(); 3].map(|()| contexts.clone());
    let failed = async {
        tokio::join!(
            async { creating.create("invoices").await.unwrap_err() },
            async { listing.list().await.unwrap_err() },
            async { deleting.delete("orders").await.unwrap_err() },
        )
    };
    let served = async {
        let sent = send(&client, command("c-1", "name"));
        let (delivery, _) = handler.received().await;
        handler.say(answer(delivery, Answered::Done(done("")))).await;
        outcome(sent).await.unwrap()
    };
    let (failed, served) = tokio::join!(timeout(Duration::from_secs(40), failed), served);
    assert!(matches!(served, invoke_response::Outcome::Done(_)), "{served:?}");
    let (created, listed, deleted) = failed.expect("the calls fail after 30 seconds");
    for status in [created, listed, deleted] {
        let away = (Code::Unavailable, "DATABASE_AWAY".to_owned());
        assert_eq!(reason(&status), away, "{status:?}");
    }

    postgres.start_again().await;
    // Docker accepts connections before PostgreSQL does, and closes them.
    let back = async {
        loop {
            match contexts.list().await {
                Ok(names) => return names,
                Err(status) => assert_eq!(reason(&status).1, "DATABASE_AWAY", "{status:?}"),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let listed = timeout(Duration::from_secs(30), back).await;
    assert_eq!(listed.expect("the node reconnects"), ["orders"]);

    // A stop doesn't wait for a call that waits for the database.
    postgres.stop().await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let waiting = tokio::spawn(async move { contexts.list().await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(handler);
    let stopped = timeout(Duration::from_secs(3), node.stop()).await;
    stopped.expect("the node stops").unwrap().unwrap();
    waiting.abort();
}

//! Creating, listing and deleting contexts.

mod support;

use std::path::PathBuf;
use std::time::Duration;

use futures_util::stream;
use lamport_frontend::proto::admin::DeleteContextRequest;
use lamport_frontend::proto::admin::create_context_response::Outcome;
use lamport_frontend::proto::commands::answer::Outcome as Answered;
use lamport_frontend::proto::commands::commands_service_client::CommandsServiceClient;
use lamport_frontend::proto::commands::{InvokeRequest, invoke_response, not_run, unknown};
use lamport_frontend::proto::queries::ended::Outcome as QueryEnd;
use lamport_frontend::proto::queries::queries_service_client::QueriesServiceClient;
use lamport_frontend::proto::queries::watch_response::Kind as Seen;
use lamport_frontend::proto::queries::{WatchRequest, not_run as query_not_run, unanswered};
use lamport_server::{Database, Password, PostgresServer};
use lamport_testing::{PASSWORD, Postgres, Relay};
use support::contexts::Contexts;
use support::queries::{Answerer, Asker, Watcher, found, queries, question};
use support::{Client, Handler, Node, answer, channel, command, done, in_context, outcome, reason, send, soon};
use tokio::time::timeout;
use tonic::{Code, Request, Status};

async fn start_on(database: &Database) -> Node {
    Node::without_contexts(|config| config.database = database.clone()).await
}

/// PostgreSQL on `port`, which is the one of a container or of a relay to it.
fn postgres_on(port: u16) -> Database {
    Database::Postgres(PostgresServer {
        host: "127.0.0.1".to_owned(),
        port,
        password: Password::Fixed(PASSWORD.to_owned()),
        ..PostgresServer::default()
    })
}

/// Opens the stream of a handler of commands, which fails.
async fn connecting(client: &Client) -> Status {
    client.clone().handle(stream::pending()).await.unwrap_err()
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
    manage_contexts(&Node::without_contexts(|_| {}).await).await;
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
    contexts_survive_a_restart(&postgres_on(postgres.port())).await;
}

/// The metadata that names the context of other calls has no effect.
#[tokio::test]
async fn a_request_without_a_valid_name_changes_nothing() {
    let node = Node::start().await;
    let mut contexts = Contexts::of(&node).await;
    let invalid = (Code::InvalidArgument, "REQUEST_INVALID".to_owned());
    for name in ["", "two words", "lamport-system"] {
        assert_eq!(reason(&contexts.create(name).await.unwrap_err()), invalid, "{name}");
        let request = Request::new(DeleteContextRequest { name: name.to_owned() });
        let request = in_context("default", request);
        let refused = contexts.0.delete_context(request).await.unwrap_err();
        assert_eq!(reason(&refused), invalid, "{name}");
    }
    assert_eq!(contexts.list().await.unwrap(), ["default"]);
}

/// Takes 30 seconds, because a node waits that long for its database.
#[tokio::test]
async fn postgres_that_stops_fails_only_calls_about_contexts_and_new_handlers() {
    let postgres = Postgres::start().await;
    let node = start_on(&postgres_on(postgres.port())).await;
    let mut contexts = Contexts::of(&node).await;
    contexts.create("default").await.unwrap();
    let client = node.client().await;
    let asking = queries(&node).await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;

    let mut answerer = Answerer::connect(&asking, "one", "find", 2).await;

    postgres.stop().await;
    // From here on, a connection is checked before it is used.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let [mut creating, mut listing, mut deleting] = [(); 3].map(|()| contexts.clone());
    let failed = async {
        tokio::join!(
            async { creating.create("invoices").await.unwrap_err() },
            async { listing.list().await.unwrap_err() },
            async { deleting.delete("default").await.unwrap_err() },
            connecting(&client),
            async { asking.clone().handle(stream::pending()).await.unwrap_err() },
        )
    };
    let served = async {
        let sent = send(&client, command("c-1", "name"));
        let (delivery, _) = handler.received().await;
        handler.say(answer(delivery, Answered::Done(done("")))).await;
        assert!(matches!(outcome(sent).await, Ok(invoke_response::Outcome::Done(_))));

        let asked = Asker::ask(&asking, question("q-1", "find")).await;
        let (delivery, _) = answerer.received().await;
        answerer.done(delivery).await;
        assert!(matches!(asked.outcome().await, QueryEnd::Done(_)));

        let mut watched = Watcher::watch(&asking, question("w-1", "find")).await;
        answerer.watched().await;
        let (delivery, _) = answerer.received().await;
        answerer.done(delivery).await;
        assert_eq!(watched.current().await, []);
    };
    let (failed, ()) = tokio::join!(timeout(Duration::from_secs(40), failed), served);
    let (created, listed, deleted, connected, answering) = failed.expect("the calls fail after 30 seconds");
    for status in [created, listed, deleted, connected, answering] {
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
    assert_eq!(listed.expect("the node reconnects"), ["default"]);

    // A stop doesn't wait for calls that wait for the database.
    postgres.stop().await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let waiting = tokio::spawn(async move { contexts.list().await });
    let connecting = tokio::spawn(async move { connecting(&client).await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop((handler, answerer));
    let stopped = timeout(Duration::from_secs(3), node.stop()).await;
    stopped.expect("the node stops").unwrap().unwrap();
    waiting.abort();
    let stopping = (Code::Unavailable, "NODE_STOPPING".to_owned());
    assert_eq!(reason(&soon(connecting).await.unwrap()), stopping);
}

/// The code and the reason for a handler whose context doesn't exist.
fn missing() -> (Code, String) {
    (Code::NotFound, "CONTEXT_MISSING".to_owned())
}

/// Why a handler of commands can't connect to `context`.
async fn refused(client: &Client, context: &'static str) -> (Code, String) {
    let refused = Handler::try_silent_in(client, context).await;
    reason(&refused.err().expect("the handler connects"))
}

/// Checks that commands, queries and live queries find no handler in `default`.
async fn nobody_handles(node: &Node) {
    let sent = outcome(send(&node.client().await, command("nobody", "name"))).await;
    match sent.unwrap() {
        invoke_response::Outcome::NotRun(not_run) => assert_eq!(not_run.reason(), not_run::Reason::NoHandler),
        other => panic!("{other:?}"),
    }
    let asking = queries(node).await;
    let asked = Asker::ask(&asking, question("nobody", "find")).await.outcome().await;
    let (_, watched) = Watcher::watch(&asking, question("nobody", "find")).await.rest().await;
    for ended in [asked, watched.unwrap()] {
        assert_eq!(support::queries::not_run(ended).0, query_not_run::Reason::NoHandler);
    }
}

#[tokio::test]
async fn a_command_a_query_and_a_handler_have_to_name_their_context() {
    let node = Node::start().await;
    let channel = channel(node.address).await;
    let (mut commands, mut queries) = (
        CommandsServiceClient::new(channel.clone()),
        QueriesServiceClient::new(channel),
    );
    let invoke = InvokeRequest {
        command: Some(command("c-1", "name")),
        timeout_ms: None,
    };
    let ask = question("q-1", "find");
    let watch = WatchRequest {
        query: ask.query.clone(),
        timeout_ms: None,
    };
    let refused = [
        commands.invoke(invoke).await.unwrap_err(),
        commands.handle(stream::pending()).await.unwrap_err(),
        queries.ask(ask).await.unwrap_err(),
        queries.watch(watch).await.unwrap_err(),
        queries.handle(stream::pending()).await.unwrap_err(),
    ];
    for status in refused {
        assert_eq!(reason(&status), (Code::InvalidArgument, "REQUEST_INVALID".to_owned()));
        assert!(status.message().contains("lamport-context"), "{}", status.message());
    }
}

#[tokio::test]
async fn a_handler_needs_its_context_and_a_sender_does_not() {
    let node = Node::without_contexts(|_| {}).await;
    let (client, asking) = (node.client().await, queries(&node).await);
    let mut contexts = Contexts::of(&node).await;
    contexts.create("orders").await.unwrap();

    assert_eq!(refused(&client, "default").await, missing());
    assert_eq!(reason(&Answerer::try_silent(&asking).await.err().unwrap()), missing());
    nobody_handles(&node).await;

    Handler::try_silent_in(&client, "orders").await.unwrap();
    contexts.create("default").await.unwrap();
    Handler::connect(&client, "one", "name", 1).await;
    Answerer::connect(&asking, "one", "find", 1).await;
}

#[tokio::test]
async fn a_deletion_disconnects_the_handlers_of_the_context() {
    let node = Node::start().await;
    let (client, asking) = (node.client().await, queries(&node).await);
    let mut contexts = Contexts::of(&node).await;
    contexts.create("orders").await.unwrap();
    let mut elsewhere = Handler::try_silent_in(&client, "orders").await.unwrap();
    let mut silent = Handler::silent(&client).await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    let mut answerer = Answerer::connect(&asking, "one", "find", 1).await;

    // One of each is delivered, and one waits.
    let delivered = send(&client, command("c-1", "name"));
    assert_eq!(handler.received_id().await, "c-1");
    let waiting = send(&client, command("c-2", "name"));
    let mut watched = Watcher::watch(&asking, question("w-1", "find")).await;
    answerer.watched().await;
    let (number, _) = answerer.received().await;
    answerer.answer(number, &[found("first")]).await;
    assert!(matches!(watched.seen().await, Ok(Seen::Results(_))));
    let asked = Asker::ask(&asking, question("q-1", "find")).await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert!(contexts.delete("default").await.unwrap());
    assert_eq!(handler.failure().await, missing());
    assert_eq!(answerer.failure().await, missing());
    assert_eq!(silent.failure().await, missing());
    match outcome(delivered).await.unwrap() {
        invoke_response::Outcome::Unknown(unknown) => assert_eq!(unknown.reason(), unknown::Reason::HandlerLost),
        other => panic!("{other:?}"),
    }
    match outcome(waiting).await.unwrap() {
        invoke_response::Outcome::NotRun(not_run) => assert_eq!(not_run.reason(), not_run::Reason::NoHandler),
        other => panic!("{other:?}"),
    }
    match watched.rest().await.1.unwrap() {
        QueryEnd::Unanswered(ended) => assert_eq!(ended.reason(), unanswered::Reason::HandlerLost),
        other => panic!("{other:?}"),
    }
    let asked = support::queries::not_run(asked.outcome().await);
    assert_eq!(asked.0, query_not_run::Reason::HandlerLost);
    assert_eq!(refused(&client, "default").await, missing());
    nobody_handles(&node).await;

    // Other contexts keep their handlers, and a new context with the name accepts some.
    elsewhere.open("one").await;
    elsewhere.subscribe(&[("name", 0)]).await;
    contexts.create("default").await.unwrap();
    Handler::connect(&client, "one", "name", 1).await;
}

#[tokio::test]
async fn postgres_a_deletion_disconnects_the_handlers_on_every_node() {
    let postgres = Postgres::start().await;
    let database = postgres_on(postgres.port());
    let (first, second) = (start_on(&database).await, start_on(&database).await);
    let mut contexts = Contexts::of(&first).await;
    contexts.create("default").await.unwrap();
    let mut here = Handler::connect(&first.client().await, "one", "name", 1).await;
    let client = second.client().await;
    // A node looks for deleted contexts once after its start. After this deletion, it only learns from notifications.
    contexts.create("orders").await.unwrap();
    let mut earlier = Handler::try_silent_in(&client, "orders").await.unwrap();
    assert!(contexts.delete("orders").await.unwrap());
    assert_eq!(earlier.failure().await, missing());
    let mut there = Handler::connect(&client, "two", "name", 1).await;
    let mut answerer = Answerer::connect(&queries(&second).await, "two", "find", 1).await;

    assert!(contexts.delete("default").await.unwrap());
    assert_eq!(here.failure().await, missing());
    assert_eq!(there.failure().await, missing());
    assert_eq!(answerer.failure().await, missing());
    assert_eq!(refused(&client, "default").await, missing());
}

#[tokio::test]
async fn postgres_a_node_without_its_database_disconnects_the_handlers_once_it_is_back() {
    let postgres = Postgres::start().await;
    let first = start_on(&postgres_on(postgres.port())).await;
    let mut relay = Relay::start(postgres.port()).await;
    let second = start_on(&postgres_on(relay.port())).await;
    let mut contexts = Contexts::of(&first).await;
    for name in ["default", "orders"] {
        contexts.create(name).await.unwrap();
    }
    let client = second.client().await;
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    let mut kept = Handler::try_silent_in(&client, "orders").await.unwrap();

    relay.refuse().await;
    relay.close();
    assert!(contexts.delete("default").await.unwrap());
    // Longer than a notification takes, and than the time between two attempts to subscribe.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let sent = send(&client, command("c-1", "name"));
    let (delivery, _) = handler.received().await;
    handler.say(answer(delivery, Answered::Done(done("")))).await;
    assert!(matches!(outcome(sent).await, Ok(invoke_response::Outcome::Done(_))));

    relay.admit().await;
    assert_eq!(handler.failure().await, missing());
    kept.open("one").await;
    kept.subscribe(&[("name", 0)]).await;
}

//! The removal of what deleted contexts stored, and of old append receipts.

use std::time::Duration;

use lamport_eventstore::EventStore;
use lamport_persistence::{Append, Database, NewEvent, Password, PostgresServer, Schema, Store, StoreSettings, Tag};
use lamport_testing::{PASSWORD, Postgres};
use sqlx::postgres::PgConnectOptions;
use sqlx::{Connection as _, Executor as _, PgConnection};
use tokio::time::{sleep, timeout};

/// Waits until `count` returns `expected`.
async fn becomes(database: &mut PgConnection, count: &str, expected: i64) {
    let mut last = None;
    let reached = timeout(Duration::from_secs(5), async {
        while last != Some(expected) {
            sleep(Duration::from_millis(20)).await;
            last = Some(sqlx::query_scalar(count).fetch_one(&mut *database).await.unwrap());
        }
    });
    let reached = reached.await.is_ok();
    assert!(reached, "{count}: {last:?} and not {expected}");
}

#[tokio::test]
async fn postgres_a_node_removes_what_deleted_contexts_stored_and_old_receipts() {
    let postgres = Postgres::start().await;
    let server = PostgresServer {
        host: "127.0.0.1".to_owned(),
        port: postgres.port(),
        password: Password::Fixed(PASSWORD.to_owned()),
        ..PostgresServer::default()
    };
    Schema::update(&server).await.unwrap();
    let store = Store::open(&Database::Postgres(server), StoreSettings::default())
        .await
        .unwrap();
    let options = PgConnectOptions::new_without_pgpass()
        .host("127.0.0.1")
        .port(postgres.port())
        .username("lamport")
        .password(PASSWORD)
        .database("lamport");
    let mut database = PgConnection::connect_with(&options).await.unwrap();

    let event = NewEvent {
        timestamp: 0,
        name: "a".to_owned(),
        tags: vec![Tag {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        }],
        body: Vec::new(),
    };
    for context in ["before", "after", "kept"] {
        store.create_context(context).await.unwrap();
        for write_id in ["old", "new"] {
            let append = Append {
                write_id: Some(write_id.to_owned()),
                events: vec![event.clone()],
                ..Append::default()
            };
            store.append(context, append).await.unwrap();
        }
    }
    database
        .execute("UPDATE append_receipts SET written_at = now() - interval '11 minutes' WHERE write_id = 'old'")
        .await
        .unwrap();
    // Left by a node that stopped.
    store.delete_context("before").await.unwrap();

    let events = EventStore::new(store);
    let removed = async {
        becomes(&mut database, "SELECT count(*) FROM contexts", 2).await;
        becomes(&mut database, "SELECT count(*) FROM append_receipts", 3).await;
        // Sooner than at the next interval.
        events.delete_context("after").await.unwrap();
        becomes(&mut database, "SELECT count(*) FROM contexts", 1).await;
        becomes(&mut database, "SELECT count(*) FROM events", 2).await;
        becomes(&mut database, "SELECT count(*) FROM event_tags", 2).await;
    };
    tokio::select! {
        () = events.follow(1) => panic!("it never returns"),
        () = removed => {}
    }
}

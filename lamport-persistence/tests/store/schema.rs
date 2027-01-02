//! Who creates, updates and checks the schema in PostgreSQL.

use std::time::Duration;

use lamport_persistence::{Error, NewSubscription, Reclaimed, Result, Schema, Snapshot, StoreSettings};
use sqlx::{Executor as _, PgConnection};
use tokio::time::{sleep, timeout};

use crate::subject::{Subject, append, event, page, tag};

/// The migrations that the database has.
async fn versions(database: &mut PgConnection) -> Vec<i64> {
    sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
        .fetch_all(database)
        .await
        .unwrap()
}

/// The message of a refused schema.
fn refusal<T: std::fmt::Debug>(result: Result<T>) -> String {
    let refused = result.unwrap_err();
    assert!(matches!(refused, Error::Schema(_)), "{refused:?}");
    refused.to_string()
}

#[tokio::test]
async fn postgres_a_store_opens_on_its_schema_or_a_newer_one_and_changes_neither() {
    let subject = Subject::without_schema().await;
    let (server, mut database) = (subject.postgres_server(), subject.connection().await);
    let open = || subject.try_open(StoreSettings::default());

    let missing = refusal(open().await);
    assert!(
        missing.contains("no schema") && missing.contains("`lamport schema update`"),
        "{missing}"
    );
    assert_eq!(Schema::read(server).await.unwrap().version(), None);
    let tables: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_tables WHERE schemaname = 'public'")
        .fetch_one(&mut database)
        .await
        .unwrap();
    assert_eq!(tables, 0);

    // As if there had been a version before the first one.
    let older = "CREATE TABLE _sqlx_migrations (version bigint PRIMARY KEY, description text NOT NULL, \
                 installed_on timestamptz NOT NULL DEFAULT now(), success boolean NOT NULL, checksum bytea NOT NULL, \
                 execution_time bigint NOT NULL); \
                 INSERT INTO _sqlx_migrations VALUES (0, '', now(), true, '', 0)";
    database.execute(older).await.unwrap();
    let older = refusal(open().await);
    assert!(
        older.contains("has version 0") && older.contains("`lamport schema update`"),
        "{older}"
    );

    let updated = Schema::update(server).await.unwrap();
    updated.check().unwrap();
    assert_eq!(updated.version(), Some(Schema::required()));
    drop(open().await.unwrap());

    let newer = Schema::required() + 1;
    let insert = format!("INSERT INTO _sqlx_migrations VALUES ({newer}, '', now(), true, '', 0)");
    database.execute(insert.as_str()).await.unwrap();
    let before = versions(&mut database).await;
    assert_eq!(Schema::update(server).await.unwrap().version(), Some(newer));
    drop(open().await.unwrap());
    assert_eq!(versions(&mut database).await, before);

    let change = "UPDATE _sqlx_migrations SET checksum = 'changed' WHERE version = 1";
    database.execute(change).await.unwrap();
    for refused in [refusal(open().await), refusal(Schema::update(server).await)] {
        assert!(refused.contains("requires an empty database"), "{refused}");
    }
}

#[tokio::test]
async fn postgres_updates_at_once_or_beside_a_server_all_succeed() {
    let subject = Subject::without_schema().await;
    let server = subject.postgres_server();
    let (one, two, three) = tokio::join!(Schema::update(server), Schema::update(server), Schema::update(server));
    for updated in [one, two, three] {
        updated.unwrap().check().unwrap();
    }
    let store = subject.store().await;
    Schema::update(server).await.unwrap().check().unwrap();
    assert_eq!(versions(&mut subject.connection().await).await, [1]);
    assert_eq!(store.contexts().await.unwrap(), ["c"]);
}

/// Another update can take longer than an operator allows for a statement.
#[tokio::test]
async fn postgres_an_update_waits_longer_than_statements_are_allowed_to_take() {
    let subject = Subject::postgres().await;
    let mut database = subject.connection().await;
    let limits = "ALTER ROLE lamport SET statement_timeout = '500ms'; \
                  ALTER ROLE lamport SET transaction_timeout = '500ms'";
    database.execute(limits).await.unwrap();
    let busy = "BEGIN; LOCK TABLE _sqlx_migrations IN ACCESS EXCLUSIVE MODE";
    database.execute(busy).await.unwrap();
    let released = async {
        sleep(Duration::from_millis(1_500)).await;
        database.execute("ROLLBACK").await.unwrap();
    };
    let (updated, ()) = tokio::join!(Schema::update(subject.postgres_server()), released);
    updated.unwrap().check().unwrap();
}

/// The grants are those in `docs/admin/postgresql.md`.
#[tokio::test]
async fn postgres_a_server_needs_no_right_to_change_the_schema() {
    let subject = Subject::without_schema().await;
    let (owner, mut database) = (subject.postgres_server().clone(), subject.connection().await);
    database
        .execute("CREATE ROLE server LOGIN PASSWORD 'p@ss/word'")
        .await
        .unwrap();
    let subject = subject.signed_in_as("server");
    let server = subject.postgres_server();

    Schema::update(&owner).await.unwrap();
    let refused = refusal(subject.try_open(StoreSettings::default()).await);
    assert!(
        refused.contains("_sqlx_migrations") && refused.contains("needs SELECT"),
        "{refused}"
    );

    // As an operator leaves it who revokes the rights that every user has.
    let again = "DROP SCHEMA public CASCADE; CREATE SCHEMA public; \
                 ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO server";
    database.execute(again).await.unwrap();
    Schema::update(&owner).await.unwrap();
    let refused = refusal(subject.try_open(StoreSettings::default()).await);
    assert!(refused.contains("no schema that the user can access"), "{refused}");

    database
        .execute("GRANT USAGE ON SCHEMA public TO server")
        .await
        .unwrap();
    let store = subject.store().await;
    append(&store, vec![event("a", &[tag("k", "v")]); 2]).await;
    assert_eq!(store.read("c", page(&[])).await.unwrap().events.len(), 2);
    let snapshot = Snapshot {
        position: 1,
        version: "1".to_owned(),
        body: Vec::new(),
    };
    assert!(store.store_snapshot("c", b"k", snapshot).await.unwrap());
    store.delete_snapshot("c", b"k").await.unwrap();
    let new = NewSubscription {
        name: "s",
        selection: b"one",
        segments: 2,
        position: 0,
    };
    assert!(store.create_subscription("c", new).await.unwrap().0);
    assert!(store.reset_subscription("c", "s", 1).await.unwrap());
    assert!(store.delete_subscription("c", "s").await.unwrap());
    store.remove_receipts(Duration::ZERO).await.unwrap();
    assert!(store.delete_context("c").await.unwrap());
    let reclaimed = async { while store.reclaim(100).await.unwrap() != Reclaimed::Nothing {} };
    timeout(Duration::from_secs(10), reclaimed).await.expect("it ends");

    let refused = refusal(Schema::update(server).await);
    assert!(refused.contains("permission denied for schema public"), "{refused}");
}

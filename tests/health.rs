//! A node's health, as `GET /health` and the gRPC health service report it, against
//! PostgreSQL.

use std::time::Duration;

use lamport_persistence::{Database, Store};
use lamport_tests::{Fixture, Proxy};
use serde_json::Value;
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;

/// Returns the status and the body of a server's `GET /health`.
async fn health(fixture: &Fixture, server: usize) -> (u16, Value) {
    let answer = reqwest::get(format!("{}/health", fixture.http(server)))
        .await
        .expect("the health endpoint answers");
    let status = answer.status().as_u16();
    (status, answer.json().await.expect("the health is JSON"))
}

/// Returns the check named `name` of a health report.
fn check<'a>(report: &'a Value, name: &str) -> &'a Value {
    report["checks"]
        .as_array()
        .expect("the report lists its checks")
        .iter()
        .find(|check| check["name"] == name)
        .unwrap_or_else(|| panic!("the report has a check named {name}: {report}"))
}

/// Returns the names of a health report's checks, in order.
fn names(report: &Value) -> Vec<&str> {
    report["checks"]
        .as_array()
        .expect("the report lists its checks")
        .iter()
        .map(|check| check["name"].as_str().expect("a check has a name"))
        .collect()
}

/// Waits until a server's `GET /health` answers with `status`, and returns its report.
async fn health_until(fixture: &Fixture, server: usize, status: u16) -> Value {
    for _ in 0..300 {
        let (answered, report) = health(fixture, server).await;
        if answered == status {
            return report;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the health endpoint never answered {status}");
}

/// Waits until the gRPC health service reports the whole node as `wanted`.
async fn grpc_health_until(fixture: &Fixture, server: usize, wanted: ServingStatus) {
    let mut client = HealthClient::new(fixture.channel_to(server, "default").await);
    let mut reported = None;
    for _ in 0..300 {
        let answer = client
            .check(HealthCheckRequest { service: String::new() })
            .await
            .expect("the gRPC health service answers")
            .into_inner();
        reported = Some(answer.status());
        if reported == Some(wanted) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the gRPC health service reported {reported:?}, not {wanted:?}");
}

#[tokio::test]
async fn a_serving_node_reports_every_check_it_depends_on() {
    let fixture = Fixture::start().await;

    let (status, report) = health(&fixture, 0).await;
    assert_eq!(status, 200, "{report}");
    assert_eq!(report["status"], "SERVING");
    assert_eq!(report["node"], fixture.node(0));
    assert_eq!(report["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(
        names(&report),
        ["node", "database", "changes", "registration", "leader_session"],
        "without a replica there is nothing to check of one"
    );
    for enforced in ["node", "database", "changes", "registration"] {
        let check = check(&report, enforced);
        assert_eq!(check["status"], "SERVING", "{check}");
        assert_eq!(check["enforced"], true, "{check}");
    }
    assert_eq!(
        check(&report, "leader_session")["enforced"],
        false,
        "a node without a leader session still serves"
    );

    grpc_health_until(&fixture, 0, ServingStatus::Serving).await;
}

#[tokio::test]
async fn a_node_checks_its_replica_too() {
    let mut fixture = Fixture::without_servers("replicated", lamport_server::Access::open()).await;
    fixture.add_replica().await;
    fixture.add_server().await;

    let (status, report) = health(&fixture, 0).await;
    assert_eq!(status, 200, "{report}");
    assert_eq!(
        names(&report),
        [
            "node",
            "database",
            "replica",
            "changes",
            "registration",
            "leader_session"
        ]
    );
    assert_eq!(check(&report, "replica")["status"], "SERVING");
}

/// A replica that was just made answers before it has the tables that reads of it need.
#[tokio::test]
async fn a_replica_without_the_schema_does_not_count_as_there() {
    let fixture = Fixture::without_servers("node", lamport_server::Access::open()).await;
    assert_eq!(fixture.in_database("CREATE DATABASE replica").await, "CREATE DATABASE");
    let (server, _) = fixture.database_url().rsplit_once('/').unwrap();
    let replica = format!("{server}/replica");
    let store = Store::open(&Database::Postgres {
        url: fixture.database_url().to_owned(),
        replica_url: Some(replica.clone()),
        session_url: None,
        connections: None,
        event_cache: None,
    })
    .await
    .unwrap();
    store.ping_replica().await.expect("there is a replica").unwrap_err();

    // Creates the schema there, as following the database does.
    Store::connect(&replica).await.unwrap();
    store.ping_replica().await.expect("there is a replica").unwrap();
}

#[tokio::test]
async fn a_node_cut_off_from_its_database_does_not_serve() {
    let fixture = Fixture::start().await;
    fixture.isolate_database().await;

    let report = health_until(&fixture, 0, 503).await;
    assert_eq!(report["status"], "NOT_SERVING");
    assert_eq!(check(&report, "database")["status"], "NOT_SERVING", "{report}");
    assert_eq!(
        check(&report, "node")["status"],
        "SERVING",
        "the node itself is still running"
    );

    grpc_health_until(&fixture, 0, ServingStatus::NotServing).await;
}

#[tokio::test]
async fn the_actuator_endpoints_that_clients_wait_on_report_health_and_the_version() {
    let fixture = Fixture::start().await;

    let answer = reqwest::get(format!("{}/actuator/health", fixture.http(0)))
        .await
        .expect("the actuator health endpoint answers");
    assert_eq!(answer.status().as_u16(), 200);
    let report: Value = answer.json().await.expect("the actuator health is JSON");
    assert_eq!(report["status"], "UP", "{report}");

    let answer = reqwest::get(format!("{}/actuator/info", fixture.http(0)))
        .await
        .expect("the actuator info endpoint answers");
    assert_eq!(answer.status().as_u16(), 200);
    let info: Value = answer.json().await.expect("the actuator info is JSON");
    assert_eq!(info["app"]["version"], env!("CARGO_PKG_VERSION"), "{info}");
}

/// A check of a database that does not answer takes two seconds. A node that is asked to stop
/// has only a few, and does not wait for one it no longer needs.
#[tokio::test]
async fn a_node_stops_without_waiting_for_the_answer_of_its_database() {
    let mut fixture = Fixture::without_servers("impatient", lamport_server::Access::open()).await;
    let (credentials, address) = fixture.database_url().rsplit_once('@').unwrap();
    let (host, name) = address.split_once('/').unwrap();
    let relay = Proxy::start(&format!("http://{host}")).await;
    let relayed = format!("{credentials}@127.0.0.1:{}/{name}", relay.port());
    fixture.reach_database_at(relayed);
    fixture.add_server().await;

    relay.stall();
    // One check a second: the first of those without an answer is under way, and has 800 ms left
    // at least.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    let asked = tokio::time::Instant::now();
    fixture.stop(0).await;

    // The second that its clients and its background work get.
    assert!(asked.elapsed() < Duration::from_millis(1_500), "{:?}", asked.elapsed());
}

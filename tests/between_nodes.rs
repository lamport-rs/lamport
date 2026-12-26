//! What a node makes of another node that it cannot reach, or that does not answer: what its
//! client is told, what the log says, and that nothing goes there in plain text that must not.
//!
//! These tests run on one thread each, so that a test finds the log of its own servers.

use std::time::Duration;

use lamport_tests as common;

use common::log::{Line, Log};
use common::pki::Pki;
use common::{EVENTUALLY, Fixture, Proxy, domain_event, event};
use lamport_frontend::proto::compat::{ERROR_CODE_METADATA_KEY, NO_LEADER_CODE, OTHER_ERROR_CODE};
use lamport_frontend::proto::grpc::event::event_store_client::EventStoreClient;
use lamport_persistence::{LeaderSession, Store};
use lamport_server::{Access, LeaderSettings, Tls};
use tokio::net::TcpListener;
use tonic::transport::ClientTlsConfig;
use tonic::{Code, Status};

/// How long a write waits here for a leader that takes it.
const LEADER_WAIT: Duration = Duration::from_millis(500);

/// The line that says that a node cannot be reached, or does not answer.
const SILENT: &str = "nodes.silent";

/// The line that says that it answers again.
const BACK: &str = "nodes.back";

/// The line that says that the address of a node leads to another one.
const ASTRAY: &str = "nodes.astray";

fn settings() -> LeaderSettings {
    LeaderSettings {
        leader_wait: LEADER_WAIT,
        ..Fixture::leader_settings()
    }
}

async fn store(fixture: &Fixture) -> Store {
    Store::connect(fixture.database_url())
        .await
        .expect("the database is reachable")
}

/// Has a node named `elsewhere`, which is none of the fixture's servers, lead `orders` at
/// `endpoint` for as long as what this returns lives.
async fn led_at(fixture: &Fixture, endpoint: &str) -> LeaderSession {
    let store = store(fixture).await;
    assert!(store.create_context("orders").await.unwrap());
    let mut session = store
        .leader_session("elsewhere", Duration::from_secs(60))
        .await
        .unwrap();
    session.try_lead("orders", endpoint).await.unwrap().unwrap();
    session
}

async fn until_led_by(fixture: &Fixture, server: usize) {
    let (store, node) = (store(fixture).await, fixture.node(server));
    let asked = tokio::time::Instant::now();
    while store
        .context_leader("orders")
        .await
        .unwrap()
        .and_then(|leader| leader.node)
        != Some(node.clone())
    {
        assert!(asked.elapsed() < EVENTUALLY, "{node} leads in time");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn append(fixture: &Fixture, server: usize) -> Result<(), Status> {
    let mut client = EventStoreClient::new(fixture.channel_to(server, "orders").await);
    client
        .append_event(tokio_stream::iter(vec![event("payload", 1)]))
        .await
        .map(drop)
}

/// Checks that `refusal` says that `leader` cannot be reached, as a context without a leader.
fn assert_unreached(refusal: &Status, leader: &str) {
    assert_eq!(refusal.code(), Code::NotFound, "{refusal:?}");
    assert_eq!(refusal.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(), NO_LEADER_CODE);
    let message = format!("{leader}, which leads the context orders, cannot be reached");
    assert_eq!(refusal.message(), message);
}

/// Returns the one line there is for the event `name`.
fn only(log: &Log, name: &str) -> Line {
    let lines = log.named(name);
    assert_eq!(lines.len(), 1, "{name}: {lines:?}");
    lines[0].clone()
}

#[tokio::test]
async fn a_leader_that_cannot_be_reached_is_logged_once_with_its_address_and_the_cause() {
    let log = Log::collect();
    let mut fixture = Fixture::without_servers("unreached", Access::open()).await;
    let _leading = led_at(&fixture, "http://127.0.0.1:1").await;
    fixture.add_server_with(settings(), None).await;

    for _ in 0..2 {
        assert_unreached(&append(&fixture, 0).await.unwrap_err(), "elsewhere");
    }

    // Each of them asked several times.
    let line = only(&log, SILENT);
    assert_eq!(line.field("endpoint"), "http://127.0.0.1:1");
    assert!(line.field("cause").contains("Connection refused"), "{line:?}");
    let scrape = reqwest::get(fixture.metrics(0)).await.unwrap().text().await.unwrap();
    let counted = scrape
        .lines()
        .find(|line| line.starts_with("lamport_writes_unreached_total{node=\"unreached-0\""))
        .unwrap_or_default();
    assert!(
        counted.contains("context=\"orders\"") && counted.ends_with(" 2"),
        "one for each append: {counted}"
    );
}

#[tokio::test]
async fn a_node_that_is_cut_off_is_logged_once_and_once_more_when_it_is_back() {
    let log = Log::collect();
    let mut relay = Proxy::unbound().await;
    let mut fixture = Fixture::without_servers("cutoff", Access::open()).await;
    let first = fixture.add_server_with(settings(), Some(relay.port())).await;
    relay.forward_to(&fixture.grpc(first));
    fixture.context("orders").await;
    until_led_by(&fixture, first).await;
    let second = fixture.add_server_with(settings(), None).await;
    append(&fixture, second).await.unwrap();
    assert!(log.named(SILENT).is_empty() && log.named(BACK).is_empty());

    for times in 1..=2 {
        relay.refuse().await;
        relay.disable();
        for _ in 0..2 {
            assert_unreached(&append(&fixture, second).await.unwrap_err(), "cutoff-0");
        }
        assert_eq!(log.named(SILENT).len(), times);
        assert_eq!(log.named(BACK).len(), times - 1);

        relay.enable();
        relay.admit();
        // A refusal is an answer: the node is back.
        let mut client = EventStoreClient::new(fixture.channel_to(second, "orders").await);
        let unmet = domain_event("payload", "order", 40);
        let refused = client.append_event(tokio_stream::iter(vec![unmet])).await.unwrap_err();
        assert_eq!(
            refused.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(),
            OTHER_ERROR_CODE
        );
        assert_eq!(log.named(BACK).len(), times);
        for _ in 0..2 {
            append(&fixture, second).await.unwrap();
        }
        assert_eq!(log.named(SILENT).len(), times);
        let back = log.named(BACK);
        assert_eq!(back.len(), times);
        assert!(back[0].field("endpoint").ends_with(&format!(":{}", relay.port())));
    }
}

/// The default address of a node is `localhost`, where every other node finds itself.
#[tokio::test]
async fn a_leader_whose_address_leads_back_to_the_node_is_logged_with_the_setting_to_change() {
    let log = Log::collect();
    let relay = Proxy::unbound().await;
    let mut fixture = Fixture::without_servers("astray", Access::open()).await;
    let first = fixture.add_server_with(settings(), Some(relay.port())).await;
    fixture.context("orders").await;
    until_led_by(&fixture, first).await;
    let second = fixture.add_server_with(settings(), None).await;
    relay.forward_to(&fixture.grpc(second));

    for _ in 0..2 {
        assert_unreached(&append(&fixture, second).await.unwrap_err(), "astray-0");
    }

    // The address is asked anew each time, so the leader is found once it is right.
    relay.forward_to(&fixture.grpc(first));
    append(&fixture, second).await.unwrap();

    let line = only(&log, ASTRAY);
    assert!(
        line.field("endpoint").ends_with(&format!(":{}", relay.port())),
        "{line:?}"
    );
    assert_eq!((line.field("leader"), line.field("answered")), ("astray-0", "astray-1"));
    assert!(line.field("message").contains("LAMPORT_INTERNAL_HOST_NAME"), "{line:?}");
    assert!(log.named(SILENT).is_empty());
}

#[tokio::test]
async fn a_node_that_speaks_tls_sends_nothing_to_one_that_does_not() {
    let log = Log::collect();
    let pki = Pki::new();
    let plain = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", plain.local_addr().unwrap());
    let mut fixture = Fixture::without_servers("plain", Access::open()).await;
    fixture.speak_tls(pki.server(false), pki.grpc_client(false), pki.http_client());
    let _leading = led_at(&fixture, &endpoint).await;
    fixture.add_server_with(settings(), None).await;

    assert_unreached(&append(&fixture, 0).await.unwrap_err(), "elsewhere");

    let reached = tokio::time::timeout(Duration::from_millis(100), plain.accept()).await;
    assert!(reached.is_err(), "nobody connected: {reached:?}");
    let line = only(&log, SILENT);
    assert_eq!(line.field("endpoint"), endpoint);
    assert!(line.field("cause").contains("speaks no TLS"), "{line:?}");
}

#[tokio::test]
async fn a_node_that_speaks_no_tls_says_so_of_one_that_does() {
    let log = Log::collect();
    let mut fixture = Fixture::without_servers("untls", Access::open()).await;
    let _leading = led_at(&fixture, "https://127.0.0.1:1").await;
    fixture.add_server_with(settings(), None).await;

    assert_unreached(&append(&fixture, 0).await.unwrap_err(), "elsewhere");

    let line = only(&log, SILENT);
    assert!(line.field("cause").contains("speaks TLS"), "{line:?}");
}

#[tokio::test]
async fn a_leader_whose_certificate_is_not_trusted_is_logged_with_that() {
    let log = Log::collect();
    let (theirs, ours) = (Pki::new(), Pki::new());
    let mut fixture = Fixture::without_servers("untrusted", Access::open()).await;
    assert!(store(&fixture).await.create_context("orders").await.unwrap());
    let speak = |fixture: &mut Fixture, pki: &Pki| {
        let (tls, client): (Tls, ClientTlsConfig) = (pki.server(false), pki.grpc_client(false));
        fixture.speak_tls(tls, client, pki.http_client());
    };
    speak(&mut fixture, &theirs);
    let first = fixture.add_server_with(settings(), None).await;
    until_led_by(&fixture, first).await;
    speak(&mut fixture, &ours);
    let second = fixture.add_server_with(settings(), None).await;

    assert_unreached(&append(&fixture, second).await.unwrap_err(), "untrusted-0");

    let line = only(&log, SILENT);
    assert!(line.field("cause").contains("certificate"), "{line:?}");
}

/// A node takes a connection and says nothing, as one that froze or sits behind a firewall. Its
/// callers may all have left by the time that is known.
#[tokio::test]
async fn a_silent_node_is_logged_although_every_caller_left_before() {
    let log = Log::collect();
    let pki = Pki::new();
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("https://{}", silent.local_addr().unwrap());
    let mut fixture = Fixture::without_servers("impatient", Access::open()).await;
    fixture.speak_tls(pki.server(false), pki.grpc_client(false), pki.http_client());
    let _leading = led_at(&fixture, &endpoint).await;
    fixture
        .add_server_with(
            LeaderSettings {
                leader_wait: Duration::from_secs(8),
                ..settings()
            },
            None,
        )
        .await;

    // One more than the handshake may take.
    let began = tokio::time::Instant::now();
    while log.named(SILENT).is_empty() {
        assert!(began.elapsed() < Duration::from_secs(9), "the silence is logged");
        let left = tokio::time::timeout(Duration::from_millis(500), append(&fixture, 0)).await;
        assert!(left.is_err(), "nobody answers: {left:?}");
    }
    assert_eq!(only(&log, SILENT).field("endpoint"), endpoint);
}

/// Two servers: the second reaches the first, which leads `orders`, through a relay. Its next
/// append is made by the leader, and the answer is lost: `afterwards` runs then, before the
/// call breaks. Returns what the second server answers.
async fn append_whose_answer_is_lost(
    prefix: &str,
    wait: Duration,
    afterwards: impl AsyncFnOnce(&Fixture, &mut Proxy),
) -> Status {
    let mut relay = Proxy::unbound().await;
    let mut fixture = Fixture::without_servers(prefix, Access::open()).await;
    let first = fixture.add_server_with(settings(), Some(relay.port())).await;
    relay.forward_to(&fixture.grpc(first));
    fixture.context("orders").await;
    until_led_by(&fixture, first).await;
    let waiting = LeaderSettings {
        leader_wait: wait,
        ..settings()
    };
    let second = fixture.add_server_with(waiting, None).await;
    append(&fixture, second).await.unwrap();

    relay.mute();
    let (answer, ()) = tokio::join!(append(&fixture, second), async {
        let store = store(&fixture).await;
        let asked = tokio::time::Instant::now();
        while store.next_position("orders").await.unwrap() < 2 {
            assert!(asked.elapsed() < EVENTUALLY, "the leader makes the append");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        afterwards(&fixture, &mut relay).await;
    });
    answer.expect_err("the answer is lost")
}

fn assert_may_be_stored(broken: &Status) {
    assert_eq!(broken.code(), Code::Unavailable, "{broken:?}");
    assert_eq!(
        broken.metadata().get(ERROR_CODE_METADATA_KEY).unwrap(),
        OTHER_ERROR_CODE
    );
    assert_eq!(
        broken.message(),
        "the leader of the context orders did not answer: the write may be stored"
    );
}

/// The leader may have made the append, so its client must not take the answer for a refusal:
/// those are `CANCELLED`, or carry the code for a context without a leader.
#[tokio::test]
async fn an_append_whose_call_broke_is_answered_as_one_that_may_be_stored() {
    let broken = append_whose_answer_is_lost("broke", LEADER_WAIT, async |_, relay| {
        relay.refuse().await;
        relay.disable();
    })
    .await;
    assert_may_be_stored(&broken);
}

/// The caller's token may expire before the append is sent again. That refusal is about the
/// second call only: it is made before anybody looks whether the append is stored.
#[tokio::test]
async fn a_token_refused_the_second_time_does_not_hide_that_the_append_may_be_stored() {
    let guarded = Fixture::start_as("guarded", Access::restricted("app-token", "admin-token")).await;
    let broken = append_whose_answer_is_lost("expired", EVENTUALLY, async |_, relay| {
        // What answers from now on wants a token.
        relay.forward_to(&guarded.grpc(0));
        relay.disable();
        tokio::time::sleep(Duration::from_millis(50)).await;
        relay.enable();
    })
    .await;
    assert_may_be_stored(&broken);
}

/// The database may fail with the leader, and then nothing says who is next.
#[tokio::test]
async fn a_database_that_fails_as_well_does_not_hide_that_the_append_may_be_stored() {
    let broken = append_whose_answer_is_lost("both", EVENTUALLY, async |fixture, relay| {
        let sql = "ALTER TABLE replication_groups RENAME TO gone";
        assert_eq!(fixture.in_database(sql).await, "ALTER TABLE");
        relay.refuse().await;
        relay.disable();
    })
    .await;
    assert_may_be_stored(&broken);
}

//! TLS on the gRPC port.

mod support;

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use lamport_frontend::proto::commands::answer::Outcome as Answered;
use lamport_frontend::proto::commands::invoke_response::Outcome;
use lamport_testing::{Authority, Identity};
use support::contexts::Contexts;
use support::tls::{Files, endpoint, reached, reaches};
use support::{Client, Handler, Node, answer, ask, command, done, in_default, outcome, send, soon};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;
use tokio_rustls::rustls::crypto::ring;
use tokio_rustls::rustls::pki_types::pem::PemObject as _;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio_rustls::rustls::{ClientConfig, HandshakeKind, RootCertStore};
use tonic::transport::Endpoint;

/// The first bytes of HTTP/2, with empty settings.
const START: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0";

async fn node(files: &Files, change: impl FnOnce(&mut lamport_server::Config)) -> Node {
    let settings = files.settings.clone();
    Node::without_contexts(|config| {
        config.tls = Some(settings);
        change(config);
    })
    .await
}

/// Connects without gRPC.
struct Raw(TlsConnector);

impl Raw {
    fn new(authority: &Authority, identity: Option<&Identity>) -> Self {
        let mut roots = RootCertStore::empty();
        let authority = CertificateDer::from_pem_slice(authority.pem().as_bytes()).unwrap();
        roots.add(authority).unwrap();
        #[expect(deprecated, reason = "the cryptography of the server")]
        let provider = Arc::new(ring::default_provider());
        let config = ClientConfig::builder_with_provider(provider).with_safe_default_protocol_versions();
        let config = config.unwrap().with_root_certificates(roots);
        let mut config = if let Some(identity) = identity {
            let certificate = CertificateDer::from_pem_slice(identity.certificate.as_bytes()).unwrap();
            let key = PrivateKeyDer::from_pem_slice(identity.key.as_bytes()).unwrap();
            config.with_client_auth_cert(vec![certificate], key).unwrap()
        } else {
            config.with_no_client_auth()
        };
        config.alpn_protocols = vec![b"h2".to_vec()];
        Self(TlsConnector::from(Arc::new(config)))
    }

    async fn connect(&self, node: &Node) -> TlsStream<TcpStream> {
        let connection = TcpStream::connect(node.address).await.unwrap();
        let name = ServerName::try_from("localhost").unwrap();
        soon(self.0.connect(name, connection)).await.unwrap()
    }
}

#[tokio::test]
async fn only_clients_with_what_the_server_requires_can_connect() {
    let (authority, clients) = (Authority::new(), Authority::new());
    let valid = clients.issue("client");
    let expired = clients.issue_until("client", 2020);
    let stranger = Authority::new().issue("client");
    for (files, accepted) in [
        // Without TLS, without a certificate, with one of the authority, with an expired one, with another one.
        (Files::new(&authority), [false, true, true, true, true]),
        (
            Files::new(&authority).requiring(&clients),
            [false, false, true, false, false],
        ),
    ] {
        let node = node(&files, |_| {}).await;
        let plain = Endpoint::from_shared(format!("http://{}", node.address)).unwrap();
        assert_eq!(reaches(&plain).await, accepted[0], "without TLS");
        for (identity, accepted) in [None, Some(&valid), Some(&expired), Some(&stranger)]
            .into_iter()
            .zip(&accepted[1..])
        {
            let endpoint = endpoint(node.address, &authority, identity);
            assert_eq!(reaches(&endpoint).await, *accepted, "{identity:?}");
        }
    }
}

/// Otherwise a client could return with a certificate that has expired since.
#[tokio::test]
async fn a_client_with_a_certificate_cannot_resume_its_session() {
    let authority = Authority::new();
    let identity = authority.issue("client");
    for (files, second) in [
        (Files::new(&authority), HandshakeKind::Resumed),
        (Files::new(&authority).requiring(&authority), HandshakeKind::Full),
    ] {
        let node = node(&files, |_| {}).await;
        let client = Raw::new(&authority, Some(&identity));
        for expected in [HandshakeKind::Full, second] {
            let mut connection = client.connect(&node).await;
            assert_eq!(connection.get_ref().1.handshake_kind(), Some(expected));
            connection.write_all(START).await.unwrap();
            // The server sends what a session needs before its settings.
            soon(connection.read_u8()).await.unwrap();
        }
    }
}

#[tokio::test]
async fn a_renewed_certificate_is_used_for_new_connections_while_open_ones_continue() {
    let (old, new) = (Authority::new(), Authority::new());
    let mut files = Files::new(&old);
    files.settings.refresh_interval = Some(Duration::from_millis(50));
    let node = node(&files, |_| {}).await;
    let (before, after) = (endpoint(node.address, &old, None), endpoint(node.address, &new, None));
    let channel = before.connect().await.unwrap();
    Contexts::on(channel.clone()).create("default").await.unwrap();
    let client = Client::new(in_default(channel));
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    assert!(!reaches(&after).await, "the certificate is already the new one");

    files.replace(&new.issue_until("localhost", 2035));
    soon(reached(&after)).await;
    assert!(!reaches(&before).await, "the old certificate is still in use");
    let sent = send(&client, command("c-1", "name"));
    let (delivery, _) = handler.received().await;
    handler.say(answer(delivery, Answered::Done(done("")))).await;
    assert!(matches!(outcome(sent).await, Ok(Outcome::Done(_))));
    assert_eq!(
        expires(&node, &files.settings.cert_file).await,
        2_051_222_400,
        "the start of 2035"
    );
}

/// The files are replaced one after the other.
#[tokio::test]
async fn a_certificate_without_its_key_is_not_used() {
    let (old, new) = (Authority::new(), Authority::new());
    let mut files = Files::new(&old);
    files.settings.refresh_interval = Some(Duration::from_millis(50));
    let node = node(&files, |_| {}).await;
    let renewed = new.issue_until("localhost", 2035);
    files.replace_certificate(&renewed);
    // Long enough for several checks.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        reaches(&endpoint(node.address, &old, None)).await,
        "no certificate is left"
    );
    assert_eq!(
        expires(&node, &files.settings.cert_file).await,
        2_208_988_800,
        "the start of 2040"
    );

    files.replace(&renewed);
    soon(reached(&endpoint(node.address, &new, None))).await;
}

/// Replacing the authority is the only way to exclude a client before its certificate expires.
#[tokio::test]
async fn a_client_of_a_replaced_authority_cannot_connect_again() {
    let (authority, old, new) = (Authority::new(), Authority::new(), Authority::new());
    let mut files = Files::new(&authority).requiring(&old);
    files.settings.refresh_interval = Some(Duration::from_millis(50));
    let node = node(&files, |_| {}).await;
    let [before, after] =
        [&old, &new].map(|clients| endpoint(node.address, &authority, Some(&clients.issue("client"))));
    assert!(reaches(&before).await);
    assert!(!reaches(&after).await);

    let replaced = files.requiring(&new);
    soon(reached(&after)).await;
    assert!(!reaches(&before).await, "the old authority is still in use");
    let authorities = replaced.settings.client_ca_file.unwrap();
    assert_eq!(expires(&node, &authorities).await, 67_090_118_400, "the start of 4096");
}

/// When the certificate in use expires, as `/metrics` shows it.
async fn expires(node: &Node, file: &Path) -> u64 {
    let (_, metrics) = ask(node.metrics_address, "GET /metrics").await;
    let file = file.display();
    let series = format!("lamport_tls_certificate_expiry_timestamp_seconds{{file=\"{file}\"}} ");
    let value = metrics.lines().find_map(|line| line.strip_prefix(&series));
    value
        .unwrap_or_else(|| panic!("no {series}: {metrics}"))
        .parse()
        .unwrap()
}

/// Otherwise clients that never send a request could use up the limit.
#[tokio::test]
async fn a_client_that_stops_during_the_start_is_disconnected() {
    let authority = Authority::new();
    let files = Files::new(&authority);
    let node = node(&files, |config| {
        config.connections = 3;
        config.keepalive.timeout = Duration::from_secs(2);
    })
    .await;
    let mut silent = TcpStream::connect(node.address).await.unwrap();
    let mut started = TcpStream::connect(node.address).await.unwrap();
    // The start of a message of the handshake.
    started.write_all(&[22, 3, 1, 1, 0]).await.unwrap();
    let mut secured = Raw::new(&authority, None).connect(&node).await;
    // All of HTTP/2's first bytes but the last one.
    secured.write_all(&START[..23]).await.unwrap();
    assert!(
        !reaches(&endpoint(node.address, &authority, None)).await,
        "a fourth connection is accepted"
    );

    let mut received = Vec::new();
    // The end can be a failure, because the server has not read everything.
    let _end = soon(silent.read_to_end(&mut received)).await;
    let _end = soon(started.read_to_end(&mut received)).await;
    let _end = soon(secured.read_to_end(&mut received)).await;
    soon(reached(&endpoint(node.address, &authority, None))).await;
}

#[tokio::test]
async fn a_server_that_stops_accepts_no_connection_and_lets_open_ones_finish() {
    let authority = Authority::new();
    let node = node(&Files::new(&authority), |_| {}).await;
    let (address, endpoint) = (node.address, endpoint(node.address, &authority, None));
    let channel = endpoint.connect().await.unwrap();
    Contexts::on(channel.clone()).create("default").await.unwrap();
    let client = Client::new(in_default(channel));
    let mut handler = Handler::connect(&client, "one", "name", 1).await;
    let sent = send(&client, command("c-1", "name"));
    let (delivery, _) = handler.received().await;

    let ended = node.stop();
    soon(async {
        while TcpStream::connect(address).await.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(!ended.is_finished(), "the server doesn't wait for the answer");
    handler.say(answer(delivery, Answered::Done(done("")))).await;
    assert!(matches!(outcome(sent).await, Ok(Outcome::Done(_))));
    drop((client, handler));
    soon(ended).await.unwrap().unwrap();
}

/// The time limit for the start is longer than the test waits.
#[tokio::test]
async fn a_shutdown_ends_a_handshake_at_once() {
    let node = node(&Files::new(&Authority::new()), |_| {}).await;
    let mut silent = TcpStream::connect(node.address).await.unwrap();
    // Until the server has accepted it.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let ended = node.stop();
    let _end = soon(silent.read_to_end(&mut Vec::new())).await;
    soon(ended).await.unwrap().unwrap();
}

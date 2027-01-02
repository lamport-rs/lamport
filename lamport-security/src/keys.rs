//! The keys of an identity provider, from the documents in which it publishes them (JWKS, RFC 7517).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::Duration;
use std::{fmt, io};

use futures_util::future::join_all;
use jsonwebtoken::jwk::{AlgorithmParameters, EllipticCurve, Jwk, KeyAlgorithm, PublicKeyUse};
use jsonwebtoken::{Algorithm, DecodingKey};
use reqwest::redirect;
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use tokio_rustls::rustls::crypto::ring;
use tokio_rustls::rustls::pki_types::CertificateDer;
use tokio_rustls::rustls::pki_types::pem::PemObject as _;
use tokio_rustls::rustls::{self, ClientConfig, RootCertStore};

use crate::authorization::Claims;

/// Time that reading a document over HTTP can take.
const READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Time between two attempts to read a document for the first time.
const FIRST_READ_INTERVAL: Duration = Duration::from_secs(5);

/// Number of tokens whose claims are remembered.
const REMEMBERED: usize = 10_000;

/// Certificates of authorities that can't be used.
#[derive(Debug, thiserror::Error)]
pub enum AuthorityError {
    /// The file can't be read.
    #[error("cannot read {}", path.display())]
    Read {
        /// The path of the file.
        path: PathBuf,
        /// The error of the operating system.
        source: io::Error,
    },
    /// The file has no certificate, or one that is damaged.
    #[error("{} has no certificates as PEM, or a damaged one", .0.display())]
    Damaged(PathBuf),
    /// The library for TLS failed.
    #[error("cannot set up TLS")]
    Tls(#[from] rustls::Error),
    /// The library for HTTP failed.
    #[error("cannot set up HTTP")]
    Http(#[from] reqwest::Error),
}

/// Why a document has no usable keys.
#[derive(Debug, thiserror::Error)]
enum Unreadable {
    #[error("{0}")]
    File(#[from] io::Error),
    #[error("{}", with_causes(.0))]
    Http(#[from] reqwest::Error),
    #[error("the response has the status {0}")]
    Status(reqwest::StatusCode),
    #[error("it is not a JWKS document: {0}")]
    Document(#[from] serde_json::Error),
}

/// What a key can check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Family {
    Rsa,
    Ec,
}

impl Family {
    /// Returns the keys for a token that is signed with `algorithm`, if the server accepts it.
    pub(crate) fn of(algorithm: Algorithm) -> Option<Self> {
        match algorithm {
            Algorithm::RS256 => Some(Self::Rsa),
            Algorithm::ES256 => Some(Self::Ec),
            _ => None,
        }
    }
}

/// The keys of a document, by their identifier.
type KeysById = HashMap<(Family, String), DecodingKey>;

/// A document, as it was read last.
struct Published {
    document: Vec<u8>,
    keys: KeysById,
}

/// The keys of every source at one time.
#[derive(Default)]
pub(crate) struct Keys {
    /// Absent for a source that was never read.
    sources: Vec<Option<Arc<Published>>>,
    /// The callers whose tokens were accepted with these keys, by the hash of the token. Other keys start without any,
    /// so that no token stays valid after its key is gone.
    callers: Mutex<HashMap<[u8; 32], Arc<Claims>>>,
}

impl Keys {
    /// Returns the key with the identifier `id`.
    pub(crate) fn find(&self, family: Family, id: &str) -> Option<&DecodingKey> {
        let id = (family, id.to_owned());
        self.sources.iter().flatten().find_map(|source| source.keys.get(&id))
    }

    /// Returns who sends `token`, if it was accepted before and has not expired since.
    pub(crate) fn recall(&self, token: &str) -> Option<Arc<Claims>> {
        // Before the lock, which all calls share.
        let hash = hash(token);
        let caller = self.callers().get(&hash).cloned()?;
        (caller.left() != Some(Duration::ZERO)).then_some(caller)
    }

    /// Remembers that `caller` sends `token`.
    pub(crate) fn remember(&self, token: &str, caller: Arc<Claims>) {
        let hash = hash(token);
        let mut callers = self.callers();
        if callers.len() >= REMEMBERED {
            callers.clear();
        }
        callers.insert(hash, caller);
    }

    fn callers(&self) -> MutexGuard<'_, HashMap<[u8; 32], Arc<Claims>>> {
        self.callers.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn hash(token: &str) -> [u8; 32] {
    Sha256::digest(token).into()
}

/// Reads the keys of an identity provider.
pub(crate) struct KeyReader {
    sources: Vec<String>,
    /// Time between two reads of a document. Without it, each is read once.
    interval: Option<Duration>,
    http: reqwest::Client,
    keys: RwLock<Arc<Keys>>,
}

impl fmt::Debug for KeyReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyReader")
            .field("sources", &self.sources)
            .field("interval", &self.interval)
            .finish_non_exhaustive()
    }
}

impl KeyReader {
    /// Returns a reader of the documents at `sources`, without a key. Connections trust the authorities in `ca_file`,
    /// or else those of the system.
    pub(crate) fn new(
        sources: Vec<String>,
        interval: Option<Duration>,
        ca_file: Option<&Path>,
    ) -> Result<Self, AuthorityError> {
        let http = reqwest::Client::builder()
            .tls_backend_preconfigured(tls(ca_file)?)
            .timeout(READ_TIMEOUT)
            // It could lead to an address without TLS.
            .redirect(redirect::Policy::none())
            .build()?;
        let keys = Keys {
            sources: sources.iter().map(|_| None).collect(),
            ..Keys::default()
        };
        Ok(Self {
            sources,
            interval,
            http,
            keys: RwLock::new(Arc::new(keys)),
        })
    }

    /// Returns the keys that were read last.
    pub(crate) fn keys(&self) -> Arc<Keys> {
        Arc::clone(&self.keys.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// Reads every document once.
    pub(crate) async fn read(&self) {
        join_all((0..self.sources.len()).map(|index| self.read_source(index))).await;
    }

    /// Reads each document at its interval, and never returns. A document that was never read is tried more often.
    pub(crate) async fn renew(&self) {
        join_all((0..self.sources.len()).map(async |index| {
            loop {
                let pause = if self.keys().sources[index].is_none() {
                    FIRST_READ_INTERVAL
                } else if let Some(interval) = self.interval {
                    interval
                } else {
                    return std::future::pending::<()>().await;
                };
                tokio::time::sleep(pause).await;
                self.read_source(index).await;
            }
        }))
        .await;
    }

    /// Reads the document of one source, and replaces its keys if the document is another one. If it can't be read, the
    /// keys stay.
    async fn read_source(&self, index: usize) {
        let source = &self.sources[index];
        let document = self.fetch(source).await;
        let known = self.keys().sources[index].clone();
        if let (Ok(document), Some(known)) = (&document, &known)
            && known.document == *document
        {
            return;
        }
        let parsed = document.and_then(|document| Ok((keys_in(&document)?, document)));
        let ((keys, unusable), document) = match parsed {
            Ok(parsed) => parsed,
            Err(reason) => {
                let kept = known.map_or(0, |known| known.keys.len());
                tracing::error!(
                    name: "access.keys.unreadable",
                    source,
                    reason = %reason,
                    kept,
                    "cannot read the keys of the identity provider. The server continues with those that it has",
                );
                return;
            }
        };
        tracing::info!(
            name: "access.keys.read",
            source,
            keys = keys.len(),
            unusable,
            "the server uses new keys of the identity provider",
        );
        let mut current = self.keys.write().unwrap_or_else(PoisonError::into_inner);
        let mut sources = current.sources.clone();
        sources[index] = Some(Arc::new(Published { document, keys }));
        *current = Arc::new(Keys {
            sources,
            ..Keys::default()
        });
    }

    async fn fetch(&self, source: &str) -> Result<Vec<u8>, Unreadable> {
        if let Some(path) = source.strip_prefix("file://") {
            return Ok(tokio::fs::read(path).await?);
        }
        let response = self.http.get(source).send().await?;
        if !response.status().is_success() {
            return Err(Unreadable::Status(response.status()));
        }
        Ok(response.bytes().await?.to_vec())
    }
}

/// Returns the keys in `document` that can check a token, and the number of those that can't although they are for
/// signatures.
fn keys_in(document: &[u8]) -> Result<(KeysById, usize), serde_json::Error> {
    #[derive(Deserialize)]
    struct Document {
        keys: Vec<Value>,
    }

    let Document { keys: entries } = serde_json::from_slice(document)?;
    let (mut keys, mut unusable) = (HashMap::new(), 0);
    for entry in entries {
        // Providers publish the keys for encryption in the same document.
        if entry["use"] == "enc" {
            continue;
        }
        match key(entry) {
            Some((id, key)) => _ = keys.insert(id, key),
            None => unusable += 1,
        }
    }
    Ok((keys, unusable))
}

/// Returns the key in `entry`, if it has an identifier and is for an algorithm that the server accepts.
fn key(entry: Value) -> Option<((Family, String), DecodingKey)> {
    let jwk: Jwk = serde_json::from_value(entry).ok()?;
    let (family, algorithm) = match &jwk.algorithm {
        AlgorithmParameters::RSA(_) => (Family::Rsa, KeyAlgorithm::RS256),
        AlgorithmParameters::EllipticCurve(key) if key.curve == EllipticCurve::P256 => {
            (Family::Ec, KeyAlgorithm::ES256)
        }
        _ => return None,
    };
    let common = &jwk.common;
    let is_for_signatures = common
        .public_key_use
        .as_ref()
        .is_none_or(|used| *used == PublicKeyUse::Signature);
    if !is_for_signatures || common.key_algorithm.is_some_and(|named| named != algorithm) {
        return None;
    }
    let key = DecodingKey::from_jwk(&jwk).ok()?;
    Some(((family, jwk.common.key_id?), key))
}

/// Returns how connections to the sources are encrypted.
#[expect(
    deprecated,
    reason = "the replacement needs a second library for cryptography, which is built from C"
)]
fn tls(ca_file: Option<&Path>) -> Result<ClientConfig, AuthorityError> {
    let mut roots = RootCertStore::empty();
    if let Some(path) = ca_file {
        let pem = std::fs::read(path).map_err(|source| AuthorityError::Read {
            path: path.to_owned(),
            source,
        })?;
        // Without the error of the library, which shows lines of the file.
        let damaged = || AuthorityError::Damaged(path.to_owned());
        for authority in CertificateDer::pem_slice_iter(&pem) {
            let authority = authority.map_err(|_shows_lines| damaged())?;
            roots.add(authority).map_err(|_invalid| damaged())?;
        }
        if roots.is_empty() {
            return Err(damaged());
        }
    } else {
        // Without one of them, a read over HTTPS fails, and the log has the reason.
        let _unusable = roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    }
    let config = ClientConfig::builder_with_provider(Arc::new(ring::default_provider()));
    let config = config.with_safe_default_protocol_versions()?;
    Ok(config.with_root_certificates(roots).with_no_client_auth())
}

/// Describes `error` with its causes. By itself, an error of the HTTP client only says that a request failed.
fn with_causes(error: &reqwest::Error) -> String {
    let causes = std::iter::successors(std::error::Error::source(error), |error| error.source());
    causes.fold(error.to_string(), |text, cause| format!("{text}: {cause}"))
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::time::Duration;

    use lamport_testing::{Authority, Folder};
    use serde_json::{Value, json};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpListener;
    use tokio::time::{Instant, timeout};

    use super::{AuthorityError, KeyReader, keys_in};
    use crate::tokens::Tokens;
    use crate::tokens::tests::{Signer, provider, publish};

    /// Returns a check of tokens whose keys are at `sources`, after the first read.
    async fn tokens(sources: &[&str], interval: Option<Duration>) -> Tokens {
        let mut provider = provider(sources.iter().map(|source| (*source).to_owned()).collect());
        provider.key_refresh_interval = interval;
        let tokens = Tokens::new(provider).unwrap();
        tokens.keys().read().await;
        tokens
    }

    #[test]
    fn only_keys_for_signatures_of_tokens_are_used() {
        let key = Signer::new("k1").published();
        let with = |name: &str, value: Value| {
            let mut key = key.clone();
            key[name] = value;
            key
        };
        for (entry, expected) in [
            (key.clone(), (1, 0)),
            (with("use", json!("sig")), (1, 0)),
            (with("alg", json!(null)), (1, 0)),
            (with("use", json!("enc")), (0, 0)),
            (with("use", json!("other")), (0, 1)),
            (with("alg", json!("ES384")), (0, 1)),
            (with("kid", json!(null)), (0, 1)),
            (with("x", json!("?")), (0, 1)),
            (json!({ "kty": "oct", "kid": "shared", "k": "c2VjcmV0" }), (0, 1)),
            (json!("no key"), (0, 1)),
        ] {
            let document = json!({ "keys": [entry] }).to_string();
            let (keys, unusable) = keys_in(document.as_bytes()).unwrap();
            assert_eq!((keys.len(), unusable), expected, "{document}");
        }
        for document in ["", "{}", "[]", r#"{"keys":7}"#] {
            assert!(keys_in(document.as_bytes()).is_err(), "{document}");
        }
    }

    /// Two sources are for two identity providers, or for one that moves.
    #[tokio::test]
    async fn a_source_that_cannot_be_read_keeps_its_keys_and_leaves_the_others() {
        let (first, second, renewed) = (Signer::new("first"), Signer::new("second"), Signer::new("renewed"));
        let folder = Folder::new();
        let sources = [
            &publish(&folder, "first.json", &[first.published()]),
            &format!("file://{}", folder.path("second.json").display()),
        ];
        let tokens = tokens(&sources.map(String::as_str), None).await;
        let [by_first, by_second, by_renewed] = [&first, &second, &renewed].map(|signer| signer.sign(&json!({})));
        let accepted = || [&by_first, &by_second, &by_renewed].map(|token| tokens.caller(token).is_ok());
        assert_eq!(accepted(), [true, false, false], "the second is missing");

        publish(&folder, "second.json", &[second.published()]);
        tokens.keys().read().await;
        assert_eq!(accepted(), [true, true, false]);

        // A token that was accepted before is refused as well once its key is gone.
        folder.write("first.json", "not a document");
        publish(&folder, "second.json", &[renewed.published()]);
        tokens.keys().read().await;
        assert_eq!(accepted(), [true, false, true]);
    }

    /// The start of the server waits for the first read.
    #[tokio::test(start_paused = true)]
    async fn a_source_that_never_answers_delays_a_read_for_ten_seconds() {
        let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let silent = format!("http://{}/keys", silent.local_addr().unwrap());
        let (signer, folder) = (Signer::new("k1"), Folder::new());
        let source = publish(&folder, "keys.json", &[signer.published()]);
        let start = Instant::now();
        let read = timeout(Duration::from_secs(60), tokens(&[&silent, &source], None)).await;
        assert_eq!(start.elapsed().as_secs(), 10);
        read.unwrap().caller(&signer.sign(&json!({}))).unwrap();
    }

    #[tokio::test]
    async fn the_same_document_keeps_the_tokens_in_memory() {
        let (signer, folder) = (Signer::new("k1"), Folder::new());
        let source = publish(&folder, "keys.json", &[signer.published()]);
        let tokens = tokens(&[&source], None).await;
        let token = signer.sign(&json!({}));
        tokens.caller(&token).unwrap();
        tokens.keys().read().await;
        assert!(tokens.keys().keys().recall(&token).is_some());
    }

    /// Reads from files need real time, so the clock isn't paused during them.
    #[tokio::test(start_paused = true)]
    async fn keys_are_read_again_at_the_interval_and_sooner_if_they_were_never_read() {
        let (signer, other, folder) = (Signer::new("k1"), Signer::new("k2"), Folder::new());
        let source = format!("file://{}", folder.path("keys.json").display());
        let tokens = tokens(&[&source], Some(Duration::from_secs(60))).await;
        let by = |signer: &Signer| tokens.caller(&signer.sign(&json!({}))).is_ok();
        let mut renewing = Box::pin(tokens.keys().renew());
        let mut pass = async |seconds| _ = timeout(Duration::from_secs(seconds), &mut renewing).await;

        publish(&folder, "keys.json", &[signer.published()]);
        pass(4).await;
        assert!(!by(&signer));
        pass(2).await;
        assert!(by(&signer));
        publish(&folder, "keys.json", &[other.published()]);
        pass(55).await;
        assert!(by(&signer) && !by(&other));
        pass(10).await;
        assert!(!by(&signer) && by(&other));
    }

    #[tokio::test(start_paused = true)]
    async fn without_an_interval_keys_are_read_until_they_are_known() {
        let (signer, other, folder) = (Signer::new("k1"), Signer::new("k2"), Folder::new());
        let source = format!("file://{}", folder.path("keys.json").display());
        let tokens = tokens(&[&source], None).await;
        let mut renewing = Box::pin(tokens.keys().renew());
        publish(&folder, "keys.json", &[signer.published()]);
        let _never = timeout(Duration::from_secs(6), &mut renewing).await;
        publish(&folder, "keys.json", &[other.published()]);
        let _never = timeout(Duration::from_hours(1), &mut renewing).await;
        tokens.caller(&signer.sign(&json!({}))).unwrap();
    }

    /// Answers one request with the `status`, and with the document `keys`.
    async fn answer_once(listener: TcpListener, status: &str, keys: &Value) -> io::Result<()> {
        let (mut connection, _) = listener.accept().await?;
        let _request = connection.read(&mut [0; 4096]).await?;
        let document = json!({ "keys": [keys] }).to_string();
        let length = document.len();
        let response = format!(
            "HTTP/1.1 {status}\r\nlocation: /other\r\ncontent-length: {length}\r\nconnection: close\r\n\r\n{document}"
        );
        connection.write_all(response.as_bytes()).await
    }

    #[tokio::test]
    async fn only_a_successful_response_has_keys() {
        let signer = Signer::new("k1");
        for (status, accepted) in [
            ("200 OK", true),
            ("302 Found", false),
            ("500 Internal Server Error", false),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let source = format!("http://{}/keys", listener.local_addr().unwrap());
            let published = signer.published();
            let sources = [source.as_str()];
            let (tokens, answered) = tokio::join!(tokens(&sources, None), answer_once(listener, status, &published));
            answered.unwrap();
            assert_eq!(tokens.caller(&signer.sign(&json!({}))).is_ok(), accepted, "{status}");
        }
    }

    #[test]
    fn a_file_without_an_authority_is_refused() {
        let folder = Folder::new();
        let reader = |file: &str| KeyReader::new(Vec::new(), None, Some(&folder.path(file)));
        assert!(matches!(reader("missing.pem"), Err(AuthorityError::Read { .. })));
        for contents in [
            "",
            "text",
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        ] {
            folder.write("ca.pem", contents);
            assert!(
                matches!(reader("ca.pem"), Err(AuthorityError::Damaged(_))),
                "{contents:?}"
            );
        }
        folder.write("ca.pem", Authority::new().pem());
        reader("ca.pem").unwrap();
    }
}

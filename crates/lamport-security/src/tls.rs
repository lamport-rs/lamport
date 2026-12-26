//! TLS: certificates and keys from PEM files, and the rustls configurations made of them.
//!
//! The settings follow Temporal's: a listener presents a certificate and its key
//! ([`ServerTls`]), and may verify the certificates clients present against certificate
//! authorities of its own, requiring one (mutual TLS) or not. A call to another server
//! ([`ClientTls`]) verifies the server's certificate against configured authorities, or the
//! public ones when none is configured, and may present a certificate of its own.
//!
//! Everything uses the `ring` provider, so that nothing depends on which provider is the
//! process's default.

use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rustls::RootCertStore;
use rustls::crypto::CryptoProvider;
use rustls::server::WebPkiClientVerifier;
use rustls_pki_types::pem::PemObject as _;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;

/// How long a client may take to complete the handshake.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Handshakes completed and not yet taken by the server.
const ACCEPTED_BACKLOG: usize = 64;

/// A failure to read or use TLS material.
#[derive(Debug, thiserror::Error)]
pub enum TlsError {
    /// A file could not be read.
    #[error("cannot read {path}: {source}")]
    Read {
        /// The file.
        path: PathBuf,
        /// Why it could not be read.
        source: io::Error,
    },
    /// A file holds no certificate.
    #[error("{0} holds no PEM certificate")]
    NoCertificate(PathBuf),
    /// A file holds no private key.
    #[error("{0} holds no PEM private key")]
    NoKey(PathBuf),
    /// Client certificates are required, but no authority to verify them is configured.
    #[error("client certificates are required, but no certificate authority to verify them is configured")]
    NoClientAuthority,
    /// No certificate can carry the name asked of the servers' certificates.
    #[error("{0:?} is not a name that a certificate can carry")]
    ServerName(String),
    /// rustls refused the configuration.
    #[error("unusable TLS configuration: {0}")]
    Config(String),
}

impl From<rustls::Error> for TlsError {
    fn from(error: rustls::Error) -> Self {
        Self::Config(error.to_string())
    }
}

/// The cryptography everything here uses.
#[must_use]
pub fn provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Makes the provider everything here uses the process's default, unless another one is
/// already.
///
/// HTTP clients that are not given a TLS configuration of their own take the default; a
/// process that may build one calls this first.
pub fn install_default_provider() {
    let _ignored = rustls::crypto::ring::default_provider().install_default();
}

/// A certificate, with the chain up to its authority, and its private key, as PEM files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyPairFiles {
    /// The certificate, followed by any intermediate certificates.
    pub cert: PathBuf,
    /// The private key of the certificate.
    pub key: PathBuf,
}

/// The PEM text of a certificate chain and its key, as read from their files.
#[derive(Clone)]
pub struct KeyPairPem {
    /// The certificate chain.
    pub cert: Vec<u8>,
    /// The private key.
    pub key: Vec<u8>,
}

impl std::fmt::Debug for KeyPairPem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The key is a secret.
        f.debug_struct("KeyPairPem").finish_non_exhaustive()
    }
}

impl KeyPairFiles {
    /// Reads the files, and checks that they hold a certificate and a key.
    ///
    /// # Errors
    ///
    /// Returns an error if a file cannot be read or holds no certificate or no key.
    pub fn read(&self) -> Result<KeyPairPem, TlsError> {
        let pair = KeyPairPem {
            cert: read(&self.cert)?,
            key: read(&self.key)?,
        };
        certificates_in(&self.cert, &pair.cert)?;
        key_in(&self.key, &pair.key)?;
        Ok(pair)
    }

    fn parsed(&self) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), TlsError> {
        let pem = self.read()?;
        Ok((certificates_in(&self.cert, &pem.cert)?, key_in(&self.key, &pem.key)?))
    }
}

/// How a listener speaks TLS.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerTls {
    /// The certificate the listener presents, and its key.
    pub identity: KeyPairFiles,
    /// Authorities whose certificates clients may present. Without any, clients are not
    /// asked for a certificate.
    pub client_cas: Vec<PathBuf>,
    /// Whether a client must present a certificate one of the authorities issued.
    pub require_client_auth: bool,
}

impl ServerTls {
    /// Reads every file and checks that the settings can be used.
    ///
    /// # Errors
    ///
    /// Returns an error if a file cannot be read or used, or if client certificates are
    /// required without an authority to verify them.
    pub fn check(&self) -> Result<(), TlsError> {
        self.config(&[]).map(drop)
    }

    /// Returns the PEM text of every client authority, one after the other, if any is
    /// configured.
    ///
    /// # Errors
    ///
    /// Returns an error if a file cannot be read or holds no certificate.
    pub fn client_ca_pem(&self) -> Result<Option<Vec<u8>>, TlsError> {
        if self.client_cas.is_empty() {
            return Ok(None);
        }
        let mut bundle = Vec::new();
        for path in &self.client_cas {
            let pem = read(path)?;
            certificates_in(path, &pem)?;
            bundle.extend_from_slice(&pem);
            bundle.push(b'\n');
        }
        Ok(Some(bundle))
    }

    /// Returns the rustls configuration of a listener that offers the protocols `alpn`.
    ///
    /// # Errors
    ///
    /// Returns an error if a file cannot be read or used, or if client certificates are
    /// required without an authority to verify them.
    pub fn config(&self, alpn: &[&[u8]]) -> Result<Arc<rustls::ServerConfig>, TlsError> {
        let (chain, key) = self.identity.parsed()?;
        let builder = rustls::ServerConfig::builder_with_provider(provider()).with_safe_default_protocol_versions()?;
        let builder = if self.client_cas.is_empty() {
            if self.require_client_auth {
                return Err(TlsError::NoClientAuthority);
            }
            builder.with_no_client_auth()
        } else {
            let mut roots = RootCertStore::empty();
            for path in &self.client_cas {
                for certificate in certificates(path)? {
                    roots.add(certificate)?;
                }
            }
            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider());
            let verifier = if self.require_client_auth {
                verifier
            } else {
                verifier.allow_unauthenticated()
            };
            builder.with_client_cert_verifier(verifier.build().map_err(|error| TlsError::Config(error.to_string()))?)
        };
        let mut config = builder.with_single_cert(chain, key)?;
        config.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
        Ok(Arc::new(config))
    }
}

/// How a call to another server speaks TLS.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClientTls {
    /// Authorities the server's certificate must come from. Without any, the public
    /// authorities are trusted.
    pub root_cas: Vec<PathBuf>,
    /// The certificate presented to the server, and its key, if any.
    pub identity: Option<KeyPairFiles>,
    /// The name the server's certificate must carry, if not the host the call goes to.
    pub server_name: Option<String>,
}

impl ClientTls {
    /// Returns the PEM text of every root authority, one after the other, if any is
    /// configured.
    ///
    /// # Errors
    ///
    /// Returns an error if a file cannot be read or holds no certificate.
    pub fn root_ca_pem(&self) -> Result<Option<Vec<u8>>, TlsError> {
        if self.root_cas.is_empty() {
            return Ok(None);
        }
        let mut bundle = Vec::new();
        for path in &self.root_cas {
            let pem = read(path)?;
            certificates_in(path, &pem)?;
            bundle.extend_from_slice(&pem);
            bundle.push(b'\n');
        }
        Ok(Some(bundle))
    }

    /// Returns the rustls configuration of a client.
    ///
    /// # Errors
    ///
    /// Returns an error if a file cannot be read or used, or if no certificate can carry the
    /// name asked of the server's.
    pub fn config(&self) -> Result<rustls::ClientConfig, TlsError> {
        if let Some(name) = &self.server_name {
            ServerName::try_from(name.as_str()).map_err(|_invalid| TlsError::ServerName(name.clone()))?;
        }
        let roots = if self.root_cas.is_empty() {
            public_roots()
        } else {
            let mut roots = RootCertStore::empty();
            for path in &self.root_cas {
                for certificate in certificates(path)? {
                    roots.add(certificate)?;
                }
            }
            roots
        };
        let builder = rustls::ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots);
        Ok(match &self.identity {
            Some(identity) => {
                let (chain, key) = identity.parsed()?;
                builder.with_client_auth_cert(chain, key)?
            }
            None => builder.with_no_client_auth(),
        })
    }
}

/// The public certificate authorities.
fn public_roots() -> RootCertStore {
    RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    }
}

/// The rustls configuration of a client that trusts the public authorities and presents
/// no certificate.
#[must_use]
pub fn public_client_config() -> rustls::ClientConfig {
    rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .map_or_else(
            |_| unreachable!("the provider supports the default protocol versions"),
            |builder| builder.with_root_certificates(public_roots()).with_no_client_auth(),
        )
}

fn read(path: &Path) -> Result<Vec<u8>, TlsError> {
    std::fs::read(path).map_err(|source| TlsError::Read {
        path: path.to_owned(),
        source,
    })
}

/// Returns the certificates in the PEM file at `path`.
///
/// # Errors
///
/// Returns an error if the file cannot be read or holds no certificate.
pub fn certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    certificates_in(path, &read(path)?)
}

fn certificates_in(path: &Path, pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    let certificates: Vec<_> = CertificateDer::pem_slice_iter(pem).filter_map(Result::ok).collect();
    if certificates.is_empty() {
        return Err(TlsError::NoCertificate(path.to_owned()));
    }
    Ok(certificates)
}

fn key_in(path: &Path, pem: &[u8]) -> Result<PrivateKeyDer<'static>, TlsError> {
    PrivateKeyDer::from_pem_slice(pem).map_err(|_unreadable| TlsError::NoKey(path.to_owned()))
}

/// A listener that completes the TLS handshake of every connection before it hands it on.
///
/// Handshakes run apart from each other, so a client that is slow to complete its own
/// does not hold up the others.
#[derive(Debug)]
pub struct TlsListener {
    local: SocketAddr,
    accepted: mpsc::Receiver<(TlsStream<TcpStream>, SocketAddr)>,
    accepting: JoinHandle<()>,
}

impl TlsListener {
    /// Returns a listener that speaks TLS with `config` on the connections `listener`
    /// accepts.
    ///
    /// # Errors
    ///
    /// Returns an error if the listener's address cannot be read.
    pub fn new(mut listener: TcpListener, config: Arc<rustls::ServerConfig>) -> io::Result<Self> {
        let local = listener.local_addr()?;
        let (sender, accepted) = mpsc::channel(ACCEPTED_BACKLOG);
        let acceptor = TlsAcceptor::from(config);
        let accepting = tokio::spawn(async move {
            loop {
                // Not the listener's own `accept`: this one logs a failure, and pauses after it.
                let (stream, peer) = axum::serve::Listener::accept(&mut listener).await;
                let _ignored = stream.set_nodelay(true);
                let (acceptor, sender) = (acceptor.clone(), sender.clone());
                tokio::spawn(async move {
                    match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                        Ok(Ok(stream)) => {
                            let _ignored = sender.send((stream, peer)).await;
                        }
                        Ok(Err(error)) => {
                            tracing::debug!(name: "tls.handshake.failed", peer = %peer, error = %error, "TLS handshake with {{peer}} failed");
                        }
                        Err(_) => {
                            tracing::debug!(name: "tls.handshake.timeout", peer = %peer, "TLS handshake with {{peer}} took too long");
                        }
                    }
                });
            }
        });
        Ok(Self {
            local,
            accepted,
            accepting,
        })
    }
}

impl Drop for TlsListener {
    fn drop(&mut self) {
        self.accepting.abort();
    }
}

impl axum::serve::Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.accepted.recv().await {
            Some(connection) => connection,
            // The accepting task never ends while the listener exists.
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self.local)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use rustls_pki_types::ServerName;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_rustls::TlsConnector;

    use super::{ClientTls, KeyPairFiles, ServerTls, TlsError, TlsListener};

    /// A certificate authority, a server certificate for `localhost`, and a client
    /// certificate, written to PEM files.
    pub(crate) struct Pki {
        directory: PathBuf,
    }

    impl Pki {
        pub(crate) fn new(name: &str) -> Self {
            let directory = std::env::temp_dir().join(format!("lamport-tls-{name}-{}", std::process::id()));
            std::fs::create_dir_all(&directory).unwrap();
            let key = rcgen::KeyPair::generate().unwrap();
            let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
            params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            let ca = params.self_signed(&key).unwrap();
            let issuer = rcgen::Issuer::new(params, key);
            std::fs::write(directory.join("ca.pem"), ca.pem()).unwrap();
            for name in ["localhost", "client"] {
                let key = rcgen::KeyPair::generate().unwrap();
                let certificate = rcgen::CertificateParams::new(vec![name.to_owned()])
                    .unwrap()
                    .signed_by(&key, &issuer)
                    .unwrap();
                std::fs::write(directory.join(format!("{name}.pem")), certificate.pem()).unwrap();
                std::fs::write(directory.join(format!("{name}.key")), key.serialize_pem()).unwrap();
            }
            Self { directory }
        }

        pub(crate) fn path(&self, name: &str) -> PathBuf {
            self.directory.join(name)
        }

        pub(crate) fn pair(&self, name: &str) -> KeyPairFiles {
            KeyPairFiles {
                cert: self.path(&format!("{name}.pem")),
                key: self.path(&format!("{name}.key")),
            }
        }
    }

    impl Drop for Pki {
        fn drop(&mut self) {
            let _ignored = std::fs::remove_dir_all(&self.directory);
        }
    }

    /// Serves one echo of a line over TLS with `server`, and returns whether a client with
    /// `client` got it back.
    async fn round_trip(server: &ServerTls, client: &ClientTls) -> bool {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let mut listener = TlsListener::new(listener, server.config(&[]).unwrap()).unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = axum::serve::Listener::accept(&mut listener).await;
            let mut buffer = [0; 5];
            if stream.read_exact(&mut buffer).await.is_ok() {
                let _ignored = stream.write_all(&buffer).await;
            }
            // Hold the listener until the client is done.
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        });
        let connector = TlsConnector::from(Arc::new(client.config().unwrap()));
        let stream = TcpStream::connect(address).await.unwrap();
        let name = ServerName::try_from(client.server_name.clone().unwrap_or_else(|| "localhost".to_owned())).unwrap();
        let Ok(mut stream) = connector.connect(name, stream).await else {
            return false;
        };
        if stream.write_all(b"hello").await.is_err() {
            return false;
        }
        let mut answer = [0; 5];
        stream.read_exact(&mut answer).await.is_ok() && &answer == b"hello"
    }

    /// Otherwise every call to another node fails, and the node starts as if it could make them.
    #[test]
    fn a_server_name_no_certificate_can_carry_is_refused() {
        let named = |name: &str| ClientTls {
            server_name: Some(name.to_owned()),
            ..ClientTls::default()
        };
        for name in ["lamport.internal", "10.0.0.1"] {
            named(name).config().unwrap();
        }
        for name in ["", "not a name", "https://lamport.internal"] {
            let refused = named(name).config();
            assert!(
                matches!(&refused, Err(TlsError::ServerName(of)) if of == name),
                "{name}: {refused:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_client_that_trusts_the_authority_reaches_the_listener() {
        let pki = Pki::new("plain");
        let server = ServerTls {
            identity: pki.pair("localhost"),
            client_cas: Vec::new(),
            require_client_auth: false,
        };
        let trusting = ClientTls {
            root_cas: vec![pki.path("ca.pem")],
            ..ClientTls::default()
        };
        assert!(round_trip(&server, &trusting).await);
        // The public authorities did not issue the listener's certificate.
        assert!(!round_trip(&server, &ClientTls::default()).await);
        let elsewhere = ClientTls {
            server_name: Some("elsewhere".to_owned()),
            ..trusting
        };
        assert!(!round_trip(&server, &elsewhere).await);
    }

    #[tokio::test]
    async fn a_listener_that_requires_client_certificates_turns_away_clients_without_one() {
        let pki = Pki::new("mutual");
        let server = ServerTls {
            identity: pki.pair("localhost"),
            client_cas: vec![pki.path("ca.pem")],
            require_client_auth: true,
        };
        let anonymous = ClientTls {
            root_cas: vec![pki.path("ca.pem")],
            ..ClientTls::default()
        };
        let identified = ClientTls {
            identity: Some(pki.pair("client")),
            ..anonymous.clone()
        };
        assert!(round_trip(&server, &identified).await);
        assert!(!round_trip(&server, &anonymous).await);

        let optional = ServerTls {
            require_client_auth: false,
            ..server
        };
        assert!(round_trip(&optional, &anonymous).await);
        assert!(round_trip(&optional, &identified).await);

        // A certificate from another authority is not accepted.
        let other = Pki::new("other");
        let stranger = ClientTls {
            identity: Some(other.pair("client")),
            ..anonymous
        };
        assert!(!round_trip(&optional, &stranger).await);
    }

    #[test]
    fn unusable_settings_are_reported() {
        let pki = Pki::new("unusable");
        let requiring = ServerTls {
            identity: pki.pair("localhost"),
            client_cas: Vec::new(),
            require_client_auth: true,
        };
        assert!(matches!(requiring.check(), Err(TlsError::NoClientAuthority)));
        let swapped = ServerTls {
            identity: KeyPairFiles {
                cert: pki.path("localhost.key"),
                key: pki.path("localhost.pem"),
            },
            client_cas: Vec::new(),
            require_client_auth: false,
        };
        assert!(matches!(swapped.check(), Err(TlsError::NoCertificate(_))));
        let missing = ServerTls {
            identity: pki.pair("nobody"),
            ..swapped
        };
        assert!(matches!(missing.check(), Err(TlsError::Read { .. })));
    }
}

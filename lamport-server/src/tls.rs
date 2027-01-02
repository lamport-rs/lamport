//! The certificates of the gRPC port.

use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use der::asn1::{GeneralizedTime, UtcTime};
use der::{DateTime, Reader as _, SliceReader, Tag};
use lamport_telemetry::{names, whole};
use metrics::gauge;
use tokio::sync::watch;
use tokio_rustls::rustls::crypto::{CryptoProvider, ring};
use tokio_rustls::rustls::pki_types::pem::PemObject as _;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, UnixTime};
use tokio_rustls::rustls::server::{NoServerSessionStorage, VerifierBuilderError, WebPkiClientVerifier};
use tokio_rustls::rustls::{self, InconsistentKeys, RootCertStore, ServerConfig};

use crate::GrpcTls;

/// The cryptography of every connection of the server, also of those to the database.
#[expect(
    deprecated,
    reason = "the replacement needs a second library for cryptography, which is built from C"
)]
fn provider() -> Arc<CryptoProvider> {
    Arc::new(ring::default_provider())
}

/// A file for TLS that can't be used.
#[derive(Debug, thiserror::Error)]
#[error("cannot use {}, the file of listen.grpc_tls.{setting}", path.display())]
pub struct FileError {
    setting: &'static str,
    path: PathBuf,
    source: Reason,
}

#[derive(Debug, thiserror::Error)]
enum Reason {
    #[error(transparent)]
    Read(#[from] io::Error),
    #[error("it has no certificate as PEM")]
    NoCertificate,
    #[error("it has no private key as PEM, or one that is damaged or encrypted")]
    NoKey,
    // Without the error of the library, which shows lines of the file.
    #[error("a part of it is damaged")]
    Damaged,
    #[error("it is not the key of the certificate in listen.grpc_tls.cert_file")]
    OtherKey,
    #[error(transparent)]
    Refused(#[from] rustls::Error),
    #[error(transparent)]
    Authority(#[from] VerifierBuilderError),
}

/// The contents of the files.
#[derive(PartialEq, Eq)]
struct Contents {
    certificate: Vec<u8>,
    key: Vec<u8>,
    clients: Option<Vec<u8>>,
}

impl Contents {
    /// Reads the files without blocking the thread, because storage on a network can take long.
    async fn read(files: &GrpcTls) -> Result<Self, FileError> {
        let read = async |setting, path: &Path| {
            let contents = tokio::fs::read(path).await;
            contents.map_err(|error| wrong(setting, path, error.into()))
        };
        Ok(Self {
            certificate: read("cert_file", &files.cert_file).await?,
            key: read("key_file", &files.key_file).await?,
            clients: match &files.client_ca_file {
                Some(path) => Some(read("client_ca_file", path).await?),
                None => None,
            },
        })
    }
}

/// What the server uses for a connection, and when the first certificate in each file expires.
struct Loaded {
    config: Arc<ServerConfig>,
    ends: Vec<(PathBuf, DateTime)>,
}

impl Loaded {
    fn new(files: &GrpcTls, contents: &Contents) -> Result<Self, FileError> {
        let in_certificate = |source| wrong("cert_file", &files.cert_file, source);
        let in_key = |source| wrong("key_file", &files.key_file, source);
        let (chain, end) = certificates(&contents.certificate).map_err(in_certificate)?;
        let mut ends = vec![(files.cert_file.clone(), end)];
        // Without the error of the library, which shows lines of the file.
        let key = PrivateKeyDer::from_pem_slice(&contents.key).map_err(|_shows_lines| in_key(Reason::NoKey))?;
        let provider = provider();
        let builder = ServerConfig::builder_with_provider(Arc::clone(&provider));
        let builder = builder
            .with_safe_default_protocol_versions()
            .map_err(|error| in_certificate(error.into()))?;
        let builder = if let (Some(path), Some(clients)) = (&files.client_ca_file, &contents.clients) {
            let in_clients = |source| wrong("client_ca_file", path, source);
            let (authorities, end) = certificates(clients).map_err(in_clients)?;
            ends.push((path.clone(), end));
            let mut roots = RootCertStore::empty();
            for authority in authorities {
                roots.add(authority).map_err(|error| in_clients(error.into()))?;
            }
            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider).build();
            builder.with_client_cert_verifier(verifier.map_err(|error| in_clients(error.into()))?)
        } else {
            builder.with_no_client_auth()
        };
        let config = builder.with_single_cert(chain, key);
        let mut config = config.map_err(|error| match error {
            rustls::Error::InconsistentKeys(InconsistentKeys::KeyMismatch) => in_key(Reason::OtherKey),
            rustls::Error::InvalidCertificate(_) => in_certificate(error.into()),
            _ => in_key(error.into()),
        })?;
        config.alpn_protocols = vec![b"h2".to_vec()];
        if contents.clients.is_some() {
            // A session that is resumed skips the check of the client's certificate, which can have expired since.
            config.session_storage = Arc::new(NoServerSessionStorage {});
            config.send_tls13_tickets = 0;
        }
        Ok(Self {
            config: Arc::new(config),
            ends,
        })
    }

    /// Reports until when the certificates are valid.
    fn report(&self) {
        let now = Duration::from_secs(UnixTime::now().as_secs());
        for (path, end) in &self.ends {
            let (file, seconds) = (path.display().to_string(), end.unix_duration());
            gauge!(names::TLS_CERTIFICATE_EXPIRY, "file" => file.clone()).set(whole(seconds.as_secs()));
            if seconds <= now {
                tracing::warn!(name: "server.certificate.expired", file, expired = %end, "a certificate has expired");
            } else {
                tracing::info!(name: "server.certificate.valid", file, until = %end, "the certificates are valid");
            }
        }
    }
}

/// The certificates in use.
pub(crate) struct Certificates {
    files: GrpcTls,
    contents: Contents,
    config: watch::Sender<Arc<ServerConfig>>,
}

// Without the contents, which have the key.
impl fmt::Debug for Certificates {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Certificates")
            .field("files", &self.files)
            .finish_non_exhaustive()
    }
}

impl Certificates {
    /// Reads `files`.
    pub(crate) async fn read(files: GrpcTls) -> Result<Self, FileError> {
        let contents = Contents::read(&files).await?;
        let loaded = Loaded::new(&files, &contents)?;
        loaded.report();
        Ok(Self {
            files,
            contents,
            config: watch::Sender::new(loaded.config),
        })
    }

    /// What the server uses for the next connection.
    pub(crate) fn config(&self) -> watch::Receiver<Arc<ServerConfig>> {
        self.config.subscribe()
    }

    /// Uses renewed certificates until this is dropped, if the settings ask for it.
    pub(crate) async fn renew(mut self) {
        let Some(interval) = self.files.refresh_interval else {
            return std::future::pending().await;
        };
        loop {
            tokio::time::sleep(interval).await;
            let contents = Contents::read(&self.files).await;
            if let Err(error) = contents.and_then(|contents| self.replace(contents)) {
                tracing::error!(
                    name: "server.certificate.unusable",
                    reason = %error.source,
                    "{error}. The server continues with the previous certificates",
                );
            }
        }
    }

    fn replace(&mut self, contents: Contents) -> Result<(), FileError> {
        if contents == self.contents {
            return Ok(());
        }
        let loaded = Loaded::new(&self.files, &contents)?;
        tracing::info!(name: "server.certificate.renewed", "the server uses the renewed certificates");
        loaded.report();
        self.config.send_replace(loaded.config);
        self.contents = contents;
        Ok(())
    }
}

fn wrong(setting: &'static str, path: &Path, source: Reason) -> FileError {
    FileError {
        setting,
        path: path.to_owned(),
        source,
    }
}

/// Returns the certificates in `pem`, and when the first of them expires.
fn certificates(pem: &[u8]) -> Result<(Vec<CertificateDer<'static>>, DateTime), Reason> {
    let certificates: Result<Vec<_>, _> = CertificateDer::pem_slice_iter(pem).collect();
    let certificates = certificates.map_err(|_shows_lines| Reason::Damaged)?;
    let ends: Result<Vec<_>, _> = certificates.iter().map(|certificate| end(certificate)).collect();
    let ends = ends.map_err(|_unreadable| Reason::Damaged)?;
    let end = ends.into_iter().min().ok_or(Reason::NoCertificate)?;
    Ok((certificates, end))
}

/// Reads the end of a certificate (RFC 5280, 4.1): the second time of its validity, which is the fifth field of what is
/// signed, or the fourth in a certificate without a version.
fn end(certificate: &[u8]) -> Result<DateTime, der::Error> {
    SliceReader::new(certificate)?.sequence(|certificate| {
        let end = certificate.sequence(|signed| {
            if Tag::peek(signed)?.is_context_specific() {
                signed.tlv_bytes()?;
            }
            for _field in ["serial number", "signature algorithm", "issuer"] {
                signed.tlv_bytes()?;
            }
            let end = signed.sequence(|validity| {
                validity.tlv_bytes()?;
                // Written in another form from 2050 on.
                if Tag::peek(validity)? == Tag::UtcTime {
                    Ok::<_, der::Error>(validity.decode::<UtcTime>()?.to_date_time())
                } else {
                    Ok(validity.decode::<GeneralizedTime>()?.to_date_time())
                }
            })?;
            signed.read_slice(signed.remaining_len())?;
            Ok::<_, der::Error>(end)
        })?;
        certificate.read_slice(certificate.remaining_len())?;
        Ok(end)
    })
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use lamport_testing::{Authority, Folder};

    use super::{Certificates, certificates};
    use crate::GrpcTls;

    /// A chain is useless once one of its certificates has expired.
    #[test]
    fn the_certificates_of_a_file_expire_with_the_first_of_them() {
        let authority = Authority::new();
        let chain = [2031, 2029, 2051].map(|year| authority.issue_until("localhost", year).certificate);
        let (certificates, end) = certificates(chain.concat().as_bytes()).unwrap();
        assert_eq!(certificates.len(), 3);
        assert_eq!(end.to_string(), "2029-01-01T00:00:00Z");
        // From 2050 on, a certificate has its end in another form.
        let (_, end) = super::certificates(chain[2].as_bytes()).unwrap();
        assert_eq!(end.to_string(), "2051-01-01T00:00:00Z");
    }

    #[tokio::test]
    async fn a_file_that_cannot_be_used_is_refused_with_its_setting() {
        let (folder, authority) = (Folder::new(), Authority::new());
        let identity = authority.issue("localhost");
        let cut = |text: &str| text[..text.len() / 2].to_owned();
        let encoded = "-----BEGIN CERTIFICATE-----\nbm90IGEgY2VydGlmaWNhdGU=\n-----END CERTIFICATE-----\n";
        let encrypted = identity.key.replace("PRIVATE KEY", "ENCRYPTED PRIVATE KEY");
        let (no_certificate, damaged) = ("it has no certificate as PEM", "a part of it is damaged");
        let no_key = "it has no private key as PEM, or one that is damaged or encrypted";
        let encrypted_before_pkcs8 = identity
            .key
            .replace("KEY-----\n", "KEY-----\nProc-Type: 4,ENCRYPTED\n\n");
        for (file, contents, reason) in [
            ("cert_file", identity.key.clone(), no_certificate),
            ("cert_file", String::new(), no_certificate),
            ("cert_file", cut(&identity.certificate), damaged),
            // The certificate of the server is right, and that of its authority isn't.
            (
                "cert_file",
                identity.certificate.clone() + &cut(&authority.pem()),
                damaged,
            ),
            ("cert_file", encoded.to_owned(), damaged),
            ("key_file", identity.certificate.clone(), no_key),
            ("key_file", encrypted, no_key),
            ("key_file", encrypted_before_pkcs8, no_key),
            ("key_file", cut(&identity.key), no_key),
            (
                "key_file",
                authority.issue("localhost").key,
                "it is not the key of the certificate in listen.grpc_tls.cert_file",
            ),
            ("client_ca_file", String::new(), no_certificate),
            ("client_ca_file", authority.pem() + &cut(&authority.pem()), damaged),
        ] {
            let files = GrpcTls {
                cert_file: folder.write("cert_file", &identity.certificate),
                key_file: folder.write("key_file", &identity.key),
                client_ca_file: Some(folder.write("client_ca_file", authority.pem())),
                refresh_interval: None,
            };
            Certificates::read(files.clone()).await.unwrap();
            let path = folder.write(file, contents);
            let error = Certificates::read(files).await.expect_err("the file is refused");
            let expected = format!("cannot use {}, the file of listen.grpc_tls.{file}", path.display());
            assert_eq!(error.to_string(), expected);
            assert_eq!(error.source().unwrap().to_string(), reason, "{file}");
        }
    }
}

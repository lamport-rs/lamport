//! Certificates for tests, from two authorities.
//!
//! The authority of the nodes issued the certificate the servers present (for `localhost`
//! and `127.0.0.1`); the authority of the clients issued the certificate a client presents.

use std::path::PathBuf;

use lamport_server::Tls;
use lamport_server::security::tls::{ClientTls, KeyPairFiles, ServerTls};
use tonic::transport::{Certificate, ClientTlsConfig, Identity};

/// The two authorities and the certificates they issued, as PEM files in a directory of
/// their own.
pub struct Pki {
    directory: PathBuf,
}

impl Pki {
    /// Issues the certificates.
    pub fn new() -> Self {
        let directory = std::env::temp_dir().join(format!("lamport-pki-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&directory).expect("a directory for the certificates");
        let write = |name: &str, pem: String| std::fs::write(directory.join(name), pem).expect("a PEM file is written");
        for (authority, subject, names) in [
            ("nodes", "node", vec!["localhost".to_owned(), "127.0.0.1".to_owned()]),
            ("clients", "client", vec!["client".to_owned()]),
        ] {
            let key = rcgen::KeyPair::generate().expect("a key is generated");
            let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("parameters");
            params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, format!("lamport test {authority}"));
            let certificate = params.self_signed(&key).expect("the authority signs itself");
            write(&format!("{authority}-ca.pem"), certificate.pem());
            let issuer = rcgen::Issuer::new(params, key);
            let key = rcgen::KeyPair::generate().expect("a key is generated");
            let certificate = rcgen::CertificateParams::new(names)
                .expect("parameters")
                .signed_by(&key, &issuer)
                .expect("the authority signs");
            write(&format!("{subject}.pem"), certificate.pem());
            write(&format!("{subject}.key"), key.serialize_pem());
        }
        Self { directory }
    }

    /// The path of one of the files.
    pub fn path(&self, name: &str) -> PathBuf {
        self.directory.join(name)
    }

    fn read(&self, name: &str) -> Vec<u8> {
        std::fs::read(self.path(name)).expect("a PEM file is read")
    }

    /// How a server speaks TLS, as the `LAMPORT_TLS_*` variables would set it with the
    /// nodes' certificate, both authorities, and whether gRPC clients must present a
    /// certificate.
    pub fn server(&self, require_client_auth: bool) -> Tls {
        let node = KeyPairFiles {
            cert: self.path("node.pem"),
            key: self.path("node.key"),
        };
        Tls {
            grpc: Some(ServerTls {
                identity: node.clone(),
                client_cas: vec![self.path("clients-ca.pem"), self.path("nodes-ca.pem")],
                require_client_auth,
            }),
            http: Some(ServerTls {
                identity: node.clone(),
                client_cas: Vec::new(),
                require_client_auth: false,
            }),
            internode: Some(ClientTls {
                root_cas: vec![self.path("nodes-ca.pem")],
                identity: Some(node),
                server_name: None,
            }),
        }
    }

    /// How a gRPC client speaks TLS to the servers: it trusts the nodes' authority and,
    /// if `identified`, presents the client certificate.
    pub fn grpc_client(&self, identified: bool) -> ClientTlsConfig {
        let config = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(self.read("nodes-ca.pem")));
        if identified {
            config.identity(Identity::from_pem(self.read("client.pem"), self.read("client.key")))
        } else {
            config
        }
    }

    /// An HTTP client that trusts the nodes' authority.
    pub fn http_client(&self) -> reqwest::Client {
        reqwest::Client::builder()
            .tls_certs_only([reqwest::Certificate::from_pem(&self.read("nodes-ca.pem")).expect("the authority is PEM")])
            .build()
            .expect("the client builds")
    }
}

impl Default for Pki {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for Pki {
    fn drop(&mut self) {
        let _ignored = std::fs::remove_dir_all(&self.directory);
    }
}

//! Servers and clients with TLS.

use std::net::SocketAddr;
use std::time::Duration;

use lamport_server::GrpcTls;
use lamport_testing::{Authority, Folder, Identity};
use tonic::transport::{self, Certificate, ClientTlsConfig, Endpoint};

use super::contexts::Contexts;
use super::soon;

/// The files of a server whose certificate is for `localhost`.
pub struct Files {
    folder: Folder,
    /// The settings that name them.
    pub settings: GrpcTls,
}

impl Files {
    pub fn new(authority: &Authority) -> Self {
        let folder = Folder::new();
        let settings = GrpcTls {
            cert_file: folder.path("server.pem"),
            key_file: folder.path("server.key"),
            client_ca_file: None,
            refresh_interval: None,
        };
        let files = Self { folder, settings };
        files.replace(&authority.issue("localhost"));
        files
    }

    /// Requires a certificate of `authority` from each client.
    pub fn requiring(mut self, authority: &Authority) -> Self {
        self.settings.client_ca_file = Some(self.folder.write("clients.pem", authority.pem()));
        self
    }

    /// Replaces the certificate of the server.
    pub fn replace(&self, identity: &Identity) {
        self.folder.write("server.pem", &identity.certificate);
        self.folder.write("server.key", &identity.key);
    }

    /// Replaces the certificate of the server, and not its key.
    pub fn replace_certificate(&self, identity: &Identity) {
        self.folder.write("server.pem", &identity.certificate);
    }
}

/// A client that trusts `authority`, and has the certificate `identity`.
pub fn endpoint(address: SocketAddr, authority: &Authority, identity: Option<&Identity>) -> Endpoint {
    let mut tls = ClientTlsConfig::new()
        .ca_certificate(Certificate::from_pem(authority.pem()))
        .domain_name("localhost");
    if let Some(identity) = identity {
        tls = tls.identity(transport::Identity::from_pem(&identity.certificate, &identity.key));
    }
    let endpoint = Endpoint::from_shared(format!("https://{address}")).unwrap();
    endpoint.tls_config(tls).unwrap()
}

/// Whether a client can connect and make a call.
pub async fn reaches(endpoint: &Endpoint) -> bool {
    match soon(endpoint.connect()).await {
        Ok(channel) => soon(Contexts::on(channel).list()).await.is_ok(),
        Err(_closed) => false,
    }
}

/// Waits until a client can connect and make a call.
pub async fn reached(endpoint: &Endpoint) {
    while !reaches(endpoint).await {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

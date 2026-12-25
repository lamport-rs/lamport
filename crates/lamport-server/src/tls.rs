//! How a node speaks TLS: on its gRPC and HTTP listeners, and on the calls it sends on to
//! other nodes.
//!
//! The settings follow Temporal's split into a frontend (what clients connect to) and
//! internode traffic. Both listeners present the node's certificate; each may ask clients
//! for a certificate from configured authorities, and require one (mutual TLS). A call
//! sent on to the leader verifies the leader's certificate and presents the node's own, so
//! that a node is known to the others by its certificate. The metrics listener stays
//! plain, as Temporal's Prometheus listener does.

use std::sync::Arc;

use lamport_security::tls::{ClientTls, HANDSHAKE_TIMEOUT, ServerTls, TlsError};
use tonic::transport::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};

/// The protocol the HTTP listener offers over TLS.
const HTTP1: &[u8] = b"http/1.1";

/// How a node speaks TLS. By default it does not.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Tls {
    /// How the gRPC listener speaks TLS, if it does.
    pub grpc: Option<ServerTls>,
    /// How the HTTP listener speaks TLS, if it does.
    pub http: Option<ServerTls>,
    /// How the calls this node sends on to the leader of a context speak TLS, if they do.
    /// They must where the other nodes' gRPC listeners do.
    pub internode: Option<ClientTls>,
}

impl Tls {
    /// Returns the TLS configuration of the gRPC listener, if it speaks TLS.
    pub(crate) fn grpc_config(&self) -> Result<Option<ServerTlsConfig>, TlsError> {
        let Some(grpc) = &self.grpc else {
            return Ok(None);
        };
        grpc.check()?;
        let identity = grpc.identity.read()?;
        let mut config = ServerTlsConfig::new()
            .identity(Identity::from_pem(identity.cert, identity.key))
            .timeout(HANDSHAKE_TIMEOUT);
        if let Some(authorities) = grpc.client_ca_pem()? {
            config = config
                .client_ca_root(Certificate::from_pem(authorities))
                .client_auth_optional(!grpc.require_client_auth);
        }
        Ok(Some(config))
    }

    /// Returns the TLS configuration of the HTTP listener, if it speaks TLS.
    pub(crate) fn http_config(&self) -> Result<Option<Arc<rustls::ServerConfig>>, TlsError> {
        self.http.as_ref().map(|http| http.config(&[HTTP1])).transpose()
    }

    /// Returns the TLS configuration of the calls sent on to other nodes, if they speak TLS.
    pub(crate) fn internode_config(&self) -> Result<Option<ClientTlsConfig>, TlsError> {
        let Some(internode) = &self.internode else {
            return Ok(None);
        };
        // Read the whole configuration once, so that a file that cannot be used is found
        // when the node starts, not when it first sends a call on.
        internode.config()?;
        let mut config = match internode.root_ca_pem()? {
            Some(authorities) => ClientTlsConfig::new().ca_certificate(Certificate::from_pem(authorities)),
            None => ClientTlsConfig::new().with_webpki_roots(),
        };
        if let Some(identity) = &internode.identity {
            let identity = identity.read()?;
            config = config.identity(Identity::from_pem(identity.cert, identity.key));
        }
        if let Some(name) = &internode.server_name {
            config = config.domain_name(name);
        }
        Ok(Some(config))
    }
}

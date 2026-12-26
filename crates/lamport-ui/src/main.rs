//! The standalone Lamport UI server.
//!
//! Serves the web UI and forwards its API calls to an Lamport node, or to whichever of
//! several can be reached. Configuration comes from
//! the environment:
//!
//! | Variable | Meaning | Default |
//! | --- | --- | --- |
//! | `LAMPORT_UI_UPSTREAM` | Base URL of an Lamport node's HTTP endpoints, or of several nodes of one cluster separated by commas: the UI talks to one and turns to the next when it cannot be reached. `https` URLs are reached over TLS | `http://localhost:9024` |
//! | `LAMPORT_UI_PORT` | Port the UI is served on | 8080 |
//! | `LAMPORT_UI_TLS_CERT`, `LAMPORT_UI_TLS_KEY` | PEM files of the certificate and key the UI is served with over TLS | none: no TLS |
//! | `LAMPORT_UI_UPSTREAM_CA_CERT` | PEM file of the certificate authority of the nodes' certificates | the public authorities |
//! | `LAMPORT_UI_UPSTREAM_CLIENT_CERT`, `LAMPORT_UI_UPSTREAM_CLIENT_KEY` | PEM files of the certificate and key the UI presents to nodes that require one | none |
//! | `LAMPORT_UI_AUTH_PROVIDER_URL` | URL of an OIDC identity provider (its discovery document is under it) to sign users in with; setting it turns single sign-on on | none |
//! | `LAMPORT_UI_AUTH_CLIENT_ID` | The UI's client identifier at the provider | required with the provider |
//! | `LAMPORT_UI_AUTH_CLIENT_SECRET` | The UI's client secret at the provider, for a confidential client | none: a public client |
//! | `LAMPORT_UI_AUTH_CALLBACK_URL` | Where the provider sends the browser back: `/auth/sso/callback` on this server, as browsers reach it | required with the provider |
//! | `LAMPORT_UI_AUTH_SCOPES` | Scopes asked for, separated by commas | `openid,profile,email` |
//! | `LAMPORT_UI_AUTH_USE_ID_TOKEN_AS_BEARER` | Whether the UI presents the ID token to the nodes instead of the access token: `true` or `false` | `false` |
//! | `LAMPORT_UI_AUTH_PROVIDER_CA_CERT` | PEM file of the certificate authority of the provider's certificate | the public authorities |

use std::error::Error;
use std::net::Ipv4Addr;
use std::sync::Arc;

use lamport_security::tls::{ClientTls, KeyPairFiles, ServerTls, TlsListener};
use lamport_ui::{Sso, SsoSettings};
use tokio::net::TcpListener;

/// Port the UI is served on unless configured otherwise.
const DEFAULT_PORT: u16 = 8080;

/// Node the UI talks to unless configured otherwise: a server on this machine's default port.
const DEFAULT_UPSTREAM: &str = "http://localhost:9024";

/// Reads an optional setting from `variable`: `None` if it is not set or empty.
fn optional(variable: &str) -> Option<String> {
    std::env::var(variable).ok().filter(|value| !value.is_empty())
}

/// Reads the port of the UI from the text of its variable, `text`: none without one.
///
/// Kubernetes sets the variable to an address such as `tcp://10.96.0.12:80` for a Service named
/// `lamport-ui`, and nobody means a port by that.
fn port(text: Option<&str>) -> Result<Option<u16>, String> {
    text.filter(|text| !text.starts_with("tcp://"))
        .map(|text| {
            text.parse()
                .map_err(|error| format!("LAMPORT_UI_PORT is not a port: {error}"))
        })
        .transpose()
}

/// Reads the files of a certificate and its key from `cert` and `key`, which are set
/// together or not at all.
fn key_pair(cert: &str, key: &str) -> Result<Option<KeyPairFiles>, Box<dyn Error>> {
    match (optional(cert), optional(key)) {
        (Some(certificate), Some(private)) => Ok(Some(KeyPairFiles {
            cert: certificate.into(),
            key: private.into(),
        })),
        (None, None) => Ok(None),
        _ => Err(format!("{cert} and {key} are set together or not at all").into()),
    }
}

/// Completes when the process is asked to stop: by an interrupt, or by the terminate signal
/// container runtimes send, which a container's first process ignores unless it listens.
async fn stop_signal() {
    let interrupt = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let terminate = async {
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(mut signal) => {
                    signal.recv().await;
                }
                Err(_) => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = interrupt => {}
            () = terminate => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ignored = interrupt.await;
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    lamport_security::tls::install_default_provider();
    tracing_subscriber::fmt().init();
    let upstream = optional("LAMPORT_UI_UPSTREAM").unwrap_or_else(|| DEFAULT_UPSTREAM.to_owned());
    let port = port(optional("LAMPORT_UI_PORT").as_deref())?.unwrap_or(DEFAULT_PORT);
    let upstream_tls = ClientTls {
        root_cas: optional("LAMPORT_UI_UPSTREAM_CA_CERT")
            .into_iter()
            .map(Into::into)
            .collect(),
        identity: key_pair("LAMPORT_UI_UPSTREAM_CLIENT_CERT", "LAMPORT_UI_UPSTREAM_CLIENT_KEY")?,
        server_name: None,
    };
    let sso = SsoSettings::from_env()?.map(Sso::new).transpose()?.map(Arc::new);
    let signs_in = sso.is_some();
    let router = lamport_ui::standalone_with(&upstream, sso, &upstream_tls)?;

    let mut stop = Box::pin(stop_signal());
    let listener = tokio::select! {
        // First, so that it listens for the signal before anybody can tell that it is there.
        biased;
        () = &mut stop => return Ok(()),
        listener = TcpListener::bind((Ipv4Addr::UNSPECIFIED, port)) => listener?,
    };
    tracing::info!(name: "ui.started", port, upstream = %upstream, signs_in, "serving the UI on {{port}} for {{upstream}}");
    match key_pair("LAMPORT_UI_TLS_CERT", "LAMPORT_UI_TLS_KEY")? {
        None => {
            axum::serve(listener, router).with_graceful_shutdown(stop).await?;
        }
        Some(identity) => {
            let tls = ServerTls {
                identity,
                client_cas: Vec::new(),
                require_client_auth: false,
            };
            let listener = TlsListener::new(listener, tls.config(&[b"http/1.1"])?)?;
            axum::serve(listener, router).with_graceful_shutdown(stop).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::port;

    /// Kubernetes sets `LAMPORT_UI_PORT` to such an address for a Service named `lamport-ui`.
    #[test]
    fn a_port_is_a_number_and_the_address_of_a_service_is_none() {
        assert_eq!(port(None), Ok(None));
        assert_eq!(port(Some("8081")), Ok(Some(8081)));
        assert_eq!(port(Some("tcp://10.96.0.12:80")), Ok(None));
        port(Some("ui")).unwrap_err();
    }
}

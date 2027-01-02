//! Keycloak, an identity provider, in a container.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use testcontainers_modules::testcontainers::core::IntoContainerPort as _;
use testcontainers_modules::testcontainers::runners::AsyncRunner as _;
use testcontainers_modules::testcontainers::{ContainerAsync, GenericImage, ImageExt as _};
use tokio::time::{Instant, sleep};
use tokio_rustls::rustls::crypto::ring;
use tokio_rustls::rustls::pki_types::CertificateDer;
use tokio_rustls::rustls::pki_types::pem::PemObject as _;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};

use crate::{Authority, Folder, PASSWORD, free_port};

/// The file with the certificate of the authority.
const AUTHORITY: &str = "ca.pem";

/// The longest time for a start, on a computer that runs other tests.
const START: Duration = Duration::from_secs(120);

/// An application that gets tokens from a [`Keycloak`].
#[derive(Debug, Clone, Copy)]
pub struct Application<'a> {
    /// The name that it presents, which is not the subject of its tokens.
    pub name: &'a str,
    /// The claim `permissions` of its tokens.
    pub permissions: &'a [&'a str],
    /// The claim `aud` of its tokens.
    pub audience: &'a str,
    /// The lifetime of its tokens, in seconds.
    pub lifetime: u32,
}

/// Keycloak in a container of its own, which is removed when this is dropped.
///
/// It has the realms `lamport` and `other`, which are two issuers with keys of their own. Each has the same
/// applications.
#[derive(Debug)]
pub struct Keycloak {
    container: ContainerAsync<GenericImage>,
    address: String,
    http: Client,
    authority: PathBuf,
    _folder: Folder,
}

impl Keycloak {
    /// Starts Keycloak with a certificate for `localhost`, from an authority that nobody trusts.
    ///
    /// # Panics
    ///
    /// Panics if Keycloak doesn't start, or the file of the authority can't be written.
    pub async fn start(applications: &[Application<'_>]) -> Self {
        let issuer = Authority::new();
        let certificate = issuer.issue("localhost");
        let folder = Folder::new();
        let port = free_port();
        let mut image = GenericImage::new("quay.io/keycloak/keycloak", "26.4")
            .with_mapped_port(port, 8443.tcp())
            .with_copy_to("/tmp/server.pem", certificate.certificate.into_bytes())
            .with_copy_to("/tmp/server.key", certificate.key.into_bytes())
            .with_env_var("KC_BOOTSTRAP_ADMIN_USERNAME", "admin")
            .with_env_var("KC_BOOTSTRAP_ADMIN_PASSWORD", PASSWORD);
        for name in ["lamport", "other"] {
            let file = format!("/opt/keycloak/data/import/{name}.json");
            image = image.with_copy_to(file, realm(name, applications).to_string().into_bytes());
        }
        let container = image
            .with_cmd([
                "start-dev",
                "--import-realm",
                "--https-certificate-file=/tmp/server.pem",
                "--https-certificate-key-file=/tmp/server.key",
            ])
            .start()
            .await
            .expect("the container starts");
        let started = Self {
            container,
            address: format!("https://localhost:{port}"),
            http: client(&issuer),
            authority: folder.write(AUTHORITY, issuer.pem()),
            _folder: folder,
        };
        let start = Instant::now();
        while started.status(&started.keys("other")).await != Some(StatusCode::OK) {
            assert!(start.elapsed() < START, "Keycloak takes too long to start");
            sleep(Duration::from_millis(100)).await;
        }
        started
    }

    /// The certificate of the authority, as PEM.
    #[must_use]
    pub fn authority(&self) -> &Path {
        &self.authority
    }

    /// The issuer that the tokens of `realm` name.
    #[must_use]
    pub fn issuer(&self, realm: &str) -> String {
        format!("{}/realms/{realm}", self.address)
    }

    /// The address of the keys of `realm`.
    #[must_use]
    pub fn keys(&self, realm: &str) -> String {
        format!("{}/protocol/openid-connect/certs", self.issuer(realm))
    }

    /// Returns the status of a request for `address`, or none without a response.
    pub async fn status(&self, address: &str) -> Option<StatusCode> {
        let response = self.http.get(address).send().await;
        response.ok().map(|response| response.status())
    }

    /// Returns a new token of `realm` for `application`.
    ///
    /// # Panics
    ///
    /// Panics if Keycloak refuses it.
    pub async fn token(&self, realm: &str, application: &str) -> String {
        let form = [
            ("grant_type", "client_credentials"),
            ("client_id", application),
            ("client_secret", PASSWORD),
        ];
        self.sign_in(realm, &form).await
    }

    /// Adds a key to the realm `lamport`, which signs its tokens from then on.
    ///
    /// # Panics
    ///
    /// Panics if Keycloak refuses it.
    pub async fn add_key(&self) {
        let realm = self.administer(Method::GET, "", None).await;
        let key = json!({
            "name": "added",
            "providerId": "rsa-generated",
            "providerType": "org.keycloak.keys.KeyProvider",
            "parentId": realm["id"],
            "config": { "priority": ["200"], "enabled": ["true"], "active": ["true"], "algorithm": ["RS256"] },
        });
        self.administer(Method::POST, "/components", Some(key)).await;
    }

    /// Removes every key for signatures from the realm `lamport`, except the one of [`Self::add_key`].
    ///
    /// # Panics
    ///
    /// Panics if Keycloak refuses it.
    pub async fn remove_first_key(&self) {
        let keys = "/components?type=org.keycloak.keys.KeyProvider";
        let keys = self.administer(Method::GET, keys, None).await;
        for key in keys.as_array().expect("a list") {
            if key["providerId"] == "rsa-generated" && key["name"] != "added" {
                let id = key["id"].as_str().expect("an identifier");
                self.administer(Method::DELETE, &format!("/components/{id}"), None)
                    .await;
            }
        }
    }

    /// Removes the realm `lamport`. Requests for its keys then fail.
    ///
    /// # Panics
    ///
    /// Panics if Keycloak refuses it.
    pub async fn remove_realm(&self) {
        self.administer(Method::DELETE, "", None).await;
    }

    /// Stops Keycloak, which then doesn't answer.
    ///
    /// # Panics
    ///
    /// Panics if Docker can't stop the container.
    pub async fn stop(&self) {
        self.container.stop().await.expect("Keycloak stops");
    }

    async fn sign_in(&self, realm: &str, form: &[(&str, &str)]) -> String {
        let address = format!("{}/protocol/openid-connect/token", self.issuer(realm));
        let response = self.http.post(address).form(form).send().await.expect("a response");
        let response: Value = response.json().await.expect("JSON");
        let token = response["access_token"].as_str();
        token.unwrap_or_else(|| panic!("no token: {response}")).to_owned()
    }

    /// Calls `path` of the administration of the realm `lamport`.
    async fn administer(&self, method: Method, path: &str, body: Option<Value>) -> Value {
        let form = [
            ("grant_type", "password"),
            ("client_id", "admin-cli"),
            ("username", "admin"),
            ("password", PASSWORD),
        ];
        let token = self.sign_in("master", &form).await;
        let address = format!("{}/admin/realms/lamport{path}", self.address);
        let mut request = self.http.request(method, address).bearer_auth(token);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.and_then(reqwest::Response::error_for_status);
        let body = response.expect("the request succeeds").bytes().await.expect("a body");
        if body.is_empty() {
            return Value::Null;
        }
        serde_json::from_slice(&body).expect("JSON")
    }
}

/// The file from which Keycloak creates the realm `name`.
fn realm(name: &str, applications: &[Application<'_>]) -> Value {
    let clients = applications.iter().map(|application| {
        let permissions = Value::from(application.permissions).to_string();
        json!({
            "clientId": application.name,
            "secret": PASSWORD,
            "publicClient": false,
            "serviceAccountsEnabled": true,
            "standardFlowEnabled": false,
            "attributes": { "access.token.lifespan": application.lifetime.to_string() },
            "protocolMappers": [
                {
                    "name": "permissions",
                    "protocol": "openid-connect",
                    "protocolMapper": "oidc-hardcoded-claim-mapper",
                    "config": {
                        "claim.name": "permissions",
                        "claim.value": permissions,
                        "jsonType.label": "JSON",
                        "access.token.claim": "true",
                    },
                },
                {
                    "name": "audience",
                    "protocol": "openid-connect",
                    "protocolMapper": "oidc-audience-mapper",
                    "config": { "included.custom.audience": application.audience, "access.token.claim": "true" },
                },
            ],
        })
    });
    json!({ "realm": name, "enabled": true, "clients": clients.collect::<Vec<_>>() })
}

/// A client that trusts `authority` only.
#[expect(
    deprecated,
    reason = "the replacement needs a second library for cryptography, which is built from C"
)]
fn client(authority: &Authority) -> Client {
    let mut roots = RootCertStore::empty();
    let certificate = CertificateDer::from_pem_slice(authority.pem().as_bytes()).expect("valid PEM");
    roots.add(certificate).expect("a valid certificate");
    let tls = ClientConfig::builder_with_provider(Arc::new(ring::default_provider()));
    let tls = tls
        .with_safe_default_protocol_versions()
        .expect("the versions are supported");
    let tls = tls.with_root_certificates(roots).with_no_client_auth();
    let client = Client::builder().tls_backend_preconfigured(tls);
    client.timeout(Duration::from_secs(10)).build().expect("a valid client")
}

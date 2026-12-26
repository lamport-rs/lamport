//! An identity provider for tests: it signs tokens, publishes its key in a JWKS document,
//! and makes the access control of a server that trusts it.

use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use lamport_server::Access;
use lamport_server::security::jwt::{JwtSettings, LEEWAY};
use serde_json::{Value, json};

/// Key identifier the provider signs with.
const KEY_ID: &str = "test-key";

/// An identity provider that signs tokens with an ES256 key, whose JWKS document is a file.
pub struct Issuer {
    signing: EncodingKey,
    /// Directory of the JWKS document.
    directory: PathBuf,
}

impl Issuer {
    /// Returns a provider with a key of its own.
    pub fn new() -> Self {
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("a key is generated");
        // The uncompressed point: 0x04, then x and y.
        let point = key.public_key_raw();
        let (x, y) = point[1..].split_at(32);
        let jwks = json!({ "keys": [{
            "kty": "EC", "crv": "P-256", "use": "sig", "alg": "ES256", "kid": KEY_ID,
            "x": URL_SAFE_NO_PAD.encode(x), "y": URL_SAFE_NO_PAD.encode(y),
        }]});
        let directory = std::env::temp_dir().join(format!("lamport-issuer-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&directory).expect("a directory for the keys");
        std::fs::write(directory.join("jwks.json"), jwks.to_string()).expect("the keys are written");
        Self {
            signing: EncodingKey::from_ec_pem(key.serialize_pem().as_bytes()).expect("the key is PEM"),
            directory,
        }
    }

    /// The URI of the provider's JWKS document.
    pub fn key_source(&self) -> String {
        format!("file://{}", self.directory.join("jwks.json").display())
    }

    /// How a server checks this provider's tokens, as `LAMPORT_JWT_KEY_SOURCE1` would set it.
    pub fn settings(&self) -> JwtSettings {
        JwtSettings {
            key_sources: vec![self.key_source()],
            ..JwtSettings::default()
        }
    }

    /// Returns access control by this provider's tokens.
    pub async fn access(&self) -> Access {
        Access::oidc(&self.settings()).await.expect("the settings are usable")
    }

    /// Returns a token of `subject` with `permissions`, valid for a minute.
    pub fn token(&self, subject: &str, permissions: &[&str]) -> String {
        self.sign(&json!({
            "sub": subject,
            "iat": now(),
            "exp": now() + 60,
            "permissions": permissions,
        }))
    }

    /// Returns a token of `subject` with `permissions` that a server takes for `seconds` more.
    ///
    /// Its expiry is earlier than that by what a server lets the times of a token be off by.
    pub fn taken_for(&self, subject: &str, permissions: &[&str], seconds: u64) -> String {
        self.sign(&json!({
            "sub": subject,
            "exp": (now() + seconds).saturating_sub(LEEWAY.as_secs()),
            "permissions": permissions,
        }))
    }

    /// Returns a token with `claims`, signed by this provider.
    pub fn sign(&self, claims: &Value) -> String {
        let mut header = Header::new(Algorithm::ES256);
        header.kid = Some(KEY_ID.to_owned());
        jsonwebtoken::encode(&header, claims, &self.signing).expect("the token is signed")
    }
}

impl Default for Issuer {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for Issuer {
    fn drop(&mut self) {
        let _ignored = std::fs::remove_dir_all(&self.directory);
    }
}

/// Seconds since the epoch.
pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("the clock is after the epoch")
        .as_secs()
}

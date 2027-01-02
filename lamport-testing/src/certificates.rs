//! Certificates for tests.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair, date_time_ymd};

/// A certificate authority that nobody trusts by itself.
#[derive(Debug)]
pub struct Authority(CertifiedIssuer<'static, KeyPair>);

/// A certificate and its key, as PEM.
#[derive(Debug, Clone)]
pub struct Identity {
    /// The certificate, without that of its authority.
    pub certificate: String,
    /// The private key.
    pub key: String,
}

impl Authority {
    /// Creates an authority.
    ///
    /// # Panics
    ///
    /// Never panics, because its parameters are valid.
    #[must_use]
    pub fn new() -> Self {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        Self(CertifiedIssuer::self_signed(params, key()).expect("the authority is valid"))
    }

    /// Its certificate, as PEM.
    #[must_use]
    pub fn pem(&self) -> String {
        self.0.pem()
    }

    /// Issues a certificate for `name` that is valid until the start of `year`.
    ///
    /// # Panics
    ///
    /// Panics if `name` can't be in a certificate.
    #[must_use]
    pub fn issue_until(&self, name: &str, year: i32) -> Identity {
        let mut params = CertificateParams::new([name.to_owned()]).expect("the name is valid");
        params.not_after = date_time_ymd(year, 1, 1);
        let key = key();
        let certificate = params.signed_by(&key, &self.0).expect("the certificate is valid");
        Identity {
            certificate: certificate.pem(),
            key: key.serialize_pem(),
        }
    }

    /// Issues a certificate for `name` that is valid for long.
    ///
    /// # Panics
    ///
    /// Panics if `name` can't be in a certificate.
    #[must_use]
    pub fn issue(&self, name: &str) -> Identity {
        self.issue_until(name, 2040)
    }
}

impl Default for Authority {
    fn default() -> Self {
        Self::new()
    }
}

fn key() -> KeyPair {
    KeyPair::generate().expect("a key is generated")
}

/// A folder for the files of a test, which is removed when this is dropped.
#[derive(Debug)]
pub struct Folder(PathBuf);

impl Folder {
    /// Creates an empty folder.
    ///
    /// # Panics
    ///
    /// Panics if the folder can't be created.
    #[must_use]
    pub fn new() -> Self {
        static CREATED: AtomicU32 = AtomicU32::new(0);

        let number = CREATED.fetch_add(1, Ordering::Relaxed);
        let folder = std::env::temp_dir().join(format!("lamport-{}-{number}", std::process::id()));
        std::fs::create_dir_all(&folder).expect("the folder is created");
        Self(folder)
    }

    /// The path of the file `name`, which can be missing.
    #[must_use]
    pub fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    /// Writes the file `name`, and returns its path.
    ///
    /// # Panics
    ///
    /// Panics if the file can't be written.
    pub fn write(&self, name: &str, contents: impl AsRef<[u8]>) -> PathBuf {
        let path = self.path(name);
        std::fs::write(&path, contents).expect("the file is written");
        path
    }
}

impl Default for Folder {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        // A file that is left is in the folder for temporary ones.
        let _left = std::fs::remove_dir_all(&self.0);
    }
}

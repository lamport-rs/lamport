//! Turso databases in a file.

use std::path::{Path, PathBuf};

use lamport_persistence::{AppendSettings, Database, Error, Store};

/// A folder for one test, which is removed when the test ends.
struct Folder(PathBuf);

impl Folder {
    fn new(test: &str) -> Self {
        let path = std::env::temp_dir().join(format!("lamport-{test}-{}", std::process::id()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn file(&self) -> PathBuf {
        self.0.join("lamport.db")
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _best_effort = std::fs::remove_dir_all(&self.0);
    }
}

async fn open(path: &Path) -> Result<Store, Error> {
    let database = Database::Embedded {
        path: Some(path.to_owned()),
    };
    Store::open(&database, AppendSettings::default()).await
}

#[tokio::test]
async fn turso_keeps_the_contexts_of_a_file() {
    let folder = Folder::new("kept");
    let store = open(&folder.file()).await.unwrap();
    for name in ["invoices", "orders"] {
        store.create_context(name).await.unwrap();
    }
    store.delete_context("invoices").await.unwrap();
    drop(store);
    assert_eq!(
        open(&folder.file()).await.unwrap().contexts().await.unwrap(),
        ["orders"]
    );
}

#[tokio::test]
async fn turso_refuses_a_file_that_is_open() {
    let folder = Folder::new("open");
    let store = open(&folder.file()).await.unwrap();
    let refused = open(&folder.file()).await.unwrap_err();
    assert!(
        refused.to_string().ends_with("another process has it open"),
        "{refused}"
    );
    drop(store);
    open(&folder.file()).await.unwrap();
}

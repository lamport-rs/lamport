//! Generates the gRPC types from the contract in `proto/`.

use std::error::Error;
use std::path::PathBuf;

fn main() -> Result<(), Box<dyn Error>> {
    let root = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?).join("../proto");
    let files = [
        "admin/v1/contexts",
        "commands/v1/commands",
        "common/v1/errors",
        "common/v1/values",
        "events/v1/events",
        "queries/v1/queries",
        "snapshots/v1/snapshots",
        "subscriptions/v1/subscriptions",
    ];
    let files = files.map(|name| root.join(format!("lamport/{name}.proto")));
    println!("cargo:rerun-if-changed={}", root.display());

    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    // The codec finds a message in the contract by its name.
    config.enable_type_names();
    tonic_prost_build::configure()
        // The clients are for tests. They need no transport of their own.
        .build_transport(false)
        .codec_path("crate::codec::Codec")
        .file_descriptor_set_path(PathBuf::from(std::env::var("OUT_DIR")?).join("contract.bin"))
        .compile_with_config(config, &files, &[root])?;
    Ok(())
}

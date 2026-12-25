//! Generates the gRPC types from the contracts in `proto/`.

use std::error::Error;
use std::path::PathBuf;

fn main() -> Result<(), Box<dyn Error>> {
    let proto_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?).join("proto");
    let contracts = ["events.proto", "subscriptions.proto"].map(|name| proto_dir.join(name));
    for contract in &contracts {
        println!("cargo:rerun-if-changed={}", contract.display());
    }

    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);

    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .compile_with_config(config, &contracts, &[proto_dir])?;
    Ok(())
}

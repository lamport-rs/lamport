//! Generates the types of the protocol between nodes from `proto/gateway.proto`.

use std::error::Error;
use std::path::PathBuf;

fn main() -> Result<(), Box<dyn Error>> {
    let proto_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?).join("proto");
    let gateway = proto_dir.join("gateway.proto");
    println!("cargo:rerun-if-changed={}", gateway.display());

    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);

    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .compile_with_config(config, &[gateway], &[proto_dir])?;
    Ok(())
}

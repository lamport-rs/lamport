//! Generates the stored record types from `proto/record.proto`.

use std::error::Error;
use std::path::PathBuf;

fn main() -> Result<(), Box<dyn Error>> {
    let proto_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?).join("proto");
    let record = proto_dir.join("record.proto");
    println!("cargo:rerun-if-changed={}", record.display());

    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);

    tonic_prost_build::configure()
        .build_client(false)
        .build_server(false)
        .compile_with_config(config, &[record], &[proto_dir])?;
    Ok(())
}

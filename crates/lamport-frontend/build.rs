//! Generates the gRPC types from the vendored contracts in `proto/`.

use std::error::Error;
use std::path::PathBuf;

fn main() -> Result<(), Box<dyn Error>> {
    let proto_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?).join("proto");
    let protos = [
        "common",
        "control",
        "event",
        "dcb",
        "persistent-streams",
        "admin",
        "command",
        "query",
    ]
    .map(|name| proto_dir.join(format!("{name}.proto")));
    for proto in &protos {
        println!("cargo:rerun-if-changed={}", proto.display());
    }

    let mut config = tonic_prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);

    tonic_prost_build::configure()
        .build_client(true)
        .build_server(true)
        .compile_with_config(config, &protos, &[proto_dir])?;
    Ok(())
}

#!/usr/bin/env bash
# Builds Lamport's image for the connector's tests: `lamport:connector-test` by
# default.
#
#   tests/connector-acceptance/server/build.sh [TAG]
#
# The binary is built in release mode in the Rust image, its build output and the crates it
# downloads kept in Docker volumes (a bind mount from macOS can corrupt the compiler's
# metadata), and stripped into target/connector-acceptance/image with the files of this folder.
set -euo pipefail

root="$(cd "$(dirname "$0")/../../.." && pwd)"
tag="${1:-lamport:connector-test}"
context="$root/target/connector-acceptance/image"
mkdir -p "$context"

docker run --rm \
  -v "$root:$root" -w "$root" \
  -v lamport-cargo:/usr/local/cargo/registry \
  -v lamport-target:/target -e CARGO_TARGET_DIR=/target \
  rust:1.99-bookworm \
  sh -c "cargo build --release --locked -j ${BUILD_JOBS:-4} -p lamport-server && \
    objcopy --strip-debug /target/release/lamport '$context/lamport'"

cp "$root/tests/connector-acceptance/server/"{Dockerfile,entrypoint.sh} "$context/"
docker build --quiet -t "$tag" "$context" >/dev/null
echo "built $tag"

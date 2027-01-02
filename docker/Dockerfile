# The image of the server. To build it, from the root of the repository:
#
#   docker build -f docker/Dockerfile -t lamport-server .
#
# The server runs as user 65532, so files that are mounted into the container must be readable by that
# user. The image has no shell.
#
# The base images are named by the digest of their list for all architectures. To look up a newer one:
#
#   docker buildx imagetools inspect rust:1.101-bookworm
#   docker buildx imagetools inspect gcr.io/distroless/cc-debian13:nonroot

# The version in rust-toolchain.toml. With another one here, the build downloads that version.
FROM rust:1.101-bookworm@sha256:2c873f08f668851095c2df73442a1a3097ba696d5a3ad46b05b52b69cf6b2e19 AS build
WORKDIR /src
# Read by cargo. Without a value, the setting in Cargo.toml applies.
ARG CARGO_PROFILE_RELEASE_LTO
# Backtraces still name functions without debug information.
ENV CARGO_PROFILE_RELEASE_DEBUG=0
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p lamport-server \
    && cp target/release/lamport /usr/local/bin/ \
    && mkdir /data

FROM gcr.io/distroless/cc-debian13:nonroot@sha256:147226966a55b5d45e282d5c504872f2b0abcc2ef2a3a7eba44f8e175f872bdd
LABEL org.opencontainers.image.source="https://github.com/lamport-rs/lamport" \
      org.opencontainers.image.licenses="FSL-1.1-MIT"
# For the database file of a development server.
COPY --from=build --chown=65532:65532 /data /data
COPY --from=build /usr/local/bin/lamport /usr/local/bin/lamport
COPY LICENSE.md /usr/share/doc/lamport/
EXPOSE 19780 19782
ENTRYPOINT ["lamport"]

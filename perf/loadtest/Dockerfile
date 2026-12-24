# The load generator as an image, for machines where it cannot be pinned beside the target
# on the host: with Docker Desktop the target runs in a virtual machine, and a load generator
# on the host would reach it through the port forwarding of that machine. Built from the
# repository root:
#
#   docker build -f perf/loadtest/Dockerfile -t lamport-loadtest .
#
# The image has a shell, which the load generator runs the commands it is given with, and the
# certificate authorities, which its HTTP client loads when it starts.

FROM rust:1.99-bookworm AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p lamport-loadtest \
    && cp target/release/lamport-loadtest /usr/local/bin/ \
    && strip --strip-debug /usr/local/bin/lamport-loadtest

FROM ubuntu:24.04
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /usr/local/bin/lamport-loadtest /usr/local/bin/lamport-loadtest
ENTRYPOINT ["lamport-loadtest"]

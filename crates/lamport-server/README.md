# lamport-server

The Lamport server binary. It opens its database, then serves gRPC and HTTP until it is told to stop: PostgreSQL for a node of a deployment or a cluster (`lamport`), or Turso in the process for a development server (`lamport start-dev [--db-file PATH]`), which is one process and never part of a cluster.

Its configuration is the environment; `src/main.rs` lists every variable. Access control is open by default, by shared tokens (`LAMPORT_ACCESS_TOKEN`, `LAMPORT_ADMIN_TOKEN`) for development and tests, or by the roles in tokens of an OIDC identity provider (`LAMPORT_AUTH_*`, `LAMPORT_JWT_*`). TLS, mutual TLS, and TLS between the nodes are configured with `LAMPORT_TLS_*`, and the web UI's sign-in with `LAMPORT_UI_AUTH_*`.

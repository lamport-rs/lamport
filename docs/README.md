# Lamport Server Documentation

This folder documents the internals of the Lamport server for contributors and other engineers.

## Architecture (`/architecture`)

Server components and design decisions: storage, clustering, leadership, messaging and security. Start with the
[overview](./architecture/README.md).

## Development (`/development`)

Guides for contributors: [testing](./development/testing.md) and [adding an RPC](./development/new-rpcs.md).
[`CONTRIBUTING.md`](../CONTRIBUTING.md) covers building, branches and commits.

## Administration (`/admin`)

[Configuration](./admin/configuration.md) of a server, and [PostgreSQL](./admin/postgresql.md) requirements, supported
connection poolers, and data loss on failover.

## Diagrams

Architecture diagrams are [D2](https://d2lang.com) files in `_assets`, stored next to the rendered SVG files. In this
folder, `make install-d2` installs the renderer, [d2-rs](https://github.com/nelsonjchen/d2-rs), and `make` renders
the diagrams that changed. All other diagrams are written in Mermaid inside the pages.

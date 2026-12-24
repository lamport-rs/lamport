# Changelog

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- Event store with DCB on PostgreSQL
- Snapshots
- Persistent streams
- Event processor administration
- Web UI
- Development server without PostgreSQL (`start-dev`)
- Access tokens, OIDC, and TLS, to PostgreSQL included
- Prometheus metrics and OpenTelemetry export
- Health checks for containers
- Command bus: subscription, routing by key and load factor, permits, priorities
- Commands across nodes: handlers reached whichever node they are connected to
- Commands remembered by their identifier: a command answered with success and sent again gets the
  same answer and is not handled again (`LAMPORT_COMMAND_RETENTION_MS`, 24 hours)
- A command's events appended once: the append a handler makes records its command in the same
  statement, by the events' `causationId` or the request metadata `lamport-command-id`
- Query bus on one node: queries to one handler per application, streamed responses with permits,
  subscription queries

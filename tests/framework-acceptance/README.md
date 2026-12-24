# Axon Framework acceptance

Shows with a real Axon Framework 5 application what the Rust tests show with a played client: a
command's events are stored once, and a command whose handler stopped after its append is not run
again. The application configures nothing but the server's address.

```bash
tests/framework-acceptance/run.sh
```

The script starts PostgreSQL in a container and a Lamport node from this checkout, plays the
application against them, and removes both. It needs Docker, Java 21 or later, and Maven. Logs go
to `target/framework-acceptance`.

## What it plays

| Step | Expected |
| --- | --- |
| Handler appends, then halts before it answers | Sender gets success without a result; one event stored |
| Same command sent again, to a handler that stays | Success without a result; handler not called; one event stored |
| A new command | Handled; its result returned; two events stored |
| That command sent again | Same result; handler not called; two events stored |

## Why it holds

Axon Framework gives every event it publishes the identifier of the message that caused it, in the
metadata `causationId`. A command handler's events therefore carry the command's identifier, and
Lamport records the command in the statement that stores them. This is a default of the framework
(`MessageOriginProvider`). An application that changes it has to name the command itself, in the
request metadata `lamport-command-id`.

## Versions

| Part | Version |
| --- | --- |
| Axon Framework | 5.0.5 (`pom.xml`), Apache License 2.0 |
| Connector the framework brings | `axonserver-connector-java` 2025.2.2 |
| Last run | 2026-12-24, all steps as expected |

The script is not part of `cargo test` or CI: it needs Java, and downloads the framework from Maven
Central on its first run. The framework's update checker, which reports to AxonIQ, is turned off for
the run.

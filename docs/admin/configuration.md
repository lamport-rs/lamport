# Configure a server

<!-- Generated from lamport-config: start -->

| Setting | Description | Default | Range |
| --- | --- | ---: | --- |
| `listen.grpc_port`<br>`LAMPORT_GRPC_PORT` | Port for gRPC, on every network interface | 19780 | 1 to 65535 |
| `commands.timeout_ms`<br>`LAMPORT_COMMAND_TIMEOUT_MS` | Longest time from the arrival of a command to its result, in milliseconds | 300000 | 1 to 31536000000 |
| `limits.connections`<br>`LAMPORT_LIMIT_CONNECTIONS` | Open connections | 1000 | 1 to 4294967295 |
| `limits.receiving_bytes`<br>`LAMPORT_LIMIT_RECEIVING_BYTES` | Bytes of incomplete messages from clients | 268435456 | At least 4194304 |
| `limits.sending_bytes`<br>`LAMPORT_LIMIT_SENDING_BYTES` | Bytes of large messages that clients have not read | 268435456 | At least 4194304 |
| `limits.waiting_call_bytes`<br>`LAMPORT_LIMIT_WAITING_CALL_BYTES` | Bytes of commands that wait for a handler | 268435456 | At least 1 |
| `limits.subscriptions`<br>`LAMPORT_LIMIT_SUBSCRIPTIONS` | Subscriptions of handlers to command names | 10000 | At least 1 |
| `shutdown.drain_ms`<br>`LAMPORT_SHUTDOWN_DRAIN_MS` | Time for handlers to answer the commands that they received, in milliseconds | 10000 | 1 to 31536000000 |

<!-- Generated from lamport-config: end -->

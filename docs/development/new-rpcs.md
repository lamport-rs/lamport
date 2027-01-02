# Adding new RPCs

Follow these steps to add an RPC to the [protocol](../architecture/protocol.md):

1. **Contract**: add the RPC to the package of its subject in `proto/`. For a new subject, create a new package and
   service. `buf lint` checks the files. Start a new file with `// SPDX-License-Identifier: MIT`. Set its options
   `java_multiple_files` to `true` and `java_package` to `rs.` followed by the proto package, such as
   `rs.lamport.events.v1`. A test fails if a file of the contract has other values.
2. **Node role**: declare which [node role](../architecture/node-roles.md) processes the call, or that all nodes process
   it.
3. **Access**: declare what the RPC requires in the function `need` in `lamport-frontend/src/access.rs`: an access and a
   [role](../architecture/security.md#roles) in the context of the call. For an RPC that is not about that context,
   declare `Need::Known`, and check the role and its scope in the service. Without a declaration, the server rejects the
   call, and a unit test fails.
4. **Limits**: before the request is decoded, count the entries of every repeated field and reject a request that
   exceeds the limit. Add a [setting](../architecture/configuration.md#declaring-a-setting) for a limit that operators
   may have to change. State a fixed limit in the contract. List both kinds in [Flow
   control](../architecture/flow-control.md).
   - **Response**: return it with `send::respond`, or with `send::respond_in_batches` if several messages are in memory
     at once. The limit on unread messages doesn't apply to any other response.
   - **Stream of a client**: take its messages with `Inbound::of`. The `Streaming` of the gRPC library is empty.
   - **Message above 4 MiB**: only `Append` accepts one. `receive::limit` passes its message on as `Inbound`, and the
     request of the gRPC library is empty.
   - **Shutdown**: keep a token of `Frontend::running` until the client has read the response, as `send::respond_once`
     does. A [shutdown](../architecture/health.md#shutdown) waits only for calls with a token. Take no token for an
     event stream, a live query or a call that manages contexts. End an event stream with `NODE_STOPPING` when
     `Frontend::ended` is cancelled.
   - **Expired token**: pass a stream of responses through `Expiry::end`. A call that takes its messages with
     `Inbound::of` ends by itself. Hold the call open in `keycloak_tokens_end_each_call_with_a_stream_of_responses`,
     which fails for a method that it doesn't know.
   - **Context**: read it with `request::context`, which rejects a call without the metadata. Calls that manage contexts
     take it from the message.
   - **Deleted context**: watch the context of a stream of a handler or a consumer with `EventStore::watch`, and end the
     stream with `CONTEXT_MISSING` when the context is deleted.
   - **New events**: begin an `EventStore::watch_appends` before the first read, and read again after each change. Pass
     the `context_id` of the first page to each later read, which then fails with `CONTEXT_MISSING` after a deletion.
5. **Outcomes and failures**: return expected outcomes in the response. Assign each failure a reason from the contract.
6. **Leader**: send writes through leader [forwarding](../architecture/leadership.md#forwarding), and make them safe to
   retry.
7. **Audit log**: write an entry if the RPC changes the configuration of the system, such as a context, a
   subscription or leadership. For a change of a subscription, declare the RPC as `Need::Change`, and call
   `Caller::changes` once the request is valid and before the change. For a context, call `Caller::administers`, which
   checks the role and writes the entry.
8. **Metrics**: every RPC in the contract is [counted and timed](../architecture/observability.md#calls) without further
   code. `fails_without_context` in `lamport-frontend/src/calls.rs` must match the RPC only if it always fails with
   `CONTEXT_MISSING` in a context that doesn't exist. It matches `Handle`, and every RPC of `EventsService`,
   `SnapshotsService` and `SubscriptionsService`. Add each other metric as a constant with a description in
   `lamport_telemetry::names`, and to the page on [observability](../architecture/observability.md). Record it in
   `lamport-e2e-tests/tests/metrics.rs`, where a test compares that page with the metrics of a running server.
9. **Traces**: every call has a [span](../architecture/observability.md#traces) without further code. Add an RPC
   whose calls stay open to `LONG` in `lamport-frontend/src/calls.rs`, so that its span ends with the first response.
   Run work in a task of its own with `lamport_telemetry::trace::carry` to keep it in the trace. Never add the contents
   of a message to a span.
10. **Tests**: write unit tests for the logic and an end-to-end test for all behavior visible to clients. Test each
    limit at its maximum and just above it.
11. **JSON API**: add the same operation to the JSON API if it is an administrative operation.

# Commands

A command is a request to an application to perform an action. The command bus routes each command to one handler,
which can be connected to any node, and returns the outcome to the sender.

## Concepts

### Handler and permit

A handler subscribes to command names and grants permits for the number of commands it accepts. Each delivered command
uses one permit. Without a permit, commands are queued for the handler. A handler can add and remove subscriptions and
grant permits at any time. A handler with too many [unanswered
deliveries](./flow-control.md#limits-on-a-handler-stream) receives no further command. A delivered command can stop
counting without an answer once `LAMPORT_COMMAND_TIMEOUT_MS` has passed since its arrival.

A handler can connect only if its [context](./contexts.md#handlers-of-a-context) exists. The deletion of the context
disconnects the handler.

Each instance of an application needs its own handler name. While a client replaces a stream, two streams have the same
handler name. If both subscribe to the same command, the stream that subscribed last receives the commands.

### Routing key

Commands with the same routing key are routed to the same handler, as long as the subscribed handlers and their load
factors don't change and the nodes can reach each other. A command without a routing key is routed by its identifier.

The bus uses weighted rendezvous hashing, so every node selects the same handler. The weight is the load factor of the
subscription, 100 by default and at most 10,000. On average, a handler with the load factor 200 receives twice as many
routing keys as a handler with 100.

### Outcome

| Outcome | Meaning |
| --- | --- |
| Done | Command completed |
| Refused | Rejected by a rule of the application |
| Failed | Reported by the handler as not completed |
| Not run | Not delivered to a handler |
| Unknown | Delivered or possibly delivered, no result received |

The outcomes "not run" and "unknown" have a reason:

| Outcome | Reason | Cause |
| --- | --- | --- |
| Not run | `NO_HANDLER` | No handler of the context subscribed to the name |
| Not run | `TOO_MANY_WAITING` | [Limit](./flow-control.md#limits-on-queued-data) on queued commands reached, for the handler or the node |
| Not run | `NO_PERMIT_IN_TIME` | Command still queued at its timeout |
| Unknown | `HANDLER_LOST` | Handler disconnected, or its node shut down, before it answered |
| Unknown | `TIME_UP` | No answer before the timeout. The handler may still be working |

## Dispatch

1. The sender's node selects a handler from the handlers of all nodes.
2. If the handler is connected to another node, the sender's node forwards the command to that node. The second node
   delivers the command to the selected handler or returns it.
3. The command is queued by priority until the handler has a permit.
4. The handler returns a result, and the sender receives the outcome. A handler reports a command as done only after
   its events are stored.

If a handler unsubscribes from a name, its queued commands of that name are routed to another handler. They are not run
if no handler is available, or if the queue of the new handler is full. The handler finishes the delivered ones.

If a handler disconnects, the outcome depends on whether the command was delivered:

| Command | Result |
| --- | --- |
| Queued | Routed to another handler, or not run, as after an unsubscribe |
| Delivered | Outcome unknown. The handler may have stored events |

### Closing a handler stream

A handler stream is closed when its node shuts down, or when the client replaces it with a stream to another node or
with a new token:

1. The node removes the handler from the [registry](./clustering.md#handler-registry), so the stream gets no new
   commands or queries.
2. Commands that are queued for this stream are routed to other handlers immediately. Queued queries are not routed to
   other handlers. If the client replaces the stream, they stay queued for the old one, which still receives them if it
   has permits. At a shutdown, their calls fail with `NODE_STOPPING`.
3. The handler finishes what it has already received, and the stream ends. At a shutdown, the time for this is
   [limited](./health.md#shutdown). Commands without an answer by then have an unknown outcome, and delivered queries
   that aren't completed end as [unanswered](./queries.md#outcome). Open live queries don't keep the stream open.

If a command has no handler left because the node shuts down, the call fails with `NODE_STOPPING` in place of the
outcome "not run". The command was not delivered, and the sender can send it to another node.

## Time limits

The default timeout of a command is 10 seconds. A sender can set a different timeout, by default up to 5 minutes
(`LAMPORT_COMMAND_TIMEOUT_MS`, at most one year). If the setting is shorter than 10 seconds, it is also the default
timeout. A command that is still queued at the timeout is removed from the queue. A handler that
already received the command is not interrupted, and its late result is discarded. A command whose sender cancels the
call is treated like a command at its timeout.

Nodes send the remaining time to each other as a duration, because their clocks can differ.

## Identifier

A node rejects a command if another command of the context with the same identifier is still running on that node. A
delivered command counts as running until its handler returns a result or disconnects, also after its timeout or a
cancellation by the sender. It counts as running for at most `LAMPORT_COMMAND_TIMEOUT_MS` after its arrival.

Nodes don't share these identifiers. If the same command is sent to two nodes at once, it is handled twice, so handlers
must tolerate duplicates.

### Repeating a command

| Result of the call | Repeating the command |
| --- | --- |
| Done, refused | Not needed |
| Failed | Can succeed. The first call may have stored events. Send the same identifier |
| Not run, or a gRPC status with a [reason](./protocol.md#answers-and-failures) other than `INTERNAL` | Safe. The call delivered nothing |
| Unknown, the reason `INTERNAL`, or a gRPC status without a reason | Can run the command twice. Send the same identifier |

- **The same identifier doesn't prevent a second run.** The events are stored once only if the handler gives each
  append its own write identifier, derived from the command identifier, and the repetition appends within 10 minutes of
  the first append. See [Append receipts](./event-store.md#append-receipts).
- **`COMMAND_ID_TAKEN`**: the node that received the first call rejects the repetition for as long as the first command
  [counts as running](#identifier). The sender waits and tries again.
- **An accepted repetition doesn't show that the first run has ended.** A handler can still be working after it
  disconnected or after `LAMPORT_COMMAND_TIMEOUT_MS`, and nodes don't share identifiers.
- **Each result describes one call.** A repetition that isn't run says nothing about an earlier call with an unknown
  outcome.

## Design decisions

### Commands are not stored

- **Benefit**: commands don't use the database, so the database doesn't limit their throughput.
- **Cost**: a command that is sent again is handled again. If the first handler stored its events and disconnected
  before it returned a result, the events can be stored twice. An append with a write identifier derived from the
  command identifier prevents this for 10 minutes after the append. See [Append
  receipts](./event-store.md#append-receipts).
- **Alternative**: durable commands that complete after the sender disconnects. Rejected: events are the durable queue
  of Lamport, and a process with several commands (a saga) belongs in a workflow engine such as Temporal. Lamport also
  has no calls to look up, cancel or list commands.

### Permits granted by the handler

- **Benefit**: a handler can change its capacity and its command names without a new stream. Handlers of commands and
  [queries](./queries.md#permit-and-room) use the same model.
- **Cost**: client libraries must grant permits continuously. Once its permits are used, a handler receives no further
  commands, and the node sends it no error.

### The sender's node selects the handler

- **Reason**: a command is forwarded between nodes at most once per handler, and forwarding loops can't occur.
- **Cost**: every node with the [role](./node-roles.md) `messaging` needs the registrations of all handlers. See
  [Handler registry](./clustering.md#handler-registry).

### Separate outcome for unknown results

- **Reason**: when a handler is lost, the sender can't assume that the command failed.
- **Cost**: after an unknown outcome, the sender can't determine whether the command ran or is still running. See
  [Repeating a command](#repeating-a-command).

## Related reading

- [Queries](./queries.md)
- [Clustering](./clustering.md): handler registry, calls between nodes
- [Observability](./observability.md): metrics for queue time and handling time

# Queries

A query requests data from an application. The query bus routes each query to one handler, which can be connected to
any node, and streams the results to the sender. A live query stays open and also streams updates.

## Concepts

### Query

A query is answered by one handler, with any number of results, including none. Queries have names, and queries with
the same name are distributed in turn across all handlers registered for that name.

### Live query

A live query returns the current results, followed by the updates that handlers send. All handlers of the name
participate, including handlers that connect later.

### Permit and room

A handler subscribes to query names and grants permits for the number of queries it accepts. Each delivered query uses
one permit. Without a permit, queries are queued for the handler.

Each delivered query includes room for 16 results. The handler receives room for one more result whenever the sender
takes one from the node. The end of a query needs no room.

Receiving a live query for updates uses no permit. The query for its current results uses one, like any query. Updates
need no room.

A handler can connect only if its [context](./contexts.md#handlers-of-a-context) exists. The deletion of the context
disconnects the handler.

Two streams with the same handler name are two handlers, and both receive queries.

### Outcome

| Outcome | Meaning |
| --- | --- |
| Done | All results returned |
| Refused | Rejected by a rule of the application |
| Failed | Reported by the handler as not completed |
| Not run | Not delivered to a handler |
| Unanswered | Delivered, but not completed by the handler. Results can have arrived before |

A live query ends with the same outcomes. "Done" then means that a handler completed the updates.

The outcomes "not run" and "unanswered" have a reason:

| Outcome | Reason | Cause |
| --- | --- | --- |
| Not run | `NO_HANDLER` | No handler of the context subscribed to the name |
| Not run | `TOO_MANY_WAITING` | [Limit](./flow-control.md#limits-on-queued-data) reached: queued queries of the handler, or queued data of the node, which includes open live queries |
| Not run | `NO_PERMIT_IN_TIME` | Query still queued at its timeout |
| Not run | `HANDLER_LOST` | Handler disconnected while the query was queued |
| Unanswered | `HANDLER_LOST` | Handler disconnected, or its node shut down, before it completed the query |
| Unanswered | `TIME_UP` | No further result and no end before the timeout |

`QUERY_ID_TAKEN`, `LEFT_UNREAD` and `NODE_STOPPING` are gRPC statuses in place of an outcome. For these and the other
failures, see [Answers and failures](./protocol.md#answers-and-failures).

## Asking

1. The bus selects the next handler of the name.
2. The query is queued by priority, then by arrival, until the handler has a permit.
3. The handler sends results, and the node streams them to the sender in the same order.
4. The handler ends the query, and the sender receives the outcome after the last result.

A query stays with its handler. If the handler disconnects, neither its queued nor its delivered queries are routed to
another handler. The sender can repeat the query, because queries don't change state.

If a handler unsubscribes from a name, the queries of that name that are already queued for it stay in its queue. The
handler still receives them if it has permits.

If the sender cancels the call, a queued query is removed from the queue, and the handler of a delivered query is
notified.

### Time limits

The timeout applies to each result, not to the whole query. The first period starts when the query arrives at the node
and includes the time in the queue. A new period starts with each result. The default is 10 seconds. A sender can set a
different timeout, by default up to 5 minutes (`LAMPORT_QUERY_TIMEOUT_MS`, at most one year). If the setting is shorter
than 10 seconds, it is also the default timeout. For a live query, the timeout ends with the current results.

The timeout doesn't run while the handler has no room because the node holds 16 results that the sender hasn't taken.
Such a query stays open until the sender reads, cancels the call or disconnects, or until a [limit on unread
results](./flow-control.md#limits-on-unread-query-results) ends the query.

### Identifier

A node rejects a query with `QUERY_ID_TAKEN` if another query of the context with the same identifier is open on that
node. A query is open until its sender has received the end or its call has ended. A handler can still be working on the
query at that time. Queries and live queries share the identifiers.

## Watching

```mermaid
sequenceDiagram

participant sender as Sender
participant bus as Query bus
participant all as All handlers of the name
participant one as One handler

sender->>bus: open live query
bus->>all: live query started
bus->>one: query for current results
one-->>bus: results
bus-->>sender: results, then end of current results
all-->>bus: updates
bus-->>sender: updates
```

The bus announces the live query to the handlers before it requests the current results, so updates sent between the
two steps are normally not lost. There are two exceptions:

- **Handler on an unreachable node**: the server waits about one second for that node and then requests the results.
- **Handler that reads its stream slowly**: the server doesn't wait until each handler has received the announcement.

The bus keeps updates that arrive before the end of the current results, and sends them to the sender after it.

An update can repeat data that the results already contain. Updates must therefore contain the new state, not the
change. A handler must send an update only after queries can return the new state. Otherwise, a live query that opens
after the update can return the old state, and doesn't receive the update.

Updates are not stored. Updates can be missing after a handler disconnects, until a slow handler has received the
announcement, or while the node of a handler is unreachable. The sender receives no notification in these cases.

A live query can be silent for a long time. The client must therefore send [keepalive
pings](./protocol.md#client-keepalive) to detect a lost connection.

### Handlers of a live query

| Handler | Effect on open live queries of the name |
| --- | --- |
| Subscribes to the name | Receives each live query that it doesn't have yet, and can send updates |
| Unsubscribes from the name | Keeps its live queries, and can still send updates |
| Disconnects while it has the query for the current results, queued or delivered | That live query ended with `HANDLER_LOST` |
| Disconnects in any other case | Live queries stay open, also without any handler |
| Completes the updates of a live query | Live query ended for the sender and for all handlers |

A handler that doesn't read its stream doesn't delay the updates of other handlers, and doesn't receive live queries
that ended in the meantime. A query for current results can still be queued for it until the timeout. A handler that
opens a new stream receives the open live queries again when it subscribes to their names.

### End of a live query

| Cause | Sender receives |
| --- | --- |
| Handler completed the updates | Remaining results and updates, then the outcome of the handler |
| Query for the current results ended with another outcome than "done" | That outcome, without updates |
| Sender cancelled the call | Nothing |
| [Limit on unread results](./flow-control.md#limits-on-unread-query-results) or [on unread messages](./flow-control.md#limits-on-unread-messages) exceeded | `LEFT_UNREAD` |
| Node shut down before the end of the current results | `NODE_STOPPING` immediately |
| Node shut down after the end of the current results | `NODE_STOPPING`, after the node has finished its other calls or after `LAMPORT_SHUTDOWN_DRAIN_MS` |

The handlers that received the live query are notified of its end, except the handler that completed the updates. They
can have sent updates before the notification arrives, and the node ignores these.

A live query has no timeout after the current results. The node keeps the query in memory for handlers that connect
later. The [limits on queued data](./flow-control.md#limits-on-queued-data) and the [limit on
calls](./flow-control.md#limits-on-connections) apply until the live query ends.

## Design decisions

### Queries are not stored

- **Reason**: queries don't change state, so repeating a query is always safe.
- **Cost**: queries can't deliver data reliably. Data that must be delivered belongs in an event,
  delivered through a [subscription](./subscriptions.md).

### One handler per query

- **Benefit**: the sender doesn't have to merge results from several handlers.
- **Cost**: querying several applications requires several queries.

### Handlers take turns

- **Benefit**: the selection is predictable and needs no measurement of the handlers. Each name has its own turn, so an
  application that always sends the same queries in the same order still uses all handlers.
- **Cost**: a query can wait for a busy handler while another handler of the name is free.

### No retry on another handler

- **Reason**: with a retry by the server, a query that crashes its handler could crash all handlers in sequence. The
  sender can repeat a query at any time.
- **Cost**: the restart of a handler is visible to senders. A query that the handler hasn't completed when it
  disconnects fails, and the sender must repeat it. A handler that stops as planned unsubscribes first and completes
  the queries that it still receives. It can't detect whether more queries are queued for it.

### No recovery of lost updates

- **Benefit**: a slow or disconnected sender doesn't cause updates to accumulate on the server without a limit.
- **Cost**: updates can be lost without a notification. A sender that needs complete state must therefore repeat the
  query periodically.

## Related reading

- [Commands](./commands.md)
- [Flow control](./flow-control.md): limits for unread results and updates

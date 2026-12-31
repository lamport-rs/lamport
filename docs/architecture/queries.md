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

A handler grants permits for the number of queries it accepts. Each query includes room, the number of results that
the handler may send. The handler receives more room as the sender reads results.

## Asking

A query is queued by priority until its handler grants a permit. If the handler is lost, the behavior depends on its
progress:

| Handler lost | Result |
| --- | --- |
| Before delivery of the query | Routed to another handler |
| Before the first result | Routed to one other handler, once, with the remaining time |
| After a result | Ended with an error |

The timeout applies to each result, not to the whole query. The default is 10 seconds. A sender can set a different
timeout, by default up to 5 minutes (`LAMPORT_QUERY_TIMEOUT_MS`). After the first result, the timeout for each further
result starts only when the sender has room for it. The node ends a call with an error if the sender reads
nothing for `LAMPORT_QUERY_TIMEOUT_MS`.

## Watching

```mermaid
sequenceDiagram

participant client as Client
participant bus as Query bus
participant all as All handlers of the name
participant one as One handler

client->>bus: open live query
bus->>all: live query started
bus->>one: query for current results
one-->>bus: results
bus-->>client: results, then end of current results
all-->>bus: updates
bus-->>client: updates
```

The bus announces the live query to the handlers before it requests the current results, so updates sent between the
two steps are normally not lost. The exception is a handler on an unreachable node: the server waits about one second
for that node and then requests the results. An update can repeat data that the results already contain. Updates must
therefore contain the new state, not the change.

Updates are not stored. The client is notified when a handler connects or disconnects, because updates can be missing
from that point. An update is lost without a notification if the node of its handler is unreachable.

## Design decisions

### Queries are not stored

- **Reason**: queries don't change state, so retrying a query is always safe.
- **Cost**: queries can't deliver data reliably. Data that must be delivered belongs in an event,
  delivered through a [subscription](./subscriptions.md).

### One handler per query

- **Benefit**: the sender doesn't have to merge results from several handlers.
- **Cost**: querying several applications requires several queries.

### A lost handler replaced once

- **Reason**: before the first result, the sender has received nothing, so a retry isn't visible to it. With more than
  one retry, a query that crashes its handler could crash all handlers in sequence.
- **Cost**: query handlers must not change state.

### No recovery of lost updates

- **Benefit**: a slow or disconnected client doesn't cause updates to accumulate on the server.
- **Cost**: updates can be lost without a notification. A client that needs complete state must therefore repeat the
  query periodically.

## Related reading

- [Commands](./commands.md)
- [Flow control](./flow-control.md): limits for unread results

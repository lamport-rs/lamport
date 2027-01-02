# Flow control

Flow control prevents a single client from exhausting the memory of a node or the capacity of the database. Lamport
limits all client input of variable number or size, and the large messages that a client leaves unread. [Configure a
server](../admin/configuration.md#settings) lists all settings of the server, with their keys in the configuration file.

## Limits on connections

| Limit | Default | When the limit is exceeded |
| --- | ---: | --- |
| Open connections | 1000 (`LAMPORT_LIMIT_CONNECTIONS`) | New connection closed immediately |
| Time from the connection to the start of HTTP/2, with the TLS handshake | 10 seconds, fixed | Connection closed |
| Time in which a client accepts no data | 10 seconds, fixed | Connection closed |
| Calls at once per connection, open streams included | 1000, fixed | Call waits in the client library until another call ends |

- **All clients together**: the node has no limit per client, and keeps an idle connection open while the client answers
  the [pings](./protocol.md#client-keepalive). A single client can therefore use all connections.
- **Refused client**: the node sends no gRPC status. The client library reports a status of its own for each call, such
  as `CANCELLED` or `UNKNOWN`. The client can't distinguish the refusal from a lost connection.
- **Log**: the node writes the warning `refused connections` at most once per minute. The warning contains the
  number of refused connections since the previous warning. The first warning always reports 1.
- **Failed TLS handshake**: the node writes the warning `clients could not connect` at most once per minute, with the
  number of failures since the previous warning and the reason of the last one. Clients that close the connection
  without sending anything, such as the checks of a load balancer, are not counted.
- **Open files**: each connection uses an open file. The operating system must allow the process more open files than
  this limit. Otherwise, the node writes the error `cannot accept a connection`, and new connections wait.

## Limits on a request

| Limit | Default | Setting |
| --- | ---: | --- |
| Events per append | 10,000 | `LAMPORT_LIMIT_APPEND_EVENTS` |
| Bytes of the events per append. Each tag and each metadata entry counts 128 bytes more | 64 MiB | `LAMPORT_LIMIT_APPEND_BYTES` |
| Tags and names in the criteria of an append, a read, an event stream or a subscription. A criterion without any counts as one | 1024 | `LAMPORT_LIMIT_CRITERIA_TERMS` |
| Segments per subscription | 1024 | `LAMPORT_LIMIT_SEGMENTS`, at most 1024 |
| Bytes of the criteria of a subscription | 2.5 MiB | Fixed |
| Names per handler | 10,000 | `LAMPORT_LIMIT_SUBSCRIPTIONS` |
| Bytes per command, answer, query or update | 4 MiB minus 64 KiB | Fixed |
| Bytes per message with query results, or with the end of a query or of updates | 4 MiB minus 64 KiB | Fixed |
| Bytes per message, except an append | 4 MiB | Fixed |
| Fields per message, except an append | 65,536, nested messages included | Fixed |
| Bytes per event name | 2048 | Fixed |
| Bytes per tag, key and value together | 2048 | Fixed |
| Bytes per key of a snapshot | 2048 | Fixed |
| Bytes per key of the tag in the order of a subscription | 2048 | Fixed |
| Bytes per name of a subscription or a consumer | 255 | Fixed |
| Characters per write identifier | 128 | Fixed |
| Bytes per command or query name | 2048 | Fixed |
| Bytes per handler name | 255 | Fixed |
| Characters per command or query identifier | 128 | Fixed |
| Characters per context name | 255 | Fixed |

A small request can decode to a much larger structure in memory: two bytes on the wire can become an event of 176
bytes. The node therefore checks the events, bytes and criteria of an append, and the bytes and fields of any other
message, before decoding the request. It checks the other limits after decoding.

A message announces its length first, so the node rejects an oversized message before its content arrives. The size of
the largest append is the sum of `LAMPORT_LIMIT_APPEND_BYTES`, 6 bytes for each of the `LAMPORT_LIMIT_APPEND_EVENTS`
events, and 4 MiB for everything else. With the default settings, this is about 68 MiB.

A name, tag, key or identifier that is too long is an invalid value (`REQUEST_INVALID`). All other limits in this table
return `REQUEST_TOO_LARGE`.

## Limits on incomplete requests

The node keeps a message in memory until its last byte arrives.

| Limit | Default | When the limit is exceeded |
| --- | ---: | --- |
| Bytes of incomplete messages, of all clients | 256 MiB (`LAMPORT_LIMIT_RECEIVING_BYTES`, at least the [largest append](#limits-on-a-request)) | Message that exceeds the limit rejected with `NODE_BUSY` |
| Time from the first to the last byte of a message | 30 seconds, fixed | Message rejected with `REQUEST_TOO_SLOW` |

- **First 16 KiB of each message**: not counted. Messages of up to 16 KiB are therefore accepted while the limit is
  reached.
- **Call with a single message**: the 30 seconds start with the call.
- **Handler stream**: a rejected message [ends the stream](#end-of-a-handler-stream). The same applies to the stream of
  a consumer.

## Limits on queued data

| Queued data | Default | When the limit is exceeded |
| --- | ---: | --- |
| Appends and snapshots of all clients that wait for the database | 256 MiB (`LAMPORT_LIMIT_WAITING_APPEND_BYTES`) | New append or snapshot rejected immediately with `NODE_BUSY` |
| Commands or queries that wait for one handler | 10,000 | New commands, queries and live queries not run |
| Commands and queries of all clients that wait for a handler, and open live queries | 256 MiB (`LAMPORT_LIMIT_WAITING_CALL_BYTES`) | New commands, queries and live queries not run |

- **Size**: the size in memory, not the encoded size.
- **Single append or snapshot**: accepted at any size while no other one waits.
- **`Create` and `Change` of a subscription**: not counted. Each call holds up to 2.5 MiB of criteria while it waits for
  the database.
- **Live queries**: a live query counts from its start until it ends, also while no handler is connected. The
  node also uses about 100 bytes for each handler of a live query. These bytes don't count towards the limit. Updates
  count as [unread results](#limits-on-unread-query-results) instead.

## Limits on unread query results

The node keeps the results of a query, and the updates of a live query, in memory until the sender has room for them on
its connection.

| Limit | Default | When the limit is exceeded |
| --- | ---: | --- |
| Bytes of one query | 64 MiB (`LAMPORT_LIMIT_UNREAD_BYTES`, at least 4 MiB) | Query ended |
| Bytes of all queries together | 256 MiB (`LAMPORT_LIMIT_UNREAD_TOTAL_BYTES`, at least 4 MiB) | Query whose sender has taken no result or update for the longest time ended |

- **Ended query**: the call fails with `LEFT_UNREAD`, and its handler is notified. For a live query, all its handlers
  are notified.
- **Updates**: a handler can send updates at any rate, because updates need no room. A sender that reads more slowly
  than the handlers send therefore loses the live query at this limit.
- **What counts**: results, updates and the end of a query, with their size in memory. Metadata with many small
  entries uses more memory than its encoded size.
- **Slow sender**: a query can be ended because of the unread results or updates of other queries. The sender can
  repeat it.
- **After this limit**: a result or update of more than 32 KiB that the node has started to send counts towards the
  limit on unread messages instead. At the default settings, the two limits therefore allow 512 MiB of query results
  and updates. Data that isn't counted adds to this amount, as described in the next section.

## Limits on unread messages

The node keeps a large message in memory until its receiver has read it.

| Limit | Default | When the limit is exceeded |
| --- | ---: | --- |
| Bytes of unread messages, of all clients | 256 MiB (`LAMPORT_LIMIT_SENDING_BYTES`, at least 4 MiB) | Message whose receiver has read nothing for the longest time dropped |

- **Up to 32 KiB**: not counted and never dropped.
- **Many large messages at once**: count together, also if every client reads. More than about 65 messages of 4 MiB in
  transit exceed the default limit. A sender must limit how many commands with large answers, and how many queries and
  live queries with large results or updates, it runs at once.
- **Large live query**: sent to every handler of its name, and counts once for each. At the default limit, a live
  query of 4 MiB can disconnect handlers if its name has more than about 65 handlers. For a live query of 1 MiB, the
  number is about 250.
- **Reads, event streams and consumers**: a [page](./reading-events.md#page) of more than 32 KiB counts as one message.
  The [snapshot](./snapshots.md#reading) that a read starts from counts together with the first page: at most about 8
  MiB, or 4 MiB and one larger event.
- **`Get` of a snapshot**: a response of more than 32 KiB counts as one message of up to 4 MiB.
- **List of subscriptions**: each subscription of more than 32 KiB counts as one message of up to 4 MiB. The node reads
  the next one only when the send buffer of the client has space.
- **`Create` and `Change` of a subscription**: a response of more than 32 KiB counts as one message.
- **Commands, queries, reads, snapshots, event streams, subscriptions and their consumers share this limit.** Unread
  query results or events can cause the loss of a command's answer.
- **Dropped answer**: the handler executed the command, but the outcome is unknown to the sender. The call fails with
  `INTERNAL`.
- **Dropped response of `Create` or `Change`**: the subscription can be stored or changed. The call fails with
  `INTERNAL`.
- **Dropped response of `Get`**: the call fails with `INTERNAL`.
- **Dropped query result or update**: the call fails with `LEFT_UNREAD`, and the handlers of the query are notified.
- **Dropped page of a read or an event stream, or dropped subscription of a list**: the call fails with `LEFT_UNREAD`.
- **Dropped page of a consumer**: the stream ends with `LEFT_UNREAD`. After the consumer opens the subscription again,
  the events are delivered again.
- **Dropped command, query or live query on a handler stream**: the node [ends the handler
  stream](#end-of-a-handler-stream) with `LEFT_UNREAD`.
- **Partly received message**: the client library can report `INTERNAL` in place of `LEFT_UNREAD`.
- **Log**: the node writes the warning `dropped large messages` at most once per minute. The warning contains the
  number of messages dropped since the previous warning, and their bytes.

> [!WARNING]
> The unread memory of a node has no total limit. The 1000 calls of one connection can hold up to about 63 MiB of
> messages that are not counted. The limit on connections doesn't protect the memory from clients that leave messages
> unread. A call can hold up to 32 KiB of a small answer, 64 KiB of a large message, or about 48 KiB of small messages
> on a stream. An unread read of events and an open event stream also hold their criteria, up to about 2 MiB each with
> the default limit, which are not counted either. The stream of a consumer holds its criteria twice, and 8 bytes for
> each unconfirmed event. An unread list of subscriptions holds the names of all subscriptions of the context, whose
> number has no limit.

## Limits on a handler stream

| Limit | Value | When the limit is reached |
| --- | ---: | --- |
| Unused permits | 10,000 | Stream ended by a grant above the limit |
| Commands without an [answer](./commands.md#handler-and-permit), or delivered queries that are neither completed nor cancelled | 10,000 | No further command or query delivered |
| Unread confirmations of `Subscribe` and `Unsubscribe` | 100 | Stream ended by the next confirmation |

These limits are fixed.

### End of a handler stream

When a limit ends a handler stream, its unanswered commands have an unknown outcome. Its delivered queries that aren't
completed are unanswered, and its queued queries are not run.

After the node ends a handler stream, a client that continues to send without reading the stream to its end can lose the
whole connection. The node closes the connection after about 8,000 small messages that were sent separately. All other
calls on the connection fail.

## Limits on a consumer stream

| Limit | Value | When the limit is reached |
| --- | ---: | --- |
| Window: delivered events of a segment without a confirmation | Set by the consumer, 1 to 10,000 | No further event of the segment delivered |
| Time for which the client leaves messages unread | 30 seconds | Stream ended with `LEFT_UNREAD`, segments reassigned |
| Time for which a [revoked segment](./subscriptions.md#dividing-segments) waits | 30 seconds | Grant ended, unconfirmed events delivered to the next consumer |
| Bytes of a reported failure | 1024 | Rest of the text not stored |

These limits are fixed. For a large page, the time for unread messages is longer by 1 second per 128,000 bytes, so that
a slow connection can transfer the page. Each stream has its own time. If many consumers share a slow connection, their
streams can therefore end although the client reads without a pause.

## Slow readers

- **Reads, event streams and consumers**: the node reads the next page only when the send buffer of the client has
  space. A client that doesn't read holds no connection to the database.
- **Query results**: a slow sender slows down only its own query. See [Permit and
  room](./queries.md#permit-and-room).
- **Consumers that read nothing**: the node still stores their confirmations until the stream ends.

## Design decisions

### Connections above the limit closed

- **Reason**: a client that is refused immediately can connect to another node. A client whose connection waits detects
  the problem only after its own timeout.
- **Cost**: a client that connects again without a pause causes load on the node.

### Fixed limits in the contract

- **Reason**: client libraries depend on some limits, such as the number of permits that a handler can grant. A fixed
  limit is the same on every server.
- **Cost**: an operator can't raise a fixed limit.

### Appends and snapshots rejected immediately when too many wait

- **Reason**: both accumulate while the database is slow or unavailable.
- **Cost**: clients must retry later.

### Waiting commands and queries limited by bytes

- **Reason**: with a limit on the number only, 10,000 waiting commands of 1 MiB would use about 10 GiB for a single
  handler.
- **Cost**: many open live queries, or one stalled handler with large commands or queries, can use the whole limit. The
  node then also rejects live queries, and commands and queries for other handlers that would have to wait.

### Room for results is announced but not enforced

- **Benefit**: a result that is sent too early doesn't abort the query.
- **Cost**: the node also needs the limit on unread bytes.

### Incomplete messages rejected and not delayed

- **Reason**: if the node stopped reading at the limit, incomplete messages could block each other until their time is
  up.
- **Cost**: a client that sends many large commands or queries at once can get `NODE_BUSY` and must repeat them. A
  handler with a large answer or result can lose its stream. All messages that a client sends at once share the 30
  seconds: one message of 4 MiB needs about 1.1 Mbit/s, and ten need about 11 Mbit/s. An append of 64 MiB needs about
  18 Mbit/s, and four of them at once reach the default limit.

### The slowest receiver loses its message

- **Reason**: a new message usually belongs to a client that reads. If the node dropped the newest message, clients that
  don't read could block all large answers.
- **Cost**: a client that reads without a pause can also lose a message while too many large messages are in transit. A
  slow connection makes this more likely.

## Related reading

- [Protocol](./protocol.md#answers-and-failures): failure reasons
- [Reading events](./reading-events.md#page)

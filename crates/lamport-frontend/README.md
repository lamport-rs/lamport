# lamport-frontend

The frontend of Lamport for clients of Axon Server: its vendored gRPC contracts (`proto/`) and the types generated from them (`src/proto/`), the gRPC services for events and for event processor administration, the HTTP management endpoints, and the control plane that tracks the event processors of connected clients and sends them instructions.

This is the only crate of the application that spells a literal of Axon Server's protocol.

Writes are routed (`route.rs`): the node that leads the context makes them, and any other node sends the client's call on to it over gRPC and returns its answer. That covers event appends, snapshots, and tag changes. A write that got no answer is made again with whoever leads by then, and none is made twice.

Commands (`commands.rs`) and queries (`queries.rs`) are sent on as well, in Lamport's own protocol between nodes, to the node their handler is connected to. The nodes know each other's handlers from a table of the database, which `gateway.rs` keeps in step. A command whose call breaks is answered as one whose handler left, and is not sent again: it may have been handled. A query counts that handler as lost.

## Writing once when the answer may be lost

A client whose call goes unanswered, because the node it called died or the connection broke, cannot know whether its append was written; no server can tell it, the one that knew being gone. Repeating the call would write the events twice.

A client that wants to be able to repeat names its append: it sends a value of its own choosing, unique per append within the context, in the request metadata `lamport-write-id` (`lamport_frontend::proto::WRITE_ID_METADATA_KEY`), on `EventStore.AppendEvent` or `DcbEventStore.Append`. If the call goes unanswered it makes the same call again with the same value, to any node. An append that was written under that value is answered as the first time, with the positions it got then; one that was not is written now. The consistency condition is not judged again for an append that was written. An append without events writes nothing, so its condition is judged each time. Values are 1 to 128 visible ASCII characters and are remembered for ten minutes.

This is Lamport's own. Clients written for Axon Server do not send the value, and for them an unanswered call is what it is on Axon Server. Snapshots and tag changes need no name: making them twice is making them once. Between nodes the same mechanism is always on, so a client never sees the leader die under a call it made to another node.

## Access control

`access.rs` decides whether a call goes through: on an open server every call does; with shared tokens (for development and tests) a gRPC call needs either token and a management HTTP call the admin token; with tokens of an OIDC identity provider, the roles the token grants decide, as on Temporal. Each gRPC method and HTTP endpoint needs read-only, write, or admin access on the cluster or on the context it applies to (`grpc_need`, `http_need`): reading needs `read`, appending and changing tags, snapshots, and persistent streams need `write`, administering event processors and deleting a context need `admin` on the context, and creating a context, stepping down, and anything unknown need `admin` on the system (`lamport-system:admin`).

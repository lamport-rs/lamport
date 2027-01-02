# Security

This page describes authentication, authorization and encryption. The authorization model follows Temporal's default
authorizer, with contexts in place of namespaces.

> [!WARNING]
> By default, a server is open: every client that can connect can read, write and delete data. The node logs a warning
> at startup. To require a token, see [Require a token](../admin/configuration.md#require-a-token). With [client
> certificates](../admin/configuration.md#require-client-certificates), only clients with a certificate can connect.

## Authentication

| Mode | Use | Caller identity |
| --- | --- | --- |
| Open | Development | None |
| Shared tokens | Development and tests | Application token (`LAMPORT_ACCESS_TOKEN`), and optional admin token (`LAMPORT_ADMIN_TOKEN`) |
| Identity provider (OIDC) | Production | Claims of a signed token |

A client sends its token with every call, in the [call metadata](./protocol.md#call-metadata) `authorization`. The node
checks the token before it reads the message. It also checks the role before it reads the message, except for calls that
[manage contexts](./contexts.md#management). For a token that isn't valid, the log contains the reason, without the
token and with at most one line per second.

Shared tokens apply to every context. The application token has the role `write`. Without an admin token, it also grants
administration.

### Identity provider tokens

To configure an identity provider, see [Use an identity
provider](../admin/configuration.md#use-an-identity-provider). Its tokens are JSON Web Tokens with these properties:

| Part | Requirement |
| --- | --- |
| Signature | `RS256` or `ES256`, by the published key that the header names (`kid`) |
| `exp` | In the future. Required |
| `nbf`, `iat` | In the past, if present |
| `iss` | The configured issuer. Required |
| `aud` | Contains the configured audience. Not checked without one |
| `sub` | Not empty. Identifies the caller in the [audit log](#audit-log) |
| `permissions`, or the configured claim | List of permissions, `<context>:<role>` by default |

Times can be off by 5 seconds, because the clocks of two computers differ. The context `lamport-system` in a permission
stands for the whole system. Roles are not case-sensitive. The node ignores a claim that isn't a list, and a permission
in another form or with an unknown role. In each case, it logs a warning.

The node reads the keys from JWKS documents at startup and at every refresh interval:

- **New key**: the node rejects tokens with this key until it reads the document again. Identity providers usually
  publish a key before they sign with it.
- **Removed key**: the node rejects new calls with its tokens from the next interval on.
- **Unreadable document**: the node logs an error, and continues with the keys that it read last from this source. It
  tries again every 5 seconds if it has never read the document, and otherwise at the next interval.
- **Startup**: waits for the first read of each document, for at most 10 seconds, also if it fails. Without keys, the
  node rejects every token. The health checks don't show this state.

The node remembers accepted tokens by their SHA-256 hash, until they expire or the keys change. At 10,000 tokens, it
clears this memory. A call with a remembered token takes about 3 µs longer than one on an open server. The first check
takes about 250 µs with `ES256`.

### Streams and expired tokens

A call with a stream of responses ends with `TOKEN_INVALID` 5 seconds after its token expires. These calls include the
[control channel](./node-roles.md#control-channel). From then on, the node starts no delivery and accepts no messages on
the stream. The positions that a consumer confirmed before are stored. A call with a single response continues until it
is done.

To avoid an interruption, the client library replaces each stream before its token expires:

| Stream | Replacement | Without a replacement |
| --- | --- | --- |
| Command handler | Open the new stream and subscribe, then [close](./commands.md#closing-a-handler-stream) the old one | Delivered commands have an unknown outcome |
| Query handler | Open the new stream and subscribe, then close the old one | Delivered queries end as unanswered |
| Consumer | Confirm the events that are being handled, close the old stream, then open the new one | Unconfirmed events are delivered again |
| Event stream or read | Open a new call from the next position | No further events until a new call |
| Live query | Open a new live query with a new identifier, then cancel the old one | No updates until the client opens a new one |

A consumer closes its old stream first, because the segments are [divided](./subscriptions.md#dividing-segments) between
open streams.

A role that the identity provider removes, or a removed key, doesn't end an open stream. The lifetime of the tokens
therefore limits how long a caller who has lost access keeps a stream.

## Roles

A role applies to one context or to the whole system.

| Role | Permissions |
| --- | --- |
| `read` | Read events and snapshots, list subscriptions, send queries |
| `write` | Append events, change and consume subscriptions, store and delete snapshots, send and handle commands, handle queries |
| `admin` | For a context: delete the context. For the whole system: also create contexts, change the log level and release leadership |
| `publish_events` | Append events, store snapshots |
| `read_events` | Read events and snapshots |
| `dispatch_commands`, `subscribe_command_handler` | Send commands, or handle commands |
| `dispatch_query`, `subscribe_query_handler` | Send queries, or handle queries |

`admin` includes `write`, and `write` includes `read`. The other roles each open only the calls in the table. Every
caller with a valid token can list the contexts in which it has a role.

Every call declares its required access. A gRPC method without a declaration is rejected. An HTTP endpoint without a
declaration requires `admin` for the whole system.

The health checks, the metrics and the current [log level](./observability.md#logs) require no token in any mode, and
are available to every client that can reach their port. On an open server, each of these clients can also turn the log
off.

A forwarded call includes the caller's token, and the receiving node authorizes it again.

## Audit log

The audit log records changes of contexts, subscriptions, leadership and the log level. Its entries are lines of the
[log](./observability.md#logs) with the target `lamport::audit`, and are written at every log level, also `off`.

| Field | Value |
| --- | --- |
| `subject` | Caller: `application token`, `admin token`, or the `sub` of an identity provider token. Empty on an open server |
| `authentication` | How the caller was identified: `shared token`, `identity provider`, or `none` on an open server |
| `action` | gRPC method, or HTTP method and path |
| `context` | Context of the change, if it applies to one |
| `subscription` | Subscription of an allowed change |
| `outcome` | `allowed` or `denied` |

Each entry is written before the change, and doesn't contain its result. A call without a valid token has no entry, and
neither has an invalid request of a caller with the required role. Reads, appends, and the confirmations of consumers
are not recorded.

## TLS

TLS is disabled by default, except for connections to the database. Without TLS, tokens and events are sent in plain
text. The same applies to exported metrics, traces and headers with an `http` endpoint.

| Connection | Certificates |
| --- | --- |
| Client to node | Server certificate. [Client certificates](../admin/configuration.md#require-client-certificates) (mTLS) optional, configured separately for gRPC and HTTP |
| Node to node | Certificate of each node, verified against the certificate authority of the nodes |
| Node to database | See [TLS](../admin/configuration.md#tls) in the configuration |
| Metrics port | None. TLS not supported |
| Node to identity provider | With an `https` key source, certificate of the identity provider, verified. `ca_file` is read only at startup |
| Node to OpenTelemetry collector | With an `https` [endpoint](../admin/configuration.md#export-metrics-and-traces), certificate of the collector, verified. `ca_file` is read only at startup |

For connections of clients, TLS has these properties:

- **Versions**: TLS 1.2 and 1.3. A client that offers application protocols (ALPN) must offer `h2`.
- **Client certificate**: admits a client, and grants no role.
- **Check of a client certificate**: only at the start of a connection. With client certificates, sessions can't be
  resumed, so each connection repeats the check.
- **Revocation**: not supported. To exclude a client before its certificate expires, replace the authority, issue new
  certificates to the other clients, and restart the server. The restart also closes the open connections of the client.
- **Renewal and expiration**: see [Renew certificates](../admin/configuration.md#renew-certificates).

A node with TLS doesn't call nodes that are registered without TLS.

## Browsers

Lamport rejects cross-site browser requests that can change data or server state on the HTTP port. Cross-site reads are
not rejected, because the calling page can't read the response. On the gRPC port, the node rejects every call with the
header `Origin`, which browsers send with each call, as `INVALID_ARGUMENT`. A proxy that translates gRPC-Web must check
the origin itself and remove the header. This protection is necessary because browsers send client certificates
automatically and an open server requires no credentials.

A website can also point its own domain name to the address of a node (DNS rebinding). The browser then treats requests
to the node as same-site. A node without authentication therefore checks the `Host` header of every request to its HTTP
port. It accepts `localhost`, any IP address, and the names in `LAMPORT_HTTP_ALLOWED_HOSTS`. The separate process of the
[web UI](./web-ui.md) makes the same check, because it forwards API calls to the nodes. The `Host` header isn't checked
on the gRPC port. Browsers can reach this port only over TLS, and the certificate of the node isn't valid for the domain
of the website. On the port for health checks and metrics, the node rejects each change of the log level that has the
header `Origin`, which browsers always send with it.

## Design decisions

### Temporal's model

- **Benefit**: operators of both systems use one authorization model, with tokens of any OIDC identity provider.
- **Cost**: Lamport differs from Temporal in three ways: tokens must expire, they must name the configured issuer, and
  events, commands and queries have separate roles.

### Consuming a subscription requires `write`

- **Reason**: a confirmation moves the position that all consumers of the subscription share. With `read`, a dashboard
  could make another application miss events.
- **Cost**: an application that only consumes events also gets permission to append them.

### Streams end when the token expires

- **Reason**: otherwise, a caller who has lost access would receive events for as long as the stream stays open.
- **Cost**: client libraries must renew tokens and reopen streams.

### `Host` header checked without authentication

- **Reason**: with tokens, the check isn't necessary, because the website has no token.
- **Cost**: a host name other than `localhost`, such as the name of a container, must be configured.

### Incomplete access settings prevent startup

- **Reason**: a partial configuration indicates that authentication was intended. Starting an open server would hide
  the mistake.
- **Cost**: after a mistake in these settings, a restarted node stays unavailable until the mistake is corrected.

## Related reading

- [Configuration](./configuration.md#secrets)
- [Web UI](./web-ui.md): sign-in

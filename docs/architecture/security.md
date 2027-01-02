# Security

This page describes authentication, authorization and encryption. The authorization model follows Temporal's default
authorizer, with contexts in place of namespaces.

> [!WARNING]
> A server without access settings is open: any client that can reach its ports can read, write and delete data. The
> node logs a warning at startup.

## Authentication

| Mode | Use | Caller identity |
| --- | --- | --- |
| Open | Development | None |
| Shared tokens | Development and tests | Application token, and optional admin token (`LAMPORT_ADMIN_TOKEN`) |
| Identity provider (OIDC) | Production | Claims of a signed token |

Shared tokens apply to every context. The application token has the role `write`. Without an admin token, it also grants
administration.

Identity provider tokens are JSON Web Tokens signed with `RS256` or `ES256`. The node reads the signing keys from JWKS
documents at startup and at every refresh interval. Tokens must have an expiration time.

When a token expires, the node ends all streams that were opened with this token. These include event streams, live
queries, subscriptions, handler connections and the [control channel](./node-roles.md#control-channel). To avoid an
interruption, the client library opens each stream again with a new token before the old token expires, and then
[closes](./commands.md#closing-a-handler-stream) the old stream.

## Roles

A role applies to one context or to the whole system.

| Role | Permissions |
| --- | --- |
| `read` | Read events and snapshots, list subscriptions, send queries |
| `write` | Append events, change and consume subscriptions, store and delete snapshots, send and handle commands, handle queries |
| `admin` | For a context: delete the context. For the whole system: also create contexts and release leadership |
| `dispatch_commands`, `subscribe_command_handler` | Send commands, or handle commands |
| `dispatch_query`, `subscribe_query_handler` | Send queries, or handle queries |

`admin` includes `write`, and `write` includes `read`.

Lamport also accepts the role `worker`, as Temporal does. `worker` alone grants no access. Every call declares its
required access. A gRPC method without a declaration is rejected. An HTTP endpoint without a declaration
requires `admin` for the whole system.

The endpoints for health, metrics and the [log level](./observability.md#logs) require no authentication in any mode.
Restrict access to their port: a client that can reach it can turn the log off.

A forwarded call includes the caller's token, and the receiving node authorizes it again.

## Audit log

The audit log records configuration changes: changes to contexts, subscriptions and leadership. Each entry is written
before the call runs. It records whether the call was allowed, but not its result. Reads and appends are not recorded.

## TLS

TLS is disabled by default, except for connections to the database. Without TLS, tokens and events are sent in plain
text. The same applies to exported metrics, traces and headers with an `http` endpoint.

| Connection | Certificates |
| --- | --- |
| Client to node | Server certificate. Client certificates (mTLS) optional, configured separately for gRPC and HTTP |
| Node to node | Certificate of each node, verified against the certificate authority of the nodes |
| Node to database | See [TLS](../admin/configuration.md#tls) in the configuration |
| Metrics port | None. TLS not supported |
| Node to OpenTelemetry collector | With an `https` [endpoint](../admin/configuration.md#export-metrics-and-traces), certificate of the collector, verified |

Certificates are read at startup, so a new certificate requires a restart, except for connections to the database. The
expiration date is logged and exported as a metric.

A node with TLS doesn't call nodes that are registered without TLS.

## Browsers

Lamport rejects cross-site browser requests that can change data or server state, on the HTTP port and
the gRPC port. Cross-site reads are not rejected,
because the calling page can't read the response. This protection is necessary because browsers send client
certificates automatically and an open server requires no credentials.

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
- **Cost**: Lamport differs from Temporal in two ways: tokens must expire, and commands and queries have separate
  roles.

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

> #### TODO
> No role allows only appending. Appending requires `write`, which also allows handling commands.

## Related reading

- [Configuration](./configuration.md#secrets)
- [Web UI](./web-ui.md): sign-in

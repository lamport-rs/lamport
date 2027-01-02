# Configure a server

A server reads its settings from an optional YAML file and from environment variables. Only the address of the database
is required. For the design decisions, see [Configuration](../architecture/configuration.md).

## Specify the database

The section `database` specifies the address of [PostgreSQL](./postgresql.md), the database, and the user:

```yaml
database:
  address: db.example.com:5432
  name: lamport
  user: lamport
```

Without a port, the server uses port 5432. An IPv6 address needs brackets and quotes, such as `"[::1]:5432"`. For a Unix
socket, `address` is the absolute path of its folder, such as `/run/postgresql`.

Before the first start, create the tables with [`lamport schema update`](./postgresql.md#schema).

Set the password with an environment variable, or with `database.password` in the file:

```bash
LAMPORT_DATABASE_PASSWORD=secret lamport --config-file lamport.yaml
```

While the port refuses connections or the database is starting, the server and the command retry for 30 seconds and then
exit. The server also exits if it [can't use the schema](./postgresql.md#schema), or if [another server uses the
database](./postgresql.md#one-server-per-database). After any other error, such as an unknown host name, it exits at
once. A database container that is starting can also cause such an error. Configure the container runtime to restart the
server.

### Password command

A program can print the password, in place of `database.password` or `LAMPORT_DATABASE_PASSWORD`. Use a password command
for passwords and tokens that expire:

```yaml
database:
  password_command:
    command: /usr/local/bin/database-password
    args: [--user, lamport, --port, "5432"]
```

- **Output**: the server uses the standard output as the password, without the line breaks at its end.
- **Shell**: none. Variables and pipes in `args` have no effect.
- **Numbers in `args`**: in quotes.
- **Time limit**: 30 seconds. The server then ends the program, but not the processes that the program started.
- **Renewal**: the server runs the program at the start and every 5 minutes. New connections use the latest password.
  Open connections continue.
- **Refused password**: the server runs the program at once, and repeats the sign-in with the new password. After a run,
  a refused password starts the next one only after 5 seconds.
- **Failure at the start**: the server exits.
- **Failure of a renewal**: the server logs a warning, continues with the last password, and runs the program again
  after 30 seconds.
- **Log**: after a failure, the server logs the error output of the program. The program must not write secrets to it.

After a password is changed, calls that need a new connection wait for the program. They fail with `DATABASE_AWAY` while
the program still prints the old password. A token should be valid for at least 10 minutes when the program prints it,
so that it is renewed before it expires. In a container, the image must contain the program.

### TLS

By default, the server uses TLS if the database supports it. Otherwise, it connects without TLS and without a warning.
To require TLS and check the certificate:

```yaml
database:
  tls:
    mode: verify-full
    ca_file: /certs/ca.pem
```

| `tls.mode` | Encrypted | Certificate checked |
| --- | --- | --- |
| `disable` | Never | No |
| `prefer` (default) | If the database supports TLS | No |
| `require` | Always | No |
| `verify-full` | Always | Authority and host name |

The server trusts the certificate authorities of the operating system, and those in `ca_file`. `cert_file` and
`key_file` specify a client certificate.

The server reads the files for each new connection, so a renewed certificate doesn't require a restart.

### Variables of PostgreSQL clients

The PostgreSQL driver also reads environment variables of PostgreSQL's own clients:

- `PGPASSWORD`, `PGSSLROOTCERT`, `PGSSLCERT` and `PGSSLKEY`, if the setting of Lamport is missing
- `PGOPTIONS` and `PGAPPNAME`

Remove these variables from the environment of the server if they are meant for other programs.

### Development server

`lamport start-dev` starts a server without PostgreSQL. It creates its schema by itself. Its data is in memory and is
lost when the server stops. To keep the data, specify a file:

```bash
lamport start-dev --db-file lamport.db
```

The server also creates `lamport.db-wal` and `lamport.db.lock`. To copy the data, stop the server and copy `lamport.db`
and `lamport.db-wal`.

Before a handler connects or an application stores events, [create the context](../architecture/contexts.md#management).

A development server doesn't use the settings of the section `database`, and ignores their environment variables. It is
a single node, and is not supported in production.

## Configure TLS for clients

By default, clients connect without TLS. To turn TLS on, specify the certificate of the server and its private key, both
as PEM:

```yaml
listen:
  grpc_tls:
    cert_file: /certs/tls.crt
    key_file: /certs/tls.key
```

The gRPC port then refuses clients without TLS. `cert_file` contains the certificate of the server first, and then its
intermediate certificates. The private key must not be encrypted. The [port for health checks and
metrics](../architecture/security.md#tls) has no TLS.

### Require client certificates

With `client_ca_file`, each client needs a certificate (mTLS) of one of the authorities in the file:

```yaml
listen:
  grpc_tls:
    cert_file: /certs/tls.crt
    key_file: /certs/tls.key
    client_ca_file: /certs/clients.pem
```

> [!WARNING]
> The server accepts every client certificate of these authorities. Use an authority that issues certificates only to
> clients of the server.

If a client certificate specifies an extended key usage, the usage must include client authentication. An expired
authority in the file still admits its clients.

### Renew certificates

By default, a renewed certificate requires a restart. To check the files for changes while the server runs, set an
interval:

```yaml
listen:
  grpc_tls:
    cert_file: /certs/tls.crt
    key_file: /certs/tls.key
    refresh_interval_ms: 60000
```

- **New connections**: use the certificates and authorities of the last check.
- **Open connections**: continue, also if their certificate has expired or its authority was removed.
- **Unusable files**: the server logs an error at each check, and continues with the previous certificates. This also
  happens while a certificate is replaced and its key is not.

To detect a missing renewal, monitor the [expiration](../architecture/observability.md#server) of the certificates.

### Certificates in Kubernetes

- **Permissions**: the container runs as user 65532. If the `defaultMode` of the Secret volume lets only the owner read,
  such as 0400, set `fsGroup: 65532` in the security context of the pod.
- **Renewal**: Kubernetes doesn't update files that are mounted with `subPath`. Mount the whole Secret.
- **cert-manager**: don't use `ca.crt` from the Secret of the server as `client_ca_file`, unless the authority issues
  certificates only to clients of the server.

## Require a token

> [!WARNING]
> Without [TLS](#configure-tls-for-clients), clients send their tokens unencrypted. The port for health checks and
> metrics has no TLS, so a change of the log level always sends the admin token unencrypted. Change the level only over
> a trusted network or a port forward.

By default, every client that can connect has access to all data. To require a token from each client, set tokens that
the clients share. Use shared tokens for development and tests.

1. Generate two tokens, one for the applications and one for administration. Run the command once for each:

   ```bash
   openssl rand -hex 32
   ```

2. Start the server with both tokens:

   ```bash
   LAMPORT_ACCESS_TOKEN=<token> LAMPORT_ADMIN_TOKEN=<admin token> lamport --config-file lamport.yaml
   ```

| Token | Access |
| --- | --- |
| `LAMPORT_ACCESS_TOKEN` | All data in every context. Without an admin token, administration as well |
| `LAMPORT_ADMIN_TOKEN` | All data in every context, and administration: creating and deleting contexts, changing the [log level](#configure-the-log) |

Clients send the token in the [call metadata](../architecture/protocol.md#call-metadata) `authorization`. To replace a
token, restart the server with the new one.

The port for health checks and metrics requires a token only for changes of the log level. For the roles, see
[Security](../architecture/security.md#roles).

## Use an identity provider

In production, use the tokens of an identity provider such as Keycloak in place of shared tokens. Each application then
has its own token, with roles for the contexts that it uses. The server doesn't start with both.

> [!WARNING]
> Without `audience`, the server accepts tokens that the issuer issued for other services. With an `http://` address as
> the source of keys, whoever controls the network can replace the keys.

1. In the identity provider, create a client for each application. Add these claims to its access tokens:

   ```json
   {
     "aud": "lamport",
     "permissions": ["orders:write", "billing:read"]
   }
   ```

   Each permission is the name of a context and a [role](../architecture/security.md#roles). For administration, use
   `lamport-system:admin`.

2. Add the address of the signing keys, the issuer and the audience to the configuration:

   ```yaml
   access:
     identity_provider:
       key_sources:
         - https://idp.example.com/realms/lamport/protocol/openid-connect/certs
       issuer: https://idp.example.com/realms/lamport
       audience: lamport
   ```

   Both addresses are in the discovery document of the identity provider, `/.well-known/openid-configuration` below the
   issuer, as `jwks_uri` and `issuer`.

3. Start the server. If it can read the keys, it logs `the server uses new keys of the identity provider`.

| Case | Setting |
| --- | --- |
| Certificate from a private authority | `ca_file`, which replaces the authorities of the system |
| Claim with another name | `permissions_claim` |
| Permissions in another form, such as `lamport-orders-write` | `permissions_regex: lamport-(?<context>.+)-(?<role>[a-z_]+)` |
| Keys in a file | `key_sources: [file:///etc/lamport/keys.json]` |

The server follows no redirects from a source of keys. For the checks of a token, the outage of an identity provider and
the end of streams, see [Security](../architecture/security.md#identity-provider-tokens).

## Start with a file

1. Create a file with every setting and its default or an example, all commented out:

   ```bash
   lamport config template > lamport.yaml
   ```

2. Remove the `#` before each setting to change, and before its section:

   ```yaml
   listen:
     grpc_port: 19790

   database:
     address: db.example.com:5432

   limits:
     connections: 2000
   ```

3. Validate the file and the environment variables:

   ```bash
   lamport config check lamport.yaml
   ```

4. Create the [schema](./postgresql.md#schema) in the database:

   ```bash
   LAMPORT_DATABASE_PASSWORD=secret lamport schema update --config-file lamport.yaml
   ```

5. Start the server with the password of the database:

   ```bash
   LAMPORT_DATABASE_PASSWORD=secret lamport --config-file lamport.yaml
   ```

`LAMPORT_CONFIG_FILE` can contain the path in place of `--config-file`. If both are present, the file of `--config-file`
is read. Changes to the file or to a variable take effect after a restart. `lamport --help` lists the commands, and
`lamport <command> --help` the options of one.

## Export metrics and traces

The server can send metrics and traces to an [OpenTelemetry](https://opentelemetry.io) collector, with OTLP over gRPC.
Both exports are off by default, and each has a switch of its own:

```yaml
telemetry:
  otlp:
    metrics: true
    traces: true
    endpoint: https://otel.example.com:4317
```

An endpoint alone turns nothing on. With `https`, the server verifies the certificate of the collector against the
authorities of the system and those in `ca_file`. With `http`, the connection has no encryption.

Set the headers that the collector requires with an environment variable, because they usually contain a token:

```bash
OTEL_EXPORTER_OTLP_HEADERS=authorization=Bearer%20secret lamport --config-file lamport.yaml
```

The OpenTelemetry library reads further variables that have no setting in the file, such as these:

| Variable | Use | Default |
| --- | --- | ---: |
| `OTEL_RESOURCE_ATTRIBUTES` | Further attributes of the server, as `name=value,name=value`. `service.name` and `service.version` have no effect: set the name with `telemetry.otlp.service_name` | None |
| `OTEL_EXPORTER_OTLP_COMPRESSION` | Compression of the exports. `gzip` is supported | None |
| `OTEL_METRIC_EXPORT_INTERVAL` | Time between two exports of metrics, in milliseconds. With 0, the server exports without pause | 60000 |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | Traces that the server records | `parentbased_always_on` |
| `OTEL_BSP_MAX_QUEUE_SIZE` | Spans that wait for the export. The server drops further spans | 2048 |

The attribute `service.instance.id` distinguishes servers with the same name. By default, it is random and changes with
each start. To keep the series of a server after a restart, set a value in `OTEL_RESOURCE_ATTRIBUTES` that no other
server has.

Both exports use the same endpoint: `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` and `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` have
no effect. `OTEL_EXPORTER_OTLP_METRICS_HEADERS` and `OTEL_EXPORTER_OTLP_TRACES_HEADERS` add headers to one of the
exports, and replace headers with the same name.

For the spans and the metrics, see [Observability](../architecture/observability.md).

## Configure the log

> [!WARNING]
> Unless the server [requires a token](#require-a-token), every client that can reach the port for health checks and
> metrics can change the level, and can turn the log off.

The server logs to the standard error stream. For a log collector, turn on JSON:

```yaml
log:
  format: json
```

To change the level of a running server, without a restart:

```bash
curl -X PUT http://localhost:19782/log/level/debug
```

If the server requires a token, send the admin token:

```bash
curl -X PUT -H "Authorization: Bearer $LAMPORT_ADMIN_TOKEN" http://localhost:19782/log/level/debug
```

The change applies until the server stops. To show the level:

```bash
curl http://localhost:19782/log/level
```

For the levels, see [Logs](../architecture/observability.md#logs).

## Override a setting

An environment variable overrides its setting in the file. Nodes can therefore share a file, also on one host:

```bash
LAMPORT_GRPC_PORT=19791 LAMPORT_METRICS_PORT=19792 lamport --config-file lamport.yaml
```

An empty variable has no effect. The exceptions are `LAMPORT_ACCESS_TOKEN`, `LAMPORT_ADMIN_TOKEN` and the variables that
begin with `LAMPORT_JWT_`: if one of them is empty, the server doesn't start.

> [!WARNING]
> The server ignores an unknown variable without a message. After a typo such as `LAMPORT_LIMIT_CONECTIONS`, the
> value of the file or the default applies. An unknown setting in the file stops the start.

In Kubernetes, a Service named `lamport-grpc` sets `LAMPORT_GRPC_PORT` to an address such as `tcp://10.96.0.12:19780` in
the containers of its namespace. The server ignores a port variable with such a value.

## Errors in the configuration

The server doesn't start, and reports the first error with the key, the variable, or the line and column. A value in the
file must be valid even if a variable overrides it.

| Example | Error |
| --- | --- |
| `connections: 0` | Value outside its range |
| `connections: 2_000` or `connections: "2000"` | Not a whole number |
| `conections: 2000` | Unknown setting |
| `connections:` | No value |
| `prometheus: yes` | Not `true` or `false` |
| `password: 123456` | Not text. `password: "123456"` is valid |
| `password:` and `password_command:`, or `token:` and `identity_provider:` | Alternatives, both set |
| `ca_file:` without `mode: verify-full`, or `cert_file:` without `key_file:` | Setting without the one that it requires |
| `token: "two words"` | Token with a space, or with a character that isn't visible ASCII |
| `admin_token:` without `token:` | Setting without the one that it requires |
| `key_sources:` without `issuer:`, or another setting of `identity_provider:` without `key_sources:` | Setting without the one that it requires |
| `key_sources: [idp.example.com/keys]` | Not an address with `https://`, `http://` or `file:///` |
| `permissions_regex: (.+):(.+)` | Not a regular expression with the groups `context` and `role` |
| `receiving_bytes: 4194304` | Smaller than the [largest append](../architecture/flow-control.md#limits-on-a-request) |
| `endpoint: otel:4317` with `traces: true` | Not a URL |
| `limits:` without a setting | Section without settings |

The server also doesn't start if it can't use a file of `listen.grpc_tls` or the `ca_file` of the identity provider. The
error names the setting, the file and the reason. With an expired certificate in `listen.grpc_tls`, the server
starts and logs a warning.

`lamport config check` reports the errors in the table. It ignores `LAMPORT_CONFIG_FILE`, and doesn't check whether the
port is free or the database is reachable. It doesn't run the password command, doesn't read certificates or the keys
of the identity provider, and doesn't check the headers for the collector. Without an address of the
database, the settings are valid for a development server only, and the command says so.

| Exit code | Meaning |
| ---: | --- |
| 0 | Valid settings |
| 1 | Invalid settings, or file not readable |
| 2 | Wrong arguments |

## Settings

Each setting has a key in the file, with its sections before the dots. All settings except those of
`database.password_command` also have an environment variable. Write numbers with decimal digits only, without leading
zeros.

The list is complete, except for the [variables of PostgreSQL clients](#variables-of-postgresql-clients) and the
[variables of OpenTelemetry](#export-metrics-and-traces).

<!-- Generated from lamport-config: start -->

| Setting | Description | Default | Values |
| --- | --- | ---: | --- |
| `listen.grpc_port`<br>`LAMPORT_GRPC_PORT` | Port for gRPC, on every IPv4 network interface | 19780 | 1 to 65535 |
| `listen.metrics_port`<br>`LAMPORT_METRICS_PORT` | Port for the health checks, the metrics and the log level over HTTP, on every IPv4 network interface | 19782 | 1 to 65535 |
| `listen.grpc_tls.cert_file`<br>`LAMPORT_GRPC_TLS_CERT_FILE` | Certificate that the server presents to clients, with its intermediate certificates, as PEM. Turns TLS on | None | Text |
| `listen.grpc_tls.key_file`<br>`LAMPORT_GRPC_TLS_KEY_FILE` | Private key of `listen.grpc_tls.cert_file`, as PEM | None | Text |
| `listen.grpc_tls.client_ca_file`<br>`LAMPORT_GRPC_TLS_CLIENT_CA_FILE` | Authorities for client certificates, as PEM. With it, each client needs a certificate of one of them | None | Text |
| `listen.grpc_tls.refresh_interval_ms`<br>`LAMPORT_GRPC_TLS_REFRESH_INTERVAL_MS` | Time between two checks of the files for renewed certificates. With 0, they are read only at the start | 0 | 0 to 31536000000 |
| `access.token`<br>`LAMPORT_ACCESS_TOKEN` | Token that clients share, for development and tests. Has the role `write` for the whole system | None | Text |
| `access.admin_token`<br>`LAMPORT_ADMIN_TOKEN` | Token with the role `admin` for the whole system. Without it, `access.token` has that role | None | Text |
| `access.identity_provider.key_sources`<br>`LAMPORT_JWT_KEY_SOURCES` | Addresses of the keys of the identity provider (JWKS), separated by commas in the variable. Turns on its tokens | None | List of texts |
| `access.identity_provider.key_refresh_interval_ms`<br>`LAMPORT_JWT_KEY_REFRESH_INTERVAL_MS` | Time between two reads of the keys. With 0, they aren't read again after the first successful read | 60000 | 0 to 31536000000 |
| `access.identity_provider.ca_file`<br>`LAMPORT_JWT_CA_FILE` | Authorities for the certificates of the key sources, as PEM. Without it, those of the system | None | Text |
| `access.identity_provider.issuer`<br>`LAMPORT_JWT_ISSUER` | Issuer (`iss`) that each token names. Required with key sources | None | Text |
| `access.identity_provider.audience`<br>`LAMPORT_JWT_AUDIENCE` | Audience (`aud`) that each token names. Without it, the audience is not checked | None | Text |
| `access.identity_provider.permissions_claim`<br>`LAMPORT_JWT_PERMISSIONS_CLAIM` | Claim with the list of permissions | `permissions` | Text |
| `access.identity_provider.permissions_regex`<br>`LAMPORT_JWT_PERMISSIONS_REGEX` | Regular expression for a whole permission, with the groups `context` and `role`, instead of `<context>:<role>` | None | Text |
| `database.address`<br>`LAMPORT_DATABASE_ADDRESS` | Host and port of PostgreSQL, or the folder of its Unix socket. Required, except by `lamport start-dev` | None | Text |
| `database.name`<br>`LAMPORT_DATABASE_NAME` | Name of the database | `lamport` | Text |
| `database.user`<br>`LAMPORT_DATABASE_USER` | User that signs in. `lamport schema update` needs one that can create tables | `lamport` | Text |
| `database.password`<br>`LAMPORT_DATABASE_PASSWORD` | Password of the user | None | Text |
| `database.password_command.command` | Program that prints the password, in place of `database.password`. It runs again when the password is refused | None | Text |
| `database.password_command.args` | Arguments of the program | None | List of texts |
| `database.tls.mode`<br>`LAMPORT_DATABASE_TLS_MODE` | Use of TLS. Only `verify-full` checks the certificate. `prefer` connects without TLS if the database has none | `prefer` | `disable`, `prefer`, `require`, `verify-full` |
| `database.tls.ca_file`<br>`LAMPORT_DATABASE_TLS_CA_FILE` | Certificates of further authorities to trust, as PEM, for `verify-full`. Those of the system are always trusted | None | Text |
| `database.tls.cert_file`<br>`LAMPORT_DATABASE_TLS_CERT_FILE` | Certificate that the server presents to the database, as PEM | None | Text |
| `database.tls.key_file`<br>`LAMPORT_DATABASE_TLS_KEY_FILE` | Private key of `database.tls.cert_file`, as PEM | None | Text |
| `database.max_connections`<br>`LAMPORT_DATABASE_MAX_CONNECTIONS` | Connections to PostgreSQL for statements. Further statements wait in the server | 12 | 1 to 262143 |
| `commands.timeout_ms`<br>`LAMPORT_COMMAND_TIMEOUT_MS` | Longest timeout that a sender can set for a command, in milliseconds | 300000 | 1 to 31536000000 |
| `queries.timeout_ms`<br>`LAMPORT_QUERY_TIMEOUT_MS` | Longest timeout that a sender can set for each result of a query, in milliseconds | 300000 | 1 to 31536000000 |
| `events.append_durability`<br>`LAMPORT_APPEND_DURABILITY` | When an append is confirmed. With `deferred`, a crash of the database can lose the latest appends | `flushed` | `flushed`, `deferred` |
| `limits.connections`<br>`LAMPORT_LIMIT_CONNECTIONS` | Connections that are open at once, of all clients | 1000 | 1 to 4294967295 |
| `limits.receiving_bytes`<br>`LAMPORT_LIMIT_RECEIVING_BYTES` | Bytes of incomplete messages, of all clients. At least the largest append, by default about 68 MiB | 268435456 | At least 4194304 |
| `limits.sending_bytes`<br>`LAMPORT_LIMIT_SENDING_BYTES` | Bytes of unread messages of more than 32 KiB, of all clients | 268435456 | At least 4194304 |
| `limits.unread_bytes`<br>`LAMPORT_LIMIT_UNREAD_BYTES` | Bytes of unread results and updates of one query | 67108864 | At least 4194304 |
| `limits.unread_total_bytes`<br>`LAMPORT_LIMIT_UNREAD_TOTAL_BYTES` | Bytes of unread results and updates of all queries | 268435456 | At least 4194304 |
| `limits.waiting_call_bytes`<br>`LAMPORT_LIMIT_WAITING_CALL_BYTES` | Bytes of commands and queries that wait for a handler, and of open live queries, of all clients | 268435456 | At least 1 |
| `limits.waiting_append_bytes`<br>`LAMPORT_LIMIT_WAITING_APPEND_BYTES` | Bytes of appends and snapshots that wait for the database, of all clients | 268435456 | At least 1 |
| `limits.new_events_cache_bytes`<br>`LAMPORT_LIMIT_NEW_EVENTS_CACHE_BYTES` | Bytes of new events kept in memory for event streams and consumers, of all contexts. `0` disables the cache | 268435456 | At least 0 |
| `limits.read_cache_bytes`<br>`LAMPORT_LIMIT_READ_CACHE_BYTES` | Bytes of events that reads returned, kept in memory for repeated reads, of all contexts. `0` disables the cache | 268435456 | At least 0 |
| `limits.subscriptions`<br>`LAMPORT_LIMIT_SUBSCRIPTIONS` | Command or query names that one handler can subscribe to | 10000 | At least 1 |
| `limits.append_events`<br>`LAMPORT_LIMIT_APPEND_EVENTS` | Events in one append | 10000 | 1 to 2147483647 |
| `limits.append_bytes`<br>`LAMPORT_LIMIT_APPEND_BYTES` | Bytes of the events in one append. Each tag and each entry of the metadata counts 128 bytes more | 67108864 | 1 to 536870912 |
| `limits.criteria_terms`<br>`LAMPORT_LIMIT_CRITERIA_TERMS` | Tags and names in the criteria of one append, read, event stream or subscription | 1024 | 1 to 4096 |
| `limits.segments`<br>`LAMPORT_LIMIT_SEGMENTS` | Segments of one subscription | 1024 | 1 to 1024 |
| `reclaim.batch_rows`<br>`LAMPORT_RECLAIM_BATCH_ROWS` | Rows of a deleted context that one transaction removes at most | 5000 | 1 to 9223372036854775807 |
| `shutdown.drain_ms`<br>`LAMPORT_SHUTDOWN_DRAIN_MS` | Longest time for running calls to finish during a shutdown, in milliseconds | 10000 | 1 to 31536000000 |
| `telemetry.prometheus`<br>`LAMPORT_PROMETHEUS` | Whether the server collects metrics and serves them for Prometheus at `/metrics` | `true` | `true`, `false` |
| `telemetry.otlp.metrics`<br>`LAMPORT_OTLP_METRICS` | Whether the server exports metrics over OpenTelemetry | `false` | `true`, `false` |
| `telemetry.otlp.traces`<br>`LAMPORT_OTLP_TRACES` | Whether the server exports traces over OpenTelemetry | `false` | `true`, `false` |
| `telemetry.otlp.endpoint`<br>`OTEL_EXPORTER_OTLP_ENDPOINT` | URL of the collector, for OTLP over gRPC. The connection uses TLS with `https` | `http://localhost:4317` | Text |
| `telemetry.otlp.headers`<br>`OTEL_EXPORTER_OTLP_HEADERS` | Headers of each export, such as a token, as `name=value,name=value`. Values are percent-encoded | None | Text |
| `telemetry.otlp.ca_file`<br>`OTEL_EXPORTER_OTLP_CERTIFICATE` | Certificates of further authorities to trust, as PEM, for `https`. Those of the system are always trusted | None | Text |
| `telemetry.otlp.service_name`<br>`OTEL_SERVICE_NAME` | Name of the server in the exported metrics and traces | `lamport` | Text |
| `log.level`<br>`LAMPORT_LOG_LEVEL` | Most detailed level that the server logs, until it is changed over HTTP | `info` | `trace`, `debug`, `info`, `warn`, `error`, `off` |
| `log.format`<br>`LAMPORT_LOG_FORMAT` | Form of a line. With `json`, each line is a JSON object | `text` | `text`, `json` |

<!-- Generated from lamport-config: end -->

## Related reading

- [Flow control](../architecture/flow-control.md)
- Time limits of [commands](../architecture/commands.md#time-limits) and
  [queries](../architecture/queries.md#time-limits)
- [Health and shutdown](../architecture/health.md)

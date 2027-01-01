# Configure a server

A server reads its settings from an optional YAML file and from environment variables. Only the URL of the database is
required. For the design decisions, see
[Configuration](../architecture/configuration.md).

## Specify the database

`LAMPORT_DATABASE_URL` contains the connection URL of a [PostgreSQL](./postgresql.md) database:

```bash
LAMPORT_DATABASE_URL=postgres://lamport:password@localhost:5432/lamport lamport
```

To keep the password out of the environment, store the URL in a file of its own, and specify the file in the
configuration:

```yaml
database:
  url_file: /run/secrets/lamport-database-url
```

`database.url` and `database.url_file` can't be used together in the configuration file. `LAMPORT_DATABASE_URL`
overrides both.

The server creates its tables in an empty database. It doesn't start without a URL. While the port refuses connections
or PostgreSQL is starting, the server retries for 30 seconds and then exits. It exits at once after any other error,
such as an unknown host name. A container of PostgreSQL that is starting can also cause such an error. Configure the
container runtime to restart the server.

### Development server

`lamport start-dev` starts a server without PostgreSQL. Its data is in memory and is lost when the server stops. To keep
the data, specify a file:

```bash
lamport start-dev --db-file lamport.db
```

The server also creates `lamport.db-wal` and `lamport.db.lock`. To copy the data, stop the server and copy `lamport.db`
and `lamport.db-wal`.

A development server doesn't use the settings of the section `database`, and ignores their environment variables. It is
a single node, and is not supported in production.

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
     url_file: /run/secrets/lamport-database-url

   limits:
     connections: 2000
   ```

3. Validate the file and the environment variables:

   ```bash
   lamport config check lamport.yaml
   ```

4. Start the server:

   ```bash
   lamport --config-file lamport.yaml
   ```

`LAMPORT_CONFIG_FILE` can contain the path in place of `--config-file`. If both are present, the server reads the file
of `--config-file`. Changes to the file or to a variable take effect after a restart.

## Override a setting

An environment variable overrides its setting in the file. Nodes can therefore share a file:

```bash
LAMPORT_GRPC_PORT=19791 lamport --config-file lamport.yaml
```

An empty variable has no effect.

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
| `url:` and `url_file:` in the section `database` | Alternatives, both set |
| `limits:` without a setting | Section without settings |

`lamport config check` reports the same errors. It ignores `LAMPORT_CONFIG_FILE`, and doesn't check whether the port is
free or the database is reachable. It doesn't validate the format of the URL, and doesn't read the file of
`database.url_file`. Without a URL for the database, the
settings are valid for a development server only, and the command says so.

| Exit code | Meaning |
| ---: | --- |
| 0 | Valid settings |
| 1 | Invalid settings, or file not readable |
| 2 | Wrong arguments |

## Settings

Each setting has a key in the file, with the section before the dot. All settings except `database.url_file` also have
an environment variable. Write numbers with decimal digits only, without leading zeros.

The list is complete. The server ignores the variable of any other setting, and doesn't start with its key.

<!-- Generated from lamport-config: start -->

| Setting | Description | Default | Values |
| --- | --- | ---: | --- |
| `listen.grpc_port`<br>`LAMPORT_GRPC_PORT` | Port for gRPC, on every IPv4 network interface | 19780 | 1 to 65535 |
| `database.url`<br>`LAMPORT_DATABASE_URL` | Connection URL of PostgreSQL. Required, except by `lamport start-dev` | None | Text |
| `database.url_file` | File that contains the connection URL, in place of `database.url` | None | Text |
| `database.max_connections`<br>`LAMPORT_DATABASE_MAX_CONNECTIONS` | Connections to PostgreSQL for statements. Further statements wait in the server | 12 | 1 to 262143 |
| `commands.timeout_ms`<br>`LAMPORT_COMMAND_TIMEOUT_MS` | Longest timeout that a sender can set for a command, in milliseconds | 300000 | 1 to 31536000000 |
| `queries.timeout_ms`<br>`LAMPORT_QUERY_TIMEOUT_MS` | Longest timeout that a sender can set for each result of a query, in milliseconds | 300000 | 1 to 31536000000 |
| `limits.connections`<br>`LAMPORT_LIMIT_CONNECTIONS` | Connections that are open at once, of all clients | 1000 | 1 to 4294967295 |
| `limits.receiving_bytes`<br>`LAMPORT_LIMIT_RECEIVING_BYTES` | Bytes of incomplete messages, of all clients | 268435456 | At least 4194304 |
| `limits.sending_bytes`<br>`LAMPORT_LIMIT_SENDING_BYTES` | Bytes of unread messages of more than 32 KiB, of all clients | 268435456 | At least 4194304 |
| `limits.unread_bytes`<br>`LAMPORT_LIMIT_UNREAD_BYTES` | Bytes of unread results and updates of one query | 67108864 | At least 4194304 |
| `limits.unread_total_bytes`<br>`LAMPORT_LIMIT_UNREAD_TOTAL_BYTES` | Bytes of unread results and updates of all queries | 268435456 | At least 4194304 |
| `limits.waiting_call_bytes`<br>`LAMPORT_LIMIT_WAITING_CALL_BYTES` | Bytes of commands and queries that wait for a handler, and of open live queries, of all clients | 268435456 | At least 1 |
| `limits.subscriptions`<br>`LAMPORT_LIMIT_SUBSCRIPTIONS` | Command or query names that one handler can subscribe to | 10000 | At least 1 |
| `shutdown.drain_ms`<br>`LAMPORT_SHUTDOWN_DRAIN_MS` | Longest time for running commands and queries to finish during a shutdown, in milliseconds | 10000 | 1 to 31536000000 |

<!-- Generated from lamport-config: end -->

## Related reading

- [Flow control](../architecture/flow-control.md)
- Time limits of [commands](../architecture/commands.md#time-limits) and
  [queries](../architecture/queries.md#time-limits)
- [Health and shutdown](../architecture/health.md)

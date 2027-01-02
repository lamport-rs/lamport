# Configuration

Lamport reads settings from environment variables and an optional YAML file. For the settings and their use, see
[Configure a server](../admin/configuration.md).

Environment variables, the file and the default values are merged for each setting individually. Dependencies between
settings are validated after the merge.

## Declaring a setting

Each setting is declared as one field in `lamport-config`, with its comment, default, range and environment variable.
A setting without a default has an example. The variables start with `LAMPORT_`, or have the name that OpenTelemetry
defines for the setting. The template that `lamport config template` prints and the [list of
settings](../admin/configuration.md#settings) are generated from these declarations. To update the list, see
[Contributing](../../CONTRIBUTING.md#build-and-test).

## Secrets

- Secrets are set in the configuration file or with environment variables. Only private keys have files of their own,
  `listen.grpc_tls.key_file` and `database.tls.key_file`. The password of the database can also come from a [password
  command](../admin/configuration.md#password-command).
- Secrets never appear in messages. The YAML library can quote the lines around an error, which may contain a secret.
  Lamport disables these quotes. Error messages still state the problem and its position.

## Design decisions

### Environment variables override the file

- **Benefit**: nodes can share a file and override individual settings, such as their names.
- **Cost**: the file alone doesn't show the effective configuration of a server.

### An empty setting in the file is an error

- **Reason**: otherwise, `token:` without a value would leave the server open.
- **Cost**: a template with empty values can't be used as a configuration file.

### An unknown environment variable is ignored

- **Reason**: other programs can set variables with the same prefix, for example Kubernetes for a Service named
  `lamport`.
- **Cost**: a typo in the name of a variable has no effect, and nothing reports it.

### Password command on a schedule and after a refusal

- **Reason**: the database driver doesn't run code before it signs in, so the node can't run the command for each
  connection.
- **Benefit**: a new connection doesn't wait for the command, as long as the password is accepted.
- **Cost**: the first connections after a changed password are refused once.

## Related reading

- [Configure a server](../admin/configuration.md)
- [Security](./security.md)

# Configuration

Lamport reads settings from environment variables and an optional YAML file. The path of the file is set with
`--config-file` or `LAMPORT_CONFIG_FILE`. If both are present, `--config-file` applies. Changes take effect after a
restart. For the settings and the steps to use a file, see [Configure a server](../admin/configuration.md).

## Precedence

1. Environment variable. An empty or unknown variable is ignored. So is a port variable with an address such as
   `tcp://10.96.0.12:19780`, which Kubernetes sets for a Service.
2. Configuration file.
3. Default value. The URL of the database has none, and the server doesn't start without it.

Precedence applies to each setting individually. Dependencies between settings are validated after all sources are
merged. A secret and the file that contains it are alternatives within the configuration file.

## Declaring a setting

Each setting is declared as one field in `lamport-config`, with its comment, default, range and environment variable.
A setting with text has an example in place of the default and the range. The template that `lamport config template`
prints and the [list of settings](../admin/configuration.md#settings) are generated from these declarations. A test
fails if the list is outdated. To update the list:

```bash
UPDATE_GENERATED_FILES=1 cargo test -p lamport-config
```

## Secrets

- Each secret has a second setting with the suffix `_file`, which specifies a file that contains the secret.
- An environment variable with the secret overrides both settings.
- Secrets never appear in messages. The YAML library can quote the lines around an error, which may contain a secret.
  Lamport disables these quotes. Error messages still state the problem and its position. The PostgreSQL driver logs
  parameters of the URL that it doesn't know. Lamport logs only their names.

## Validation at startup

The server doesn't start if the configuration contains:

- An unknown key
- A setting without a value, or a section without settings, in the file
- A value outside its range
- A secret and the file that contains it
- An access or TLS setting without the setting it depends on

Only the first error is reported. A value in the file must be in its range even if a variable overrides it.

`lamport config check` runs the same validation on a file and the environment variables without starting a server. It
doesn't read files that contain secrets, because they can be missing on the computer that runs the check.

The development server (`lamport start-dev`) ignores the environment variables of the database. It can therefore run in
an environment that is set up for a server on PostgreSQL.

## Design decisions

### Single declaration

- **Reason**: the template and the list of settings always match the code.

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

## Related reading

- [Configure a server](../admin/configuration.md)
- [Security](./security.md)

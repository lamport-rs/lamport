# Configuration

Lamport reads settings from environment variables and an optional YAML file. The path of the file is set with
`--config-file` or `LAMPORT_CONFIG_FILE`.

## Precedence

1. Environment variable. An empty variable is treated as unset.
2. Configuration file.
3. Default value.

Precedence applies to each setting individually. Dependencies between settings are validated after all sources are
merged.

## Declaring a setting

Each setting is declared as one field in `lamport-config`, with its comment, default, range and environment variable.
The JSON schema and the template file with all settings are generated from these declarations. A test fails if the
generated files are out of date.

## Secrets

- Each secret has a second setting with the suffix `_file`, which specifies a file that contains the secret.
- Secrets never appear in messages. The YAML library can quote the lines around an error, which may contain a secret.
  Lamport disables these quotes. Error messages still state the problem and its position.

## Validation at startup

The server doesn't start if the configuration contains:

- An unknown key
- A setting without a value in the file
- A value outside its range
- An access or TLS setting without the setting it depends on

`lamport config check` runs the same validation on a file without starting a server.

## Design decisions

### Single declaration

- **Reason**: the schema and the template always match the code.

### Environment variables override the file

- **Benefit**: nodes can share a file and override individual settings, such as their names.
- **Cost**: the file alone doesn't show the effective configuration of a server.

### An empty setting in the file is an error

- **Reason**: otherwise, `token:` without a value would leave the server open.
- **Cost**: a template with empty values can't be used as a configuration file.

## Related reading

- [Security](./security.md)

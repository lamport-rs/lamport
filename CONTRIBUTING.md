# Contributing

For a larger change, open an issue first, so that the idea is agreed before the code is written.

## Build and test

Install [Rust](https://rustup.rs). `rust-toolchain.toml` names the version, and `rustup` installs it.

```bash
cargo run -- start-dev
cargo test
cargo fmt --all
cargo clippy --workspace --all-targets --all-features -- -D warnings
```

`cargo test` needs [Docker](https://docs.docker.com/get-started/get-docker/) for the tests that start containers. To run
only the tests without Docker, see [Testing](docs/development/testing.md).

`cargo run -- start-dev` starts a [development server](docs/admin/configuration.md#development-server) on port 19780
until Ctrl+C. The server accepts connections from other computers without
[authentication](docs/architecture/security.md).

`cargo test` fails if a setting has changed and the [list of settings](docs/admin/configuration.md#settings) hasn't. To
update the list:

```bash
UPDATE_GENERATED_FILES=1 cargo test -p lamport-config
```

The proto files in `proto/` are checked with [Buf](https://buf.build/docs/cli/installation/):

```bash
buf lint
buf format --write
```

### Container image

Each merge into `main` publishes `ghcr.io/lamport-rs/lamport-server:latest`, for Intel and ARM Linux. To start a
development server from the image:

```bash
docker run --rm --pull always -p 19780:19780 ghcr.io/lamport-rs/lamport-server:latest start-dev
```

To build the image from the source:

```bash
docker build -f docker/Dockerfile -t lamport-server .
```

## Checks

The workflow `CI` runs these jobs:

| Job | Checks | Runs |
| --- | --- | --- |
| `title` | The title of the pull request, as described under [The title is the commit](#the-title-is-the-commit) | On a pull request |
| `lint` | Formatting, Clippy with warnings as errors, a build without default features | On a pull request and after its merge into `main` |
| `build` | The tests compile, and the documentation tests pass | On a pull request and after its merge into `main` |
| `test` | All other tests, compiled by `build` and divided over four machines by [cargo-nextest](https://nexte.st), which runs each test in its own process | On a pull request and after its merge into `main` |
| `dependencies` | `cargo deny check`: advisories, bans, licences and sources | On a pull request, after its merge into `main`, and daily |
| `contracts` | `buf lint` and `buf format` for the proto files | On a pull request and after its merge into `main` |
| `image` | The [container image](#container-image) on Intel and ARM: its build, and its start with and without PostgreSQL | On a pull request and after its merge into `main` |
| `latest` | None. Publishes the image if all other jobs succeed and `main` has no newer commit | After a merge into `main` |
| `checks` | The result of `title`, `lint`, `build`, `test`, `dependencies`, `contracts` and `image` | On a pull request |

## From a branch to `main`

1. Branch from `main`. Name the branch after the change: `feat/faster-appends`.
2. Open a pull request against `main`, and write its description under the four headings listed below.
3. Wait for the check `checks`. It fails if any job of the pull request fails.
4. If `main` has moved since the branch last took it in, bring the branch up to date with
   `gh pr update-branch` or the "Update branch" button, and wait for `checks` again.
5. Leave the merge to the reviewer.

`main` rejects every push without a pull request, including a push by an administrator.

## The title is the commit

The repository merges by squash, so one pull request becomes one commit on `main`. The pull request's
title, followed by its number as in `fix: reject an append with a gap (#12)`, is that commit's subject.
The description is the commit's body as written, so delete the template's comments. The commits on the
branch don't reach `main`.

GitHub proposes that subject and body at the merge. Leave both as proposed: to change the commit,
change the pull request.

Write the title as a [Conventional Commits](https://www.conventionalcommits.org) subject:

```text
type: description
type(scope): description
```

- **Type**: `feat`, `fix`, `chore` or `docs` for nearly every change. `perf`, `refactor`, `test`, `build`,
  `ci` and `revert` are accepted too.
- **Scope**: optional. Lower-case letters, digits and hyphens: `fix(protocol): ...`.
- **Breaking change**: `!` after the type or the scope: `feat!: ...`. Say what breaks under "Risks".
- **Description**: what the change does, as a command: "reject", not "rejected". No full stop at the
  end, and 72 characters at most for the whole title.

Dependabot's titles are exempt from the length limit. A pull request made with GitHub's "Revert" button needs its title
rewritten as `revert: ...`.

## The description

| Heading | What goes under it |
| --- | --- |
| What changed | What the code does now that it didn't do before |
| Why | The problem, and a link to the issue if there is one: `Closes #123` |
| How it was tested | The tests that were added or changed, and what else was run |
| Risks | What can go wrong for a user, for stored data or for a running server: when, and how to avoid it or recover. Otherwise only "None." What is unchanged or compatible is not a risk |

# Workspace and crates

## Contents
- Workspace root manifest
- Member crate manifest
- Splitting code into crates
- Lint policy
- Toolchain and formatting
- Features
- Build profiles
- Forked and git dependencies
- Supply-chain checks

## Workspace root manifest

One virtual workspace at the repo root. It owns the member list, every dependency version, the
lint policy, and the build profiles.

```toml
[workspace]
members = ["core", "storage", "server", "test-utils"]
resolver = "2"

[workspace.dependencies]
anyhow = "1"
thiserror = "2"
tokio = { version = "1", features = ["full"] }
tracing = "0.1"
proptest = { version = "1", features = ["handle-panics"] }

[workspace.lints.rust]
unused_unsafe = "deny"

[workspace.lints.clippy]
dbg_macro = "warn"
missing_safety_doc = "deny"
multiple_unsafe_ops_per_block = "deny"
todo = "deny"
undocumented_unsafe_blocks = "deny"
```

Member crates are direct children of the workspace root (`core/`, `storage/`, `server/`), each
named for what it is. The one nesting is a proc-macro crate, which lives inside the crate that
re-exports it (`test-utils/proc-macros/`).

Keep `[workspace.dependencies]` alphabetical. Declare default features minimal at the workspace
level (`default-features = false` where a crate's defaults are heavy) and let members add what
they need.

## Member crate manifest

```toml
[package]
name = "storage"
version = "0.1.0"
publish = false
edition = "2024"

[dependencies]
serde = { workspace = true, features = ["derive", "rc"] }
thiserror = { workspace = true }
tracing = { workspace = true, features = ["release_max_level_debug"] }

# local deps
core = { path = "../core" }

[dev-dependencies]
test-utils = { path = "../test-utils" }

[features]
failure_injection = ["fail/failpoints"]

[lints]
workspace = true
```

Points that are easy to miss:

- `publish = false` on internal crates prevents an accidental `cargo publish`.
- `[lints] workspace = true` is per-crate and opt-in. Add it when creating the crate.
- External deps first, then a `# local deps` group. Sibling crates are referenced by relative
  `path`, not through `[workspace.dependencies]`: the manifest then shows at a glance which
  dependencies are in-repo.
- `tracing` with `release_max_level_debug` compiles `trace!` out of release builds in hot crates.
- Add a new dependency to the root `[workspace.dependencies]` first, then reference it. Before
  adding one, check whether the workspace already has a crate that does the job.

## Splitting code into crates

Split by compile-time boundary, not by tidiness. Reasons to create a crate:

- **Leaf types everyone needs** (errors, core data types, shared utilities): small,
  low in the graph, so a change there is the only thing that rebuilds the world.
- **Proc macros** must be their own crate; nest it as `<crate>/proc-macros` with the parent
  re-exporting (`test-utils` → `test-utils/proc-macros`).
- **Test-only support** (a `test-utils` crate) so production crates never
  link test code. Keep such crates nearly dependency-free; they are compiled into every test
  binary.
- **Constants shared across process boundaries** (`metric` holds only metric-name constants).
- **Independent data structures** (a concurrent map, an interval tree) that can be tested and
  benchmarked alone.

Watch for dev-dependency cycles: a dev-dependency on a crate higher in the graph makes the lower
crate compile twice. Move the test to the higher crate instead and leave a comment saying why.

## Lint policy

This file does not define the project's base lint set. It adds three things on top of it:

1. **Extra workspace lints** (the `[workspace.lints]` entries shown above): unsafe hygiene plus
   `todo` and `dbg_macro`. Merge them into the workspace's lint tables; where the base set
   already lists one at a lower level, raise it to the level shown here.
2. **`clippy.toml`** for test ergonomics:
   ```toml
   allow-dbg-in-tests = true
   allow-panic-in-tests = true
   check-private-items = true
   ```
3. **Per-file opt-in strictness** for code that must never panic. Put this at the top of the
   module, not the crate, so strictness follows risk:
   ```rust
   #![deny(
       clippy::unwrap_used,
       clippy::expect_used,
       clippy::panic,
       clippy::unimplemented,
       clippy::unreachable
   )]
   ```
   Apply it to control-plane code such as coordination and planning modules, where a panic would
   take the whole system down.

Suppress narrowly, on the one statement, and give the reason in the attribute:

```rust
#[allow(clippy::unwrap_used, reason = "the regex is a compile-time constant")]
```

Crate-wide `#![allow(..., reason = "...")]` is for lints that are noise for the whole crate
(`clippy::type_complexity`, `clippy::too_many_arguments`).

CI runs clippy as `cargo clippy --workspace --all-targets --all-features -- -D warnings`, so a
warning is a failure. A `cargo lint` alias in `.cargo/config.toml` keeps the local command short:

```toml
[alias]
lint = "clippy --all-targets"
```

## Toolchain and formatting

- Pin the compiler in `rust-toolchain.toml` (`channel`, `profile`, `components`). Everyone and CI
  then build with the same compiler.
- `rustfmt.toml` sets the formatting edition. Use only stable rustfmt options, so formatting never
  depends on a nightly toolchain.
- CI checks `cargo fmt -- --check`. Format before finishing.

## Features

- Features are additive and named for capability: `failure_injection`, `redact_sensitive`,
  `bench`.
- A feature that enables instrumentation forwards to dependencies:
  `failure_injection = ["fail/failpoints", "util/failure_injection"]`.
- Gate the *call site* (`#[cfg(feature = "failure_injection")]`), and keep names/constants always
  compiled so other binaries can refer to them.
- CI builds both `--all-features` and `--no-default-features`. Code must compile in both; a
  `use` that is only needed under a feature needs the same `cfg`.

## Build profiles

Custom profiles inherit from `dev` or `release` and change one concern each:

```toml
[profile.ci]
inherits = "dev"
split-debuginfo = "unpacked"   # faster linking
debug = 1                      # line tables only: backtraces still work

[profile.ci.package."*"]
opt-level = 2                  # optimize deps once; tests run faster

[profile.release]
debug = true
lto = "thin"

[profile.ci-release]
inherits = "release"
debug-assertions = true
overflow-checks = true
```

Comment every non-obvious profile setting with its reason, as above. `ci-release` is the
interesting one: release speed with debug assertions and overflow checks still on.

Repo-wide rustflags go in `.cargo/config.toml`; forcing frame pointers
(`-C force-frame-pointers=yes`) gives profilers usable stacks.

## Forked and git dependencies

When a dependency must be patched, fork it and redirect with `[patch.crates-io]` at the workspace
root, pinned to a **tag or rev** (a branch moves under you). In `[workspace.dependencies]` the
patched crates use `version = "*"` under a comment block saying the real version comes from the
patch section. Keep forked deps in their own labelled group so they are easy to audit.

## Supply-chain checks

`deny.toml` (cargo-deny) enforces a license allow-list, bans duplicate versions
(`multiple-versions = "deny"` with an explicit `skip` list), and checks advisories. Every ignored
advisory carries a `reason`. CI treats bans/licenses/sources as hard failures and advisories as
a soft failure. Also run `cargo update --workspace --locked` in CI to prove `Cargo.lock` is
current, and pass `--locked` to every CI cargo command.

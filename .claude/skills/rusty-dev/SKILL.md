---
name: rusty-dev
description: Practical conventions for building and maintaining production Rust services - Cargo workspace layout, lint policy, error types and invariant macros, unsafe discipline, tokio async and graceful shutdown, tracing and metrics, property and failure-injection testing, benchmarks. Use whenever writing, reviewing, refactoring, or debugging Rust code, creating a crate or Cargo workspace, editing Cargo.toml, adding tests or benchmarks, deciding between panic and Result, writing unsafe, or wiring up async tasks - even when the user only says "add a function", "fix this test", or "set up the project" in a Rust repo.
---

# rusty-dev

Conventions for writing Rust the way a large production service is written: a multi-crate
workspace, long-running async processes, and a test suite that has to stay fast and trustworthy.
Each reference file gives the convention, the reason for it, and code to adapt.

Follow the host project's own conventions first when they exist and differ. This skill fills the
gaps and supplies defaults for new code.

## Workflow

1. **Orient.** Read the workspace `Cargo.toml`, `rust-toolchain.toml`, `clippy.toml`, and the
   target crate's `Cargo.toml` before editing. They decide edition, lints, and which dependencies
   already exist.
2. **Route.** Pick the reference files for the task from the table below and read only those.
3. **Implement** in the style of the surrounding crate.
4. **Verify.** Run `scripts/verify.sh` (below). Fix what it reports and rerun until it passes.
5. **Report** what was run and what was skipped, with the output if anything failed.

## Routing

| Task | Read |
| --- | --- |
| New crate, new dependency, features, lints, profiles, toolchain | [references/workspace-and-crates.md](references/workspace-and-crates.md) |
| Defining errors, `?` vs panic, invariants, error conversions | [references/error-handling.md](references/error-handling.md) |
| Writing, tagging, or running tests; property, stateful, or fault-injection tests; flaky or slow tests | [references/testing.md](references/testing.md) |
| Any `unsafe` block, fn, trait, or impl | [references/unsafe-code.md](references/unsafe-code.md) |
| tokio tasks, `select!`, shutdown, locks, channels, CPU-bound loops | [references/async-and-concurrency.md](references/async-and-concurrency.md) |
| Log levels, spans, metrics, secrets in logs | [references/observability.md](references/observability.md) |
| Public types, newtypes, derives, conversions, rustdoc | [references/api-and-types.md](references/api-and-types.md) |
| Benchmarks, allocation, build profiles for speed | [references/performance.md](references/performance.md) |

Most tasks need one or two files. A new crate usually needs workspace + error-handling + testing.

## Rules that apply to every change

These are short because the reasoning lives in the reference files; read the linked file before
bending one.

- **Dependencies are declared once.** Versions live in `[workspace.dependencies]`; member crates
  write `foo = { workspace = true }` and add only features. This keeps one version of each crate
  in the build. → workspace-and-crates.md
- **Every crate opts into workspace lints** with `[lints] workspace = true`. A crate without it
  silently escapes the lint policy.
- **Recoverable failures return `Result`; they do not panic.** In library and server code, a
  broken invariant returns an internal error (the `invariant!` pattern) so one bad request cannot
  take the process down. `unwrap`/`expect` are fine in tests, and elsewhere need a reason that
  the value cannot fail. → error-handling.md
- **No `todo!()`, no stray `dbg!()`.** Both are denied in CI. Return an explicit "unsupported"
  error for unfinished paths.
- **Each `unsafe` operation gets its own block and its own `// SAFETY:` comment**; each `unsafe
  fn` gets a `# Safety` doc section. → unsafe-code.md
- **User data and credentials never reach a log or error message unredacted.** Wrap them in a
  redacting type. → observability.md
- **Every spawned task has a shutdown path.** → async-and-concurrency.md
- **New behaviour ships with a test**, and tests that touch shared external state are tagged so
  the runner can serialize them. → testing.md

## Verify

Run from the workspace root:

```bash
bash .claude/skills/rusty-dev/scripts/verify.sh            # whole workspace
bash .claude/skills/rusty-dev/scripts/verify.sh -p my-crate # one crate
```

The script runs, in order: `cargo fmt --check`, `cargo clippy --all-targets --all-features -D
warnings`, `cargo check --no-default-features`, tests (nextest when installed, otherwise `cargo
test`), then doctests. It stops at the first failing stage and prints which stage failed and how
to rerun only that stage. Pass `--quick` to skip tests while iterating, and run the full gate
before declaring the work done.

If `cargo` is not on `PATH` the script says so and exits 2; report that verification could not
run rather than claiming success.

Tests that need external services (databases, containers) are the project's responsibility to
gate; see the tagging scheme in testing.md.

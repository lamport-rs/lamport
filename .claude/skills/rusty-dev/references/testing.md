# Testing

## Contents
- Writing a test
- Async tests
- Tagging tests for the runner
- Running tests
- Property tests
- Stateful property tests
- Failure injection
- Eventually-consistent assertions
- Integration test binaries
- Doctests
- Checklist for a new test

This file covers how to write, tag, and run tests. Which file a given test belongs in is
outside its scope. Shared test helpers go in a test-support crate listed under
`[dev-dependencies]`, never in production crates; keep that crate nearly dependency-free, since
it is compiled into every test binary.

## Writing a test

```rust
use pretty_assertions::assert_eq;

#[test]
fn merges_adjacent_intervals() {
    let mut tree = IntervalTree::default();
    tree.insert(1..3);
    tree.insert(3..5);
    assert_eq!(tree.intervals().collect::<Vec<_>>(), vec![1..5]);
}
```

- Name the test for the behaviour, not the function (`merges_adjacent_intervals`, not
  `test_insert`).
- `pretty_assertions::assert_eq` gives a diff on failure; worth it for any struct or collection.
- `unwrap()` and `dbg!` are allowed in tests (see the `clippy.toml` settings in
  workspace-and-crates.md).
- A regression test gets a doc comment saying what bug it guards against.

## Async tests

```rust
#[tokio::test(flavor = "multi_thread")]
async fn replicates_inserts() {
    init_test_logging();
    // ...
}
```

Use `flavor = "multi_thread"` when the code under test spawns tasks that must make progress while
the test body blocks or awaits. Plain `#[tokio::test]` (current-thread) suits tests of pure async
logic. Call a logging initializer first so failures come with logs; make it idempotent by
ignoring the "already initialized" error, since many tests share one process.

## Tagging tests for the runner

Put a tag in the test's *path* by nesting it in a module named for the tag. Any runner can then
select or exclude by path, with no custom tooling:

```rust
mod serial {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn snapshot_restores_after_restart() { /* ... */ }
}

mod slow {
    // ...
}
// path:  ...::serial::snapshot_restores_after_restart
```

Tags and what they mean:

| Tag | Meaning | Runner effect |
| --- | --- | --- |
| `serial` | Touches shared state (a database, a port, env vars, failpoints) | One at a time within its group |
| `slow` | Long-running | Excluded from the default local run; included in CI |
| `proptest` | Generative test | Never retried: a retry would hide a real, seed-dependent failure |

The runner side is `.config/nextest.toml`:

```toml
[profile.default]
default-filter = 'not test(/::slow::/)'
slow-timeout = { period = "120s", terminate-after = 2, grace-period = "20s" }

[profile.ci]
default-filter = 'all()'

[test-groups]
serial = { max-threads = 1 }

[[profile.default.overrides]]
filter = 'test(/::serial::/)'
test-group = 'serial'

[[profile.default.overrides]]
filter = 'test(/::proptest::/)'
retries = 0
```

Tests needing two tags nest both modules (`mod serial { mod slow { ... } }`). Under plain
`cargo test`, where nextest groups do not apply, add `#[serial_test::serial]` to serial tests for
in-process exclusion.

To cap concurrency instead of fully serializing (say, at most three tests against one service),
hold a permit from a `static` `tokio::sync::Semaphore` for the duration of each test in the
group.

## Running tests

```bash
cargo nextest run                               # default profile and filter
cargo nextest run -p my-crate
cargo nextest run -E 'test(/::serial::/)'       # only one tag
cargo nextest run --ignore-default-filter       # include what the default filter hides
cargo test --doc                                # nextest does not run doctests
cargo test -p my-crate some_test_name           # plain cargo also works
```

In CI, pass `--locked`, select the `ci` profile, enable test-only features, and run doctests as a
separate step.

## Property tests

Use `proptest` through the `test-strategy` attribute, which reads like a normal test:

```rust
use proptest::prelude::*;
use test_strategy::proptest;

#[proptest]
fn roundtrips_through_text(value: Decimal) {
    let text = value.to_string();
    prop_assert_eq!(text.parse::<Decimal>().unwrap(), value);
}

#[proptest]
fn never_generates_unsupported(
    #[strategy(ColumnType::arbitrary_with(TypeOptions { unsupported: false, ..Default::default() }))]
    ty: ColumnType,
) {
    Schema::column(&ty).expect("unsupported type generated");
}
```

Practices:

- **Derive `Arbitrary` on domain types** (`#[derive(test_strategy::Arbitrary)]`) so every test
  can ask for one. For types with constraints, implement `Arbitrary` with a `Parameters` struct
  that callers tune through `arbitrary_with`.
- **Good properties**: round-trips (encode/decode, print/parse), equivalence with a simple model
  or reference implementation, invariants that hold after any operation, and "never panics".
- **Commit `proptest-regressions/`.** Those files replay previously failing seeds first; they are
  regression tests. Have CI upload them as artifacts on failure so they can be committed.
- **Do not retry** property tests (the `proptest` tag above).
- Compare floats with a tolerance; generate values within the domain rather than filtering most
  inputs out with `prop_assume!`.

## Stateful property tests

For systems where bugs depend on a *sequence* of operations, generate operation sequences, run
them against the real system, check postconditions after each step, and shrink a failure by
removing steps. The `proptest-stateful` crate provides this; you implement one trait:

| Method | Purpose |
| --- | --- |
| `op_generators(&self)` | Strategies for operations valid in the current model state |
| `preconditions_met(&self, op)` | Whether `op` is still valid (needed while shrinking) |
| `next_state(&mut self, op)` | Update the model |
| `init_test_run()` / `run_op(op, ctx)` | Build the real system and apply one operation |
| `check_postconditions(ctx)` | Compare the real system with the model |
| `clean_up_test_run(ctx)` | Tear down |

Keep the model state far simpler than the system: a `HashMap` standing in for a table, a `Vec`
standing in for a log. A model as complicated as the system proves nothing.

## Failure injection

Failpoints let a test force an error, panic, or delay at a named point in production code. Use
the `fail` crate behind a feature so release builds contain nothing:

```toml
[dependencies]
fail = { workspace = true }

[features]
failure_injection = ["fail/failpoints"]
```

```rust
/// Declares a failpoint. Compiles to nothing unless `failure_injection` is enabled.
#[macro_export]
macro_rules! set_failpoint {
    ($name:expr) => {{
        #[cfg(feature = "failure_injection")]
        fail::fail_point!($name);
    }};
    ($name:expr, $e:expr) => {{
        #[cfg(feature = "failure_injection")]
        fail::fail_point!($name, $e);
    }};
}
```

```rust
// Production code
set_failpoint!(failpoints::SNAPSHOT_TABLE);
set_failpoint!(failpoints::UPSTREAM_CONNECT, |_| Err(CoreError::Internal("injected".into())));

// Test code
fail::cfg(failpoints::SNAPSHOT_TABLE, "1*return").expect("failed to configure failpoint");
// ... exercise the system and assert it recovers ...
fail::cfg(failpoints::SNAPSHOT_TABLE, "off").unwrap();
```

- **Failpoint names are `pub const` strings in one module**, each with a doc comment saying where
  it fires and how to use it. Keep the constants always compiled so separate test binaries can
  name them; gate only the call sites.
- Action strings follow the `fail` crate syntax: `"return"`, `"1*return(arg)"`, `"panic"`,
  `"sleep(2000)"`, `"pause"`, `"2*off->panic"`.
- Failpoints are process-global, so tests using them are tagged `serial` and reset the failpoint
  when done. A drop guard is the reliable way: it runs even when the assertion panics.
- Tests need `--features failure_injection`.

## Eventually-consistent assertions

Do not `sleep` for a fixed time and then assert. Poll with a bound:

```rust
/// Polls `check` until it returns true or the attempts run out.
pub async fn eventually<F, Fut>(attempts: u32, delay: Duration, mut check: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    for _ in 0..attempts {
        if check().await {
            return true;
        }
        tokio::time::sleep(delay).await;
    }
    false
}

assert!(
    eventually(40, Duration::from_millis(500), || async { count_rows(&client).await == 3 }).await,
    "replica never reached 3 rows"
);
```

The bound is what turns a hang into a failure with a message.

## Integration test binaries

Each file directly under `tests/` is its own binary and links separately, which is slow for crates with many
test files. Combine them into one:

```toml
[package]
autotests = false

[[test]]
name = "tests"
path = "tests/main.rs"
```

```rust
// tests/main.rs
mod replication;
mod snapshot;
mod util;
```

Adopt this once link time for integration tests becomes noticeable.

## Doctests

Public items carry runnable examples, and CI tests them. Hide setup lines with `# `. Use `no_run`
for examples that need external services and `ignore` only when the example cannot compile on
its own. Declarative macros get a doctest showing the expansion's observable effect.

## Checklist for a new test

- Fails without the change and passes with it.
- Named for the behaviour.
- In a `serial` module if it touches anything shared, a `slow` module if it takes more than a few
  seconds.
- No fixed sleeps; polls with a bound.
- Cleans up global state (failpoints, env vars, temp dirs via `tempfile`).
- Property tests: regression files committed, not retried.

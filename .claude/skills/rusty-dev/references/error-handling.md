# Error handling

## Contents
- Choosing between Result and panic
- One error enum per system
- Constructor and early-return macros
- Invariants instead of assertions
- Adding context
- Converting foreign errors
- Inspecting error chains
- anyhow vs thiserror

## Choosing between Result and panic

A long-running server treats a panic as an outage, so the default is `Result`.

| Situation | Do |
| --- | --- |
| Bad input, I/O failure, unsupported feature | Return a typed error |
| "This cannot happen" inside request handling or shared state | Return an *internal* error via `invariant!` / `internal!` |
| Value provably cannot fail (constant regex, just-checked `Option`) | `expect("why it cannot fail")`, or `unwrap()` under a narrow `#[allow]` with a comment |
| Test code | `unwrap()` freely; the panic is the test failure |
| Startup with invalid configuration, poisoned lock | Panicking is acceptable: there is nothing to recover to |

Prefer `expect` with a message over a bare `unwrap` in non-test code: the message is the
documentation of the assumption.

## One error enum per system

One error enum is used across all crates of the system, plus a `Result` alias:

```rust
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// General error type used across the codebase.
#[derive(Eq, PartialEq, Serialize, Deserialize, Error, Debug, Clone)]
pub enum CoreError {
    /// Additional context attached to another error.
    #[error("{error} ({context})")]
    Context {
        context: String,
        #[source]
        error: Box<CoreError>,
    },

    /// A broken internal invariant. Always a bug.
    #[error("Internal invariant violated: {0}")]
    Internal(String),

    /// A valid request the system does not handle yet.
    #[error("Operation unsupported: {0}")]
    Unsupported(String),

    /// An RPC to another node failed.
    #[error("Error during RPC ({during}): {source}")]
    RpcFailed {
        during: String,
        #[source]
        source: Box<CoreError>,
    },
}

pub type CoreResult<T> = Result<T, CoreError>;
```

Why it looks like this:

- **`Clone + Eq + Serialize + Deserialize`** because errors cross process boundaries and get
  compared in tests. That is why variants hold `String`, not the foreign error: `io::Error` is
  neither `Clone` nor serializable. Drop these derives if errors never leave the process.
- **Every variant has a doc comment** and a `#[error]` message written for an operator.
- **Struct variants name their fields** (`during`, `source`); nested causes use `#[source]` and
  a `Box` to keep the enum small.
- **`Internal` and `Unsupported` are distinct.** One is a bug to fix, the other a known gap;
  callers and metrics treat them differently.
- Put the enum in a leaf crate with few dependencies so every other crate can use it.

Wrap sensitive payloads in the message with a redacting wrapper (see observability.md):
`#[error("Set statement disallowed: {}", Sensitive(statement))]`.

## Constructor and early-return macros

Pair each common variant with two macros: `x_err!(...)` builds the error, `x!(...)` returns
it. Both take `format!` arguments, and debug builds prepend `file:line:col`.

```rust
/// Renders the source location in debug builds only.
#[macro_export]
macro_rules! __location_info {
    ($fstr:literal) => {
        if cfg!(debug_assertions) {
            format!($fstr, format!("{}:{}:{}", file!(), line!(), column!()))
        } else {
            String::new()
        }
    };
}

#[macro_export]
macro_rules! internal_err {
    () => { $crate::internal_err!("entered unreachable code") };
    ($($arg:tt)*) => {
        $crate::CoreError::Internal(format!(
            "{}{}", $crate::__location_info!("in {}: "), format_args!($($arg)*)
        ))
    };
}

/// Return an internal error from the current function. Use where `unreachable!` would go.
#[macro_export]
macro_rules! internal {
    ($($arg:tt)*) => { return Err($crate::internal_err!($($arg)*).into()) };
}
```

Use `unsupported!("window functions in subqueries")` for unfinished paths. This is what replaces
`todo!()`, which the lint policy denies. Note the `.into()`: the macros work in functions
returning any error type that implements `From<CoreError>`.

## Invariants instead of assertions

`assert!` in server code turns a logic bug into a crash. Use `invariant!`, `invariant_eq!`, and
`invariant_ne!`, which return `Internal` instead:

```rust
#[macro_export]
macro_rules! invariant {
    ($cond:expr, $($arg:tt)*) => {
        if !$cond { $crate::internal!($($arg)*); }
    };
    ($cond:expr) => {
        if !$cond { $crate::internal!("invariant failed: {}", stringify!($cond)); }
    };
}
```

```rust
invariant!(rec.is_positive(), "replays should only include positive records");
invariant_eq!(cols.len(), row.len(), "row width must match schema");
```

`invariant_eq!` includes both values (`left = ...; right = ...`) in the message, like
`assert_eq!`. Keep `debug_assert!` for checks too expensive for release builds.

## Adding context

Give the enum a `context` method that wraps `self` in the `Context` variant:

```rust
impl CoreError {
    pub fn context<S: Into<String>>(self, context: S) -> Self {
        CoreError::Context { context: context.into(), error: Box::new(self) }
    }
}
```

Add context where the *caller* knows something the failing function does not (which table, which
RPC). Helper constructors such as `table_err(table, err)` and `view_err(idx, err)` keep call
sites short.

## Converting foreign errors

`?` works across crates through `From` impls. Because the enum is `Clone + Serialize`, foreign
errors are stringified into a variant. A private macro removes the repetition:

```rust
macro_rules! impl_from_to_string {
    ($err_type:ty, $variant:ident) => {
        impl From<$err_type> for CoreError {
            fn from(e: $err_type) -> Self { Self::$variant(e.to_string()) }
        }
    };
}

impl_from_to_string!(std::io::Error, IOError);
impl_from_to_string!(serde_json::Error, SerializationFailed);
```

When a foreign error's `Display` is uninformative, write the `From` by hand and extract the
useful part. `tokio_postgres::Error` is a common case: its `Display` prints only "db error", so
the conversion calls `as_db_error()` and uses the structured server message when there is one.

## Inspecting error chains

Because causes nest, matching the top-level variant misses wrapped errors. Provide a predicate
that walks the chain:

```rust
if err.any_cause(|e| matches!(e, CoreError::Unsupported(_))) { /* fall back */ }
```

Add named helpers for questions asked often (`is_networking_related()`, `caused_by_unsupported()`)
so call sites do not hand-roll chain walks.

## anyhow vs thiserror

- **Library and server crates:** the typed enum (`thiserror`). Callers branch on variants.
- **Binaries, CLI tools, benchmarks, test harnesses:** `anyhow::Result` with `.context(...)`.
  Nobody matches on these errors; they are printed and the process exits.
- Do not expose `anyhow::Error` from a library's public API.

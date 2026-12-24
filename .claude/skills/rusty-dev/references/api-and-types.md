# API and type design

## Contents
- Newtypes
- Derives
- Enums
- Conversions
- Function signatures
- Collections that carry invariants
- Configuration and CLI options
- Visibility and module layout
- Documentation
- Macros

## Newtypes

Wrap primitives that mean something. The compiler then stops a domain index being passed where a
node index was expected.

```rust
/// Postgres's "log sequence number".
#[derive(PartialEq, PartialOrd, Ord, Eq, Clone, Copy, Default, Serialize, Deserialize)]
pub struct Lsn(i64);

/// The LSN of a COMMIT. Distinguished at compile time from LSNs of arbitrary WAL events.
#[derive(PartialEq, PartialOrd, Ord, Eq, Clone, Copy, Default, Serialize, Deserialize)]
pub struct CommitLsn(i64);
```

- Keep the field private when the type has an invariant; expose a constructor that checks it
  (`try_new`) and an accessor. Make it `pub` only for plain labels with no invariant.
- Two newtypes over the same primitive are worth it when confusing them is a bug, as with `Lsn`
  and `CommitLsn`.
- Add `#[repr(transparent)]` when the layout must match the inner type (FFI, transmutes, hashing
  as the inner value).
- Implement `Display` by hand when the textual form matters; do not put `Debug` output into
  user-facing text.

## Derives

Derive what callers will reasonably need; a missing `Debug` or `Clone` on a public type blocks
them later. Typical sets:

| Kind of type | Derives |
| --- | --- |
| Id / small value | `Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord` (+ `Serialize, Deserialize` if it crosses a boundary) |
| Data struct | `Debug, Clone, PartialEq` (+ `Eq`, `Default` where meaningful) |
| Error | `Debug, thiserror::Error` (+ `Clone, PartialEq, Serialize, Deserialize` only if errors travel) |
| Handle to a resource | `Debug` only; `Clone` only if cloning shares the resource intentionally |

`derive_more` supplies `From`, `Into`, `Deref`, `Display` for newtypes. Reusable library crates
turn on `missing_debug_implementations`.

Do not derive `Default` when the zero value is not a valid instance; do not derive `PartialEq`
on types with floats or caches unless field-wise comparison is really the intent.

## Enums

- Prefer an enum to a `bool` parameter or a string: `Durability::Persistent` reads at the call
  site, `true` does not.
- `strum` derives remove boilerplate: `EnumIter` to iterate variants (useful in tests asserting
  every variant is handled), `IntoStaticStr` / `Display` for names (metric labels),
  `EnumString` for parsing, `EnumCount`, and `EnumDiscriminants` for a field-less mirror enum.
- Match exhaustively inside the crate. A `_ =>` arm hides the variant someone adds next year;
  list variants so the compiler points at every site that needs a decision.
- Box large variants (or allow `clippy::large_enum_variant` with a reason when the big variant
  is the common one).
- `enum_dispatch` replaces `Box<dyn Trait>` when the set of implementors is closed and the call
  is hot.

## Conversions

- `From`/`Into` for infallible, lossless conversions; `TryFrom` for anything that can fail, with
  the crate's error type.
- `FromStr` for parsing from user text; pair it with `Display` so the two round-trip, and add a
  property test for the round-trip.
- Avoid `as` for numeric narrowing; use `try_from` or the explicit `checked_`/`saturating_`/
  `wrapping_` method that states the intent.
- Name conversions by cost: `as_x` (free borrow), `to_x` (allocates or computes), `into_x`
  (consumes).

## Function signatures

- Accept the most general borrowed form: `&str` not `&String`, `&[T]` not `&Vec<T>`,
  `impl IntoIterator<Item = T>` when the function only iterates, `impl AsRef<Path>` for paths.
- Return `impl Iterator<Item = T> + '_` rather than collecting when the caller may not need a
  `Vec`.
- Return `Cow<'_, str>` when the common case borrows and the rare case allocates.
- `#[must_use]` on functions whose result is the point (builders, pure computations, guards
  whose drop has an effect).
- More than about five parameters is a sign a parameter struct or builder is wanted. Use
  `derive_builder` or a hand-written builder; hand-written ones suit test setup.
- Generic bounds go in a `where` clause once there is more than one.

## Collections that carry invariants

Encode the invariant in the type instead of checking it at every use:

| Invariant | Type |
| --- | --- |
| Never empty | `vec1::Vec1<T>` (`first()` returns `&T`, not `Option`) |
| Usually tiny | `smallvec::SmallVec<[T; N]>` (see performance.md) |
| Insertion-ordered map | `indexmap::IndexMap` |
| Shared immutable | `Arc<[T]>`, `Arc<str>` |

## Configuration and CLI options

`clap` derive, with options grouped into structs that each subsystem owns and the binary
flattens together:

```rust
#[derive(Parser, Debug, Clone)]
pub struct WorkerOptions {
    /// Memory high water mark, in bytes. If process heap memory exceeds this value, we
    /// will perform evictions. (0 = unlimited)
    #[arg(long, short = 'm', env = "APP_MEMORY_LIMIT")]
    pub memory_limit: Option<usize>,

    /// Frequency at which to check heap allocation against the memory limit (in milliseconds)
    #[arg(long = "memory-check-every", default_value = "100", env = "MEMORY_CHECK_EVERY", hide = true)]
    pub memory_check_freq: u64,
}

#[derive(Parser)]
struct Cli {
    #[command(flatten)]
    worker: WorkerOptions,
}
```

- The doc comment is the `--help` text; write it for an operator and include the unit.
- Every option has an `env` name so deployments can configure without flags.
- `hide = true` for tuning knobs that are not part of the supported surface.
- Parse into typed values (enums with `ValueEnum`, `Duration` via a value parser), not strings.
- Test option parsing with a small wrapper `Parser` in the unit tests.

## Visibility and module layout

- Start private. Use `pub(crate)` for cross-module use and `pub` only for the crate's real API.
  `#![deny(unreachable_pub)]` catches `pub` items nothing outside can reach.
- `lib.rs` holds crate docs, module declarations, and re-exports of the public surface;
  implementation lives in modules.
- Group imports std, then external crates, then `crate::`/`super::`, separated by blank lines.
- Re-export a dependency's types from your crate when they appear in your public signatures, so
  callers do not need a matching version of that dependency.

## Documentation

- Every public item has a `///` comment whose first line is a one-sentence summary.
- Every crate and non-trivial module opens with `//!` explaining what it is for and how the
  pieces fit, ideally with a runnable example.
- Use intra-doc links (``[`ShutdownSender::shutdown`]``) so rustdoc verifies them.
- Standard sections: `# Examples`, `# Errors`, `# Panics`, `# Safety`, `# Invariants`.
- Comments explain *why*: the constraint, the trade-off, the bug being avoided. Good
  constants document both directions ("the value isn't higher because…, isn't lower because…").
- `TODO(name):` with an owner and, when it waits on something external, a link to it.

## Macros

- Prefer a function or a generic. Reach for `macro_rules!` when the thing must `return` from the
  caller, capture `file!()`/`line!()`, or accept `format!`-style arguments.
- Exported macros refer to their own crate's items through `$crate::` and are documented with a
  doctest.
- Helper macros that are only an implementation detail get a `__` prefix and `#[doc(hidden)]`.
- Proc macros live in a `proc-macros` sub-crate, report errors with `syn::Error` at the offending
  token's span, and have UI tests (`trybuild`) for their error messages.

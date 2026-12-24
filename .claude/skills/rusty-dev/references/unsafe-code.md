# Unsafe code

## Contents
- The rules, and what enforces them
- Writing it
- Structure
- Process-global unsafe

This file covers how to write and document `unsafe` once it is justified. When `unsafe` is
warranted and how it must be tested are outside its scope.

## The rules, and what enforces them

The workspace denies these lints, so violations fail CI:

| Lint | Requirement |
| --- | --- |
| `clippy::undocumented_unsafe_blocks` | Every `unsafe {}` has a `// SAFETY:` comment directly above it |
| `clippy::multiple_unsafe_ops_per_block` | One unsafe operation per block, so each has its own justification |
| `clippy::missing_safety_doc` | Every `unsafe fn` / `unsafe trait` has a `# Safety` rustdoc section |
| `unused_unsafe` | No `unsafe` where it is not required |

## Writing it

```rust
/// Returns the two ASCII digits for `n`.
///
/// # Safety
///
/// The caller must guarantee that `n` is less than 100, because only 2-digit numbers are in the
/// lookup table.
unsafe fn get(n: u32) -> &'static [u8; 2] {
    // SAFETY: Caller guarantees n < 100 and every 2-digit number is in the lookup table.
    unsafe { Self::DIGIT_TABLE.get_unchecked(n as usize) }
}

pub fn write_padded(value: u32, dst: &mut BytesMut) {
    if value < 100 {
        // SAFETY: `value` < 100 was just checked, and every 2-digit number is in the table.
        dst.put_slice(unsafe { Digits::get(value) });
    }
}
```

What a good `SAFETY` comment does:

- States the **specific precondition** of the operation and **why it holds here**: which check,
  which invariant, which caller guarantee. "This is safe" is not a justification.
- Is written per operation. Two unsafe calls on adjacent lines get two blocks and two comments,
  even when the reasoning is similar.

`# Safety` on an `unsafe fn` is the contract the *caller* must uphold. The `// SAFETY:` comments
at call sites then discharge that contract point by point.

Inside an `unsafe fn`, still wrap each unsafe operation in its own `unsafe {}` block (the 2024
edition requires it).

## Structure

- Keep the unsafe surface small: a private `unsafe fn` or a small module, wrapped by a safe
  public API that establishes the preconditions.
- Put the check next to the unsafe use so a reader sees both at once.
- If several operations genuinely must share a block (moving elements during an in-place merge),
  allow the lint on that block only and explain the whole algorithm's safety in one comment:
  ```rust
  // SAFETY: <full argument covering every operation in the block>
  #[allow(clippy::multiple_unsafe_ops_per_block, reason = "one argument covers the whole merge")]
  unsafe { /* ... */ }
  ```

## Process-global unsafe

`std::env::set_var` and `remove_var` are `unsafe` in the 2024 edition because they race with
concurrent readers. Use them only at program start before threads exist, or in tests tagged
`serial`, and say which in the comment:

```rust
// SAFETY: tests are tagged `serial`, so we are the only thread mutating the environment.
unsafe { std::env::remove_var("LAG_CONNECT_TIMEOUT_MS") };
```

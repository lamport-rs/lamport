# Performance

## Contents
- Order of work
- Benchmarks
- Build settings that matter
- Allocation
- Hot-path habits
- Profiling

## Order of work

1. Write the clear version.
2. Measure with a benchmark or profiler that reproduces the complaint.
3. Optimize the part the measurement points at.
4. Keep the benchmark so the gain cannot silently regress.

Skipping step 2 is how `unsafe` and unreadable code get added to paths that were never hot.

## Benchmarks

Criterion benchmarks live in `<crate>/benches/<name>.rs` and are registered in the manifest:

```toml
[dev-dependencies]
criterion = { workspace = true, features = ["async_tokio"] }

[[bench]]
name = "serde"
harness = false

# Lets `cargo bench -- <criterion args>` work: without this, libtest's harness for the lib
# target rejects criterion's flags.
[lib]
bench = false
```

```rust
use criterion::{criterion_group, criterion_main, Criterion};

fn serde(c: &mut Criterion) {
    let mut group = c.benchmark_group("Serde");
    let value = build_input();
    let mut buf = Vec::with_capacity(500);

    group.bench_function("Serialize TinyText", |b| {
        b.iter(|| {
            buf.clear();
            serialize(std::hint::black_box(&value), &mut buf)
        })
    });
    group.finish();
}

criterion_group!(benches, serde);
criterion_main!(benches);
```

- Build inputs outside `b.iter`; measure only the operation.
- `black_box` inputs the optimizer could constant-fold.
- Group related cases (`benchmark_group`) and vary size with `BenchmarkId` so scaling is visible.
- Benchmarks needing internals go behind a `bench` feature with `required-features = ["bench"]`
  rather than making internals public.
- Run one benchmark with `cargo bench -p <crate> --bench <name> -- <filter>`.

Micro-benchmarks cover data structures and codecs. System-level benchmarks (throughput, latency
under load) are separate binaries in their own crate.

## Build settings that matter

- Benchmark and profile with `--release`. Debug-build numbers are meaningless.
- `lto = "thin"` in `[profile.release]`; a separate `fat` LTO profile for shipped artifacts,
  since it is slow to build.
- `debug = true` in release keeps symbols for profilers and backtraces at no runtime cost.
- `-C force-frame-pointers=yes` in `.cargo/config.toml` makes sampling profilers reliable.
- `[profile.ci.package."*"] opt-level = 2` optimizes dependencies in test builds: they compile
  once and tests run much faster.

## Allocation

Most avoidable cost in Rust services is allocation and copying.

- Reuse buffers across iterations (`buf.clear()` keeps capacity); `Vec::with_capacity` when the
  size is known.
- `SmallVec<[T; N]>` for collections that are nearly always tiny (a row's key columns). Pick `N`
  from data and note the reasoning.
- Borrow instead of cloning: take `&T`/`&[T]`, return iterators, use `Cow` for
  sometimes-owned values. A `.clone()` added to satisfy the borrow checker in a hot path
  deserves a second look.
- Share immutable data with `Arc` (`triomphe::Arc` where the weak count is
  unneeded). Cloning an `Arc` is a counter increment; cloning the data is not.
- `Box` large, rarely used enum variants so the common case stays small.

## Hot-path habits

- `#[inline]` on small functions called across crate boundaries (generic functions and those in
  the same crate are already candidates). `#[inline(always)]` only with a benchmark behind it.
- Iterators over index loops: no bounds checks, and they compose.
- Avoid formatting (`format!`, `to_string`) in per-row code; write into an existing buffer.
- Check `tracing` level cost: arguments to a disabled `trace!` are not evaluated, but anything
  computed before the macro is.
- Do not hold locks across I/O or `.await`; measure contention before replacing a mutex with a
  lock-free structure.
- Batch: one channel send of a `Vec` beats a thousand sends of one item.

## Profiling

- CPU: a sampling profiler (`perf`, `samply`, Instruments) on a release build with frame
  pointers. The `pprof` crate can produce flamegraphs from inside the process.
- Async stalls: look for long polls (blocking work on a worker thread) before blaming the
  runtime; see async-and-concurrency.md.

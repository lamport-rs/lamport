---
name: ms-rust
description: Applies Microsoft's Pragmatic Rust Guidelines - idiomatic API and library design, what a panic means, when unsafe is allowed and how it is verified, canonical documentation format, structured logging, the base lint set, workspace settings, test placement, macros, FFI, and performance practices. Use before writing, modifying, reviewing, or refactoring any Rust code or Cargo manifest, including small changes and new files, so the relevant guideline files are read first.
---

# Microsoft Pragmatic Rust Guidelines

Guidelines version: 2026-10-09

Each guideline has a code such as M-PANIC-ON-BUG, a one-line reason, and examples. The
guidelines are split by topic under `references/`; every file opens with a contents list of the
guidelines it holds.

## Workflow

1. Read [references/11_universal_guidelines.md](references/11_universal_guidelines.md). It
   applies to every Rust task.
2. From the table below, read the files whose topic matches the task. Read only those; the files
   are long, and unrelated ones add nothing.
3. Write or change the code so it follows the guidelines read.
4. Check the result against those guidelines again. Fix what does not comply and recheck.
5. Stamp files that comply (see "Compliance stamp").

## Which file to read

| Task involves | Read |
| --- | --- |
| Anything in Rust: naming, lints, logging, `Debug`/`Display`, crate splitting | [references/11_universal_guidelines.md](references/11_universal_guidelines.md) |
| What a panic means, panic messages, when `unsafe` is allowed, Miri, soundness | [references/03_correctness_guidelines.md](references/03_correctness_guidelines.md) |
| Doc comments, module docs, re-export docs | [references/04_documentation.md](references/04_documentation.md) |
| Workspace-level settings, edition, MSRV | [references/09_project_guidelines.md](references/09_project_guidelines.md) |
| Application binaries: global allocator, target CPU | [references/02_application_guidelines.md](references/02_application_guidelines.md) |
| Builders, API ergonomics, error conversion with `From`, choosing between concrete types, generics and `dyn`, async API shape | [references/15_libraries_ux_guidelines.md](references/15_libraries_ux_guidelines.md) |
| Public API types, `Send`/`Sync`, leaking third-party types, accepting `impl AsRef`/`impl Read` | [references/13_libraries_interoperability_guidelines.md](references/13_libraries_interoperability_guidelines.md) |
| Where tests go, mockable I/O, statics, newtypes, glob re-exports | [references/14_libraries_resilience_guidelines.md](references/14_libraries_resilience_guidelines.md) |
| Cargo features, `-sys` crates, building on all platforms | [references/12_libraries_building_guidelines.md](references/12_libraries_building_guidelines.md) |
| Declarative or procedural macros | [references/07_macros_guidelines.md](references/07_macros_guidelines.md) |
| Hot paths, allocation, hashing, yield points in async code | [references/08_performance_guidelines.md](references/08_performance_guidelines.md) |
| FFI boundaries, multiple Rust dynamic libraries | [references/05_ffi_guidelines.md](references/05_ffi_guidelines.md) |
| APIs meant to be used by AI agents, meaningful tests, single item paths | [references/01_ai_guidelines.md](references/01_ai_guidelines.md) |

To find one guideline by code:

```bash
grep -rn "M-PANIC-ON-BUG" references/
```

## Rules that apply to every file

- Public items follow M-CANONICAL-DOCS: a summary sentence of about 15 words or fewer, then
  extended documentation, then `# Examples`, `# Errors`, `# Panics`, `# Safety`, and `# Abort`
  sections where they apply. Explain parameters in prose, not in a parameter table.
- Comments are written in American English unless the user asks for another language.

#!/usr/bin/env bash
# Verification gate for a Rust workspace: format, lint, feature-less build, tests, doctests.
#
# Usage (from the workspace root):
#   verify.sh                 # whole workspace
#   verify.sh -p <crate>      # one crate (repeatable)
#   verify.sh --quick         # skip tests and doctests
#   verify.sh --features <f>  # extra features for the test stages (e.g. failure_injection)
#
# Exit codes: 0 all stages passed, 1 a stage failed, 2 could not run (no cargo / no manifest).
set -uo pipefail

packages=()
quick=0
test_features=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        -p|--package)
            [[ $# -ge 2 ]] || { echo "verify: $1 needs a crate name" >&2; exit 2; }
            packages+=("$2"); shift 2 ;;
        --quick) quick=1; shift ;;
        --features)
            [[ $# -ge 2 ]] || { echo "verify: --features needs a value" >&2; exit 2; }
            test_features="$2"; shift 2 ;;
        -h|--help) sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
        *) echo "verify: unknown argument '$1' (try --help)" >&2; exit 2 ;;
    esac
done

# rustup installs to ~/.cargo/bin, which non-login shells often lack on PATH.
if ! command -v cargo >/dev/null 2>&1 && [[ -x "$HOME/.cargo/bin/cargo" ]]; then
    export PATH="$HOME/.cargo/bin:$PATH"
fi
if ! command -v cargo >/dev/null 2>&1; then
    echo "verify: cargo not found on PATH or in ~/.cargo/bin." >&2
    echo "verify: install Rust via https://rustup.rs, then rerun. Nothing was checked." >&2
    exit 2
fi
if [[ ! -f Cargo.toml ]]; then
    echo "verify: no Cargo.toml in $(pwd). Run from the workspace root. Nothing was checked." >&2
    exit 2
fi

# Scope: named crates, or the whole workspace.
scope=()
if [[ ${#packages[@]} -gt 0 ]]; then
    for p in "${packages[@]}"; do scope+=(-p "$p"); done
else
    scope+=(--workspace)
fi

# --locked keeps the gate from rewriting Cargo.lock; only usable once a lockfile exists.
locked=()
[[ -f Cargo.lock ]] && locked+=(--locked)

feature_args=()
[[ -n "$test_features" ]] && feature_args+=(--features "$test_features")

run_stage() {
    local name="$1"; shift
    echo
    echo "==> $name"
    echo "    $*"
    if ! "$@"; then
        echo
        echo "verify: FAILED at stage '$name'." >&2
        echo "verify: rerun just this stage with:" >&2
        echo "    $*" >&2
        exit 1
    fi
}

# rustfmt has no -p/--workspace split worth using here: --all covers every member.
if [[ ${#packages[@]} -gt 0 ]]; then
    run_stage "format" cargo fmt "${scope[@]}" -- --check
else
    run_stage "format" cargo fmt --all -- --check
fi

# Warnings are errors, across tests/benches/examples and with every feature on.
run_stage "clippy" cargo clippy ${locked[@]+"${locked[@]}"} "${scope[@]}" --all-targets --all-features -- -D warnings

# Catches code that only compiles when a default feature happens to be enabled.
run_stage "check (no default features)" cargo check ${locked[@]+"${locked[@]}"} "${scope[@]}" --all-targets --no-default-features

if [[ $quick -eq 1 ]]; then
    echo
    echo "verify: quick mode passed (format, clippy, check). Tests and doctests were SKIPPED."
    exit 0
fi

if cargo nextest --version >/dev/null 2>&1; then
    # --no-tests=pass: a crate with no tests yet is not a failure.
    run_stage "tests (nextest)" cargo nextest run ${locked[@]+"${locked[@]}"} "${scope[@]}" ${feature_args[@]+"${feature_args[@]}"} --no-tests=pass
    # nextest does not execute doctests, so they need their own stage.
    run_stage "doctests" cargo test ${locked[@]+"${locked[@]}"} "${scope[@]}" ${feature_args[@]+"${feature_args[@]}"} --doc
else
    echo
    echo "verify: cargo-nextest not installed; using cargo test (covers doctests too)."
    run_stage "tests (cargo test)" cargo test ${locked[@]+"${locked[@]}"} "${scope[@]}" ${feature_args[@]+"${feature_args[@]}"}
fi

echo
echo "verify: all stages passed."

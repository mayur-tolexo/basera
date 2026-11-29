#!/usr/bin/env bash
# Runs the Linux checks in a container (ADR-005). Usage: scripts/linux-test.sh [cargo args...]
# With no args: fmt check, clippy, tests, then `basera doctor` unprivileged and privileged.
set -euo pipefail

repo="$(cd "$(dirname "$0")/.." && pwd)"
image="rust:1.100-trixie"
common=(--rm -v "$repo:/work" -w /work
  -v basera-cargo-registry:/usr/local/cargo/registry
  -v basera-rustup:/usr/local/rustup
  -e CARGO_TARGET_DIR=/work/target/linux)

run() { docker run "${common[@]}" "$@"; }

if [[ $# -gt 0 ]]; then
  run "$image" cargo "$@"
  exit
fi

run "$image" bash -c 'rustup component add clippy rustfmt >/dev/null 2>&1;
  cargo fmt --all --check &&
  cargo clippy --workspace --all-targets -- -D warnings &&
  cargo test --workspace &&
  cargo build -q -p basera-cli'

echo "== doctor: default container (Docker seccomp profile, no extra caps)"
run "$image" target/linux/debug/basera doctor
echo "== doctor: privileged container, as root"
run --privileged "$image" target/linux/debug/basera doctor
echo "== doctor: privileged container, as an unprivileged user"
run --privileged --user 1000:1000 "$image" target/linux/debug/basera doctor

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

echo "== Light tier: privileged container, as root"
run --privileged "$image" cargo test -q -p basera-exec --test light -- --test-threads 4
echo "== Light tier: privileged container, as an unprivileged user (uid 1000)"
run --privileged "$image" bash -c 'bin=$(cargo test -q -p basera-exec --test light --no-run --message-format=json 2>/dev/null \
  | python3 -c "import sys, json
for l in sys.stdin:
    try: m = json.loads(l)
    except ValueError: continue
    if m.get(\"reason\") == \"compiler-artifact\" and m.get(\"executable\") and m[\"target\"][\"name\"] == \"light\": print(m[\"executable\"])")
  chmod -R o+rx /work/target/linux
  cd /tmp && setpriv --reuid=1000 --regid=1000 --clear-groups env HOME=/tmp "$bin" --test-threads 4'

echo "== Light tier resource limits: a cgroup delegated to uid 1000, as systemd's Delegate=yes does"
run --privileged --cgroupns=private "$image" bash -c 'bin=$(cargo test -q -p basera-exec --test light_cgroup --no-run --message-format=json 2>/dev/null \
  | python3 -c "import sys, json
for l in sys.stdin:
    try: m = json.loads(l)
    except ValueError: continue
    if m.get(\"reason\") == \"compiler-artifact\" and m.get(\"executable\") and m[\"target\"][\"name\"] == \"light_cgroup\": print(m[\"executable\"])")
  chmod -R o+rx /work/target/linux && chown -R 1000:1000 /sys/fs/cgroup
  cd /tmp && setpriv --reuid=1000 --regid=1000 --clear-groups env HOME=/tmp "$bin" --nocapture'

echo "== doctor: default container (Docker seccomp profile, no extra caps)"
run "$image" target/linux/debug/basera doctor
echo "== doctor: privileged container, as root"
run --privileged "$image" target/linux/debug/basera doctor
echo "== doctor: privileged container, as an unprivileged user"
run --privileged --user 1000:1000 "$image" target/linux/debug/basera doctor

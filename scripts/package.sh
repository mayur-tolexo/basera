#!/usr/bin/env bash
# Builds the static release binaries for one target and packages them the way install.sh
# expects: scripts/package.sh x86_64-unknown-linux-musl [out-dir]
set -euo pipefail

target="$1"
out="${2:-target/dist}"
name="basera-${target}"

cargo build --release --locked --target "$target" -p basera-cli -p baserad -p basera-exec -p basera-display
stage="$out/$name"
rm -rf "$stage" && mkdir -p "$stage/dist"
for b in basera baserad basera-exec basera-display; do
  cp "target/$target/release/$b" "$stage/"
done
strip "$stage"/basera* 2>/dev/null || true
cp LICENSE README.md "$stage/"
cp -r dist/systemd dist/apparmor "$stage/dist/"
tar -C "$out" -czf "$out/$name.tar.gz" "$name"
(cd "$out" && sha256sum "$name.tar.gz" >"$name.tar.gz.sha256")
echo "$out/$name.tar.gz"

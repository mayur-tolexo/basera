#!/usr/bin/env bash
# Checks the image's pins: the Debian snapshot (DEBIAN_SNAPSHOT) and the runsc release
# (GVISOR_RELEASE, also in install.sh and linux-test.sh). Fails when one is older than MAX_AGE_DAYS
# (30), since security updates reach the image only through a bump, or when the copies of the
# runsc pin disagree. Usage: scripts/pin-age.sh
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
max=${MAX_AGE_DAYS:-30}
now=${NOW:-$(date -u +%s)}
fail=0

arg() { sed -n "s/^ARG $1=//p" "$root/Dockerfile" | head -1; }
# Days since a YYYYMMDD date (GNU date -d, else BSD date -j, as on macOS).
age() {
  local s
  s=$(date -u -d "${1:0:4}-${1:4:2}-${1:6:2}" +%s 2>/dev/null) ||
    s=$(date -u -j -f %Y%m%d%H%M%S "${1:0:8}000000" +%s)
  echo $(((now - s) / 86400))
}
check() { # name pin date
  local days
  days=$(age "$3")
  if [ "$days" -gt "$max" ]; then
    echo "STALE  $1 $2: $days days old (limit $max); bump it, as CONTRIBUTING.md says"
    fail=1
  else
    echo "ok     $1 $2: $days days old"
  fi
}

snapshot=$(arg DEBIAN_SNAPSHOT)
runsc=$(arg GVISOR_RELEASE)
[ -n "$snapshot" ] && [ -n "$runsc" ] || { echo "FAIL: no DEBIAN_SNAPSHOT or GVISOR_RELEASE in the Dockerfile"; exit 1; }
check "Debian snapshot" "$snapshot" "$snapshot"
check "runsc release" "$runsc" "$runsc"

for f in scripts/install.sh scripts/linux-test.sh; do
  grep -qF "$runsc" "$root/$f" || { echo "FAIL: $f doesn't pin runsc $runsc"; fail=1; }
done
exit "$fail"

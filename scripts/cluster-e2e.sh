#!/usr/bin/env bash
# Cluster mode end to end: Postgres, two real chunks and a router (deploy/compose/cluster.yaml).
# Usage: scripts/cluster-e2e.sh            (KEEP=1 leaves the cluster running)
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
compose=(docker compose -f "$root/deploy/compose/cluster.yaml")
secrets="$root/deploy/compose/secrets"
url=http://127.0.0.1:7878
agents=/apis/basera.dev/v1alpha1/agents

fail() { echo "FAIL: $*" >&2; exit 1; }
cleanup() { [ "${KEEP:-}" = 1 ] || "${compose[@]}" down -v --remove-orphans >/dev/null 2>&1 || true; }
trap cleanup EXIT

mkdir -p "$secrets"
echo "postgres://postgres:basera@postgres:5432/basera" > "$secrets/dsn"
printf 'e2e-%s' "$(openssl rand -hex 24)" > "$secrets/cluster-secret"
printf 'bsr_e2eadmin_%s' "$(openssl rand -hex 24)" > "$secrets/admin-token"
token=$(cat "$secrets/admin-token")

echo "== starting Postgres, two chunks and a router"
"${compose[@]}" up -d --build --wait --wait-timeout 300 >/dev/null

api() { # method path [json]
  local m=$1 p=$2
  shift 2
  curl -sS -o /tmp/cluster-e2e.out -w '%{http_code}' -X "$m" -H "authorization: Bearer $token" \
    -H 'content-type: application/json' "$url$p" "$@"
}
body() { cat /tmp/cluster-e2e.out; }
# No explicit resources: router and chunk both count the default (256 MiB). Light chunks enforce
# per-agent limits only where a cgroup is delegated, which these containers don't have.
agent() { # name state
  printf '{"apiVersion":"basera.dev/v1alpha1","kind":"Agent","metadata":{"name":"%s"},"spec":{"class":"default","state":"%s"}}' "$1" "$2"
}
chunk_of() { api GET "$agents" >/dev/null; body | jq -r --arg n "$1" '.items[] | select(.metadata.name == $n) | .status.chunk'; }

# Chunks register within a lease period; the router reads them every 2 s.
for _ in $(seq 1 30); do
  [ "$(api GET /capacity)" = 200 ] && [ "$(body | jq '.chunks | length')" = 2 ] && break
  sleep 1
done
[ "$(body | jq '.chunks | length')" = 2 ] || fail "two chunks did not register: $(body)"

echo "== six agents spread over both chunks, and run commands"
for i in 1 2 3 4 5 6; do
  code=$(api PUT "$agents/a$i" -d "$(agent "a$i" Running)")
  [ "$code" = 201 ] || fail "create a$i: $code $(body)"
done
used=$(for i in 1 2 3 4 5 6; do chunk_of "a$i"; done | sort -u | wc -l | tr -d ' ')
[ "$used" = 2 ] || fail "agents all landed on one chunk"
for i in 1 2 3 4 5 6; do
  code=$(api POST "$agents/a$i/tools/exec" -d '{"program":"sh","args":["-c","echo hi-$HOSTNAME"]}')
  [ "$code" = 200 ] && body | jq -e '.stdout | startswith("hi-")' >/dev/null || fail "exec in a$i: $code $(body)"
done

echo "== fill the cluster until it refuses"
placed=0
for i in $(seq 1 20); do
  code=$(api PUT "$agents/f$i" -d "$(agent "f$i" Running)")
  [ "$code" = 201 ] && placed=$((placed + 1)) && continue
  [ "$code" = 507 ] || fail "fill f$i: $code $(body)"
  break
done
# 2 chunks x 2 GiB, 6 x 256 MiB already held: exactly (4096 - 1536) / 256 = 10 more.
[ "$placed" = 10 ] || fail "placed $placed more agents, expected 10"
api GET /capacity >/dev/null
res=$(body | jq '.totals.reservedMemoryBytes')
cap=$(body | jq '.totals.memoryBytes')
[ "$res" -le "$cap" ] || fail "reserved $res exceeds capacity $cap"
for i in $(seq 1 "$placed"); do api DELETE "$agents/f$i" >/dev/null; done

echo "== suspend releases room, resume takes it back"
api GET /capacity >/dev/null
before=$(body | jq '.totals.reservedMemoryBytes')
[ "$(api PUT "$agents/a1" -d "$(agent a1 Suspended)")" = 200 ] || fail "suspend: $(body)"
api GET /capacity >/dev/null
[ "$(body | jq '.totals.reservedMemoryBytes')" -lt "$before" ] || fail "suspend kept its room"
[ "$(api PUT "$agents/a1" -d "$(agent a1 Running)")" = 200 ] || fail "resume: $(body)"
[ "$(api POST "$agents/a1/tools/exec" -d '{"program":"true"}')" = 200 ] || fail "exec after resume: $(body)"

echo "== measure: router against the chunk directly"
c=$(chunk_of a2)
"${compose[@]}" exec -T router python3 /scripts/cluster-bench.py a2 "$c:7878" | tee /tmp/cluster-bench.txt

echo "== a chunk goes away"
victim=$(chunk_of a2)
other=$([ "$victim" = chunk1 ] && echo chunk2 || echo chunk1)
"${compose[@]}" stop "$victim" >/dev/null
sleep 12
start=$(date +%s%N)
code=$(api POST "$agents/a2/tools/exec" -d '{"program":"true"}')
ms=$(( ($(date +%s%N) - start) / 1000000 ))
[ "$code" = 503 ] || fail "call to an agent on a stopped chunk: $code $(body)"
[ "$ms" -lt 1000 ] || fail "took ${ms} ms to fail"
for i in 1 2; do
  [ "$(api PUT "$agents/n$i" -d "$(agent "n$i" Running)")" = 201 ] || fail "create after loss: $(body)"
  [ "$(chunk_of "n$i")" = "$other" ] || fail "n$i landed on the stopped chunk"
done

echo "PASS"

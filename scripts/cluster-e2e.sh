#!/usr/bin/env bash
# Cluster mode end to end: Postgres, a router and two pools of real chunks
# (deploy/compose/cluster.yaml): a shared pool of two chunks and one dedicated to tenant org-b.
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

mkdir -p "$secrets/pools/shared" "$secrets/pools/org-b"
echo "postgres://postgres:basera@postgres:5432/basera" > "$secrets/dsn"
printf 'e2e-%s' "$(openssl rand -hex 24)" > "$secrets/router-key"
printf 'bsr_e2eadmin_%s' "$(openssl rand -hex 24)" > "$secrets/admin-token"
printf 'access_key = basera\nsecret_key = basera-secret-key\n' > "$secrets/s3-credentials"
printf 'hook-%s' "$(openssl rand -hex 16)" > "$secrets/hook-secret"
hooks="$root/deploy/compose/hooks"
rm -rf "$hooks" && mkdir -p "$hooks" && chmod 777 "$hooks"
token=$(cat "$secrets/admin-token")
# A pool's secret is derived from the router key, as `basera pool-secret` prints it.
pool_secret() { printf 'basera pool v1:%s' "$1" | openssl dgst -sha256 -hmac "$(cat "$secrets/router-key")" -r | cut -d' ' -f1; }
for p in shared org-b; do pool_secret "$p" > "$secrets/pools/$p/secret"; done

echo "== starting Postgres, object storage, a router and three chunks in two pools"
"${compose[@]}" build >/dev/null
[ "$("${compose[@]}" run --rm --no-deps -T router basera pool-secret \
      --cluster-secret-file /etc/basera/secrets/router-key org-b)" = "$(cat "$secrets/pools/org-b/secret")" ] \
  || fail "basera pool-secret disagrees with the derivation"
"${compose[@]}" up -d --wait --wait-timeout 300 >/dev/null
for _ in $(seq 1 30); do curl -s -o /dev/null http://127.0.0.1:9100/ && break; sleep 1; done
curl -sf --aws-sigv4 "aws:amz:us-east-1:s3" --user basera:basera-secret-key -X PUT http://127.0.0.1:9100/basera >/dev/null \
  || fail "could not create the snapshot bucket"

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
  [ "$(api GET /capacity)" = 200 ] && [ "$(body | jq '.chunks | length')" = 3 ] && break
  sleep 1
done
[ "$(body | jq '.chunks | length')" = 3 ] || fail "three chunks did not register: $(body)"

echo "== six agents spread over the shared pool's chunks, and run commands"
for i in 1 2 3 4 5 6; do
  code=$(api PUT "$agents/a$i" -d "$(agent "a$i" Running)")
  [ "$code" = 201 ] || fail "create a$i: $code $(body)"
done
used=$(for i in 1 2 3 4 5 6; do chunk_of "a$i"; done | sort -u)
[ "$(echo "$used" | wc -l | tr -d ' ')" = 2 ] || fail "agents all landed on one chunk: $used"
echo "$used" | grep -q org-b && fail "a shared-tier tenant reached org-b's dedicated pool"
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
# 2 shared chunks x 2 GiB, 6 x 256 MiB already held: exactly (4096 - 1536) / 256 = 10 more.
# org-b's chunk is empty, and never used for this tenant.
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

echo "== a dedicated pool: only its tenant, only its chunks"
[ "$(api POST /tokens -d '{"name":"org-b","tenant":"org-b"}')" = 201 ] || fail "token for org-b: $(body)"
org_b=$(body | jq -r .token)
as_b() { # method path [json]
  local m=$1 p=$2
  shift 2
  curl -sS -o /tmp/cluster-e2e.out -w '%{http_code}' -X "$m" -H "authorization: Bearer $org_b" \
    -H 'content-type: application/json' "$url$p" "$@"
}
for i in 1 2; do
  [ "$(as_b PUT "$agents/b$i" -d "$(agent "b$i" Running)")" = 201 ] || fail "org-b create: $(body)"
done
as_b GET "$agents" >/dev/null
[ "$(body | jq -r '[.items[].status.chunk] | unique | join(",")')" = org-b-1 ] \
  || fail "org-b's agents left its pool: $(body)"
[ "$(as_b POST "$agents/b1/tools/exec" -d '{"program":"true"}')" = 200 ] || fail "org-b exec: $(body)"
# Straight to org-b's chunk from inside the network: another pool's secret is refused, and so is
# another tenant even with the right secret.
direct() { # secret tenant
  "${compose[@]}" exec -T router curl -s -o /dev/null -w '%{http_code}' \
    -H "x-basera-cluster-secret: $1" -H "x-basera-tenant: $2" "http://org-b-1:7878$agents"
}
[ "$(direct "$(cat "$secrets/pools/shared/secret")" org-b)" = 401 ] || fail "org-b's chunk took the shared pool's secret"
[ "$(direct "$(cat "$secrets/pools/org-b/secret")" default)" = 403 ] || fail "org-b's chunk served another tenant"
[ "$(direct "$(cat "$secrets/pools/org-b/secret")" org-b)" = 200 ] || fail "org-b's chunk refused its own tenant"
# Chunks hold no cluster credentials.
"${compose[@]}" exec -T org-b-1 sh -c 'env; ls /etc/basera' | grep -qiE 'postgres|s3-credentials|router-key' \
  && fail "a chunk can see cluster credentials"

echo "== a pipe attach and a port tunnel go through the router to the agent's chunk"
in_router() { "${compose[@]}" exec -T -e BASERA_TOKEN="$1" -e BASERA_URL=http://127.0.0.1:7878 router sh -c "$2"; }
want=$(in_router "$token" 'head -c 8388608 /dev/urandom >/tmp/pipe.bin; sha256sum </tmp/pipe.bin')
got=$(in_router "$token" 'basera exec -i a2 -- cat </tmp/pipe.bin | sha256sum')
[ "$got" = "$want" ] || fail "8 MiB through a pipe attach came back as $got, not $want"
[ "$(in_router "$token" "basera exec -i a2 -- sh -c 'exit 7' </dev/null; echo \$?")" = 7 ] \
  || fail "a pipe attach lost its exit code"
[ "$(api POST "$agents/a2/tools/process_start" \
      -d '{"program":"python3","args":["-m","http.server","8123","--bind","127.0.0.1"]}')" = 200 ] \
  || fail "start a server in a2: $(body)"
tunneled=$(in_router "$token" 'basera port-forward a2 18123:8123 2>/dev/null & pf=$!
  for _ in $(seq 50); do curl -sf http://127.0.0.1:18123/ && break; sleep 0.2; done; kill $pf')
echo "$tunneled" | grep -q "Directory listing" || fail "port-forward through the router: $tunneled"
code=$(as_b GET "$agents/a2/ports/8123/connect" -H 'Connection: Upgrade' -H 'Upgrade: websocket' \
  -H 'Sec-WebSocket-Version: 13' -H 'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==')
[ "$code" = 404 ] || fail "another tenant reached a2's port: $code $(body)"

echo "== lifecycle events reach the webhook as CloudEvents, signed and in order"
# Each line is one delivery: a batch of CloudEvents; lifecycle batches have ids "events-...".
lifecycle='[.[] | select((.id // "") | startswith("events-")) | .body | fromjson | .[].data]'
for _ in $(seq 1 30); do
  [ -s "$hooks/events.ndjson" ] && jq -s "$lifecycle"' | map(select(.name == "a1")) | length' "$hooks/events.ndjson" | grep -qv '^[0-3]$' && break
  sleep 1
done
kinds=$(jq -rs "$lifecycle"' | map(select(.tenant == "default" and .name == "a1")) | map(.kind) | join(",")' "$hooks/events.ndjson")
case "$kinds" in created,running,suspended,starting,running*) ;; *) fail "a1's events: $kinds" ;; esac
ids=$(jq -s "$lifecycle"' | map(.id)' "$hooks/events.ndjson")
[ "$(echo "$ids" | jq '. == (. | sort) and (. | length) == (. | unique | length)')" = true ] || fail "events out of order or repeated: $ids"
line=$(head -1 "$hooks/events.ndjson")
# Standard Webhooks: base64 HMAC-SHA256 of "id.timestamp.body" with the secret's bytes.
want=$(printf '%s.%s.%s' "$(echo "$line" | jq -j .id)" "$(echo "$line" | jq -j .ts)" "$(echo "$line" | jq -j .body)" \
  | openssl dgst -sha256 -hmac "$(cat "$secrets/hook-secret")" -binary | base64)
[ "$(echo "$line" | jq -r .sig)" = "v1,$want" ] || fail "webhook signature does not verify"

echo "== the audit trail reaches the webhook: a1's tool calls, as CloudEvents"
audit='[.[] | select((.id // "") | startswith("audit-")) | .body | fromjson | .[]]'
n=0
for _ in $(seq 1 30); do
  n=$(jq -s "$audit"' | map(select(.subject == "a1" and .type == "dev.basera.agent.tool_call")) | length' "$hooks/events.ndjson")
  [ "${n:-0}" -gt 0 ] && break
  sleep 1
done
[ "${n:-0}" -gt 0 ] || fail "no audit events for a1"
[ "$(api GET "/cluster/v1/audit?after=0")" = 200 ] && body | jq -e '.events | length > 0' >/dev/null || fail "audit trail: $(body)"
[ "$(api GET "/cluster/v1/events?after=0")" = 200 ] && body | jq -e '.events | length > 0' >/dev/null || fail "event stream: $(body)"

echo "== the route feed lists running agents with their chunk"
feed=$(curl -sN --max-time 3 -H "authorization: Bearer $token" "$url/cluster/v1/routes" || true)
echo "$feed" | head -1 | jq -e --arg c "$(chunk_of a2)" \
  '.type == "sync" and any(.routes[]; .name == "a2" and (.endpoint | startswith($c)))' >/dev/null \
  || fail "route feed: $(echo "$feed" | head -c 300)"
[ "$(curl -s -o /dev/null -w '%{http_code}' -H "authorization: Bearer $org_b" "$url/cluster/v1/routes")" = 403 ] \
  || fail "a tenant token read the route feed"

echo "== the gateway protocol through the router"
# Gateway agents live in the router's --gateway-tenant (here the owner tenant, which has classes).
[ "$(api PUT "$agents/g1" -d "$(agent g1 Running)")" = 201 ] || fail "gateway agent create: $(body)"
out=$(curl -sS -X POST -H 'x-sandbox-id: g1' -H 'content-type: application/json' http://127.0.0.1:44772/v1/tools/call \
      -d '{"tool":"exec","args":{"program":"echo","args":["via-gateway"]}}')
echo "$out" | jq -e '.result.stdout == "via-gateway\n"' >/dev/null || fail "gateway call: $out"

echo "== an admission webhook refuses a create"
code=$(api PUT "$agents/deny-me" -d "$(agent deny-me Running)")
[ "$code" = 403 ] && body | jq -e '.code == "admission_denied"' >/dev/null || fail "admission: $code $(body)"

echo "== measure: router against the chunk directly"
c=$(chunk_of a2)
"${compose[@]}" exec -T router python3 /scripts/cluster-bench.py a2 "$c:7878" | tee /tmp/cluster-bench.txt

echo "== a cut-off chunk's agents wait for it, then carry on there with their files and processes"
# VICTIM=shared-1 (or shared-2) picks the chunk to cut off and crash; by default a2's.
victim=${VICTIM:-$(chunk_of a2)}
other=$([ "$victim" = shared-1 ] && echo shared-2 || echo shared-1)
la=""
for i in 2 3 4 5 6 1; do
  if [ "$(chunk_of "a$i")" = "$victim" ]; then la="a$i"; break; fi
done
[ -n "$la" ] || fail "no agent on $victim"
net=basera-cluster_default
cid=$("${compose[@]}" ps -q "$victim")
[ "$(api POST "$agents/$la/tools/exec" -d '{"program":"sh","args":["-c","echo kept > kept.txt"]}')" = 200 ] \
  || fail "write in $la: $(body)"
[ "$(api POST "$agents/$la/tools/process_start" -d '{"program":"sleep","args":["600"]}')" = 200 ] \
  || fail "start a process in $la: $(body)"
proc=$(body | jq -r .process_id)
phase_of() { api GET "$agents" >/dev/null; body | jq -r --arg n "$1" '.items[] | select(.metadata.name == $n) | .status.phase'; }
docker network disconnect "$net" "$cid"
# Lease (10 s) plus --lost-after (4 s), then the controller's next pass.
for _ in $(seq 1 40); do [ "$(phase_of "$la")" = Lost ] && break; sleep 1; done
[ "$(phase_of "$la")" = Lost ] || fail "$la is $(phase_of "$la"), not Lost, with its chunk cut off"
code=$(api POST "$agents/$la/tools/exec" -d '{"program":"true"}')
[ "$code" = 503 ] && body | jq -e '.code == "agent_lost"' >/dev/null || fail "a call to a Lost agent: $code $(body)"
docker network connect --alias "$victim" "$net" "$cid"
for _ in $(seq 1 30); do
  code=$(api POST "$agents/$la/tools/exec" -d '{"program":"cat","args":["kept.txt"]}')
  [ "$code" = 200 ] && break
  sleep 1
done
[ "$code" = 200 ] && body | jq -e '.stdout == "kept\n"' >/dev/null || fail "$la after its chunk came back: $code $(body)"
[ "$(chunk_of "$la")" = "$victim" ] || fail "$la moved to $(chunk_of "$la")"
[ "$(api POST "$agents/$la/processes/logs" -d "{\"process_id\": \"$proc\"}")" = 200 ] || fail "$la's process: $(body)"
body | tail -1 | jq -e '.state == "running"' >/dev/null || fail "$la's process did not survive: $(body)"
echo "$la waited for $victim and kept its files and its process"

echo "== a lost chunk: a current snapshot wakes at once, a backup after --move-after, nothing fails"
# Room on the victim for the three agents placed on it below: only $la stays of the earlier ones.
api GET "$agents" >/dev/null
for a in $(body | jq -r --arg c "$victim" --arg keep "$la" \
             '.items[] | select(.status.chunk == $c and .metadata.name != $keep) | .metadata.name'); do
  [ "$(api DELETE "$agents/$a")" = 200 ] || fail "delete $a from $victim: $(body)"
done
# An agent with a file, suspended so its snapshot is uploaded and current.
saved=""
for i in 1 2 3 4 5 6 7 8; do
  [ "$(api PUT "$agents/s$i" -d "$(agent "s$i" Running)")" = 201 ] || fail "create s$i: $(body)"
  if [ "$(chunk_of "s$i")" = "$victim" ]; then saved="s$i"; break; fi
done
[ -n "$saved" ] || fail "no agent landed on $victim"
[ "$(api POST "$agents/$saved/tools/exec" -d '{"program":"sh","args":["-c","echo survived > note.txt"]}')" = 200 ] \
  || fail "write in $saved: $(body)"
[ "$(api PUT "$agents/$saved" -d "$(agent "$saved" Suspended)")" = 200 ] || fail "suspend $saved: $(body)"
# A running agent whose class takes backups (every 5 s; chunks look every 10 s).
code=$(api PUT /apis/basera.dev/v1alpha1/agentclasses/backed \
  -d '{"apiVersion":"basera.dev/v1alpha1","kind":"AgentClass","metadata":{"name":"backed"},"spec":{"runtimeClass":"light","durability":{"backupEvery":"5s"}}}')
[ "$code" = 200 ] || [ "$code" = 201 ] || fail "class with backups: $code $(body)"
backed=""
for i in 1 2 3 4 5 6 7 8; do
  printf '{"apiVersion":"basera.dev/v1alpha1","kind":"Agent","metadata":{"name":"k%s"},"spec":{"class":"backed","state":"Running"}}' "$i" >/tmp/cluster-e2e.agent
  [ "$(api PUT "$agents/k$i" -d @/tmp/cluster-e2e.agent)" = 201 ] || fail "create k$i: $(body)"
  if [ "$(chunk_of "k$i")" = "$victim" ]; then backed="k$i"; break; fi
done
[ -n "$backed" ] || fail "no backed-up agent landed on $victim"
# Another, which nobody calls until its chunk is back.
quiet=""
for i in 11 12 13 14 15 16 17 18; do
  printf '{"apiVersion":"basera.dev/v1alpha1","kind":"Agent","metadata":{"name":"k%s"},"spec":{"class":"backed","state":"Running"}}' "$i" >/tmp/cluster-e2e.agent
  [ "$(api PUT "$agents/k$i" -d @/tmp/cluster-e2e.agent)" = 201 ] || fail "create k$i: $(body)"
  if [ "$(chunk_of "k$i")" = "$victim" ]; then quiet="k$i"; break; fi
done
[ -n "$quiet" ] || fail "no second backed-up agent landed on $victim"
for a in "$backed" "$quiet"; do
  [ "$(api POST "$agents/$a/tools/exec" -d '{"program":"sh","args":["-c","echo v1 > note.txt"]}')" = 200 ] \
    || fail "write in $a: $(body)"
done
# The survivor must hold every agent that lands or wakes there below: one new agent, then the
# saved and the backed-up one. Clear what earlier steps left on it, so either chunk can go.
api GET "$agents" >/dev/null
for a in $(body | jq -r --arg c "$other" \
             '.items[] | select(.status.chunk == $c) | .metadata.name'); do
  [ "$(api DELETE "$agents/$a")" = 200 ] || fail "delete $a from $other: $(body)"
done
free_on() { api GET /capacity >/dev/null; body | jq --arg c "$1" '.chunks[] | select(.id == $c)
  | .capacity.memoryBytes - .reserved.memoryBytes - .pending.memoryBytes'; }
for _ in $(seq 1 10); do [ "$(free_on "$other")" -ge $((3 << 28)) ] && break; sleep 1; done
[ "$(free_on "$other")" -ge $((3 << 28)) ] \
  || fail "$other has $(free_on "$other") bytes free, not room for the 3 agents the loss puts there"
sleep 16 # one backup round, uploaded
# Written after the backup, then the chunk crashes: only the chunk holds v2.
for a in "$backed" "$quiet"; do
  [ "$(api POST "$agents/$a/tools/exec" -d '{"program":"sh","args":["-c","echo v2 > note.txt"]}')" = 200 ] \
    || fail "second write in $a: $(body)"
done
# A crash, not a clean stop: a stopping chunk snapshots every agent before it exits.
"${compose[@]}" kill "$victim" >/dev/null
sleep 12
start=$(date +%s%N)
code=$(api POST "$agents/$la/tools/exec" -d '{"program":"true"}')
ms=$(( ($(date +%s%N) - start) / 1000000 ))
[ "$code" = 503 ] || fail "call to an agent on a stopped chunk: $code $(body)"
[ "$ms" -lt 1000 ] || fail "took ${ms} ms to fail"
[ "$(api PUT "$agents/n1" -d "$(agent n1 Running)")" = 201 ] || fail "create after loss: $(body)"
[ "$(chunk_of n1)" = "$other" ] || fail "n1 landed on $(chunk_of n1), not $other"
for _ in $(seq 1 30); do [ "$(phase_of "$backed")" = Lost ] && break; sleep 1; done
[ "$(phase_of "$backed")" = Lost ] || fail "$backed is $(phase_of "$backed"), not Lost"
start=$(date +%s%N)
code=$(api POST "$agents/$saved/tools/exec" -d '{"program":"cat","args":["note.txt"]}')
wake_ms=$(( ($(date +%s%N) - start) / 1000000 ))
[ "$code" = 200 ] && body | jq -e '.stdout == "survived\n"' >/dev/null \
  || fail "$saved did not wake with its file: $code $(body)"
[ "$(chunk_of "$saved")" = "$other" ] || fail "$saved woke on the wrong chunk"
echo "woke $saved on $other with its files in ${wake_ms} ms"
# --move-after (90 s): the backed-up agent wakes elsewhere from its backup; $la, with none, fails.
for _ in $(seq 1 150); do
  code=$(api POST "$agents/$backed/tools/exec" -d '{"program":"cat","args":["note.txt"]}')
  [ "$code" = 200 ] && break
  sleep 1
done
[ "$code" = 200 ] && body | jq -e '.stdout == "v1\n" or .stdout == "v2\n"' >/dev/null \
  || fail "$backed did not wake from its backup: $code $(body)"
[ "$(chunk_of "$backed")" = "$other" ] || fail "$backed woke on $(chunk_of "$backed")"
for _ in $(seq 1 30); do
  code=$(api POST "$agents/$la/tools/exec" -d '{"program":"true"}')
  [ "$code" = 409 ] && break
  sleep 1
done
[ "$code" = 409 ] && body | jq -e '.code == "agent_failed"' >/dev/null \
  || fail "an agent with no backup should fail visibly: $code $(body)"

echo "== the chunk comes back: $la is its own again, and the newer copy is kept as a snapshot"
"${compose[@]}" start "$victim" >/dev/null
for _ in $(seq 1 60); do
  code=$(api POST "$agents/$la/tools/exec" -d '{"program":"cat","args":["kept.txt"]}')
  [ "$code" = 200 ] && break
  sleep 1
done
[ "$code" = 200 ] && body | jq -e '.stdout == "kept\n"' >/dev/null || fail "$la after its chunk returned: $code $(body)"
# Moved to its backup but never woken: back on its chunk with the newer file, not the backup.
for _ in $(seq 1 60); do [ "$(chunk_of "$quiet")" = "$victim" ] && break; sleep 1; done
[ "$(chunk_of "$quiet")" = "$victim" ] || fail "$quiet is on $(chunk_of "$quiet"), not back on $victim"
code=$(api POST "$agents/$quiet/tools/exec" -d '{"program":"cat","args":["note.txt"]}')
[ "$code" = 200 ] && body | jq -e '.stdout == "v2\n"' >/dev/null || fail "$quiet rolled back: $code $(body)"
rescued=""
for _ in $(seq 1 60); do
  api GET "$agents/$backed/snapshots" >/dev/null
  rescued=$(body | jq -r '[.items[].snapshot | select(startswith("rescued-"))][0] // empty')
  [ -n "$rescued" ] && break
  sleep 1
done
[ -n "$rescued" ] || fail "no rescued snapshot of $backed: $(body)"
[ "$(api POST "$agents/$backed/rollback" -d "{\"snapshot\": \"$rescued\"}")" = 200 ] || fail "rollback to $rescued: $(body)"
code=$(api POST "$agents/$backed/tools/exec" -d '{"program":"cat","args":["note.txt"]}')
[ "$code" = 200 ] && body | jq -e '.stdout == "v2\n"' >/dev/null || fail "$rescued lacks the newer file: $code $(body)"
echo "$victim returned: $la and $quiet back, $backed's newer copy kept as $rescued"

echo "== a chunk stopping cleanly hands its agents on, even when their uploads outlast 45 s"
# A rollout replaces a chunk with one under a new id: its agents must wake elsewhere from what
# they had at the stop, never from an older copy, however long the uploads take.
for n in r1 r2 r3 r4; do
  [ "$(api PUT "$agents/$n" -d "$(agent "$n" Running)")" = 201 ] || fail "create $n: $(body)"
done
stopping=$(chunk_of r1)
case "$stopping" in shared-1) taker=shared-2 ;; shared-2) taker=shared-1 ;; *) fail "r1 on $stopping" ;; esac
moving=()
for n in r1 r2 r3 r4; do [ "$(chunk_of "$n")" = "$stopping" ] && moving+=("$n"); done
# At least two, so a small one can wake while the big one still uploads.
i=5
while [ "${#moving[@]}" -lt 2 ] && [ "$i" -le 12 ]; do
  [ "$(api PUT "$agents/r$i" -d "$(agent "r$i" Running)")" = 201 ] || fail "create r$i: $(body)"
  [ "$(chunk_of "r$i")" = "$stopping" ] && moving+=("r$i")
  i=$((i + 1))
done
[ "${#moving[@]}" -ge 2 ] || fail "only ${#moving[@]} agents landed on $stopping"
declare -A sums
for n in "${moving[@]}"; do
  # Random bytes don't compress: the first agent's upload carries all 24 MiB, the others' little.
  size=65536
  [ "$n" = "${moving[0]}" ] && size=25165824
  [ "$(api POST "$agents/$n/tools/exec" -d '{"program":"sh","args":["-c","head -c '"$size"' /dev/urandom > big && echo at-stop > note.txt && sha256sum big | cut -d\" \" -f1"]}')" = 200 ] \
    || fail "write in $n: $(body)"
  sums[$n]=$(body | jq -r .stdout | tr -d '\n')
done
cid=$("${compose[@]}" ps -q "$stopping")
s3ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$("${compose[@]}" ps -q s3)")
# 2 Mbit/s from the stopping chunk to object storage only: its snapshots take well over 45 s
# to upload, while its lease and calls go as fast as ever.
docker run --rm --net "container:$cid" --cap-add NET_ADMIN -e S3IP="$s3ip" alpine:3 sh -c '
  apk add -q iproute2-tc >/dev/null &&
  tc qdisc add dev eth0 root handle 1: htb default 10 &&
  tc class add dev eth0 parent 1: classid 1:10 htb rate 10gbit &&
  tc class add dev eth0 parent 1: classid 1:20 htb rate 2mbit ceil 2mbit &&
  tc filter add dev eth0 parent 1: protocol ip prio 1 u32 match ip dst "$S3IP"/32 flowid 1:20' \
  || fail "could not slow $stopping's uploads"
start=$(date +%s)
"${compose[@]}" stop -t 600 "$stopping" >/dev/null &
stopper=$!
# The routers stop placing on it once its lease says it is stopping.
for _ in $(seq 1 40); do
  api GET /capacity >/dev/null
  body | jq -e --arg c "$stopping" 'all(.chunks[]; .id != $c)' >/dev/null && break
  sleep 0.5
done
body | jq -e --arg c "$stopping" 'all(.chunks[]; .id != $c)' >/dev/null || fail "$stopping still takes placements while stopping"
# A create during the stop lands on the live chunk, and its first call works.
[ "$(api PUT "$agents/during" -d "$(agent during Running)")" = 201 ] || fail "create during the stop: $(body)"
[ "$(chunk_of during)" = "$taker" ] || fail "a create during the stop landed on $(chunk_of during)"
[ "$(api POST "$agents/during/tools/exec" -d '{"program":"sh","args":["-c","echo hi > first.txt"]}')" = 200 ] \
  || fail "first call of an agent created during the stop: $(body)"
woke_during_stop=0
declare -A woke
for _ in $(seq 1 600); do
  left=0
  for n in "${moving[@]}"; do
    [ -n "${woke[$n]:-}" ] && continue
    code=$(api POST "$agents/$n/tools/exec" -d '{"program":"cat","args":["note.txt"]}')
    if [ "$code" = 200 ]; then
      body | jq -e '.stdout == "at-stop\n"' >/dev/null || fail "$n after the stop: $(body)"
      woke[$n]=1
      kill -0 "$stopper" 2>/dev/null && woke_during_stop=$((woke_during_stop + 1))
    else
      # Until its chunk hands it on the call is refused, as retryable, never answered from an older copy.
      [ "$code" = 503 ] || fail "$n while its chunk stops: $code $(body)"
      left=1
    fi
  done
  [ "$left" = 0 ] && break
  sleep 1
done
for n in "${moving[@]}"; do
  [ -n "${woke[$n]:-}" ] || fail "$n never woke"
  [ "$(chunk_of "$n")" = "$taker" ] || fail "$n woke on $(chunk_of "$n"), not $taker"
  [ "$(api POST "$agents/$n/tools/exec" -d '{"program":"sh","args":["-c","sha256sum big | cut -d\" \" -f1"]}')" = 200 ] \
    && [ "$(body | jq -r .stdout | tr -d '\n')" = "${sums[$n]}" ] || fail "$n's file changed: $(body)"
done
wait "$stopper"
took=$(( $(date +%s) - start ))
[ "$took" -gt 45 ] || fail "the stop took ${took} s: the uploads weren't slow enough to test past 45 s"
[ "$woke_during_stop" -ge 1 ] || fail "no agent woke before its whole chunk had stopped"
for n in "${moving[@]}"; do
  kinds=$(jq -rs "$lifecycle"' | map(select(.tenant == "default" and .name == "'"$n"'")) | map(.kind) | join(",")' "$hooks/events.ndjson")
  case "$kinds" in *lost*|*backup*|*failed*) fail "$n went through $kinds" ;; esac
done
"${compose[@]}" start "$stopping" >/dev/null
echo "$stopping stopped in ${took} s; ${#moving[@]} agents woke on $taker with their files, $woke_during_stop before it finished"

echo "== a snapshot over 1 GiB goes up in parts and comes back whole"
# Room for it: the agents of the sections above go.
api GET "$agents" >/dev/null
for n in $(body | jq -r '.items[].metadata.name'); do api DELETE "$agents/$n" >/dev/null; done
for _ in $(seq 1 60); do
  api GET "$agents" >/dev/null
  [ "$(body | jq '.items | length')" = 0 ] && break
  sleep 1
done
[ "$(api PUT "$agents/huge" -d "$(agent huge Running)")" = 201 ] || fail "create huge: $(body)"
# Random bytes don't compress: the packed snapshot is over the threshold for uploads in parts.
[ "$(api POST "$agents/huge/tools/exec" -d '{"program":"sh","args":["-c","head -c 1181116006 /dev/urandom > big && sha256sum big | cut -d\" \" -f1"]}')" = 200 ] \
  || fail "write in huge: $(body)"
huge_sum=$(body | jq -r .stdout | tr -d '\n')
[ "$(api POST "$agents/huge/snapshots" -d '{"name":"big"}')" = 201 ] || fail "named snapshot of huge: $(body)"
fork='{"apiVersion":"basera.dev/v1alpha1","kind":"Agent","metadata":{"name":"huge-fork"},"spec":{"class":"default","from":{"agent":"huge","snapshot":"big"}}}'
[ "$(api PUT "$agents/huge-fork" -d "$fork")" = 201 ] || fail "fork huge: $(body)"
for _ in $(seq 1 120); do
  [ "$(api POST "$agents/huge-fork/tools/exec" -d '{"program":"sh","args":["-c","sha256sum big | cut -d\" \" -f1"]}')" = 200 ] && break
  sleep 1
done
[ "$(body | jq -r .stdout | tr -d '\n')" = "$huge_sum" ] || fail "the fork's 1.1 GiB file differs: $(body)"
# in_parts PREFIX: how many objects under PREFIX are over 1 GiB and uploaded in parts, whose
# ETag ends in -<parts>.
in_parts() {
  curl -sf --aws-sigv4 "aws:amz:us-east-1:s3" --user basera:basera-secret-key \
    "http://127.0.0.1:9100/basera?list-type=2&prefix=$1" \
    | python3 -c 'import sys, re
items = re.findall(r"<Contents>(.*?)</Contents>", sys.stdin.read(), re.S)
tag = lambda i, t: re.search("<%s>(.*?)</%s>" % (t, t), i, re.S).group(1)
print(sum(1 for i in items if int(tag(i, "Size")) > (1 << 30)
          and re.search(r"-\d+(&quot;|\")?$", tag(i, "ETag"))))' || echo 0
}
api GET "$agents/huge" >/dev/null
# Named snapshots are kept under the agent's cluster uid, not its chunk's.
huge_uid=$(body | jq -r '.metadata.labels["basera.dev/uid"]')
[ "$(in_parts "named/default/$huge_uid/big.tar")" = 1 ] || fail "the named snapshot wasn't uploaded in parts"
# A suspend uploads through the chunk's own uploader, in the background: the other path to the store.
[ "$(api PUT "$agents/huge" -d "$(agent huge Suspended)")" = 200 ] || fail "suspend huge: $(body)"
for _ in $(seq 1 300); do
  [ "$(in_parts "tenants/default/huge/")" -ge 1 ] && break
  sleep 1
done
[ "$(in_parts "tenants/default/huge/")" -ge 1 ] || fail "huge's suspend wasn't uploaded in parts"
[ "$(api PUT "$agents/huge" -d "$(agent huge Running)")" = 200 ] || fail "resume huge: $(body)"
[ "$(api POST "$agents/huge/tools/exec" -d '{"program":"sh","args":["-c","sha256sum big | cut -d\" \" -f1"]}')" = 200 ] \
  && [ "$(body | jq -r .stdout | tr -d '\n')" = "$huge_sum" ] || fail "huge's file after its suspend: $(body)"
api DELETE "$agents/huge-fork" >/dev/null; api DELETE "$agents/huge" >/dev/null
echo "a 1.1 GiB snapshot went up in parts, named and on suspend, and came back whole in a fork and a resume"

echo "PASS"

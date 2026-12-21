# Sourced by e2e.sh after its other sections: the isolation and secrecy a regression must never
# break. Uses its daemon, helpers and tokens: $basera, check, refuses, acurl, $ag, $api_url,
# $cacert, $upgrade, $stranger (a token for another tenant) and the agents demo and envy.

# step NAME COMMAND...: a setup step; a failure is counted and the run goes on, so one broken
# step shows up in the summary instead of ending the run under `set -e`.
step() {
  local name="$1"; shift
  if ! "$@" >/dev/null 2>&1; then echo "  FAIL  $name"; fail=$((fail + 1)); return 1; fi
}

echo "== security: another tenant reaches nothing of this one's"
# Every agent route the daemon serves, read from its source, so a new route is covered the day
# it is added.
routes=$(grep -o '"/apis/{group}/{version}/{plural}/{name}[^"]*"' \
  "$(dirname "$0")/../crates/basera-server/src/lib.rs" | tr -d '"' | sort -u)
[[ $(wc -l <<<"$routes") -gt 30 ]] || { echo "  FAIL  found too few routes: $routes"; fail=$((fail + 1)); }
leaked=()
while read -r route; do
  for method in GET POST PUT DELETE; do
    for up in plain upgrade; do
      extra=(); [[ "$up" == upgrade ]] && extra=("${upgrade[@]}")
      codes=()
      # Another tenant's agent must answer exactly as an agent that doesn't exist: no oracle.
      for agent in demo nosuch-agent; do
        path=$(sed -e 's|/apis/{group}/{version}/{plural}|/apis/basera.dev/v1alpha1/agents|' \
          -e "s|{name}|$agent|; s|{port}|8001|; s|{context}|x|; s|{snapshot}|s1|; s|{frame}|f|" \
          -e 's|{tool}|exec|; s|{\*rest}|json/version|' <<<"$route")
        codes+=("$(curl -sS -o /dev/null -w '%{http_code}' --max-time 10 "${cacert[@]}" -X "$method" \
          -H "Authorization: Bearer $stranger" "${extra[@]}" "$api_url$path" 2>/dev/null || echo 000)")
      done
      case "${codes[0]}" in 2?? | 101 | 5?? | 000) leaked+=("$method $route ($up): ${codes[0]}") ;; esac
      [[ "${codes[0]}" == "${codes[1]}" ]] \
        || leaked+=("$method $route ($up): ${codes[0]} for demo, ${codes[1]} for no agent")
    done
  done
done <<<"$routes"
if [[ ${#leaked[@]} -eq 0 ]]; then
  echo "  ok    $(wc -l <<<"$routes") agent routes x 4 methods, plain and upgrade: answered as for no agent"; pass=$((pass + 1))
else
  echo "  FAIL  another tenant learned something:"; printf '        %s\n' "${leaked[@]}"; fail=$((fail + 1))
fi
as_stranger() { curl -sS --max-time 10 "${cacert[@]}" -H "Authorization: Bearer $stranger" "$@"; }
absent() { # absent NAME NEEDLE COMMAND...: the command's output never contains NEEDLE
  local name="$1" needle="$2"; shift 2
  local got
  got=$("$@" 2>&1 || true)
  if [[ "$got" != *"$needle"* ]]; then echo "  ok    $name"; pass=$((pass + 1));
  else echo "  FAIL  $name: found $needle"; fail=$((fail + 1)); fi
}
absent "its agent list"            '"demo"'     as_stranger "$api_url/apis/basera.dev/v1alpha1/agents"
absent "its audit export"          'demo'       as_stranger "$api_url/audit"
absent "its metrics"               'demo'       as_stranger "$api_url/metrics"
step "a token for the owner" "$basera" token create owner-only --tenant "$owner" || true
absent "its token list"            'owner-only' as_stranger "$api_url/tokens"
check  "a fork of demo"            "not_found"  as_stranger -X PUT -H 'Content-Type: application/json' \
  "$api_url/apis/basera.dev/v1alpha1/agents/thief" \
  -d '{"apiVersion":"basera.dev/v1alpha1","kind":"Agent","metadata":{"name":"thief"},"spec":{"class":"default","from":{"agent":"demo","snapshot":"s1"}}}'
check  "a handoff link for demo"   "handoff_over" as_stranger "$api_url/handoffs/e2e-other/demo/x/info"
absent "demo's preview through its slug" 'port_closed' \
  as_stranger -H 'Host: quiet.preview.localhost' "$api_url/"

echo "== security: secrets stay secret"
# A value nothing ever prints, so finding it anywhere is a leak, not an echo.
sealed="s3cret-$RANDOM$RANDOM$RANDOM"
printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: sealed}\nspec: {class: default, env: [{name: API_KEY, value: %s}]}\n' \
  "$sealed" >"$HOME/sealed.yaml"
step "an agent with a secret" "$basera" apply -f "$HOME/sealed.yaml" || true
check "the agent has it" "set" "$basera" exec sealed -- sh -c 'test -n "$API_KEY" && echo set'
for secret in "$sealed" "$stranger" "$token"; do
  absent "not in the daemon's log"  "$secret" cat "$HOME/up.log"
  absent "not in the audit export"  "$secret" acurl http://basera/audit
  absent "not in the metrics"       "$secret" acurl http://basera/metrics
done
absent "not in its events"          "$sealed" "$basera" events sealed
absent "not in its status"          "$sealed" "$basera" status sealed
absent "not to a tenant token"      "$sealed" as_stranger "$api_url/apis/basera.dev/v1alpha1/agents/sealed"
step "the agent deleted" "$basera" rm sealed || true

# Agent A listens on loopback and an abstract socket and leaves a file in /tmp; agent B, the
# same tenant on the same daemon, reaches none of them. Then B tries the usual ways out.
isolation() { # isolation CLASS SUFFIX
  local class="$1" s="$2"
  printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: iso-a%s}\nspec: {class: %s}\n---\napiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: iso-b%s}\nspec: {class: %s}\n' \
    "$s" "$class" "$s" "$class" >"$HOME/iso$s.yaml"
  step "$class: two agents" "$basera" apply -f "$HOME/iso$s.yaml" || return 0
  step "$class: A listens" "$basera" start "iso-a$s" -- python3 -c '
import socket, time
t = socket.socket(); t.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
t.bind(("127.0.0.1", 9100)); t.listen()
u = socket.socket(socket.AF_UNIX); u.bind("\0basera-iso"); u.listen()
open("/tmp/iso-marker", "w").write("a")
time.sleep(600)' || true
  for _ in $(seq 50); do "$basera" exec "iso-a$s" -- test -e /tmp/iso-marker 2>/dev/null && break; sleep 0.1; done
  check "$class: A is listening"        "listening" "$basera" exec "iso-a$s" -- python3 -c '
import socket; socket.create_connection(("127.0.0.1", 9100), 2); print("listening")'
  check "$class: B can't reach A's loopback" "isolated" "$basera" exec "iso-b$s" -- python3 -c '
import socket
try: socket.create_connection(("127.0.0.1", 9100), 2); print("REACHED")
except OSError: print("isolated")'
  check "$class: nor its abstract socket" "isolated" "$basera" exec "iso-b$s" -- python3 -c '
import socket
u = socket.socket(socket.AF_UNIX)
try: u.connect("\0basera-iso"); print("REACHED")
except OSError: print("isolated")'
  check "$class: nor its /tmp"           "isolated" "$basera" exec "iso-b$s" -- sh -c \
    'test -e /tmp/iso-marker && echo REACHED || echo isolated'
  # The marker is built at run time, so this probe's own command line doesn't carry it.
  check "$class: nor its processes"      "isolated" "$basera" exec "iso-b$s" -- python3 -c '
import os
mark, seen = b"basera" + b"-iso", False
for p in os.listdir("/proc"):
    if p.isdigit() and int(p) != os.getpid():
        try: seen |= mark in open("/proc/%s/cmdline" % p, "rb").read()
        except OSError: pass
print("REACHED" if seen else "isolated")'
  check "$class: no new namespaces"     "refused" "$basera" exec "iso-b$s" -- python3 -c '
import os
try: os.unshare(os.CLONE_NEWUSER | os.CLONE_NEWNS); print("ALLOWED")
except OSError: print("refused")'
  check "$class: no mounts"             "refused" "$basera" exec "iso-b$s" -- python3 -c '
import ctypes
libc = ctypes.CDLL(None, use_errno=True)
print("ALLOWED" if libc.mount(b"none", b"/tmp", b"tmpfs", 0, None) == 0 else "refused")'
  # A raw socket may open inside the agent's own network, but nothing it sends gets out.
  check "$class: raw packets go nowhere" "refused" "$basera" exec "iso-b$s" -- python3 -c '
import socket
try:
    r = socket.socket(socket.AF_INET, socket.SOCK_RAW, socket.IPPROTO_ICMP)
    r.sendto(b"\x08\x00\xf7\xff\x00\x00\x00\x00", ("1.1.1.1", 0)); print("SENT")
except OSError: print("refused")'
  check "$class: no host devices"       "clean"   "$basera" exec "iso-b$s" -- sh -c \
    'ls /dev | grep -E "^(mem|kmem|port|kvm|sd[a-z]|nvme|vd[a-z]|xvd)" || echo clean'
  check "$class: no daemon secrets in env" "clean" "$basera" exec "iso-b$s" -- sh -c \
    'env | grep -E "BASERA_(TOKEN|API)|e2e-s3cret" || echo clean'
  check "$class: daemon's state hidden" "absent"  "$basera" exec "iso-b$s" -- sh -c \
    "test -e '$HOME/.basera' || test -e /etc/basera/e2e-token && echo present || echo absent"
  step "$class: A deleted" "$basera" rm "iso-a$s" || true
  step "$class: B deleted" "$basera" rm "iso-b$s" || true
}

echo "== security: agents are isolated from each other (Light)"
isolation default ""
if [[ "${E2E_GVISOR:-}" == 1 ]]; then
  echo "== security: agents are isolated from each other (gVisor)"
  isolation gv-awake -gv
fi

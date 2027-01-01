#!/usr/bin/env bash
# End-to-end check of a real daemon with the real CLI. Run on a Linux host (or in
# `docker run --privileged`) as an unprivileged user: scripts/e2e.sh [path/to/bin]
set -euo pipefail

bin="${1:-target/debug}"
basera="$bin/basera"
export HOME="${E2E_HOME:-$(mktemp -d)}"
mkdir -p "$HOME"
export BASERA_SOCKET="$HOME/.basera/run/basera.sock"
# Exposed ports answer at <slug>.preview.localhost; curl names the host, so no DNS is needed.
export BASERA_PREVIEW__DOMAIN=preview.localhost
pass=0
fail=0

check() { # check NAME EXPECTED-SUBSTRING COMMAND...
  local name="$1" want="$2"; shift 2
  local got
  if got=$("$@" 2>&1) && [[ "$got" == *"$want"* ]]; then
    echo "  ok    $name"; pass=$((pass + 1))
  else
    echo "  FAIL  $name"; echo "        wanted: $want"; echo "        got:    ${got//$'\n'/ | }"; fail=$((fail + 1))
  fi
}

refuses() { # refuses NAME COMMAND...: succeeds when the command fails
  local name="$1"; shift
  if "$@" >/dev/null 2>&1; then echo "  FAIL  $name (was allowed)"; fail=$((fail + 1)); else echo "  ok    $name"; pass=$((pass + 1)); fi
}

# The network API, with TLS when openssl can make a self-signed certificate.
api_url=http://127.0.0.1:17878
if command -v openssl >/dev/null 2>&1 \
  && openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost -addext subjectAltName=DNS:localhost -addext basicConstraints=critical,CA:FALSE \
       -keyout "$HOME/tls.key" -out "$HOME/tls.crt" >/dev/null 2>&1; then
  export BASERA_API__TLS_CERT="$HOME/tls.crt" BASERA_API__TLS_KEY="$HOME/tls.key"
  api_url=https://localhost:17878
fi
# Named snapshots, rollback and fork need a snapshot store.
export BASERA_SNAPSHOTS__KIND=local BASERA_SNAPSHOTS__DIR="$HOME/snapshots"
# As root (the gVisor job), a stand-in for the daemon's own secrets, which agents must not see.
planted=
if [[ "${E2E_GVISOR:-}" == 1 && ! -e /etc/basera/e2e-token ]] && mkdir -p /etc/basera 2>/dev/null \
  && echo e2e-s3cret >/etc/basera/e2e-token 2>/dev/null; then
  planted=1
fi
# A stand-in upstream for egress routes: logs each CONNECT head, then tunnels.
cat >"$HOME/upstream.py" <<'PY'
import socket, sys, threading
log = open(sys.argv[2], "a", buffering=1)
def pipe(a, b):
    try:
        while (d := a.recv(65536)):
            b.sendall(d)
    except OSError:
        pass
    finally:
        b.close()
def serve(c):
    head = b""
    while b"\r\n\r\n" not in head:
        d = c.recv(1)
        if not d:
            return c.close()
        head += d
    lines = [l for l in head.decode().split("\r\n") if l]
    log.write(" | ".join(lines) + "\n")
    host, port = lines[0].split()[1].rsplit(":", 1)
    up = socket.create_connection((host, int(port)), 10)
    c.sendall(b"HTTP/1.1 200 Connection established\r\n\r\n")
    threading.Thread(target=pipe, args=(c, up), daemon=True).start()
    pipe(up, c)
s = socket.create_server(("127.0.0.1", int(sys.argv[1])))
while True:
    threading.Thread(target=serve, args=(s.accept()[0],), daemon=True).start()
PY
python3 "$HOME/upstream.py" 17879 "$HOME/upstream.log" &
upstream=$!
export BASERA_EGRESS__UPSTREAMS__REC__ADDRESS=127.0.0.1:17879
export BASERA_EGRESS__UPSTREAMS__REC__AGENT_HEADER=x-agent
BASERA_API__LISTEN=127.0.0.1:17878 "$basera" up --allow-without-cgroup >"$HOME/up.log" 2>&1 &
daemon=$!
trap 'kill $daemon $upstream 2>/dev/null || true; if [[ -n "$planted" ]]; then rm -f /etc/basera/e2e-token; fi' EXIT
for _ in $(seq 100); do [[ -S "$BASERA_SOCKET" ]] && break; sleep 0.1; done
[[ -S "$BASERA_SOCKET" ]] || { cat "$HOME/up.log"; exit 1; }

echo "== any language"
check "shell"           "hello from demo"   "$basera" exec demo -- sh -c 'echo hello from $(hostname)'
check "python"          "3.14"              "$basera" exec demo -- python3 -c 'print(3.14)'
check "shared memory"   "shm-ok"            "$basera" exec demo -- python3 -c 'import multiprocessing as m; m.Lock(); from multiprocessing import shared_memory as s; x = s.SharedMemory(create=True, size=32 << 20); x.buf[:] = bytes(len(x.buf)); x.close(); x.unlink(); print("shm-ok")'
check "perl"            "perl ok"           "$basera" exec demo -- perl -e 'print "perl ok\n"'
printf '#include <stdio.h>\nint main(void){puts("compiled in the sandbox");return 0;}\n' >"$HOME/hello.c"
check "copy in"         "bytes -> demo:hello.c" "$basera" cp "$HOME/hello.c" demo:hello.c
check "compile C"       ""                  "$basera" exec demo -- cc -o hello hello.c
check "run C"           "compiled in the sandbox" "$basera" exec demo -- ./hello
check "exit codes"      ""                  bash -c "! $basera exec demo -- sh -c 'exit 7'"
check "copy out"        "bytes)"            "$basera" cp demo:hello.c "$HOME/back.c"
cmp -s "$HOME/hello.c" "$HOME/back.c" && echo "  ok    round trip identical" && pass=$((pass + 1))

echo "== persistent interpreter"
"$basera" python demo -c 'import math; total = sum(range(10))' >/dev/null
check "state kept"      "45"                "$basera" python demo -c 'total'

echo "== freeze when idle, thaw on the next call"
printf 'apiVersion: basera.dev/v1alpha1\nkind: AgentClass\nmetadata: {name: quick}\nspec: {runtimeClass: light, idleTimeout: 1s, suspendAfter: 1h}\n---\napiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: napper}\nspec: {class: quick}\n' >"$HOME/quick.yaml"
"$basera" apply -f "$HOME/quick.yaml" >/dev/null
"$basera" python napper -c 'remembered = "still here"' >/dev/null
for _ in $(seq 60); do "$basera" get agents napper -o json | grep -q '"phase": *"Frozen"' && break; sleep 0.2; done
check "parked as Frozen"  '"Frozen"'          "$basera" get agents napper -o json
check "memory kept"       "still here"        "$basera" python napper -c 'print(remembered)'
# The thaw is recorded without holding up the call, so give the status a moment to land.
for _ in $(seq 20); do "$basera" get agents napper -o json | grep -q '"Running"' && break; sleep 0.1; done
check "running again"     '"Running"'         "$basera" get agents napper -o json

echo "== agent environment"
printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: envy}\nspec: {class: default, env: [{name: GREETING, value: hello-env}]}\n' >"$HOME/envy.yaml"
"$basera" apply -f "$HOME/envy.yaml" >/dev/null
check "env reaches commands" "hello-env"     "$basera" exec envy -- sh -c 'echo $GREETING'
check "env reaches the interpreter" "hello-env" "$basera" python envy -c 'import os; print(os.environ["GREETING"])'
check "status hides values"  "GREETING (values hidden)" "$basera" status envy
sed 's/hello-env/changed-env/' "$HOME/envy.yaml" | "$basera" apply -f - >/dev/null
for _ in $(seq 40); do "$basera" exec envy -- sh -c 'echo $GREETING' 2>/dev/null | grep -q changed-env && break; sleep 0.1; done
check "a change reaches new commands" "changed-env" "$basera" exec envy -- sh -c 'echo $GREETING'
if journal=$("$basera" events envy 2>&1) && [[ "$journal" != *hello-env* && "$journal" != *changed-env* ]]; then
  echo "  ok    env values kept out of the journal"; pass=$((pass + 1))
else
  echo "  FAIL  env values kept out of the journal"; fail=$((fail + 1))
fi

echo "== a startup command"
cat >"$HOME/cmd.yaml" <<'YAML'
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: cmdr}
spec: {class: default, command: [sh, -c, "echo booted >> boots; exec sleep 1000"]}
YAML
"$basera" apply -f "$HOME/cmd.yaml" >/dev/null
for _ in $(seq 50); do "$basera" exec cmdr -- cat boots 2>/dev/null | grep -q booted && break; sleep 0.1; done
check   "command: started with the agent" "booted" "$basera" exec cmdr -- cat boots
check   "command: listed as a process" "running" "$basera" ps cmdr
# Light suspends without memory, so the resume is a fresh start and the command runs again.
"$basera" suspend cmdr >/dev/null
"$basera" resume cmdr >/dev/null
for _ in $(seq 50); do [[ $("$basera" exec cmdr -- grep -c booted boots 2>/dev/null) == 2 ]] && break; sleep 0.1; done
check   "command: runs again on a fresh start" "2" "$basera" exec cmdr -- grep -c booted boots
printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: cmdbad}\nspec: {class: default, command: [""]}\n' >"$HOME/cmdbad.yaml"
check   "command: needs a program" "invalid command" sh -c "'$basera' apply -f '$HOME/cmdbad.yaml' 2>&1; true"
"$basera" rm cmdr >/dev/null

echo "== named snapshots, rollback, fork"
"$basera" exec snap -- sh -c 'echo v1 > notes.txt' >/dev/null
check   "snapshot"              "saved: files"  "$basera" snapshot snap s1
"$basera" exec snap -- sh -c 'echo v2 > notes.txt; echo extra > later.txt' >/dev/null
check   "listed"                "s1"            "$basera" snapshots ls snap
check   "rollback"              "rolled back to s1" "$basera" rollback snap s1
check   "files rolled back"     "v1"            "$basera" exec snap -- cat notes.txt
check   "newer files gone"      "absent"        "$basera" exec snap -- sh -c 'test -e later.txt && echo present || echo absent'
check   "rollback journalled"   "rolled_back"   "$basera" events snap
check   "fork"                  "forked from snap/s1" "$basera" fork snap snap-copy --snapshot s1
check   "fork has the files"    "v1"            "$basera" exec snap-copy -- cat notes.txt
"$basera" exec snap-copy -- sh -c 'echo fork > notes.txt' >/dev/null
check   "fork is separate"      "v1"            "$basera" exec snap -- cat notes.txt
refuses "same name twice"       "$basera" snapshot snap s1
check   "snapshot deleted"      "deleted"       "$basera" snapshots rm snap s1

echo "== background processes"
pid=$("$basera" start demo -- python3 -m http.server 8000 --bind 127.0.0.1)
sleep 1
check "list"            "running"           "$basera" ps demo
check "reach it"        "Directory listing" "$basera" exec demo -- python3 -c 'import urllib.request; print(urllib.request.urlopen("http://127.0.0.1:8000").read().decode())'
check "logs"            "GET /"             "$basera" logs demo "$pid"
check "kill"            "signalled"         "$basera" kill demo "$pid"

echo "== isolation"
if [[ "$(id -u)" != 0 ]]; then
  refuses "read /etc/shadow"  "$basera" exec demo -- cat /etc/shadow
else
  echo "  skip  read /etc/shadow (daemon is root: Light runs as root only with light.allow_root)"
fi
check   "host home hidden"  "absent"        "$basera" exec demo -- sh -c "test -e $HOME && echo present || echo absent"
check   "socket hidden"     "absent"        "$basera" exec demo -- sh -c "test -e $BASERA_SOCKET && echo present || echo absent"
refuses "write /usr"        "$basera" exec demo -- touch /usr/evil
check   "no network out"    "unreachable"   "$basera" exec demo -- python3 -c 'import socket
try: socket.create_connection(("1.1.1.1", 80), timeout=2); print("reached")
except OSError: print("unreachable")'
refuses "fs tool escape"    "$basera" tool demo fs_read '{"path":"../../etc/passwd"}'

echo "== egress"
cat >"$HOME/net.yaml" <<'YAML'
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata:
  name: net
spec:
  class: default
  policy:
    net:
      - {proto: tcp, port: 443, host: pypi.org}
      - {proto: tcp, port: 443, host: "*.basera.invalid"}
YAML
"$basera" apply -f "$HOME/net.yaml" >/dev/null
# %{http_connect} is the gateway's answer to CONNECT: 200 means Basera opened the tunnel,
# whatever the site behind it then says.
check   "allowed host (curl)"   "200"     "$basera" exec net -- curl -sS -o /dev/null -w '%{http_connect}' https://pypi.org/simple/pip/
# No network needed: .invalid never resolves, so a host the wildcard allows gets the lookup's 502
# and one it doesn't (the bare domain) the policy's 403.
connect() { "$basera" exec net -- sh -c "curl -s -o /dev/null -w '%{http_connect}' https://$1/; true"; }
check   "allowed wildcard"      "502"     connect api.basera.invalid
check   "wildcard not the apex" "403"     connect basera.invalid
check   "allowed host (python)" "200"     "$basera" exec net -- python3 -c 'import urllib.request; print(urllib.request.urlopen("https://pypi.org/simple/pip/").status)'
refuses "other host denied"     "$basera" exec net -- curl -sSf -o /dev/null https://example.com
refuses "metadata denied"       "$basera" exec net -- curl -sSf -o /dev/null http://169.254.169.254/
refuses "default agent offline" "$basera" exec demo -- curl -sSf -o /dev/null https://pypi.org/simple/pip/
# With an interval journal the entries land a window after the call; a busy runner adds more.
for _ in $(seq 100); do
  out=$("$basera" events net 2>/dev/null)
  grep -q net_denied <<<"$out" && grep -q net_allowed <<<"$out" && break
  sleep 0.1
done
check   "decisions journalled"  "net_denied" "$basera" events net
check   "allowed journalled"    "net_allowed" "$basera" events net

echo "== MCP"
mcp_out=$(printf '%s\n' \
  '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"e2e","version":"0"}}}' \
  '{"jsonrpc":"2.0","method":"notifications/initialized"}' \
  '{"jsonrpc":"2.0","id":2,"method":"tools/list"}' \
  '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"exec","arguments":{"program":"echo","args":["via mcp"]}}}' \
  | "$basera" mcp --agent demo)
check "initialize"      '"serverInfo"'      echo "$mcp_out"
check "tools/list"      '"process_start"'   echo "$mcp_out"
check "tools/call"      'via mcp'           echo "$mcp_out"

echo "== exec, attach and file transfer"
ag=http://basera/apis/basera.dev/v1alpha1/agents
acurl() { curl -sS --unix-socket "$BASERA_SOCKET" "$@"; }
# The terminal echoes input, so only the shell can print the computed pty-42.
check   "attach"                "pty-42"    sh -c "printf 'echo pty-\$((40+2))\nexit\n' | $basera shell demo"
check   "attach exit code"      "exit=3"    sh -c "printf 'exit 3\n' | $basera shell demo; echo exit=\$?"
check   "exec -it"              "it-42 V=7" sh -c "printf 'echo it-\$((40+2)) V=\$V\nexit\n' | $basera exec -it -e V=7 demo -- sh"
check   "exec -t is a terminal" "terminal"  "$basera" exec -t demo -- sh -c 'test -t 0 && test -t 1 && echo terminal'
check   "exec -i pipes stdin"   "piped-in"  sh -c "echo piped-in | $basera exec -i demo -- cat"
check   "streamed exec"         '{"exit":0}' acurl -X POST "$ag/demo/exec" -d '{"program":"echo","args":["streamed"]}'
acurl -X PUT "$ag/demo/files/raw?path=up/resume.txt" -H 'Content-Range: bytes 0-5/11' --data-binary 'hello ' >/dev/null
check   "upload resumes"        "content-length: 6" acurl -I "$ag/demo/files/raw?path=up/resume.txt"
acurl -X PUT "$ag/demo/files/raw?path=up/resume.txt" -H 'Content-Range: bytes 6-10/11' --data-binary 'world' >/dev/null
check   "upload in place"       "hello world" "$basera" exec demo -- cat up/resume.txt
check   "ranged read"           "world 206" acurl -w ' %{http_code}' -H 'Range: bytes=6-' "$ag/demo/files/raw?path=up/resume.txt"
# A watch streams changes made in the agent and through the API, and ends at its timeout.
"$basera" exec demo -- mkdir -p watched >/dev/null
acurl -N -X POST "$ag/demo/files/watch" -d '{"path":"watched","recursive":true,"timeout_ms":4000}' >"$HOME/watch.out" 2>&1 &
watcher=$!
sleep 1
"$basera" exec demo -- sh -c 'mkdir watched/sub && echo hi > watched/sub/a.txt' >/dev/null
acurl -X PUT "$ag/demo/files/raw?path=watched/b.txt" --data-binary 'via the API' >/dev/null
wait $watcher || true
check   "watch: in the agent"   '"path":"watched/sub/a.txt"' cat "$HOME/watch.out"
check   "watch: through the API" '"path":"watched/b.txt"' cat "$HOME/watch.out"
check   "watch: ends at timeout" '{"type":"end","reason":"timeout"}' cat "$HOME/watch.out"
watchers=()
for _ in $(seq 32); do
  acurl -N -X POST "$ag/demo/files/watch" -d '{"timeout_ms":3000}' >/dev/null 2>&1 &
  watchers+=($!)
done
sleep 1
check   "watch: 32 at most"     "429" acurl -o /dev/null -w '%{http_code}' -X POST "$ag/demo/files/watch" -d '{}'
wait "${watchers[@]}" || true
p=$("$basera" start demo -- sh -c 'echo first; sleep 1; echo last')
check   "logs follow to the end" "last"     "$basera" logs -f demo "$p"
# The example client: only the remote shell can print the computed py-42.
pyattach() { printf 'echo py-$((40+2))\nexit 4\n' | python3 "$(dirname "$0")/../examples/terminal/attach.py" demo; echo "exit=$?"; }
out=$(pyattach 2>&1)
check   "attach from Python"    "py-42"     echo "$out"
check   "its exit code"         "exit=4"    echo "$out"
# Suspending stops the agent's programs: an open exec stream ends with its last event.
"$basera" exec susp -- true >/dev/null
acurl -N -X POST "$ag/susp/exec" -d '{"program":"sleep","args":["30"]}' >"$HOME/susp.out" 2>&1 &
acurl -N -X POST "$ag/susp/files/watch" -d '{}' >"$HOME/susp-watch.out" 2>&1 &
sleep 1
"$basera" suspend susp >/dev/null
for _ in $(seq 50); do grep -q '{"e' "$HOME/susp.out" && grep -q end "$HOME/susp-watch.out" && break; sleep 0.2; done
check   "exec ends on suspend"  '{"e'       cat "$HOME/susp.out"
check   "watch ends on suspend" '{"type":"end","reason":"suspended"}' cat "$HOME/susp-watch.out"

echo "== a protocol adapter"
ADAPTER_KEY=k ADAPTER_LISTEN=127.0.0.1:18088 python3 "$(dirname "$0")/../examples/protocol-adapter/adapter.py" &
adapter=$!
ad() { curl -sS -H 'Authorization: Bearer k' "$@"; }
for _ in $(seq 50); do ad -o /dev/null http://127.0.0.1:18088/ 2>/dev/null && break; sleep 0.1; done
as=http://127.0.0.1:18088/sandboxes/demo
ad -X PUT --data-binary 'a,b' "$as/files?path=ad/data.csv" >/dev/null
check   "adapter files"         '"data.csv"' ad "$as/files/list?path=ad"
check   "adapter command"       '{"stdout": "a,b"' ad -N "$as/commands" -d '{"cmd":"cat ad/data.csv"}'
check   "adapter auth"          "401"       curl -sS -o /dev/null -w '%{http_code}' "$as/files/list"
kill $adapter 2>/dev/null || true

echo "== preview ports"
printf 'served from inside\n' >"$HOME/index.html"
"$basera" cp "$HOME/index.html" demo:site/index.html >/dev/null
"$basera" cp "$(dirname "$0")/ws-echo.py" demo:ws-echo.py >/dev/null
"$basera" start demo -- python3 -m http.server 8000 --bind 127.0.0.1 --directory site >/dev/null
"$basera" start demo -- python3 ws-echo.py serve 8001 >/dev/null
check   "expose"                "https://site.preview.localhost" "$basera" ports demo expose 8000 --slug site
check   "expose a WebSocket"    "https://live.preview.localhost" "$basera" ports demo expose 8001 --slug live
check   "listed"                "live"      "$basera" ports demo
for _ in $(seq 50); do acurl -sf -H 'Host: site.preview.localhost' http://basera/ >/dev/null 2>&1 && break; sleep 0.1; done
check   "through the slug"      "served from inside" acurl -H 'Host: site.preview.localhost' http://basera/index.html
check   "through the path"      "served from inside" acurl "$ag/demo/ports/8000/proxy/index.html"
check   "WebSocket echo"        "echo hi"   python3 "$(dirname "$0")/ws-echo.py" client "$BASERA_SOCKET" live.preview.localhost /
check   "unexposed port"        "not exposed" acurl "$ag/demo/ports/9999/proxy/"
"$basera" ports demo expose 8002 --slug quiet >/dev/null
check   "nothing listening"     "port_closed" acurl -H 'Host: quiet.preview.localhost' http://basera/
check   "connections journalled" "port_opened" "$basera" events demo
"$basera" ports demo rm 8000 >/dev/null
check   "revoked"               "no port is exposed as site" acurl -H 'Host: site.preview.localhost' http://basera/

echo "== pipe attach and port forwarding"
upgrade=(-H 'Connection: Upgrade' -H 'Upgrade: websocket' -H 'Sec-WebSocket-Version: 13' -H 'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==')
# Pipe checks for an agent whose http.server serves site/ on port 8000.
pipes() {
  local a="$1"
  check   "$a: 50 MiB through cat" "$big_sum" sh -c "$basera exec -i $a -- cat <'$HOME/big.bin' | sha256sum"
  check   "$a: stdout apart"       "out"       sh -c "$basera exec -i $a -- sh -c 'echo out; echo err >&2' </dev/null 2>/dev/null"
  check   "$a: stderr apart"       "err"       sh -c "$basera exec -i $a -- sh -c 'echo out; echo err >&2' </dev/null 2>&1 >/dev/null"
  check   "$a: end of input"       "12345"     sh -c "head -c 12345 /dev/zero | $basera exec -i $a -- wc -c"
  check   "$a: exit code"          "exit=7"    sh -c "$basera exec -i $a -- sh -c 'exit 7' </dev/null; echo exit=\$?"
  "$basera" port-forward "$a" 0:8000 2>"$HOME/pf.err" &
  local pf=$! lp
  for _ in $(seq 50); do grep -q Forwarding "$HOME/pf.err" && break; sleep 0.1; done
  lp=$(sed -n 's/^Forwarding 127.0.0.1:\([0-9]*\).*/\1/p' "$HOME/pf.err")
  check   "$a: port-forward, port not exposed" "served from inside" curl -sS "http://127.0.0.1:$lp/index.html"
  kill $pf 2>/dev/null || true
  check   "$a: tunnel to a closed port" "port_closed" acurl "${upgrade[@]}" "$ag/$a/ports/9/connect"
  ("$basera" exec -i "$a" -- sleep 60 </dev/null || echo "exit=$?") >"$HOME/pipe-susp.out" 2>&1 &
  for _ in $(seq 50); do "$basera" events "$a" 2>/dev/null | tail -1 | grep -q pipe_open && break; sleep 0.1; done
  "$basera" suspend "$a" >/dev/null
  for _ in $(seq 100); do grep -q exit= "$HOME/pipe-susp.out" && break; sleep 0.1; done
  check   "$a: a suspend ends a pipe attach" "exit=137" cat "$HOME/pipe-susp.out"
  "$basera" resume "$a" >/dev/null
}
serve_site() { # serve_site AGENT: site/index.html on 127.0.0.1:8000 inside it
  "$basera" exec "$1" -- mkdir -p site >/dev/null
  "$basera" cp "$HOME/index.html" "$1:site/index.html" >/dev/null
  "$basera" start "$1" -- python3 -m http.server 8000 --bind 127.0.0.1 --directory site >/dev/null
  for _ in $(seq 100); do "$basera" exec "$1" -- python3 -c 'import urllib.request; urllib.request.urlopen("http://127.0.0.1:8000")' >/dev/null 2>&1 && break; sleep 0.1; done
}
head -c 52428800 /dev/urandom >"$HOME/big.bin"
big_sum=$(sha256sum <"$HOME/big.bin" | cut -d' ' -f1)
serve_site piper
pipes piper

if [[ "${E2E_GVISOR:-}" == 1 ]]; then
  echo "== gVisor tier: freeze, checkpoint, restore with memory"
  cat >"$HOME/gv.yaml" <<'YAML'
apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: gv}
spec: {runtimeClass: gvisor, idleTimeout: 1s, suspendAfter: 2s}
---
apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: gv-awake}
spec: {runtimeClass: gvisor}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: gva}
spec: {class: gv}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: gvp}
spec: {class: gv-awake}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: gvnet}
spec:
  class: gv
  policy:
    net:
      - {proto: tcp, port: 443, host: pypi.org}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: gvroute}
spec:
  class: gv
  policy:
    net:
      - {proto: tcp, port: 443, host: pypi.org}
  egressRoutes: [{hosts: [pypi.org], via: rec}]
YAML
  "$basera" apply -f "$HOME/gv.yaml" >/dev/null
  check   "runs behind gVisor"      "gvisor-ok"   "$basera" exec gva -- sh -c 'echo gvisor-ok'
  check   "hostname is the agent's name" "gva"    "$basera" exec gva -- hostname
  refuses "host home absent"        "$basera" exec gva -- ls /home/
  check   "runs unprivileged"       "1000"        "$basera" exec gva -- id -u
  check   "workspace is the agent user's" "1000:1000 755" "$basera" exec gva -- stat -c '%u:%g %a' /workspace
  refuses "read /etc/shadow"        "$basera" exec gva -- cat /etc/shadow
  if [[ -f /etc/basera/e2e-token ]]; then
    refuses "daemon secret unread"  sh -c "\"$basera\" exec gva -- cat /etc/basera/e2e-token | grep -q e2e-s3cret"
  fi
  "$basera" cp "$HOME/gv.yaml" gva:sub/dir/f.yaml >/dev/null
  check   "edits files the API wrote" "edited"    "$basera" exec gva -- sh -c 'echo edited >> sub/dir/f.yaml && tail -1 sub/dir/f.yaml'
  # gVisor's inotify is its own: a write made on the host would wake no dev server's watcher.
  watcher='import ctypes, os
libc = ctypes.CDLL(None)
fd = libc.inotify_init()
libc.inotify_add_watch(fd, b"/workspace/hmr", 0x8)
print("ready", flush=True)
while b"app.js" not in os.read(fd, 4096):
    pass
print("CLOSE_WRITE app.js")'
  "$basera" exec gva -- mkdir -p hmr >/dev/null
  ("$basera" exec gva --timeout 30 -- python3 -c "$watcher" >"$HOME/watch.out" 2>&1 &)
  for _ in $(seq 100); do grep -q ready "$HOME/watch.out" 2>/dev/null && break; sleep 0.1; done
  "$basera" tool gva fs_write '{"path":"hmr/app.js","content":"export default 2\n"}' >/dev/null
  for _ in $(seq 100); do grep -q CLOSE_WRITE "$HOME/watch.out" && break; sleep 0.1; done
  check   "fs_write wakes a watcher" "CLOSE_WRITE app.js" cat "$HOME/watch.out"
  # files/watch runs in the sandbox too, so it sees both.
  acurl -N -X POST "$ag/gva/files/watch" -d '{"path":"hmr","timeout_ms":2000}' >"$HOME/gvwatch.out" 2>&1 &
  gvwatch=$!
  sleep 0.5
  "$basera" tool gva fs_write '{"path":"hmr/app.js","content":"export default 3\n"}' >/dev/null
  "$basera" exec gva -- touch hmr/inside.js >/dev/null
  wait $gvwatch || true
  check   "watch in gVisor: the API"   '"path":"hmr/app.js"'    cat "$HOME/gvwatch.out"
  check   "watch in gVisor: the agent" '"path":"hmr/inside.js"' cat "$HOME/gvwatch.out"
  check   "API files are 0644"      "1000:1000 644" "$basera" exec gva -- stat -c '%u:%g %a' hmr/app.js
  "$basera" python gva -c 'secret = "survives checkpoints"' >/dev/null
  for _ in $(seq 100); do "$basera" get agents gva -o json | grep -q '"snapshot"' && break; sleep 0.2; done
  check   "suspended to a checkpoint" '"snapshot"' "$basera" get agents gva -o json
  check   "memory restored"         "survives checkpoints" "$basera" python gva -c 'print(secret)'
  check   "hostname kept by a restore" "gva"      "$basera" exec gva -- hostname
  check   "terminal in gVisor"      "/dev/pts/"   sh -c "printf 'tty\nstty size\nexit\n' | $basera shell gva"
  "$basera" start gva -- python3 -m http.server 8000 --bind 127.0.0.1 >/dev/null
  "$basera" ports gva expose 8000 --slug gv-site >/dev/null
  for _ in $(seq 100); do curl -sf --unix-socket "$BASERA_SOCKET" -H 'Host: gv-site.preview.localhost' http://basera/ >/dev/null 2>&1 && break; sleep 0.1; done
  check   "port in gVisor"          "Directory listing" curl -sS --unix-socket "$BASERA_SOCKET" -H 'Host: gv-site.preview.localhost' http://basera/
  serve_site gvp
  pipes gvp
  # A flood read slowly: the deadline still ends it, and the daemon holds only a window of it.
  rss() { awk '/VmRSS/{print $2}' "/proc/$daemon/status"; }
  before=$(rss) started=$(date +%s)
  acurl -N --limit-rate 256k -X POST "$ag/gvp/exec" \
    -d '{"program":"sh","args":["-c","cat /dev/zero"],"timeout_ms":2000}' >"$HOME/flood.out" 2>&1
  took=$(($(date +%s) - started)) grew=$(($(rss) - before))
  check   "a flood read slowly ends at its timeout" "ok" sh -c "[ $took -le 20 ] && echo ok || echo took=${took}s"
  check   "and says it ran past its limit" "deadline_exceeded" tail -c 400 "$HOME/flood.out"
  check   "the daemon doesn't hold the flood" "ok" sh -c "[ $grew -lt 65536 ] && echo ok || echo grew=${grew}kB"
  check   "exec works after a flood" "after" "$basera" exec gvp -- echo after
  # Not left running: a clean stop below checkpoints every running gVisor agent at once.
  "$basera" rm gvp >/dev/null
  "$basera" python gva -c 'forked = "copied with memory"' >/dev/null
  check   "snapshot with memory"    "files+memory" "$basera" snapshot gva warm
  check   "fork"                    "forked from gva/warm" "$basera" fork gva gva-fork --snapshot warm
  check   "fork keeps memory"       "copied with memory" "$basera" python gva-fork -c 'print(forked)'
  check   "a fork's hostname is its own name" "gva-fork" "$basera" exec gva-fork -- hostname
  check   "source keeps memory"     "copied with memory" "$basera" python gva -c 'print(forked)'
  "$basera" python gva -c 'forked = "changed"' >/dev/null
  check   "rollback with memory"    "files+memory" "$basera" rollback gva warm
  check   "memory rolled back"      "copied with memory" "$basera" python gva -c 'print(forked)'
  # Forked as it is now, with no named snapshot: memory and running processes come along.
  check   "fork a running agent"    "forked from gva " "$basera" fork gva gva-now
  check   "running fork keeps memory" "copied with memory" "$basera" python gva-now -c 'print(forked)'
  check   "running fork keeps processes" "Directory listing" "$basera" exec gva-now -- python3 -c 'import urllib.request; print(urllib.request.urlopen("http://127.0.0.1:8000/").read().decode())'
  refuses "no temporary snapshot left" sh -c "\"$basera\" snapshots ls gva | grep -q fork-gva-now"
  check   "source runs on"          "copied with memory" "$basera" python gva -c 'print(forked)'
  # A terminal lives through a snapshot and a fork of its agent, which never idles here:
  # only a checkpoint could end it. Sends run in a subshell, so a dropped terminal's closed
  # pipe fails a check instead of this script.
  printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: gvt}\nspec: {class: gv-awake}\n' >"$HOME/gvt.yaml"
  "$basera" apply -f "$HOME/gvt.yaml" >/dev/null
  term_open() {
    term_out="$HOME/term$1.out"
    rm -f "$HOME/term.in" && mkfifo "$HOME/term.in"
    timeout 120 python3 "$(dirname "$0")/../examples/terminal/attach.py" gvt <"$HOME/term.in" >"$term_out" 2>&1 &
    term=$!
    exec 7>"$HOME/term.in"
    # A word only the shell prints, from a variable only this shell holds.
    term_send 'v=same; echo "before-$((1+1))"'
  }
  term_send() { (echo "$1" >&7) 2>/dev/null || true; }
  term_says() { for _ in $(seq 100); do grep -q "$1" "$term_out" && break; sleep 0.1; done; cat "$term_out"; }
  term_close() { term_send "exit $1"; exec 7>&-; wait "$term" && code=0 || code=$?; echo "exit=$code" >>"$term_out"; }
  term_open 1
  check   "a terminal before a snapshot" "before-2" term_says before-2
  check   "snapshot of a running agent" "files+memory" "$basera" snapshot gvt kept
  term_send 'echo "$v-after-snapshot-$((1+1))"'
  check   "a snapshot keeps its terminal" "same-after-snapshot-2" term_says same-after-snapshot-2
  term_close 5
  check   "the terminal's exit code" "exit=5" cat "$term_out"
  term_open 2
  check   "a terminal before a fork" "before-2" term_says before-2
  check   "fork of a running agent" "forked from gvt " "$basera" fork gvt gvt-now
  term_send 'echo "$v-after-fork-$((1+1))"'
  check   "a fork keeps the source's terminal" "same-after-fork-2" term_says same-after-fork-2
  term_close 6
  check   "the terminal's exit code" "exit=6" cat "$term_out"
  "$basera" rm gvt-now >/dev/null
  "$basera" rm gvt >/dev/null
  check   "egress from gVisor"      "200"         "$basera" exec gvnet -- curl -sS -o /dev/null -w '%{http_connect}' https://pypi.org/simple/pip/
  refuses "egress denied"           "$basera" exec gvnet -- curl -sSf -o /dev/null https://example.com
  check   "route: through the upstream" "200" "$basera" exec gvroute -- curl -sS -o /dev/null -w '%{http_code}' https://pypi.org/simple/pip/
  check   "route: the upstream is told the agent" "CONNECT pypi.org:443 HTTP/1.1 | Host: pypi.org:443 | x-agent: gvroute" cat "$HOME/upstream.log"
  refuses "route: not for an unrouted agent" grep -q "x-agent: gvnet" "$HOME/upstream.log"

  echo "== gVisor tier: transparent egress"
  cat >"$HOME/tp.yaml" <<'YAML'
apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: gv-tp}
spec: {runtimeClass: gvisor, egress: transparent, idleTimeout: 1s, suspendAfter: 2s}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: gvtp}
spec:
  class: gv-tp
  policy:
    net:
      - {proto: tcp, port: 443, host: pypi.org}
      - {proto: tcp, port: 22, host: github.com}
      - {proto: udp, port: 53, host: 1.1.1.1}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: gvtproute}
spec:
  class: gv-tp
  policy:
    net:
      - {proto: tcp, port: 443, host: pypi.org}
  egressRoutes: [{hosts: [pypi.org], via: rec}]
YAML
  "$basera" apply -f "$HOME/tp.yaml" >/dev/null
  # No proxy variables: only the redirect can carry these.
  noproxy=(env -u HTTP_PROXY -u HTTPS_PROXY -u http_proxy -u https_proxy -u ALL_PROXY -u all_proxy)
  tcp22='import socket; s = socket.create_connection(("github.com", 22), 10); print(s.recv(64).decode())'
  udp53='import socket, struct
q = struct.pack(">HHHHHH", 0x4242, 0x0100, 1, 0, 0, 0) + b"\x07example\x03com\x00" + struct.pack(">HH", 1, 1)
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.settimeout(5); s.sendto(q, ("1.1.1.1", 53))
r = s.recv(512); print("answers", struct.unpack(">H", r[6:8])[0])'
  check   "transparent: https without a proxy" "200" "$basera" exec gvtp -- "${noproxy[@]}" curl -sS -o /dev/null -w '%{http_code}' https://pypi.org/simple/pip/
  check   "transparent: raw TCP (SSH banner)"  "SSH-2.0" "$basera" exec gvtp -- "${noproxy[@]}" python3 -c "$tcp22"
  check   "transparent: a route through the upstream" "200" "$basera" exec gvtproute -- "${noproxy[@]}" curl -sS -o /dev/null -w '%{http_code}' https://pypi.org/simple/pip/
  check   "transparent: the upstream is told the agent" "x-agent: gvtproute" cat "$HOME/upstream.log"
  routed=$(grep -c "x-agent: gvtproute" "$HOME/upstream.log")
  "$basera" apply -f - >/dev/null <<'YAML'
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: gvtproute}
spec:
  class: gv-tp
  policy:
    net:
      - {proto: tcp, port: 443, host: pypi.org}
YAML
  sleep 1 # the spec change reaches the running agent as an event
  check   "transparent: unrouted after a spec change" "200" "$basera" exec gvtproute -- "${noproxy[@]}" curl -sS -o /dev/null -w '%{http_code}' https://pypi.org/simple/pip/
  check   "transparent: the change applied to the next connection" "$routed" grep -c "x-agent: gvtproute" "$HOME/upstream.log"
  check   "transparent: raw UDP to a granted resolver" "answers" "$basera" exec gvtp -- python3 -c "$udp53"
  refuses "transparent: a name outside the policy" "$basera" exec gvtp -- python3 -c 'import socket; socket.getaddrinfo("example.com", 443)'
  refuses "transparent: a port outside the policy" "$basera" exec gvtp -- python3 -c 'import socket; s = socket.create_connection(("github.com", 80), 10); s.sendall(b"GET / HTTP/1.0\r\n\r\n"); assert s.recv(16)'
  refuses "transparent: an internal address"  "$basera" exec gvtp -- python3 -c 'import socket; s = socket.create_connection(("10.0.0.1", 80), 5); s.sendall(b"x"); assert s.recv(1)'
  # ICMP echo over a datagram socket, as unprivileged ping sends it.
  echo4='import socket, struct, sys
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_ICMP); s.settimeout(5)
s.sendto(struct.pack(">BBHHH", 8, 0, 0, 0, 1) + b"basera", (sys.argv[1], 0))
print("echo reply type", s.recv(64)[0])'
  # Some CI hosts can't ping out at all; the sandbox can't do better than its host.
  if ping -c 1 -W 3 github.com >/dev/null 2>&1; then
    check "transparent: ping a granted host"   "echo reply type 0" "$basera" exec gvtp -- python3 -c "$echo4" github.com
  else
    echo "  skip  transparent: ping a granted host (this host can't ping out)"
  fi
  check   "transparent: ping the gateway"      "echo reply type 0" "$basera" exec gvtp -- python3 -c "$echo4" 10.64.0.1
  refuses "transparent: ping an ungranted host" "$basera" exec gvtp -- python3 -c "$echo4" 9.9.9.9
  refuses "transparent: ping an internal address" "$basera" exec gvtp -- python3 -c "$echo4" 10.0.0.1
  check   "transparent: denied UDP is refused at once" "ConnectionRefused" "$basera" exec gvtp -- python3 -c 'import socket; s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.settimeout(5); s.connect(("9.9.9.9", 9999)); s.send(b"x")
try:
    s.recv(8)
except Exception as e:
    print(type(e).__name__)'
  # An address resolved before a suspend or a fork is still named after it: SSH sends no name.
  cached='import socket; s = socket.create_connection((open("gh.ip").read(), 22), 10); print(s.recv(64).decode())'
  "$basera" exec gvtp -- python3 -c 'import socket; open("gh.ip", "w").write(socket.gethostbyname("github.com"))' >/dev/null
  for _ in $(seq 100); do "$basera" get agents gvtp -o json | grep -q '"snapshot"' && break; sleep 0.2; done
  check   "transparent: suspended"            '"snapshot"' "$basera" get agents gvtp -o json
  check   "transparent: raw TCP after restore" "SSH-2.0" "$basera" exec gvtp -- "${noproxy[@]}" python3 -c "$tcp22"
  check   "transparent: an address resolved before the suspend" "SSH-2.0" "$basera" exec gvtp -- python3 -c "$cached"
  # A fork restores its source's network with it, and runs beside it on the same chunk.
  check   "transparent: fork"                 "forked from gvtp " "$basera" fork gvtp gvtp-fork
  check   "transparent: raw TCP from a fork"  "SSH-2.0" "$basera" exec gvtp-fork -- "${noproxy[@]}" python3 -c "$tcp22"
  check   "transparent: source beside a fork" "SSH-2.0" "$basera" exec gvtp -- "${noproxy[@]}" python3 -c "$tcp22"
  check   "transparent: a fork reuses its source's lookups" "SSH-2.0" "$basera" exec gvtp-fork -- python3 -c "$cached"
  "$basera" rm gvtp-fork >/dev/null

  echo "== gVisor tier: warm pools"
  cat >"$HOME/warm.yaml" <<'YAML'
apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: warm}
spec: {runtimeClass: gvisor, warmPool: 1, idleTimeout: 1s, suspendAfter: 2s}
YAML
  "$basera" apply -f "$HOME/warm.yaml" >/dev/null
  for _ in $(seq 150); do "$basera" metrics warm_slots | grep -q 'basera_warm_slots 1' && break; sleep 0.2; done
  check   "warm: a slot is booted"   "basera_warm_slots 1" "$basera" metrics warm_slots
  printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: warmed}\nspec: {class: warm, state: Running}\n' | "$basera" apply -f - >/dev/null
  check   "warm: claimed and runs"   "warm-ok"     "$basera" exec warmed -- echo warm-ok
  check   "warm: counted as a claim" "basera_warm_claims_total 1" "$basera" metrics warm_claims
  # The slot's hostname, kept for life: a random id, nothing that says it was pooled.
  wh=$("$basera" exec warmed -- hostname)
  check   "warm: hostname is a random id" "random-id" bash -c "[[ '$wh' =~ ^[0-9a-f]{12}\$ ]] && echo random-id"
  check   "warm: a fork's hostname is its own name" "forked from warmed " "$basera" fork warmed warmed-fork
  check   "warm: the fork's hostname"  "warmed-fork" "$basera" exec warmed-fork -- hostname
  check   "warm: hostname kept by a snapshot" "$wh" "$basera" exec warmed -- hostname
  for _ in $(seq 100); do "$basera" get agents warmed -o json | grep -q '"snapshot"' && break; sleep 0.2; done
  check   "warm: suspended"          '"snapshot"'  "$basera" get agents warmed -o json
  check   "warm: hostname kept by a restore" "$wh" "$basera" exec warmed -- hostname
  "$basera" rm warmed warmed-fork >/dev/null
  # An agent named with an id gets the id's random part, as a slot does.
  printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: 0190f3a2-7b1c-7d4e-8f00-123456789abc}\nspec: {class: gv-awake}\n' | "$basera" apply -f - >/dev/null
  check   "an id's hostname is short" "123456789abc" "$basera" exec 0190f3a2-7b1c-7d4e-8f00-123456789abc -- hostname
  refuses "an id's hostname is not the whole id" sh -c "\"$basera\" exec 0190f3a2-7b1c-7d4e-8f00-123456789abc -- hostname | grep -q 0190f3a2"
  "$basera" rm 0190f3a2-7b1c-7d4e-8f00-123456789abc >/dev/null
  printf 'apiVersion: basera.dev/v1alpha1\nkind: AgentClass\nmetadata: {name: warm}\nspec: {runtimeClass: gvisor}\n' | "$basera" apply -f - >/dev/null

  echo "== gVisor tier: per-sandbox limits, OCI images"
  # The image must be able to run basera-exec: release builds are static; a debug build needs
  # the image's libc to match the build host's.
  image="${E2E_IMAGE:-docker.io/library/ubuntu:24.04}"
  image_id="${E2E_IMAGE_ID:-ubuntu}"
  cat >"$HOME/img.yaml" <<YAML
apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: small}
spec: {runtimeClass: gvisor, resources: {cpu: 500m, memory: 128Mi}}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: lim}
spec: {class: small}
---
apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: img}
spec: {runtimeClass: gvisor, image: "$image"}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: imga}
spec: {class: img}
YAML
  "$basera" apply -f "$HOME/img.yaml" >/dev/null
  check   "within the memory limit"  "ok"        "$basera" exec lim -- python3 -c 'b = bytearray(32 << 20); print("ok")'
  "$basera" start lim -- sh -c 'echo $$ > bystander.pid; exec sleep 1000' >/dev/null
  refuses "over the memory limit"    "$basera" exec lim -- python3 -c 'b = bytearray(400 << 20); b[::4096] = b"x" * len(b[::4096]); print("allocated")'
  # Its sandbox kills only the process over the limit, as a kernel would: the rest runs on, and
  # the call says why it died.
  check   "a memory kill spares the rest" "alive" "$basera" exec lim -- sh -c 'kill -0 $(cat bystander.pid) && echo alive'
  check   "the call says it was a memory kill" '"oom_killed":true' sh -c "\"$basera\" tool lim exec '{\"program\":\"python3\",\"args\":[\"-c\",\"b = bytearray(400 << 20); b[::4096] = b\\\"x\\\" * len(b[::4096])\"]}' | tr -d ' \n'"
  check   "the rest still runs after another" "alive" "$basera" exec lim -- sh -c 'kill -0 $(cat bystander.pid) && echo alive'
  "$basera" exec lim -- sh -c 'kill $(cat bystander.pid); rm -f bystander.pid' >/dev/null
  # An unprivileged agent's /tmp is memory, bounded at half its limit (256 MiB here, with room
  # left for gVisor itself): a big file fails a write, not the sandbox.
  printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: tmpa}\nspec: {class: small, resources: {memory: 512Mi}}\n' >"$HOME/tmpa.yaml"
  "$basera" apply -f "$HOME/tmpa.yaml" >/dev/null
  check   "/tmp is bounded"          "No space left" "$basera" exec tmpa -- sh -c 'dd if=/dev/zero of=/tmp/big bs=1M count=300 2>&1; rm -f /tmp/big'
  check   "and the agent runs on"    "still-here" "$basera" exec tmpa -- echo still-here
  check   "/dev/shm holds past 64 MiB" "shm-ok" "$basera" exec tmpa -- sh -c 'dd if=/dev/zero of=/dev/shm/f bs=1M count=100 2>/dev/null && echo shm-ok; rm -f /dev/shm/f'
  check   "and is bounded by memory"  "No space left" "$basera" exec tmpa -- sh -c 'dd if=/dev/zero of=/dev/shm/f bs=1M count=300 2>&1; rm -f /dev/shm/f'
  "$basera" rm tmpa >/dev/null
  check   "image is the root"        "ID=$image_id" "$basera" exec imga -- cat /etc/os-release
  check   "image: unprivileged"      "1000"      "$basera" exec imga -- id -u
  refuses "image: /etc/shadow"       "$basera" exec imga -- cat /etc/shadow
  check   "image: workspace writable" "ws-ok"    "$basera" exec imga -- sh -c 'echo ws-ok > note && cat note'
  # Through the C library, as Python, Node and most dev servers resolve: images leave the file to
  # the runtime, empty or missing. `hosts`, not `ahosts`: that filters by the agent's addresses
  # (AI_ADDRCONFIG), and an agent without a network has only loopback.
  check   "image: localhost resolves" "localhost" "$basera" exec imga -- getent hosts localhost
  check   "image: writes persist"    "kept"      "$basera" exec imga -- sh -c 'echo kept > /var/tmp/k; cat /var/tmp/k'
  "$basera" start imga -- sh -c 'echo $$ > /var/tmp/pid; exec sleep 1000' >/dev/null
  # A running process keeps an agent awake, so suspend it as its owner would.
  sed 's/spec: {class: img}/spec: {class: img, state: Suspended}/' "$HOME/img.yaml" | "$basera" apply -f - >/dev/null
  for _ in $(seq 100); do "$basera" get agents imga -o json | grep -q '"snapshot"' && break; sleep 0.2; done
  check   "image: suspended"         '"snapshot"' "$basera" get agents imga -o json
  "$basera" apply -f "$HOME/img.yaml" >/dev/null
  check   "image: process restored"  "alive"     "$basera" exec imga -- sh -c 'kill -0 $(cat /var/tmp/pid) && echo alive'
  check   "image: overlay restored"  "kept"      "$basera" exec imga -- cat /var/tmp/k
  check   "image: cached second use" "again"     "$basera" exec imga -- echo again

  echo "== gVisor tier: a startup command and a memory resume"
  cat >"$HOME/cmdg.yaml" <<YAML
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: cmdg}
spec: {class: img, command: [sh, -c, "echo booted >> boots; exec sleep 1000"]}
YAML
  "$basera" apply -f "$HOME/cmdg.yaml" >/dev/null
  for _ in $(seq 100); do "$basera" exec cmdg -- cat boots 2>/dev/null | grep -q booted && break; sleep 0.2; done
  check   "command: started on gVisor" "booted"  "$basera" exec cmdg -- cat boots
  sed 's/spec: {class: img,/spec: {class: img, state: Suspended,/' "$HOME/cmdg.yaml" | "$basera" apply -f - >/dev/null
  for _ in $(seq 100); do "$basera" get agents cmdg -o json | grep -q '"snapshot"' && break; sleep 0.2; done
  "$basera" apply -f "$HOME/cmdg.yaml" >/dev/null
  check   "command: one copy after a memory resume" "1" "$basera" exec cmdg -- grep -c booted boots
  check   "command: still running after the resume" "running" "$basera" ps cmdg
  "$basera" rm cmdg >/dev/null

  echo "== gVisor tier: image pull policy"
  cat >"$HOME/pull.yaml" <<YAML
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: pnever}
spec: {class: img, imagePullPolicy: Never}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: palways}
spec: {class: img, imagePullPolicy: Always}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: pmissing}
spec: {class: img, image: docker.io/library/busybox:1.36.1, imagePullPolicy: Never}
YAML
  "$basera" apply -f "$HOME/pull.yaml" >/dev/null
  check   "pull: Never uses the cache" "cached" "$basera" exec pnever -- echo cached
  # The tag still names the cached digest: one manifest request, no download.
  check   "pull: Always checks the tag" "checked" "$basera" exec palways -- echo checked
  check   "pull: Never without the image" "imagePullPolicy is Never" sh -c "'$basera' exec pmissing -- true 2>&1; '$basera' get agents pmissing -o json 2>&1; true"
  printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: pbad}\nspec: {class: img, imagePullPolicy: Sometimes}\n' >"$HOME/pullbad.yaml"
  check   "pull: unknown policy refused" "Sometimes" sh -c "'$basera' apply -f '$HOME/pullbad.yaml' 2>&1; true"
  for a in pnever palways pmissing; do "$basera" rm "$a" >/dev/null 2>&1 || true; done

  if [[ -n "${BASERA_GVISOR__DISPLAY:-}" ]]; then
    echo "== gVisor tier: a display on an image, as the agent's user"
    printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: desk}\nspec: {class: img, display: {width: 640, height: 480}, resources: {memory: 1Gi}}\n' \
      | "$basera" apply -f - >/dev/null
    for _ in $(seq 60); do "$basera" display desk 2>/dev/null | grep -q '^640x480 ready' && break; sleep 0.5; done
    check   "display: ready"           "640x480 ready" "$basera" display desk
    check   "display: driven"          '"x": 12'   "$basera" display desk act '[{"type":"move","x":12,"y":34}]'
    check   "display: tree read"       ""          "$basera" display desk find
    check   "display: text read"       "ms of CPU" "$basera" display desk text
    check   "display: marked"          ""          "$basera" display desk marks -o "$HOME/marked.png"
    link=$("$basera" display desk control human --message "e2e" | sed -n 's/^link: //p')
    path="/handoffs/${link#*/handoffs/}"
    check   "handoff: link"            "/handoffs/" echo "$link"
    check   "handoff: page, no token"  "page.js"   curl -fsSk "$api_url$path"
    refuses "handoff: wrong secret"    curl -fsSk "$api_url${path%?}x"
    check   "handoff: done"            '"end":"done"' curl -fsSk -X POST "$api_url$path/done"
    check   "handoff: waited"          "agent (done)" "$basera" display desk wait --timeout 5s
    "$basera" rm desk >/dev/null
  fi

  echo "== gVisor tier: root agents install packages"
  cat >"$HOME/root.yaml" <<'YAML'
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: rootie}
spec:
  class: img
  root: true
  policy:
    net:
      - {preset: ubuntu}
YAML
  "$basera" apply -f "$HOME/root.yaml" >/dev/null
  check   "root: uid 0"              "0"         "$basera" exec rootie -- id -u
  check   "root: its hostname resolves" "rootie" "$basera" exec rootie -- sh -c 'getent hosts $(hostname)'
  check   "root: chunk files absent" "absent"    "$basera" exec rootie -- sh -c 'test -e /etc/basera/e2e-token || echo absent'
  check   "root: workspace is root's" "0:0 755"  "$basera" exec rootie -- stat -c '%u:%g %a' /workspace
  check   "root: service users enter it" "entered" "$basera" exec rootie -- setpriv --reuid=65534 --regid=65534 --clear-groups sh -c 'cd /workspace && echo entered'
  # What df shows for these must not be the host disk the daemon's state lives on.
  small='for p in /run/basera /run/basera/egress.sock; do t=$(( $(stat -f -c %b "$p") * $(stat -f -c %S "$p") )); [ "$t" -lt 134217728 ] && echo "$p small" || echo "$p $t"; done'
  check   "root: the run directory is its own small filesystem" "/run/basera small" "$basera" exec rootie -- sh -c "$small"
  check   "root: the egress socket shows no host disk" "/run/basera/egress.sock small" "$basera" exec rootie -- sh -c "$small"
  refuses "root: service users can't list the run directory" "$basera" exec rootie -- setpriv --reuid=65534 --regid=65534 --clear-groups ls /run/basera
  "$basera" exec rootie -- sh -c 'mkdir -p r && echo a > r/f' >/dev/null
  "$basera" tool rootie fs_write '{"path":"r/f","content":"b\n"}' >/dev/null
  check   "root: fs_write keeps owners" "0:0 0:0 b" "$basera" exec rootie -- sh -c 'echo $(stat -c %u:%g r r/f) $(cat r/f)'
  # After a resume every root process may dial pid 1's control socket: only pid 1 is taken.
  "$basera" cp "$(dirname "$0")/control-race.pl" rootie:race.pl >/dev/null
  "$basera" exec rootie -- sh -c 'perl race.pl >/dev/null 2>&1 &'
  check   "root: pid 1 is not dumpable" "refused" "$basera" exec rootie -- sh -c 'true </proc/1/mem 2>/dev/null && exit 1; cat /proc/1/environ >/dev/null 2>&1 && exit 1; echo refused'
  sed 's/  root: true/  root: true\n  state: Suspended/' "$HOME/root.yaml" | "$basera" apply -f - >/dev/null
  for _ in $(seq 100); do "$basera" get agents rootie -o json | grep -q '"phase": "Suspended"' && break; sleep 0.2; done
  "$basera" apply -f "$HOME/root.yaml" >/dev/null
  sleep 3
  check   "root: pid 1 serves after a resume" "served-0" "$basera" exec rootie -- sh -c 'echo served-$(id -u)'
  check   "root: its hostname resolves after a resume" "rootie" "$basera" exec rootie -- sh -c 'getent hosts $(hostname)'
  check   "root: racers got nothing"  "nothing"   "$basera" exec rootie -- sh -c 'test -s /var/tmp/race.got || echo nothing'
  "$basera" exec rootie -- touch /var/tmp/race.stop
  # The package checks need the Ubuntu archive; an outage there is not a Basera failure.
  if curl -s -o /dev/null -m 15 http://archive.ubuntu.com/ubuntu/; then
    check   "root: apt-get install"    "jq-1."     "$basera" exec rootie --timeout 300 -- sh -c 'apt-get update -qq >/dev/null 2>&1; apt-get install -y -qq jq >/dev/null 2>&1; jq --version'
    "$basera" snapshot rootie with-jq >/dev/null
    "$basera" fork rootie rootie-fork --snapshot with-jq >/dev/null
    check   "root: fork has the package" "jq-1."   "$basera" exec rootie-fork -- jq --version
    sed 's/  root: true/  root: true\n  state: Suspended/' "$HOME/root.yaml" | "$basera" apply -f - >/dev/null
    for _ in $(seq 100); do "$basera" get agents rootie -o json | grep -q '"phase": "Suspended"' && break; sleep 0.2; done
    "$basera" apply -f "$HOME/root.yaml" >/dev/null
    check   "root: kept across suspend" "jq-1."    "$basera" exec rootie -- jq --version
  else
    echo "  SKIP  root: package checks (archive.ubuntu.com unreachable from this host)"
  fi

  echo "== gVisor tier: crashes, restart policies, clean restarts"
  # The over-limit allocation above killed only its process (ADR-099): lim never stopped.
  check   "a memory kill leaves the agent running" '"phase": "Running"' "$basera" get agents lim -o json
  refuses "and never marks it OOMKilled" sh -c "\"$basera\" get agents lim -o json | grep -q OOMKilled"
  check   "it answers without a restart" "back"   "$basera" exec lim -- echo back
  # Memory no process holds (files in /dev/shm and /tmp, which are memory here): killing
  # processes inside frees none, so the sandbox is killed from outside as before, and says so.
  printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: oomall}\nspec: {class: small}\n' >"$HOME/oomall.yaml"
  "$basera" apply -f "$HOME/oomall.yaml" >/dev/null
  # Both fill to their bounds (64 MiB each): with gVisor's own memory, over the limit, short of
  # memory.max.
  "$basera" exec oomall -- sh -c 'dd if=/dev/zero of=/dev/shm/a bs=1M count=64; dd if=/dev/zero of=/tmp/b bs=1M count=200; sleep 30' >/dev/null 2>&1 || true
  for _ in $(seq 100); do "$basera" get agents oomall -o json | grep -q OOMKilled && break; sleep 0.2; done
  check   "memory no process holds: killed from outside" "OOMKilled" "$basera" get agents oomall -o json
  check   "and restarted on the next call" "back" "$basera" exec oomall -- echo back
  "$basera" rm oomall >/dev/null
  cat >"$HOME/crash.yaml" <<'YAML'
apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: always}
spec: {runtimeClass: gvisor, restartPolicy: Always}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: phoenix}
spec: {class: always}
---
apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: keep}
spec: {runtimeClass: gvisor, idleTimeout: 10m}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: keeper}
spec: {class: keep}
YAML
  "$basera" apply -f "$HOME/crash.yaml" >/dev/null
  "$basera" exec phoenix -- true >/dev/null
  uid=$("$basera" get agents phoenix -o json | jq -r .metadata.uid)
  pkill -9 -f "runsc-sandbox.*basera-$uid" || true
  for _ in $(seq 100); do "$basera" events phoenix 2>/dev/null | grep -q sandbox_exited && break; sleep 0.1; done
  check   "a crash is journalled"    "sandbox_exited" "$basera" events phoenix
  for _ in $(seq 100); do "$basera" get agents phoenix -o json | grep -q '"Running"' && break; sleep 0.1; done
  check   "Always restarts it unasked" '"Running"' "$basera" get agents phoenix -o json
  check   "and it works"             "alive"     "$basera" exec phoenix -- echo alive
  "$basera" python keeper -c 'kept = 6 * 7' >/dev/null
  kill -TERM "$daemon"; wait "$daemon" 2>/dev/null || true
  BASERA_API__LISTEN=127.0.0.1:17878 "$basera" up --allow-without-cgroup >>"$HOME/up.log" 2>&1 &
  daemon=$!
  for _ in $(seq 100); do [[ -S "$BASERA_SOCKET" ]] && break; sleep 0.1; done
  check   "memory survives a clean restart" "42" "$basera" python keeper -c 'print(kept)'
fi

echo "== remote API with tokens ($api_url)"
remote=(--url "$api_url")
[[ -n "${BASERA_API__TLS_CERT:-}" ]] && remote+=(--ca "$BASERA_API__TLS_CERT")
owner=$("$basera" get agentclasses default -o json | python3 -c "import json,sys; print(json.load(sys.stdin)['metadata']['tenant'])")
refuses "no token, no access"    "$basera" "${remote[@]}" get agents
token=$("$basera" token create e2e --tenant "$owner" 2>/dev/null)
check   "token works remotely"   "remote-ok"   env BASERA_TOKEN="$token" "$basera" "${remote[@]}" exec demo -- echo remote-ok
mcp_remote=$(printf '%s\n' \
  '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}' \
  '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"exec","arguments":{"program":"echo","args":["via remote mcp"]}}}' \
  | BASERA_TOKEN="$token" "$basera" "${remote[@]}" mcp --agent demo)
check   "remote MCP"             "via remote mcp" echo "$mcp_remote"
# A tenant's token reads env names but never values; writing back what it read keeps them.
if got=$(BASERA_TOKEN="$token" "$basera" "${remote[@]}" get agents envy -o json 2>&1) \
   && [[ "$got" == *GREETING* && "$got" != *changed-env* ]]; then
  echo "  ok    tokens read no env values"; pass=$((pass + 1))
else
  echo "  FAIL  tokens read no env values"; echo "        got: ${got//$'\n'/ | }"; fail=$((fail + 1))
fi
BASERA_TOKEN="$token" "$basera" "${remote[@]}" suspend envy --no-wait >/dev/null 2>&1 || true
check   "a rewrite keeps the values" "changed-env" "$basera" get agents envy -o json
"$basera" token revoke "$("$basera" token list | awk '$2 == "e2e" {print $1}')" >/dev/null
refuses "revoked token refused"  env BASERA_TOKEN="$token" "$basera" "${remote[@]}" get agents
stranger=$("$basera" token create e2e-other --tenant e2e-other 2>/dev/null)
cacert=(); [[ -n "${BASERA_API__TLS_CERT:-}" ]] && cacert=(--cacert "$BASERA_API__TLS_CERT")
for path in "attach?pty=false&command=cat" "ports/8000/connect"; do
  check "another tenant can't reach demo: $path" "not_found" curl -sS "${cacert[@]}" \
    -H "Authorization: Bearer $stranger" "${upgrade[@]}" "$api_url/apis/basera.dev/v1alpha1/agents/demo/$path"
done

echo "== observability"
# Counters live in the daemon, which the gVisor section may have restarted: make some first.
"$basera" exec demo -- true >/dev/null 2>&1 || true
"$basera" tool demo fs_read '{"path":"/etc/passwd"}' >/dev/null 2>&1 || true
check "metrics: tool calls"     'basera_tool_calls_total{tool="exec",outcome="ok"}' "$basera" metrics tool_calls
check "metrics: denials"        "basera_policy_denials_total" "$basera" metrics policy_denials
check "metrics: agents by phase" 'basera_agents{phase="Running"}' "$basera" metrics basera_agents

echo "== accelerators"
# No host here has GPUs: an agent asking for one is refused at create, with the reason.
printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: gpu}\nspec: {class: default, resources: {accelerators: {"nvidia.com/gpu": 1}}}\n' >"$HOME/gpu.yaml"
check   "asking for a GPU: 409"  "accelerators_unavailable" bash -c "$basera apply -f $HOME/gpu.yaml 2>&1; true"
refuses "and nothing created"    "$basera" get agents gpu
check   "doctor --accelerators"  "nvidia.com/gpu" "$basera" doctor --accelerators

echo "== journal"
check "events"          "tool_result"       "$basera" events demo
check "policy denial"   "policy_denied"     bash -c "$basera tool demo fs_read '{\"path\":\"/etc/passwd\"}' >/dev/null 2>&1; $basera events demo"

# shellcheck source=e2e-security.sh
source "$(dirname "$0")/e2e-security.sh"
# shellcheck source=e2e-files.sh
source "$(dirname "$0")/e2e-files.sh"
# shellcheck source=e2e-net.sh
source "$(dirname "$0")/e2e-net.sh"
# shellcheck source=e2e-images.sh
source "$(dirname "$0")/e2e-images.sh"
# shellcheck source=e2e-leaks.sh
source "$(dirname "$0")/e2e-leaks.sh"

echo
echo "e2e: $pass passed, $fail failed"
[[ $fail -eq 0 ]]

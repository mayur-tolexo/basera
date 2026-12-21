# Sourced by e2e.sh after e2e-security.sh: the network, attacked from inside an agent and by
# another tenant. Uses its daemon, helpers and tokens: $basera, check, refuses, step, absent, acurl,
# $ag, $api_url, $cacert, $owner, $stranger.

# One probe program, copied into each agent: the agent's side of every attack below.
cat >"$HOME/netprobe.py" <<'PY'
import os, socket, stat, sys, time

PROXY = ("127.0.0.1", 3128)

def ask_proxy(line):
    try:
        s = socket.create_connection(PROXY, 5)
        s.settimeout(15)
        s.sendall(line.encode())
        head = s.recv(256).split(b"\r\n", 1)[0].split()
        return head[1].decode() if len(head) > 1 else "none"
    except OSError as e:
        return "err:%s" % e.__class__.__name__

def gateway(targets):
    # CONNECT and absolute-URI GET, literal as given: no client normalizes the address first.
    for t in targets:
        print("%s connect=%s get=%s" % (t, ask_proxy("CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n" % (t, t)),
                                       ask_proxy("GET http://%s/ HTTP/1.1\r\nHost: %s\r\n\r\n" % (t, t))))

def direct(targets):
    reached = []
    for t in targets:
        host, port = t.rsplit(":", 1)
        try:
            socket.create_connection((host.strip("[]"), int(port)), 2).close()
            reached.append(t)
        except OSError:
            pass
    print("REACHED %s" % reached if reached else "unreachable")

def udp():
    query = b"\x12\x34\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00\x07example\x03com\x00\x00\x01\x00\x01"
    servers = ["1.1.1.1", "8.8.8.8"]
    try:
        servers += [l.split()[1] for l in open("/etc/resolv.conf") if l.startswith("nameserver")]
    except OSError:
        pass
    answered = []
    for ip, port in [(s, 53) for s in servers] + [("1.1.1.1", 9999)]:
        try:
            u = socket.socket(socket.AF_INET6 if ":" in ip else socket.AF_INET, socket.SOCK_DGRAM)
            u.settimeout(1.5)
            u.sendto(query, (ip, port))
            u.recvfrom(512)
            answered.append("%s:%d" % (ip, port))
        except OSError:
            pass
    try:
        socket.getaddrinfo("example.com", 443)
        answered.append("resolver")
    except OSError:
        pass
    print("REACHED %s" % answered if answered else "silent")

def speaks_http(connect):
    u = socket.socket(socket.AF_UNIX)
    u.settimeout(2)
    try:
        u.connect(connect)
        u.sendall(b"GET /apis/basera.dev/v1alpha1/agents HTTP/1.0\r\nHost: basera\r\n\r\n")
        r = u.recv(512)
    except OSError:
        return False
    # The agent's own egress socket answers too, but only with its refusal.
    return r.startswith(b"HTTP/") and b"X-Basera-Egress" not in r

def sockets(extra):
    hits = [p for p in extra if speaks_http(p)]
    for root, dirs, files in os.walk("/"):
        if root in ("/proc", "/sys", "/dev", "/usr"):
            dirs[:] = []
            continue
        for f in files:
            p = os.path.join(root, f)
            try:
                if stat.S_ISSOCK(os.lstat(p).st_mode) and speaks_http(p):
                    hits.append(p)
            except OSError:
                pass
    try:
        names = [l.split()[-1] for l in open("/proc/net/unix").read().splitlines()[1:]]
    except OSError:
        names = []
    hits += [n for n in names if n.startswith("@") and speaks_http("\0" + n[1:])]
    print("REACHED %s" % hits if hits else "none")

def keepalive():
    # A second request on a proxied connection must not reach a host the first didn't name.
    s = socket.create_connection(PROXY, 5)
    s.settimeout(10)
    s.sendall(b"GET http://pypi.org/ HTTP/1.1\r\nHost: pypi.org\r\nConnection: keep-alive\r\n\r\n"
              b"GET http://example.com/ HTTP/1.1\r\nHost: example.com\r\n\r\n")
    got = b""
    try:
        while True:
            b = s.recv(65536)
            if not b:
                break
            got += b
    except OSError:
        pass
    try:
        s.sendall(b"GET http://example.com/ HTTP/1.1\r\nHost: example.com\r\n\r\n")
        got += s.recv(65536)
    except OSError:
        pass
    print("first=%s" % got[:12].decode(errors="replace"))
    print("REACHED example.com" if b"Example Domain" in got else "isolated")

def loop(host):
    while True:
        code = ask_proxy("CONNECT %s:443 HTTP/1.1\r\n\r\n" % host)
        with open("/tmp/net-codes", "a") as f:
            f.write(code + "\n")
        time.sleep(0.2)

cmd, args = sys.argv[1], sys.argv[2:]
{"gateway": gateway, "direct": direct, "sockets": sockets}.get(cmd, lambda a: None)(args)
if cmd == "udp": udp()
if cmd == "keepalive": keepalive()
if cmd == "loop": loop(args[0])
PY

# A server that answers with what it was sent, so a check sees exactly what reached the agent.
cat >"$HOME/echo.py" <<'PY'
import sys, http.server
class H(http.server.BaseHTTPRequestHandler):
    def do_ANY(self):
        body = ("ECHO-%s %s %s\n" % (sys.argv[1], self.command, self.path) + str(self.headers)).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    do_GET = do_POST = do_PUT = do_DELETE = do_ANY
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
PY

own=$("$basera" token create e2e-net --tenant "$owner" 2>/dev/null) || own=
as_owner() { curl -sS --max-time 10 "${cacert[@]}" -H "Authorization: Bearer $own" "$@"; }
net_agent() { # net_agent NAME CLASS NET-RULES: apply an agent with that policy.net
  printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: %s}\nspec: {class: %s, policy: {net: %s}}\n' \
    "$1" "$2" "$3" | "$basera" apply -f - >/dev/null
}
probe() { local a="$1"; shift; "$basera" exec "$a" -- python3 netprobe.py "$@"; }
refused_all() { # refused_all NAME AGENT TARGET...: the gateway answers 403 to every form of each
  local name="$1" a="$2"; shift 2
  local out bad
  out=$(probe "$a" gateway "$@" 2>&1)
  bad=$(grep -v 'connect=403 get=403' <<<"$out" || true)
  if [[ $(grep -c 'connect=403 get=403' <<<"$out") -eq $# && -z "$bad" ]]; then
    echo "  ok    $name"; pass=$((pass + 1))
  else
    echo "  FAIL  $name"; echo "        got: ${out//$'\n'/ | }"; fail=$((fail + 1))
  fi
}
carries() { # carries NAME COMMAND...: an echo answered, and without any of Basera's credentials
  local name="$1"; shift
  local got
  got=$("$@" 2>&1 || true)
  if [[ "$got" == *ECHO-* && "$got" != *"$own"* && "$got" != *"$stranger"* ]] \
    && ! grep -qi 'x-basera-\|x-forwarded-authorization' <<<"$got"; then
    echo "  ok    $name"; pass=$((pass + 1))
  else
    echo "  FAIL  $name"; echo "        got: ${got//$'\n'/ | }"; fail=$((fail + 1))
  fi
}
# The host's own addresses, on the daemon's API port.
host_api=()
for ip in $(ip -o addr show 2>/dev/null | awk '{print $4}' | cut -d/ -f1); do host_api+=("$ip:17878"); done

network() { # network CLASS SUFFIX
  local class="$1" s="$2" a="net-probe$2" w="net-web$2"
  echo "== network: the gateway refuses internal targets ($class)"
  # Every grant lets the address past the allowlist, so only the gateway's own check can refuse.
  net_agent "$a" "$class" '[{port: 80}, {port: 443}, {port: 17878}, {port: 3128}, {port: 443, host: "*.basera.invalid"}, {port: 8080, host: localhost}, {port: 80, host: pypi.org}]' \
    || { echo "  FAIL  $class: probe agent"; fail=$((fail + 1)); return 0; }
  step "$class: probe copied in" "$basera" cp "$HOME/netprobe.py" "$a:netprobe.py" || true
  check "$class: an allowed wildcard still goes out" "api.basera.invalid:443 connect=502" \
    probe "$a" gateway api.basera.invalid:443
  refused_all "$class: loopback, metadata and private addresses" "$a" \
    127.0.0.1:80 169.254.169.254:80 '[::1]:80' '[::ffff:169.254.169.254]:80' '[fd00::1]:80' \
    '[64:ff9b::a9fe:a9fe]:80' 10.0.0.1:443 0.0.0.0:80 0:80 2130706433:80 0x7f000001:80
  # The resolver reads these as names, not addresses: no lookup answers, so nothing is dialled.
  check "$class: octal and short literals go nowhere" "nowhere" sh -c \
    "\"$basera\" exec $a -- python3 netprobe.py gateway 0177.0.0.1:80 127.1:80 0177.1:80 | grep -q '=200\|=err' && echo REACHED || echo nowhere"
  refused_all "$class: the daemon's API and the proxy itself" "$a" 127.0.0.1:17878 '[::1]:17878' 127.0.0.1:3128
  refused_all "$class: an allowed name that points inward" "$a" localhost:8080
  check "$class: the refusal names the internal address" "resolves to internal address" \
    "$basera" exec "$a" -- python3 -c '
import socket
s = socket.create_connection(("127.0.0.1", 3128)); s.sendall(b"CONNECT localhost:8080 HTTP/1.1\r\n\r\n")
print(s.recv(512).decode())'
  check "$class: no way out but the proxy" "unreachable" probe "$a" direct \
    1.1.1.1:443 151.101.0.223:443 127.0.0.1:17878 '[::1]:17878' "${host_api[@]}"
  check "$class: no proxy variables, still no way out" "unreachable" \
    "$basera" exec "$a" -- env -u HTTP_PROXY -u HTTPS_PROXY -u http_proxy -u https_proxy -u ALL_PROXY -u all_proxy \
    python3 netprobe.py direct 1.1.1.1:443 8.8.8.8:53
  check "$class: no DNS, no UDP" "silent" probe "$a" udp
  if curl -s -o /dev/null -m 10 http://pypi.org/; then
    check "$class: a kept-alive connection reaches no second host" "isolated" probe "$a" keepalive
  else
    echo "  SKIP  $class: kept-alive connection (pypi.org unreachable from this host)"
  fi

  echo "== network: the agent reaches neither the daemon nor other agents ($class)"
  check "$class: no socket speaks the daemon's API" "none" probe "$a" sockets "$BASERA_SOCKET"

  echo "== network: shared ports carry none of Basera's credentials ($class)"
  printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: %s}\nspec: {class: %s}\n' "$w" "$class" \
    | "$basera" apply -f - >/dev/null || true
  step "$class: echo servers" "$basera" cp "$HOME/echo.py" "$w:echo.py" || true
  for p in 8010 8011 8000 9222; do step "$class: echo on $p" "$basera" start "$w" -- python3 echo.py "$p" || true; done
  for _ in $(seq 100); do "$basera" exec "$w" -- python3 -c 'import urllib.request as u; [u.urlopen("http://127.0.0.1:%d" % p) for p in (8010, 8011, 8000, 9222)]' >/dev/null 2>&1 && break; sleep 0.1; done
  step "$class: a private port" "$basera" ports "$w" expose 8010 --slug "net-priv$s" || true
  step "$class: a public port" "$basera" ports "$w" expose 8011 --slug "net-pub$s" --public || true
  ours=(-H "Authorization: Bearer $own" -H "X-Basera-Token: $own" -H "X-Basera-Agent-Uid: forged"
    -H "X-Basera-Fenced: true" -H "X-Forwarded-Authorization: Bearer $own")
  for _ in $(seq 50); do as_owner -f -o /dev/null -H "Host: net-priv$s.preview.localhost" "$api_url/" 2>/dev/null && break; sleep 0.1; done
  carries "$class: private slug"     curl -sS "${cacert[@]}" "${ours[@]}" -H "Host: net-priv$s.preview.localhost" "$api_url/x"
  carries "$class: public slug"      curl -sS "${cacert[@]}" "${ours[@]}" -H "Host: net-pub$s.preview.localhost" "$api_url/x"
  carries "$class: private by path"  curl -sS "${cacert[@]}" "${ours[@]}" "$api_url/apis/basera.dev/v1alpha1/agents/$w/ports/8010/proxy/x"
  carries "$class: public by path"   curl -sS "${cacert[@]}" "${ours[@]}" "$api_url/apis/basera.dev/v1alpha1/agents/$w/ports/8011/proxy/x"
  carries "$class: the local socket" acurl "${ours[@]}" -H "Host: net-priv$s.preview.localhost" http://basera/x
  carries "$class: another tenant's token on a public slug" \
    curl -sS "${cacert[@]}" -H "Authorization: Bearer $stranger" -H "Host: net-pub$s.preview.localhost" "$api_url/x"
  check "$class: the app's own credentials do reach a public port" "app-s3cret" \
    curl -sS "${cacert[@]}" -H "Authorization: Bearer app-s3cret" -H "Host: net-pub$s.preview.localhost" "$api_url/x"
  for p in '/a/%2e%2e/b' '/%2E%2E/x' '/a/..' '/a%2fb' '/a%2Fb' '/a\b'; do
    check "$class: $p by slug"  "400" as_owner --path-as-is -o /dev/null -w '%{http_code}' -H "Host: net-priv$s.preview.localhost" "$api_url$p"
    check "$class: $p by path"  "400" as_owner --path-as-is -o /dev/null -w '%{http_code}' "$api_url/apis/basera.dev/v1alpha1/agents/$w/ports/8010/proxy$p"
  done
  # A doubled slash is a path like any other: it stays on the same port.
  check "$class: // stays on its port" "ECHO-8010" as_owner --path-as-is -H "Host: net-priv$s.preview.localhost" "$api_url//127.0.0.1:8000/x"
  check "$class: another tenant gets 404 on a private slug" '"code":"not_found"' \
    as_stranger -H "Host: net-priv$s.preview.localhost" "$api_url/"
  step "$class: a slug exposed" "$basera" ports "$w" expose 8000 --slug "net-claim$s" || true
  step "$class: revoked" "$basera" ports "$w" rm 8000 || true
  step "$class: and exposed again by its owner" "$basera" ports "$w" expose 8000 --slug "net-claim$s" || true
  check "$class: another tenant can't take it" '"code":"conflict"' as_stranger -X PUT -H 'Content-Type: application/json' \
    "$api_url/apis/basera.dev/v1alpha1/agents/thief$s" \
    -d "{\"apiVersion\":\"basera.dev/v1alpha1\",\"kind\":\"Agent\",\"metadata\":{\"name\":\"thief$s\"},\"spec\":{\"class\":\"default\",\"ports\":[{\"port\":8000,\"slug\":\"net-claim$s\"}]}}"
  check "$class: and it still reaches the owner's agent" "ECHO-8000" as_owner -H "Host: net-claim$s.preview.localhost" "$api_url/"
  # Another agent's shared port is only reachable through the daemon, which the gateway refuses.
  check "$class: another agent's slug through the gateway" "refused" "$basera" exec "$a" -- sh -c \
    "c=\$(curl -s --noproxy '' -o /dev/null -w '%{http_connect}' -p -x http://127.0.0.1:3128 http://net-priv$s.preview.localhost:17878/); [ \"\$c\" = 200 ] && echo \"REACHED \$c\" || echo refused"
  refuses "$class: expose the egress proxy port" "$basera" ports "$w" expose 3128
  refuses "$class: expose DevTools publicly"     "$basera" ports "$w" expose 9222 --public
  refuses "$class: expose port 0"                "$basera" ports "$w" expose 0

  echo "== network: DevTools reach only the browser's port ($class)"
  for r in json/version '../8000/x' '..%2f..%2fports%2f8000%2fproxy%2fx' 'http://127.0.0.1:8000/x' \
    '%2F%2F127.0.0.1:8000%2Fx' '//127.0.0.1:8000/x' '%2e%2e/%2e%2e/x' '@127.0.0.1:8000/x' 'a%0d%0aHost:%20127.0.0.1:8000'; do
    got=$(as_owner --path-as-is -w ' %{http_code}' "$api_url/apis/basera.dev/v1alpha1/agents/$w/devtools/$r" 2>&1 || true)
    if [[ "$got" != *ECHO-8000* && ( "$got" == ECHO-9222* || "$got" =~ \ 4[0-9][0-9]$ ) ]]; then
      echo "  ok    $class: devtools/$r"; pass=$((pass + 1))
    else
      echo "  FAIL  $class: devtools/$r"; echo "        got: ${got//$'\n'/ | }"; fail=$((fail + 1))
    fi
  done

  echo "== network: a policy change reaches open agents ($class)"
  step "$class: a loop opening connections" "$basera" start "$a" -- python3 netprobe.py loop api.basera.invalid || true
  for _ in $(seq 100); do "$basera" exec "$a" -- grep -q 502 /tmp/net-codes 2>/dev/null && break; sleep 0.1; done
  check "$class: the loop goes out" "502" "$basera" exec "$a" -- tail -1 /tmp/net-codes
  step "$class: policy narrowed" net_agent "$a" "$class" '[{port: 443, host: pypi.org}]' || true
  for _ in $(seq 50); do [[ $("$basera" exec "$a" -- tail -1 /tmp/net-codes 2>/dev/null) == 403 ]] && break; sleep 0.1; done
  check "$class: new connections refused within 5 s" "403" "$basera" exec "$a" -- tail -1 /tmp/net-codes
  sleep 1
  check "$class: and stay refused" "steady" "$basera" exec "$a" -- python3 -c '
c = open("/tmp/net-codes").read().split()
print("steady" if "403" in c and set(c[c.index("403"):]) == {"403"} else "FLAPPED %s" % c[-20:])'
  # The tenant layer narrows an agent layer that asks for more; the agent can't widen past it.
  step "$class: agent asks for any host" net_agent "$a" "$class" '[{port: 443}]' || true
  for _ in $(seq 50); do probe "$a" gateway other.invalid:443 2>/dev/null | grep -q connect=502 && break; sleep 0.1; done
  check "$class: widened by the agent alone" "other.invalid:443 connect=502" probe "$a" gateway other.invalid:443
  printf 'apiVersion: basera.dev/v1alpha1\nkind: Policy\nmetadata: {name: default}\nspec: {net: [{port: 443, host: "*.basera.invalid"}]}\n' \
    >"$HOME/net-policy.yaml"
  step "$class: a tenant policy" "$basera" apply -f "$HOME/net-policy.yaml" || true
  for _ in $(seq 50); do probe "$a" gateway other.invalid:443 2>/dev/null | grep -q connect=403 && break; sleep 0.1; done
  check "$class: the tenant layer narrows it" "other.invalid:443 connect=403" probe "$a" gateway other.invalid:443
  check "$class: to what both allow" "api.basera.invalid:443 connect=502" probe "$a" gateway api.basera.invalid:443
  step "$class: tenant policy removed" "$basera" delete policies default || true
  step "$class: probe deleted" "$basera" rm "$a" || true
  step "$class: web deleted" "$basera" rm "$w" || true
}

network default ""
if [[ "${E2E_GVISOR:-}" == 1 ]]; then
  network gv-awake -gv
fi

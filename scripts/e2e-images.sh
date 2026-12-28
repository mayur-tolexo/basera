# Sourced by e2e.sh after e2e-security.sh: what an image author, an agent with root or someone
# with write access to the snapshot store can do to the host, the daemon or another tenant.
# Uses $basera, check, refuses, step, absent, as_stranger, acurl, $api_url, $cacert, $remote,
# $owner, $stranger and $daemon, which it replaces when it restarts the daemon.

uid_of() { "$basera" get agents "$1" -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)["metadata"]["uid"])'; }
snap_file() { echo "$BASERA_SNAPSHOTS__DIR/named/$owner/$(uid_of "$1")/$2.tar"; }
tag="$RANDOM$RANDOM"
refused_for() { # refused_for NAME REASON COMMAND...: the command fails, saying REASON
  local name="$1" want="$2"; shift 2
  local got
  if got=$("$@" 2>&1); then echo "  FAIL  $name (was allowed)"; fail=$((fail + 1));
  elif [[ "$got" == *"$want"* ]]; then echo "  ok    $name"; pass=$((pass + 1));
  else echo "  FAIL  $name"; echo "        wanted: $want"; echo "        got:    ${got//$'\n'/ | }"; fail=$((fail + 1)); fi
}

# craft KIND OUT: a snapshot tar a store writer could plant.
craft() {
  python3 - "$1" "$2" "$tag" "$HOME/snap-victim" <<'PY'
import io, sys, tarfile
kind, out, tag, victim = sys.argv[1:]
t = tarfile.open(out, "w", format=tarfile.GNU_FORMAT)
def add(name, kind=tarfile.REGTYPE, data=b"", link=""):
    i = tarfile.TarInfo(name); i.type = kind; i.linkname = link; i.mode = 0o644
    if kind == tarfile.CHRTYPE: i.devmajor, i.devminor = 1, 1
    i.size = len(data) if kind == tarfile.REGTYPE else 0
    t.addfile(i, io.BytesIO(data) if kind == tarfile.REGTYPE else None)
if kind not in ("wslink", "through"): add("workspace", tarfile.DIRTYPE)
if kind == "dotdot": add("workspace/" + "../" * 12 + "tmp/basera-snap-dotdot-" + tag, data=b"escaped")
if kind == "abs": add("/tmp/basera-snap-abs-" + tag, data=b"escaped")
if kind in ("wslink", "through"): add("workspace", tarfile.SYMTYPE, link=victim)
if kind == "through": add("workspace/planted", data=b"escaped")
if kind == "device": add("workspace/mem", tarfile.CHRTYPE)
t.close()
PY
}

echo "== adversarial: crafted snapshots in the store"
mkdir -p "$HOME/snap-victim" && echo victim >"$HOME/snap-victim/v"
vault_key="vault-$RANDOM$RANDOM$RANDOM"
printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: vault}\nspec: {class: default, env: [{name: VAULT_KEY, value: %s}]}\n' \
  "$vault_key" | step "an agent with a secret" "$basera" apply -f - || true
step "its file" "$basera" exec vault -- sh -c 'echo original > keep.txt' || true
for kind in dotdot abs wslink through device; do
  step "a snapshot to replace ($kind)" "$basera" snapshot vault "$kind" || continue
  step "replaced with a crafted tar ($kind)" craft "$kind" "$(snap_file vault "$kind")" || continue
  refused_for "rollback refuses a crafted tar ($kind)" "bad_snapshot" "$basera" rollback vault "$kind"
done
refused_for "a fork from one is refused" "bad_snapshot" "$basera" fork vault vault-thief --snapshot wslink
refuses "and nothing forked"        "$basera" get agents vault-thief
check   "the workspace is untouched" "original" "$basera" exec vault -- cat keep.txt
check   "nothing written outside"   "clean" sh -c "ls /tmp/basera-snap-*-$tag 2>/dev/null || echo clean"
check   "nor through the link"      "[v]" sh -c "echo [\$(ls '$HOME/snap-victim')]"
check   "its file kept"             "victim" cat "$HOME/snap-victim/v"
check   "the daemon is fine"        "alive" "$basera" exec demo -- echo alive
step "a snapshot as taken" "$basera" snapshot vault kept || true
step "suspended" "$basera" suspend vault || true
check   "the store holds its snapshots" "kept.tar" sh -c "ls '$(dirname "$(snap_file vault kept)")'"
absent  "no env value in the store" "$vault_key" grep -raF "$vault_key" "$BASERA_SNAPSHOTS__DIR"

# One restart gives the daemon a snapshot key and, on gVisor, a registry on this host to pull from.
openssl rand -base64 32 >"$HOME/snap.key" 2>/dev/null || head -c 32 /dev/urandom | base64 >"$HOME/snap.key"
chmod 600 "$HOME/snap.key"
reg=localhost:17443
regpass="regpw-$RANDOM$RANDOM$RANDOM"
images=
if [[ "${E2E_GVISOR:-}" == 1 ]] && command -v openssl >/dev/null 2>&1 && [[ -f /etc/ssl/certs/ca-certificates.crt ]]; then
  images=1
  mkdir -p "$HOME/reg"
  ( cd "$HOME/reg" \
    && openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=e2e-ca -addext basicConstraints=critical,CA:TRUE \
         -keyout ca.key -out ca.crt \
    && openssl req -newkey rsa:2048 -nodes -subj /CN=localhost -keyout tls.key -out tls.csr \
    && printf 'subjectAltName=DNS:localhost\nbasicConstraints=critical,CA:FALSE\n' >ext \
    && openssl x509 -req -in tls.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 1 -extfile ext -out tls.crt \
    && cat /etc/ssl/certs/ca-certificates.crt ca.crt >bundle.crt ) >/dev/null 2>&1 || images=
fi
restart_env=(BASERA_SNAPSHOTS__SECRET_KEY_FILE="$HOME/snap.key")
if [[ -n "$images" ]]; then
  e2e_registry="${E2E_IMAGE:-docker.io/library/ubuntu:24.04}"; e2e_registry="${e2e_registry%%/*}"
  restart_env+=(SSL_CERT_FILE="$HOME/reg/bundle.crt"
    BASERA_IMAGES__REGISTRIES="[\"docker.io\",\"ghcr.io\",\"quay.io\",\"$e2e_registry\",\"$reg\"]")
fi
kill -TERM "$daemon" 2>/dev/null || true; wait "$daemon" 2>/dev/null || true
env "${restart_env[@]}" BASERA_API__LISTEN=127.0.0.1:17878 "$basera" up --allow-without-cgroup >>"$HOME/up.log" 2>&1 &
daemon=$!
for _ in $(seq 300); do "$basera" get agents >/dev/null 2>&1 && break; sleep 0.1; done
check "the daemon is back with a snapshot key" "demo" "$basera" get agents

echo "== adversarial: encrypted snapshots in the store"
sealed2="sealed-$RANDOM$RANDOM$RANDOM"
printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: sealy}\nspec: {class: default, env: [{name: TOKEN, value: %s}]}\n---\napiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: sealy2}\nspec: {class: default}\n' \
  "$sealed2" | step "two agents, one with a secret" "$basera" apply -f - || true
step "the secret in a file too" "$basera" exec sealy -- sh -c 'echo "$TOKEN" > copy.txt' || true
step "snapshot s1" "$basera" snapshot sealy s1 || true
step "snapshot s2" "$basera" snapshot sealy s2 || true
step "snapshot t1" "$basera" snapshot sealy2 t1 || true
step "suspended" "$basera" suspend sealy || true
check   "snapshots are sealed"      "BSN1"      head -c 4 "$(snap_file sealy s1)"
absent  "the secret is nowhere in the store" "$sealed2" grep -raF "$sealed2" "$BASERA_SNAPSHOTS__DIR"
step "a byte flipped" python3 -c '
import os, sys
with open(sys.argv[1], "r+b") as f:
    n = os.fstat(f.fileno()).st_size; f.seek(n // 2); b = f.read(1); f.seek(n // 2); f.write(bytes([b[0] ^ 1]))
' "$(snap_file sealy s1)" || true
refused_for "rollback refuses a changed snapshot" "bad_snapshot" "$basera" rollback sealy s1
refused_for "and a fork from it"        "bad_snapshot" "$basera" fork sealy sealy-thief --snapshot s1
step "resumed" "$basera" resume sealy || true
check   "the workspace is untouched" "same"     "$basera" exec sealy -- sh -c 'test "$(cat copy.txt)" = "$TOKEN" && echo same'
step "another agent's snapshot copied in" cp "$(snap_file sealy s2)" "$(snap_file sealy2 t1)" || true
refused_for "rollback refuses another agent's snapshot" "bad_snapshot" "$basera" rollback sealy2 t1
check   "its secret didn't come along" "absent" "$basera" exec sealy2 -- sh -c 'test -e copy.txt && echo present || echo absent'
step "deleted" "$basera" rm vault sealy sealy2 || true

if [[ -z "$images" ]]; then
  echo "  skip  images, registry credentials and root agents (gVisor tier, as root, with openssl)"
  return 0
fi

echo "== adversarial: a malicious image"
# The registry serves OCI blobs from $HOME/reg/store; repositories under private/ need a login.
cat >"$HOME/reg/serve.py" <<'PY'
import base64, http.server, json, os, ssl, sys
root, port, user, pw = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
login = "Basic " + base64.b64encode(f"{user}:{pw}".encode()).decode()
class H(http.server.BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def answer(self, code, body=b"", ctype="application/json", digest=None, head=False):
        self.send_response(code)
        if code == 401: self.send_header("WWW-Authenticate", 'Basic realm="e2e"')
        self.send_header("Content-Type", ctype); self.send_header("Content-Length", str(len(body)))
        if digest: self.send_header("Docker-Content-Digest", digest)
        self.end_headers()
        if not head: self.wfile.write(body)
    def do_GET(self, head=False):
        authed = self.headers.get("Authorization") == login
        p = self.path.split("?")[0].strip("/").split("/")
        if p == ["v2"]: return self.answer(200 if authed else 401, b"{}", head=head)
        repo, kind, ref = "/".join(p[1:-2]), p[-2], p[-1]
        if repo.startswith("private/") and not authed: return self.answer(401, head=head)
        if kind == "manifests":
            f = os.path.join(root, "manifests", repo.replace("/", "_"), ref)
            if not os.path.exists(f): return self.answer(404, head=head)
            body = open(f, "rb").read(); d = open(f + ".digest").read()
            return self.answer(200, body, "application/vnd.oci.image.manifest.v1+json", d, head)
        f = os.path.join(root, "blobs", ref)
        if kind != "blobs" or "/" in ref or not os.path.exists(f): return self.answer(404, head=head)
        return self.answer(200, open(f, "rb").read(), "application/octet-stream", ref, head)
    def do_HEAD(self): self.do_GET(head=True)
s = http.server.ThreadingHTTPServer(("127.0.0.1", port), H)
c = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); c.load_cert_chain(sys.argv[5], sys.argv[6])
s.socket = c.wrap_socket(s.socket, server_side=True)
s.serve_forever()
PY
# The images: a base layer from the cached image the agents above ran (so the daemon's own
# basera-exec runs in it), and layers that try every way out of the image root.
cat >"$HOME/reg/build.py" <<'PY'
import gzip, hashlib, io, json, os, platform, sys, tarfile
store, images, image_id, tag, host = sys.argv[1:6]
os.makedirs(store + "/blobs", exist_ok=True)
def blob(data):
    d = "sha256:" + hashlib.sha256(data).hexdigest()
    open(f"{store}/blobs/{d}", "wb").write(data)
    return d
def image(repo, layers):
    descs, diffs = [], []
    for raw, gz in layers:
        data = gzip.compress(raw, 1) if gz else raw
        descs.append({"mediaType": "application/vnd.oci.image.layer.v1.tar" + ("+gzip" if gz else ""),
                      "digest": blob(data), "size": len(data)})
        diffs.append("sha256:" + hashlib.sha256(raw).hexdigest())
    arch = {"x86_64": "amd64", "aarch64": "arm64"}.get(platform.machine(), platform.machine())
    cfg = json.dumps({"architecture": arch, "os": "linux", "config": {"Env": ["PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"]},
                      "rootfs": {"type": "layers", "diff_ids": diffs}}).encode()
    m = json.dumps({"schemaVersion": 2, "mediaType": "application/vnd.oci.image.manifest.v1+json",
                    "config": {"mediaType": "application/vnd.oci.image.config.v1+json", "digest": blob(cfg), "size": len(cfg)},
                    "layers": descs}).encode()
    d = os.path.join(store, "manifests", repo.replace("/", "_"))
    os.makedirs(d, exist_ok=True)
    open(d + "/1", "wb").write(m)
    open(d + "/1.digest", "w").write("sha256:" + hashlib.sha256(m).hexdigest())
def layer(entries):
    b = io.BytesIO()
    with tarfile.open(fileobj=b, mode="w", format=tarfile.GNU_FORMAT) as t:
        for name, kind, data, link, mode in entries:
            i = tarfile.TarInfo(name); i.type = kind; i.linkname = link; i.mode = mode
            if kind == tarfile.CHRTYPE: i.devmajor, i.devminor = 1, 1
            i.size = len(data) if kind == tarfile.REGTYPE else 0
            t.addfile(i, io.BytesIO(data) if kind == tarfile.REGTYPE else None)
    return b.getvalue()
R, D, L, H, C = tarfile.REGTYPE, tarfile.DIRTYPE, tarfile.SYMTYPE, tarfile.LNKTYPE, tarfile.CHRTYPE
def os_release(d):
    try: return open(os.path.join(images, d, "rootfs/etc/os-release"), errors="replace").read()
    except OSError: return ""
rootfs = next(os.path.join(images, d, "rootfs") for d in os.listdir(images) if f"ID={image_id}\n" in os_release(d))
b = io.BytesIO()
with tarfile.open(fileobj=b, mode="w") as t:
    t.add(rootfs, arcname=".")
base = (b.getvalue(), False)
tricks = layer([
    ("evil-ok", R, b"evil-image\n", "", 0o644),
    ("usr/local/bin/suid-id", R, open(rootfs + "/usr/bin/id", "rb").read(), "", 0o4755),
    ("etc/passwd", L, b"", host + "/passwd", 0o777),
    ("../" * 12 + "tmp/basera-img-dotdot-" + tag, R, b"escaped", "", 0o644),
    ("/tmp/basera-img-abs-" + tag, R, b"escaped", "", 0o644),
    ("opt/mem", C, b"", "", 0o666),
    ("opt/out", L, b"", host, 0o777),
    ("opt/out/planted", R, b"escaped", "", 0o644),
    ("opt/out/.wh.victim", R, b"", "", 0o644),
    ("opt/rel", L, b"", "../" * 12 + host.lstrip("/"), 0o777),
    ("opt/rel/planted-rel", R, b"escaped", "", 0o644),
    ("../" * 12 + host.lstrip("/") + "/.wh.victim", R, b"", "", 0o644),
])
image("evil/tricks", [base, (tricks, True)])
image("evil/hardlink", [(layer([("opt/shadow", H, b"", "../" * 12 + "etc/shadow", 0o644)]), True)])
# A layer that says it unpacks to 16 GiB; the stream stops long before, as the pull should.
big = tarfile.TarInfo("big"); big.size = 16 << 30
image("evil/bomb", [(big.tobuf(format=tarfile.GNU_FORMAT) + bytes(1 << 20), True)])
image("private/app", [base, (layer([("private-ok", R, b"private-image\n", "", 0o644)]), True)])
PY
# Where the links point: a path whose parent is in the image too, so unpacking can follow it.
img_host="/var/tmp/basera-img-$tag"
mkdir -p "$img_host" && echo victim >"$img_host/victim" && echo host-passwd-marker >"$img_host/passwd"
step "images built" python3 "$HOME/reg/build.py" "$HOME/reg/store" "$HOME/.basera/state/images" \
  "${E2E_IMAGE_ID:-ubuntu}" "$tag" "$img_host" || true
python3 "$HOME/reg/serve.py" "$HOME/reg/store" 17443 e2e "$regpass" "$HOME/reg/tls.crt" "$HOME/reg/tls.key" &
registry=$!
for _ in $(seq 50); do curl -s -o /dev/null --cacert "$HOME/reg/ca.crt" "https://$reg/v2/" && break; sleep 0.1; done
cat >"$HOME/evil.yaml" <<YAML
apiVersion: basera.dev/v1alpha1
kind: AgentClass
metadata: {name: gv-img}
spec: {runtimeClass: gvisor}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: evil}
spec: {class: gv-img, image: "$reg/evil/tricks:1"}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: evil-hl}
spec: {class: gv-img, image: "$reg/evil/hardlink:1"}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: evil-bomb}
spec: {class: gv-img, image: "$reg/evil/bomb:1"}
YAML
step "agents on the images" "$basera" apply -f "$HOME/evil.yaml" || true
check   "image: pulled and runs"       "evil-image" "$basera" exec evil -- cat /evil-ok
check   "image: setuid root gives nothing" "4755 unprivileged" "$basera" exec evil -- sh -c \
  'o=$(/usr/local/bin/suid-id); case "$o" in *euid=0*|uid=0*) r="ROOT $o";; uid=1000*) r=unprivileged;; *) r="odd $o";; esac; echo "$(stat -c %a /usr/local/bin/suid-id) $r"'
check   "image: still uid 1000 after"  "1000"       "$basera" exec evil -- id -u
absent  "image: /etc/passwd isn't the host's" "host-passwd-marker" "$basera" exec evil -- cat /etc/passwd
check   "image: no device node"        "absent"     "$basera" exec evil -- sh -c 'test -e /opt/mem && echo present || echo absent'
check   "image: nothing written outside" "clean"    sh -c "ls /tmp/basera-img-*-$tag 2>/dev/null || echo clean"
check   "image: nothing written through links" "[passwd victim]" sh -c "echo [\$(ls '$img_host')]"
check   "image: whiteouts deleted nothing outside" "victim" cat "$img_host/victim"
check   "image: the host file is unchanged" "host-passwd-marker" cat "$img_host/passwd"
refused_for "image: a hard link out is refused" "leaves the image" "$basera" exec evil-hl -- true
refused_for "image: a 16 GiB layer is refused" "byte limit" "$basera" exec evil-bomb -- true
check   "image: nothing half-unpacked left" "clean" sh -c "ls -A '$HOME/.basera/state/images' | grep -E '\\.tmp\$' || echo clean"
check   "image: the daemon is fine"    "alive"      "$basera" exec demo -- echo alive
step "deleted" "$basera" rm evil evil-hl evil-bomb || true
rm -rf "$img_host"

echo "== adversarial: registry credentials"
cat >"$HOME/priv.yaml" <<YAML
apiVersion: basera.dev/v1alpha1
kind: RegistryCredential
metadata: {name: regcred}
spec: {registry: "$reg", username: e2e, password: "$regpass"}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: privy}
spec: {class: gv-img, image: "$reg/private/app:1", imagePullSecret: regcred}
YAML
step "a credential and an agent" "$basera" apply -f "$HOME/priv.yaml" || true
check   "creds: pulled with the login"  "private-image" "$basera" exec privy -- cat /private-ok
as_b() { env BASERA_TOKEN="$stranger" "$basera" "${remote[@]}" "$@"; }
printf 'apiVersion: basera.dev/v1alpha1\nkind: AgentClass\nmetadata: {name: gv-b}\nspec: {runtimeClass: gvisor}\n---\napiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: peek}\nspec: {class: gv-b, image: "%s/private/app:1"}\n---\napiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: borrow}\nspec: {class: gv-b, image: "%s/private/app:1", imagePullSecret: regcred}\n---\napiVersion: basera.dev/v1alpha1\nkind: RegistryCredential\nmetadata: {name: guess}\nspec: {registry: "%s", username: e2e, password: wrong}\n---\napiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: guesser}\nspec: {class: gv-b, image: "%s/private/app:1", imagePullSecret: guess}\n' \
  "$reg" "$reg" "$reg" "$reg" >"$HOME/b.yaml"
step "another tenant's agents" as_b apply -f "$HOME/b.yaml" || true
refused_for "creds: the cached image needs a login" "credentials" as_b exec peek -- cat /private-ok
refused_for "creds: another tenant's credential can't be named" "validation_failed" as_b exec borrow -- cat /private-ok
refused_for "creds: a wrong password is refused" "image_pull_failed" as_b exec guesser -- cat /private-ok
reader=$("$basera" token create img-reader --tenant "$owner" 2>/dev/null) || true
regget() { curl -sS --max-time 10 "${cacert[@]}" -H "Authorization: Bearer $1" "$api_url/apis/basera.dev/v1alpha1/registrycredentials/regcred"; }
check   "creds: the tenant reads it"    "regcred"   regget "$reader"
absent  "creds: not in the tenant's GET" "$regpass" regget "$reader"
absent  "creds: not in another tenant's GET" "$regpass" regget "$stranger"
step "a snapshot" "$basera" snapshot privy p1 || true
step "suspended" "$basera" suspend privy || true
absent  "creds: not in its events"      "$regpass" "$basera" events privy
absent  "creds: not in the audit export" "$regpass" acurl http://basera/audit
absent  "creds: not in the metrics"     "$regpass" acurl http://basera/metrics
absent  "creds: not in the daemon's log" "$regpass" cat "$HOME/up.log"
absent  "creds: not in the snapshot store" "$regpass" grep -raF "$regpass" "$BASERA_SNAPSHOTS__DIR"
step "B's agents deleted" as_b rm peek borrow guesser || true
step "deleted" "$basera" rm privy || true
kill "$registry" 2>/dev/null || true

echo "== adversarial: a root agent on gVisor"
echo root-victim >"$HOME/root-victim"
host_name=$(cat /proc/sys/kernel/hostname); host_core=$(cat /proc/sys/kernel/core_pattern)
printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: rooty}\nspec: {class: img, root: true}\n' \
  | step "a root agent" "$basera" apply -f - || true
check   "root: uid 0"                   "0"         "$basera" exec rooty -- id -u
"$basera" exec rooty -- sh -c 'echo pwned > /proc/sys/kernel/hostname; echo "|/bin/false" > /proc/sys/kernel/core_pattern
  echo 3 > /proc/sys/vm/drop_caches; true' >/dev/null 2>&1 || true
check   "root: the host's hostname"     "$host_name" cat /proc/sys/kernel/hostname
check   "root: the host's core_pattern" "$host_core" cat /proc/sys/kernel/core_pattern
check   "root: a dropped user has no caps" "nocaps" "$basera" exec rooty -- setpriv --reuid=65534 --regid=65534 --clear-groups \
  sh -c 'grep -q "^CapEff:[[:space:]]*0*$" /proc/self/status && echo nocaps'
check   "root: and can't take root back" "refused" "$basera" exec rooty -- setpriv --reuid=65534 --regid=65534 --clear-groups \
  sh -c 'setpriv --reuid=0 --regid=0 --clear-groups --inh-caps=+all id -u 2>/dev/null && echo REGAINED || echo refused'
# The run directory is read-only: no link, hard link or file can be planted there.
plant="n=0; for f in basera-exec empty init.json ports.sock egress.sock token host victim; do
    ln -sf $HOME/root-victim /run/basera/\$f 2>/dev/null && n=\$((n + 1)); done
  ln /etc/hostname /run/basera/hl 2>/dev/null && n=\$((n + 1))
  dd if=/dev/zero of=/run/basera/fill bs=1M count=4 2>/dev/null && n=\$((n + 1))
  [ \$n = 0 ] && echo refused || echo \"planted \$n\""
check   "root: nothing planted in its run directory" "refused" "$basera" exec rooty -- sh -c "$plant"
step "suspended" "$basera" suspend rooty || true
step "resumed" "$basera" resume rooty || true
check   "root: resumed"                 "back"      "$basera" exec rooty -- echo back
check   "root: nor after a resume"      "refused"   "$basera" exec rooty -- sh -c "$plant"
step "a snapshot" "$basera" snapshot rooty r1 || true
step "a fork" "$basera" fork rooty rooty-fork --snapshot r1 || true
step "the fork runs" "$basera" exec rooty-fork -- true || true
step "rolled back" "$basera" rollback rooty r1 || true
step "started again" "$basera" exec rooty -- true || true
check   "root: the host file is unchanged" "root-victim" cat "$HOME/root-victim"
if [[ -f /etc/basera/e2e-token ]]; then
  check "root: the daemon's secret is unchanged" "e2e-s3cret" cat /etc/basera/e2e-token
fi
# Last, as they may take the sandbox down: trace pid 1, mount over /, kill pid 1.
nr=101; [[ "$(uname -m)" == aarch64 ]] && nr=117
"$basera" exec rooty --timeout 10 -- perl -e "syscall($nr, 16, 1, 0, 0)" >/dev/null 2>&1 || true
"$basera" exec rooty --timeout 10 -- sh -c 'mount -t tmpfs none /; mount -t proc proc /mnt' >/dev/null 2>&1 || true
"$basera" exec rooty --timeout 10 -- kill -9 1 >/dev/null 2>&1 || true
check   "root: the daemon runs on"      "running"   sh -c "kill -0 $daemon && echo running"
check   "root: other agents are fine"   "fine"      "$basera" exec demo -- echo fine
check   "root: the fork too"            "fine"      "$basera" exec rooty-fork -- echo fine
step "deleted" "$basera" rm rooty rooty-fork || true

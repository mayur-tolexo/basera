#!/usr/bin/env bash
# Cluster mode on a three-node kind cluster, under a steady load of calls: deletes a router pod,
# then a chunk pod, and checks that no call failed. Two routers, and a chunk on each worker
# (a DaemonSet whose state survives its restart; on gVisor its agents are checkpointed).
#
#   scripts/k8s-ha.sh                   # Light; builds basera:k8s, (re)creates cluster "basera-ha"
#   RUNTIME=gvisor scripts/k8s-ha.sh    # gVisor (basera:k8s-gvisor)
#   BUILD=0 KEEP=1 scripts/k8s-ha.sh    # reuse the image, keep the cluster afterwards
#   BUILD=0 IMAGE=basera:old scripts/k8s-ha.sh   # another local image
#
# Needs docker, kind, helm and kubectl. The load runs in the cluster through the routers'
# Service as any client would: calls on a new connection each, calls on kept-alive connections,
# and exec streams.
set -euo pipefail

CLUSTER=${CLUSTER:-basera-ha}
BUILD=${BUILD:-1}
KEEP=${KEEP:-0}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
RUNTIME=${RUNTIME:-light}
IMAGE=${IMAGE:-basera:k8s}
# Chunks on gVisor run the image's -gvisor variant; routers run the plain name, which the
# gVisor image serves as well.
POD_IMAGE=$IMAGE
[ "$RUNTIME" = gvisor ] && POD_IMAGE=$IMAGE-gvisor
SETTLE=${SETTLE:-10}

step() { printf '== %s\n' "$*"; }
fail() {
  printf 'FAIL: %s\n' "$*" >&2
  kubectl logs ha-load --tail 40 >&2 || true
  kubectl logs -l app.kubernetes.io/component=router --tail 20 --prefix >&2 || true
  exit 1
}

if [ "$BUILD" = 1 ]; then
  step "build $POD_IMAGE"
  if [ "$RUNTIME" = gvisor ]; then
    docker build -q --build-arg GVISOR=true -t "$POD_IMAGE" "$ROOT" >/dev/null
  else
    docker build -q -t "$POD_IMAGE" "$ROOT" >/dev/null
  fi
fi

# Always a fresh cluster: a release's secrets and the nodes' chunk state outlive an uninstall.
kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
kind create cluster --name "$CLUSTER" --wait 120s --config - <<'EOF' >/dev/null
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes: [{role: control-plane}, {role: worker}, {role: worker}]
EOF
cleanup() {
  if [ "$KEEP" != 1 ]; then kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true; fi
}
trap cleanup EXIT
kubectl config use-context "kind-$CLUSTER" >/dev/null
docker image inspect "$IMAGE" >/dev/null 2>&1 || docker tag "$POD_IMAGE" "$IMAGE"
kind load docker-image "$POD_IMAGE" "$IMAGE" --name "$CLUSTER" >/dev/null

# The chunks' state directory on each node; the chart gives a Light chunk its own.
state=/var/lib/basera-ha

step "helm install (cluster mode on $RUNTIME, 2 routers, a chunk per worker)"
# Room to spare: a router counts each agent it placed until its next read of the chunks, so
# fast create and delete churn holds more than is running.
helm install basera "$ROOT/deploy/helm/basera" --set mode=cluster --set postgres.bundled=true \
  --set runtime="$RUNTIME" \
  --set image.repository="${IMAGE%:*}" --set image.tag="${IMAGE##*:}" --set image.pullPolicy=Never \
  --set chunk.daemonSet=true --set chunk.stateDir="$state" \
  --set chunk.resources.requests.cpu=1 --set chunk.resources.limits.cpu=1 \
  --set chunk.resources.requests.memory=2Gi --set chunk.resources.limits.memory=2Gi \
  --set cluster.reservedMemory=256Mi --set cluster.defaultCpu=100m --set cluster.defaultMemory=64Mi \
  --set cluster.cpuOvercommit=10 >/dev/null
kubectl rollout status deploy/basera-router --timeout=240s >/dev/null || fail "routers not ready"
kubectl rollout status ds/basera-chunk --timeout=240s >/dev/null || fail "chunks not ready"
nodes=$(kubectl get pods -l app.kubernetes.io/component=router -o jsonpath='{.items[*].spec.nodeName}' | tr ' ' '\n' | sort -u | wc -l)
[ "$nodes" -eq 2 ] || fail "the two routers share a node"
token=$(kubectl get secret basera-admin -o jsonpath='{.data.token}' | base64 -d)

# Execs and reads on six agents from three threads, four threads doing the same on kept-alive
# connections, a thread of one-second exec streams, two threads of pipe attaches (WebSockets, 64 KiB
# through `wc -c` with the CLI), and create, exec and delete churn: about 200 calls a second.
read -r -d '' LOAD <<'PY' || true
import http.client, json, os, subprocess, threading, time
host, token, duration = os.environ["HOST"], os.environ["TOKEN"], float(os.environ["DURATION"])
A = "/apis/basera.dev/v1alpha1/agents"
H = {"authorization": "Bearer " + token, "content-type": "application/json"}
def call(method, path, body=None):
    c = http.client.HTTPConnection(host, 7878, timeout=60)
    try:
        c.request(method, path, body=None if body is None else json.dumps(body), headers=H)
        r = c.getresponse()
        return r.status, r.read()[:300]
    finally:
        c.close()
def agent(name):
    return {"apiVersion": "basera.dev/v1alpha1", "kind": "Agent", "metadata": {"name": name},
            "spec": {"class": "default", "state": "Running"}}
agents = ["ha%d" % i for i in range(6)]
def started(a):
    try:
        return call("PUT", "%s/%s" % (A, a), agent(a))[0] in (200, 201) and \
            call("POST", "%s/%s/tools/exec" % (A, a), {"program": "true"})[0] == 200
    except OSError:
        return False
# Chunks join once Postgres and the routers are up, and the Service may not answer at first:
# until then creates fail. The measured load starts after.
deadline = time.time() + 180
for a in agents:
    while not started(a):
        if time.time() > deadline:
            raise SystemExit("agents did not start")
        time.sleep(1)
print("READY", flush=True)
lock, calls, failed = threading.Lock(), [0], []
def note(what, status, body):
    with lock:
        calls[0] += 1
        if status not in (200, 201):
            failed.append({"t": round(time.time() - start, 2), "call": what, "status": status,
                           "body": body if isinstance(body, str) else body.decode(errors="replace")})
def attempt(what, method, path, body=None):
    try:
        s, b = call(method, path, body)
    except Exception as e:
        s, b = None, repr(e)
    note(what, s, b)
    return s
def steady(i):
    while time.time() < end:
        a = agents[i % len(agents)]
        attempt("exec " + a, "POST", "%s/%s/tools/exec" % (A, a), {"program": "true"})
        attempt("get " + a, "GET", "%s/%s" % (A, a))
        i += 1
        # A connection per call: keep under what TIME_WAIT leaves of the port range.
        time.sleep(0.05)
def kept(i):
    # One connection for as long as the routers keep it; a router that is stopping closes it
    # after an answer, and the next call opens another.
    c = None
    while time.time() < end:
        a = agents[i % len(agents)]
        for what, method, path, body in (("kept-exec", "POST", "%s/%s/tools/exec" % (A, a), {"program": "true"}),
                                         ("kept-get", "GET", "%s/%s" % (A, a), None)):
            try:
                if c is None:
                    c = http.client.HTTPConnection(host, 7878, timeout=60)
                c.request(method, path, body=None if body is None else json.dumps(body), headers=H)
                r = c.getresponse()
                data = r.read()
                if r.will_close:
                    c.close()
                    c = None
                note(what + " " + a, r.status, data[:300])
            except Exception as e:
                note(what + " " + a, None, repr(e))
                if c is not None:
                    c.close()
                c = None
        time.sleep(0.05)
def streams():
    while time.time() < end:
        a = agents[1]
        c = http.client.HTTPConnection(host, 7878, timeout=60)
        try:
            c.request("POST", "%s/%s/exec" % (A, a), headers=H,
                      body=json.dumps({"program": "sh", "args": ["-c", "sleep 1; echo ok"]}))
            r = c.getresponse()
            lines = r.read().decode(errors="replace").strip().splitlines()
            done = r.status == 200 and bool(lines) and json.loads(lines[-1]).get("exit") == 0
            note("stream " + a, 200 if done else r.status or 0, "" if done else "\n".join(lines[-2:]))
        except Exception as e:
            note("stream " + a, None, repr(e))
        finally:
            c.close()
def pipes():
    # Pipe attaches through the CLI: a WebSocket each, 64 KiB in and its count back.
    env = dict(os.environ, BASERA_URL="http://%s:7878" % host, BASERA_TOKEN=token)
    data = os.urandom(64 << 10)
    while time.time() < end:
        a = agents[2]
        try:
            r = subprocess.run(["basera", "exec", "-i", a, "--", "wc", "-c"], input=data,
                               capture_output=True, timeout=60, env=env)
            ok = r.returncode == 0 and r.stdout.strip() == str(len(data)).encode()
            note("pipe " + a, 200 if ok else r.returncode,
                 "" if ok else (r.stderr or r.stdout)[-200:].decode(errors="replace"))
        except Exception as e:
            note("pipe " + a, None, repr(e))
        time.sleep(0.1)
def churn():
    n = 0
    while time.time() < end:
        name = "churn%d" % n
        n += 1
        if attempt("create " + name, "PUT", "%s/%s" % (A, name), agent(name)) in (200, 201):
            attempt("exec " + name, "POST", "%s/%s/tools/exec" % (A, name), {"program": "true"})
            attempt("delete " + name, "DELETE", "%s/%s" % (A, name))
        else:
            time.sleep(0.5)
start = time.time()
end = start + duration
threads = [threading.Thread(target=steady, args=(i,)) for i in range(3)]
threads += [threading.Thread(target=kept, args=(i,)) for i in range(4)]
threads += [threading.Thread(target=streams), threading.Thread(target=churn)]
threads += [threading.Thread(target=pipes) for _ in range(2)]
for t in threads:
    t.start()
for t in threads:
    t.join()
kinds = {}
for f in failed:
    k = "%s %s %s" % (f["call"].split()[0], f["status"], f["body"][:120])
    first, last, n = kinds.get(k, (f["t"], f["t"], 0))
    kinds[k] = (first, f["t"], n + 1)
for k, (first, last, n) in sorted(kinds.items(), key=lambda kv: kv[1][0]):
    print("failed %d x %s, from %ss to %ss" % (n, k, first, last), flush=True)
print(json.dumps({"calls": calls[0], "failed": len(failed), "started": round(start)}), flush=True)
PY

duration=$((SETTLE * 6 + 60))
step "load for ${duration}s"
kubectl run ha-load --image="$POD_IMAGE" --image-pull-policy=Never --restart=Never \
  --env=HOST=basera --env="TOKEN=$token" --env="DURATION=$duration" \
  --command -- python3 -c "$LOAD" >/dev/null
for _ in $(seq 240); do
  kubectl logs ha-load 2>/dev/null | grep -q READY && break
  sleep 1
done
kubectl logs ha-load | grep -q READY || fail "the load did not start"
sleep "$SETTLE"

step "delete a router pod (at $(date +%s))"
victim=$(kubectl get pods -l app.kubernetes.io/component=router -o jsonpath='{.items[0].metadata.name}')
kubectl delete pod "$victim" --wait=false >/dev/null
kubectl wait --for=delete "pod/$victim" --timeout=120s >/dev/null || fail "router $victim did not stop"
kubectl rollout status deploy/basera-router --timeout=120s >/dev/null || fail "routers not ready again"
sleep "$SETTLE"

step "delete a chunk pod (at $(date +%s))"
victim=$(kubectl get pods -l app.kubernetes.io/component=chunk -o jsonpath='{.items[0].metadata.name}')
kubectl delete pod "$victim" --wait=false >/dev/null
kubectl wait --for=delete "pod/$victim" --timeout=120s >/dev/null || fail "chunk $victim did not stop"
kubectl rollout status ds/basera-chunk --timeout=120s >/dev/null || fail "chunks not ready again"

kubectl wait --for=jsonpath='{.status.phase}'=Succeeded pod/ha-load --timeout="$((duration + 60))s" >/dev/null \
  || fail "the load did not finish"
result=$(kubectl logs ha-load | tail -1)
echo "$result"
kubectl logs ha-load | grep '^failed ' | head -20 || true
python3 -c "import json, sys; r = json.loads(sys.argv[1]); print('MEASURE k8s-ha calls=%d failed=%d' % (r['calls'], r['failed']))" "$result"
[ "$(python3 -c "import json, sys; print(json.loads(sys.argv[1])['failed'])" "$result")" = 0 ] \
  || fail "calls failed while a router and a chunk restarted"

# Thousands of execs and agents later, a chunk's processes are its daemon and its agents: none
# left over (an orphan pid 1 never reaps is a zombie, and zombies end in forks failing).
for pod in $(kubectl get pods -l app.kubernetes.io/component=chunk -o name); do
  # shellcheck disable=SC2016 # expanded in the pod
  counts=$(kubectl exec "${pod#pod/}" -- sh -c 'z=0; n=0; for s in /proc/[0-9]*/status; do
      n=$((n + 1)); grep -q "^State:.*Z" "$s" 2>/dev/null && z=$((z + 1)); done; echo "$n $z"')
  read -r procs zombies <<<"$counts"
  echo "MEASURE k8s-ha ${pod#pod/} processes=$procs zombies=$zombies"
  [ "$zombies" -le 5 ] || fail "${pod#pod/} holds $zombies zombie processes"
done
step "deployment chunks take turns with node state"
# Rolled twice: each replacement reuses a slot, so a node keeps one, never a directory per pod.
# One chunk per node, required: two on a node, with a replacement starting while its
# predecessor still hands agents on, rightly hold three slots between them.
one_per_node='{"podAntiAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":[{"topologyKey":"kubernetes.io/hostname","labelSelector":{"matchLabels":{"app.kubernetes.io/component":"chunk"}}}]}}'
helm upgrade basera "$ROOT/deploy/helm/basera" --reuse-values --set chunk.daemonSet=false \
  --set chunk.replicas=2 --set-json "affinity=$one_per_node" >/dev/null
kubectl rollout status deploy/basera-chunk --timeout=240s >/dev/null || fail "deployment chunks not ready"
for round in 1 2; do
  kubectl rollout restart deploy/basera-chunk >/dev/null
  kubectl rollout status deploy/basera-chunk --timeout=240s >/dev/null || fail "chunk rollout $round"
done
for node in $(kind get nodes --name "$CLUSTER"); do
  dirs=$(docker exec "$node" sh -c "ls -1 $state 2>/dev/null" || true)
  echo "MEASURE k8s-ha $node state=$(echo $dirs | tr '\n' ' ')"
  # A Deployment pod is <name>-<template hash>-<5 characters>; DaemonSet chunks were <name>-<node>.
  if echo "$dirs" | grep -E '^basera-chunk-[a-z0-9]+-[a-z0-9]{5}$' >/dev/null; then
    fail "$node keeps a directory named after a chunk pod: $dirs"
  fi
  [ "$(echo "$dirs" | grep -c '^slot-')" -le 1 ] || fail "$node holds more slots than its one chunk: $dirs"
done
api() { kubectl exec -i deploy/basera-router -- env BASERA_URL=http://localhost:7878 BASERA_TOKEN="$token" basera "$@"; }
# A replaced chunk's lease can outlive it briefly, as a client retrying a 503 would see.
for i in $(seq 12); do
  printf 'apiVersion: basera.dev/v1alpha1\nkind: Agent\nmetadata: {name: slotcheck}\nspec: {class: default}\n' \
    | api apply -f - >/dev/null && break
  [ "$i" -lt 12 ] || fail "create an agent on the rolled chunks"
  sleep 5
done
[ "$(api exec slotcheck -- echo ok)" = ok ] || fail "an agent on the rolled chunks"

echo "k8s ha: passed"

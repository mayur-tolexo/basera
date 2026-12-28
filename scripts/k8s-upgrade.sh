#!/usr/bin/env bash
# Upgrades a running install from the previous release to this checkout and checks that agents
# keep what they had: a running agent, checkpointed as the pod stops, and suspended gVisor agents
# (on the host's directories, on an image, and a root agent on an image) their files, memory and
# processes (each checkpoint restores under the new release, with the runsc the new image keeps
# beside it and the pid 1 binary the checkpoint keeps).
# Checkpoints from before MEMORY_FROM (0.4.0) named a Secret's timestamped file in their mounts,
# and root agents' from before ROOT_MEMORY_FROM (0.4.1) had /tmp in memory, so they come back
# from their files once; the test checks that instead. From DISPLAY_FROM (0.6.0) on, a suspended
# agent's display must come back as it was, over the bundle it ran from. Then a pod restart on
# this checkout must keep memory.
#
#   scripts/k8s-upgrade.sh                     # from the latest release below this version
#   FROM=0.3.18 scripts/k8s-upgrade.sh         # from a given release
#   BUILD=0 KEEP=1 scripts/k8s-upgrade.sh      # reuse basera:upgrade-gvisor, keep the cluster
#
# Needs docker, kind, helm, kubectl and network access to ghcr.io for the previous release.
set -euo pipefail

CLUSTER=${CLUSTER:-basera-upgrade}
BUILD=${BUILD:-1}
KEEP=${KEEP:-0}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
REPO=${REPO:-ghcr.io/mayur-tolexo}
IMAGE=basera:upgrade-gvisor
VERSION=$(sed -n 's/^version = "\(.*\)"/\1/p' "$ROOT/Cargo.toml" | head -1)
MEMORY_FROM=${MEMORY_FROM:-0.4.0}
ROOT_MEMORY_FROM=${ROOT_MEMORY_FROM:-0.4.1}
# 0.6.0 couldn't start a display for an image agent's user, so it has none to upgrade.
DISPLAY_FROM=${DISPLAY_FROM:-0.7.0}
IMG=${IMG:-docker.io/library/python:3.12-slim}
older() { [ "$1" != "$2" ] && [ "$(printf '%s\n%s\n' "$1" "$2" | sort -V | head -1)" = "$1" ]; }

step() { printf '== %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; kubectl logs basera-0 --tail 80 >&2 || true; exit 1; }
in_pod() { kubectl exec basera-0 -- "$@"; }
# A process in agent $1 that must live through suspends: its pid goes in /workspace/pid.
start_process() {
  in_pod basera start "$1" -- sh -c 'echo $$ > /workspace/pid; exec sleep 100000' >/dev/null \
    || fail "start a process in $1"
}
check_process() {
  out=$(in_pod basera exec "$1" -- sh -c 'kill -0 "$(cat /workspace/pid)" && echo alive') || true
  [ "$out" = alive ] || fail "$1: its process didn't survive $2"
}
# An interpreter in agent $1 keeps memory (prints 42 for secret + 1), and its process runs on, or
# both start over (no secret), as a checkpoint from $FROM should when $2 is the first release
# whose checkpoints keep them.
check_memory() {
  if older "$FROM" "$2"; then
    out=$(in_pod basera python "$1" -c "print('secret' in dir())") || fail "$1's interpreter"
    echo "$out" | grep -qx False || fail "$1: a checkpoint from $FROM restored though it can't: $out"
  else
    out=$(in_pod basera python "$1" -c 'print(secret + 1)') || fail "$1's interpreter"
    echo "$out" | grep -qx 42 || fail "$1: memory across the upgrade: interpreter printed $out (want 42)"
    check_process "$1" "the upgrade"
  fi
}

if [ -z "${FROM:-}" ]; then
  # The highest release tag below this version, or with FROM_SERIES=minor below this minor:
  # installs skip releases, so the last of the minor before is upgraded from too.
  FROM=$(git -C "$ROOT" ls-remote --tags --refs origin 'v*' | sed 's#.*refs/tags/v##' \
    | grep -E '^[0-9]+\.[0-9]+\.[0-9]+$' | sort -V | awk -v v="$VERSION" -v minor="${FROM_SERIES:-patch}" '
      { split($0, a, "."); split(v, b, "."); if (minor == "minor") { if (a[1] == b[1] && a[2] == b[2]) next; a[3] = 0; b[3] = 1 }
        if (a[1] < b[1] || (a[1] == b[1] && (a[2] < b[2] || (a[2] == b[2] && a[3] < b[3])))) last = $0 }
      END { print last }')
fi
[ -n "$FROM" ] || fail "no release below $VERSION to upgrade from"
step "upgrade $FROM -> this checkout ($VERSION)"

if [ "$BUILD" = 1 ]; then
  step "build $IMAGE"
  docker build -q --build-arg GVISOR=true -t "$IMAGE" "$ROOT" >/dev/null
fi

kind get clusters 2>/dev/null | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER" --wait 120s
kubectl config use-context "kind-$CLUSTER" >/dev/null
kind load docker-image "$IMAGE" --name "$CLUSTER" >/dev/null
helm uninstall basera >/dev/null 2>&1 || true
kubectl delete pvc data-basera-0 --ignore-not-found --wait >/dev/null

cleanup() {
  if [ "$KEEP" != 1 ]; then kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true; fi
}
trap cleanup EXIT

step "install $FROM from the registry (gVisor)"
helm install basera "oci://$REPO/charts/basera" --version "$FROM" --set runtime=gvisor >/dev/null
kubectl rollout status sts/basera --timeout=300s >/dev/null || fail "$FROM not ready"
image_of() { kubectl get pod basera-0 -o jsonpath='{.spec.containers[0].image}'; }
image_of | grep -q ":$FROM" || fail "the pod runs $(image_of), not $FROM"

step "state on $FROM"
in_pod basera exec running -- sh -c 'echo kept-running > /workspace/f' >/dev/null
in_pod basera python running -c 'secret = 41' >/dev/null
start_process running
in_pod basera exec sleeper -- sh -c 'echo kept-files > /workspace/f' >/dev/null
in_pod basera python sleeper -c 'secret = 41' >/dev/null
start_process sleeper
in_pod basera suspend sleeper >/dev/null || fail "suspend on $FROM"
kubectl exec -i basera-0 -- basera apply -f - >/dev/null <<EOF || fail "image agents on $FROM"
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: imaged}
spec: {class: default, image: "$IMG"}
---
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: rooted}
spec: {class: default, image: "$IMG", root: true}
EOF
in_pod basera exec imaged -- sh -c 'echo kept-image > /workspace/f' >/dev/null || fail "image agent on $FROM"
in_pod basera exec rooted -- sh -c 'echo kept-root > /workspace/f && echo installed > /usr/local/marker' >/dev/null \
  || fail "root agent on $FROM"
for a in imaged rooted; do
  in_pod basera python $a -c 'secret = 41' >/dev/null || fail "$a's interpreter on $FROM"
  start_process $a
  in_pod basera suspend $a >/dev/null || fail "suspend $a on $FROM"
done

displayed=
if ! older "$FROM" "$DISPLAY_FROM"; then
  displayed=1
  kubectl exec -i basera-0 -- basera apply -f - >/dev/null <<EOF || fail "display agent on $FROM"
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: desk}
spec: {class: default, image: "$IMG", display: {width: 640, height: 480}, resources: {memory: 1Gi}}
EOF
  for _ in $(seq 60); do
    in_pod basera display desk 2>/dev/null | grep -q '^640x480 ready' && break
    sleep 1
  done
  in_pod basera display desk | grep -q '^640x480 ready' || fail "display not ready on $FROM"
  in_pod basera display desk act '[{"type":"move","x":123,"y":45}]' >/dev/null \
    || fail "display actions on $FROM"
  in_pod basera suspend desk >/dev/null || fail "suspend desk on $FROM"
fi

step "helm upgrade to this checkout"
helm upgrade basera "$ROOT/deploy/helm/basera" --reuse-values \
  --set image.repository=basera --set image.tag=upgrade --set image.pullPolicy=Never >/dev/null
kubectl rollout status sts/basera --timeout=300s >/dev/null || fail "not ready after the upgrade"
[ "$(image_of)" = "$IMAGE" ] || fail "the pod runs $(image_of) after the upgrade, not $IMAGE"

step "agents after the upgrade"
out=$(in_pod basera exec running -- cat /workspace/f) || fail "running agent after the upgrade"
[ "$out" = kept-running ] || fail "running agent's file: $out"
check_memory running "$MEMORY_FROM"
in_pod basera resume sleeper >/dev/null || fail "resume after the upgrade"
out=$(in_pod basera exec sleeper -- cat /workspace/f) || fail "resumed agent's files"
[ "$out" = kept-files ] || fail "resumed agent's file: $out"
check_memory sleeper "$MEMORY_FROM"
for a in imaged rooted; do
  in_pod basera resume $a >/dev/null || fail "resume $a after the upgrade"
done
out=$(in_pod basera exec imaged -- cat /workspace/f) || fail "image agent's files"
[ "$out" = kept-image ] || fail "image agent's file: $out"
out=$(in_pod basera exec rooted -- cat /workspace/f /usr/local/marker) || fail "root agent's files"
[ "$out" = "$(printf 'kept-root\ninstalled')" ] || fail "root agent's files and install: $out"
check_memory imaged "$MEMORY_FROM"
check_memory rooted "$ROOT_MEMORY_FROM"
if [ -n "$displayed" ]; then
  in_pod basera resume desk >/dev/null || fail "resume desk after the upgrade"
  out=$(in_pod basera display desk act '[{"type":"cursor"}]') || fail "display after the upgrade"
  echo "$out" | tr -d ' \n' | grep -q '"x":123,"y":45' \
    || fail "the display came back without its pointer: $out"
  in_pod basera display desk screenshot -o /tmp/desk.png || fail "screenshot after the upgrade"
fi
if older "$FROM" "$MEMORY_FROM"; then
  memory="files kept; memory starts over, as checkpoints from before $MEMORY_FROM do"
else
  memory="files and memory kept"
fi

step "a new root agent on $VERSION can't write its run directory"
kubectl exec -i basera-0 -- basera apply -f - >/dev/null <<EOF || fail "a new root agent on $VERSION"
apiVersion: basera.dev/v1alpha1
kind: Agent
metadata: {name: fresh}
spec: {class: default, image: "$IMG", root: true}
EOF
# The run directory is on the host's disk, outside the agent's own: nothing may land there.
run_probe='for f in new fill; do touch /run/basera/$f 2>/dev/null && echo "wrote $f"; done; echo probed'
check_run_dir() {
  out=$(in_pod basera exec fresh -- sh -c "$run_probe") || fail "fresh agent $1"
  [ "$out" = probed ] || fail "fresh agent wrote its run directory $1: $out"
}
check_run_dir "after the upgrade"
in_pod basera python fresh -c 'kept = 7' >/dev/null || fail "fresh agent's interpreter"

step "a pod restart on $VERSION keeps memory"
in_pod basera python sleeper -c 'again = 99' >/dev/null
start_process sleeper
in_pod basera suspend sleeper >/dev/null || fail "suspend on $VERSION"
in_pod basera suspend fresh >/dev/null || fail "suspend fresh on $VERSION"
kubectl delete pod basera-0 --wait >/dev/null
kubectl rollout status sts/basera --timeout=300s >/dev/null || fail "not ready after the restart"
in_pod basera resume sleeper >/dev/null || fail "resume after the restart"
out=$(in_pod basera python sleeper -c 'print(again + 1)') || fail "interpreter after the restart"
echo "$out" | grep -qx 100 || fail "memory across a pod restart: interpreter printed $out (want 100)"
check_process sleeper "a pod restart"
# Its checkpoint says the run directory was read-only, so it restores that way, memory and all.
in_pod basera resume fresh >/dev/null || fail "resume fresh after the restart"
out=$(in_pod basera python fresh -c 'print(kept + 1)') || fail "fresh agent's interpreter after the restart"
echo "$out" | grep -qx 8 || fail "fresh agent's memory across a pod restart: printed $out (want 8)"
check_run_dir "after a pod restart"

echo "k8s upgrade $FROM -> $VERSION: passed ($memory); a pod restart keeps memory"

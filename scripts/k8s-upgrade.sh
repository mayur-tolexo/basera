#!/usr/bin/env bash
# Upgrades a running install from the previous release to this checkout and checks that agents
# keep what they had: a running agent its files, and a suspended gVisor agent its files and
# memory (its checkpoint restores under the new release, or with the runsc the new image keeps
# beside it). Checkpoints from before MEMORY_FROM (0.3.19) named a Secret's timestamped file in
# their mounts, so they come back from their files once; the test checks that instead. Then a
# pod restart on this checkout must keep memory.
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
MEMORY_FROM=${MEMORY_FROM:-0.3.19}
older() { [ "$1" != "$2" ] && [ "$(printf '%s\n%s\n' "$1" "$2" | sort -V | head -1)" = "$1" ]; }

step() { printf '== %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; kubectl logs basera-0 --tail 80 >&2 || true; exit 1; }
in_pod() { kubectl exec basera-0 -- "$@"; }

if [ -z "${FROM:-}" ]; then
  # The highest release tag below this version.
  FROM=$(git -C "$ROOT" ls-remote --tags --refs origin 'v*' | sed 's#.*refs/tags/v##' \
    | grep -E '^[0-9]+\.[0-9]+\.[0-9]+$' | sort -V | awk -v v="$VERSION" '
      { split($0, a, "."); split(v, b, ".")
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
in_pod basera exec sleeper -- sh -c 'echo kept-files > /workspace/f' >/dev/null
in_pod basera python sleeper -c 'secret = 41' >/dev/null
in_pod basera suspend sleeper >/dev/null || fail "suspend on $FROM"

step "helm upgrade to this checkout"
helm upgrade basera "$ROOT/deploy/helm/basera" --reuse-values \
  --set image.repository=basera --set image.tag=upgrade --set image.pullPolicy=Never >/dev/null
kubectl rollout status sts/basera --timeout=300s >/dev/null || fail "not ready after the upgrade"
[ "$(image_of)" = "$IMAGE" ] || fail "the pod runs $(image_of) after the upgrade, not $IMAGE"

step "agents after the upgrade"
out=$(in_pod basera exec running -- cat /workspace/f) || fail "running agent after the upgrade"
[ "$out" = kept-running ] || fail "running agent's file: $out"
in_pod basera resume sleeper >/dev/null || fail "resume after the upgrade"
out=$(in_pod basera exec sleeper -- cat /workspace/f) || fail "resumed agent's files"
[ "$out" = kept-files ] || fail "resumed agent's file: $out"
if older "$FROM" "$MEMORY_FROM"; then
  # Its checkpoint can't restore: the agent starts over its files, with a fresh interpreter.
  out=$(in_pod basera python sleeper -c "print('secret' in dir())") || fail "resumed agent's interpreter"
  echo "$out" | grep -qx False || fail "a checkpoint from $FROM restored though it can't: $out"
  memory="files kept; memory starts over, as checkpoints from before $MEMORY_FROM do"
else
  out=$(in_pod basera python sleeper -c 'print(secret + 1)') || fail "resumed agent's interpreter"
  echo "$out" | grep -qx 42 || fail "memory across the upgrade: interpreter printed $out (want 42)"
  memory="files and memory kept"
fi

step "a pod restart on $VERSION keeps memory"
in_pod basera python sleeper -c 'again = 99' >/dev/null
in_pod basera suspend sleeper >/dev/null || fail "suspend on $VERSION"
kubectl delete pod basera-0 --wait >/dev/null
kubectl rollout status sts/basera --timeout=300s >/dev/null || fail "not ready after the restart"
in_pod basera resume sleeper >/dev/null || fail "resume after the restart"
out=$(in_pod basera python sleeper -c 'print(again + 1)') || fail "interpreter after the restart"
echo "$out" | grep -qx 100 || fail "memory across a pod restart: interpreter printed $out (want 100)"

echo "k8s upgrade $FROM -> $VERSION: passed ($memory); a pod restart keeps memory"

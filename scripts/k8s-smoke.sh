#!/usr/bin/env bash
# Installs the Helm chart on a kind cluster and checks that agents run, locally and through the
# API, and that the workspace survives a pod restart. Prints how long install-to-first-exec took.
#
#   scripts/k8s-smoke.sh                  # Light; builds the image, creates cluster "basera"
#   RUNTIME=gvisor scripts/k8s-smoke.sh   # gVisor
#   BUILD=0 KEEP=1 scripts/k8s-smoke.sh   # reuse basera:k8s images, keep the cluster afterwards
#
# Needs docker, kind, helm and kubectl. The CLI for the remote check is target/debug/basera, or
# BASERA_BIN.
set -euo pipefail

RUNTIME=${RUNTIME:-light}
CLUSTER=${CLUSTER:-basera}
BUILD=${BUILD:-1}
KEEP=${KEEP:-0}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
CLI=${BASERA_BIN:-$ROOT/target/debug/basera}
TAG=k8s
[ "$RUNTIME" = gvisor ] && IMAGE=basera:k8s-gvisor || IMAGE=basera:k8s

now() { python3 -c 'import time; print(time.time())'; }
step() { printf '== %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; kubectl logs basera-0 --tail 50 >&2 || true; exit 1; }

if [ "$BUILD" = 1 ]; then
  step "build $IMAGE"
  if [ "$RUNTIME" = gvisor ]; then
    docker build -q --build-arg GVISOR=true -t "$IMAGE" "$ROOT" >/dev/null
  else
    docker build -q -t "$IMAGE" "$ROOT" >/dev/null
  fi
fi

kind get clusters 2>/dev/null | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER" --wait 120s
kubectl config use-context "kind-$CLUSTER" >/dev/null
kind load docker-image "$IMAGE" --name "$CLUSTER" >/dev/null
helm uninstall basera >/dev/null 2>&1 || true
kubectl delete pvc data-basera-0 --ignore-not-found --wait >/dev/null

cleanup() {
  pkill -f "port-forward svc/basera" 2>/dev/null || true
  if [ "$KEEP" != 1 ]; then kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true; fi
}
trap cleanup EXIT

step "helm install ($RUNTIME)"
t0=$(now)
helm install basera "$ROOT/deploy/helm/basera" --set runtime="$RUNTIME" \
  --set image.repository=basera --set image.tag=$TAG --set image.pullPolicy=Never \
  --set 'images.prefetch={docker.io/library/busybox:1.36}' >/dev/null
kubectl rollout status sts/basera --timeout=180s >/dev/null || fail "pod not ready"
out=$(kubectl exec basera-0 -- basera exec demo -- sh -c 'echo hello; uname -r')
t1=$(now)
echo "$out" | grep -qx hello || fail "exec printed: $out"
if [ "$RUNTIME" = gvisor ]; then echo "$out" | grep -q gvisor || fail "not running under gVisor: $out"; fi
python3 -c "print('MEASURE k8s runtime=$RUNTIME install_to_first_exec_s=%.1f' % ($t1 - $t0))"

step "image prefetch"
for _ in $(seq 60); do
  kubectl logs basera-0 | grep -q 'image prefetched' && break
  sleep 1
done
kubectl logs basera-0 | grep 'image prefetched' | grep -q busybox || fail "images.prefetch did not pull busybox"

step "isolation"
if kubectl exec basera-0 -- basera exec demo -- cat /etc/shadow >/dev/null 2>&1; then
  fail "an agent read /etc/shadow"
fi

step "remote API through the Service"
kubectl port-forward svc/basera 7878 9464 >/dev/null 2>&1 &
for _ in $(seq 50); do curl -s -o /dev/null localhost:9464/metrics && break; sleep 0.2; done
token=$(kubectl get secret basera-admin -o jsonpath='{.data.token}' | base64 -d)
if [ -x "$CLI" ]; then
  out=$(BASERA_TOKEN=$token "$CLI" --url http://localhost:7878 exec demo -- echo remote)
  [ "$out" = remote ] || fail "remote exec printed: $out"
  if BASERA_TOKEN=bsr_x_wrong "$CLI" --url http://localhost:7878 ps demo >/dev/null 2>&1; then
    fail "a bad token was accepted"
  fi
else
  echo "  skip  CLI checks ($CLI not built)"
fi
code=$(curl -s -o /dev/null -w '%{http_code}' localhost:7878/apis)
[ "$code" = 401 ] || fail "no token: expected 401, got $code"
# The port-forward may still be starting, so give the series a few seconds to show.
metric='^basera_tool_calls_total{tool="exec",outcome="ok"}'
for _ in $(seq 50); do curl -s localhost:9464/metrics | grep -q "$metric" && break; sleep 0.2; done
curl -s localhost:9464/metrics | grep -q "$metric" \
  || fail "metrics missing tool calls: $(curl -s localhost:9464/metrics | grep -c '^basera_') basera_ series"
pkill -f "port-forward svc/basera" || true

step "workspace survives a pod restart"
kubectl exec basera-0 -- basera exec demo -- sh -c 'echo kept > /workspace/f'
kubectl delete pod basera-0 --wait >/dev/null
kubectl rollout status sts/basera --timeout=180s >/dev/null || fail "pod not ready after restart"
out=$(kubectl exec basera-0 -- basera exec demo -- cat /workspace/f)
[ "$out" = kept ] || fail "workspace after restart: $out"

step "helm upgrade keeps the admin token"
helm upgrade basera "$ROOT/deploy/helm/basera" --reuse-values --set agents.idleTimeout=2m >/dev/null
[ "$(kubectl get secret basera-admin -o jsonpath='{.data.token}' | base64 -d)" = "$token" ] \
  || fail "the admin token changed on upgrade"

echo "k8s smoke ($RUNTIME): passed"

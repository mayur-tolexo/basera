#!/usr/bin/env bash
# Renders the Helm chart and checks where the control plane lands: the bundled Postgres prefers
# nodes without chunks unless an affinity is given; the routers get no such default.
#
#   scripts/chart-test.sh
#
# Needs helm.
set -euo pipefail

CHART=$(cd "$(dirname "$0")/.." && pwd)/deploy/helm/basera
CLUSTER=(--set mode=cluster --set postgres.bundled=true --set cluster.quickstartPool.enabled=true)

render() { helm template t "$CHART" "${CLUSTER[@]}" "$@"; }
avoiding() {
  local t=$1 out; shift
  # Runs in a command substitution, where a failed render would otherwise read as no match.
  out=$(render --show-only "templates/$t" "$@") || { echo "render failed"; return; }
  grep -c "podAntiAffinity" <<<"$out" || true
}
expect() {
  [ "$2" = "$3" ] || { echo "FAIL: $1: got $2, want $3"; exit 1; }
  echo "ok: $1"
}
node_affinity='{"nodeAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":{"nodeSelectorTerms":[{"matchExpressions":[{"key":"role","operator":"In","values":["control"]}]}]}}}'

expect "the routers get no chunk anti-affinity, so their spread decides" "$(avoiding router.yaml)" 0
expect "postgres avoids chunk nodes by default" "$(avoiding postgres.yaml)" 1
out=$(render --show-only templates/postgres.yaml)
expect "the default is preferred, against chunk pods" \
  "$(grep -c "preferredDuringSchedulingIgnoredDuringExecution" <<<"$out")/$(grep -c "app.kubernetes.io/component: chunk" <<<"$out")" 1/1

expect "cluster.placement.affinity replaces postgres's default" \
  "$(avoiding postgres.yaml --set-json "cluster.placement.affinity=$node_affinity")" 0
expect "postgres.affinity replaces postgres's default" \
  "$(avoiding postgres.yaml --set-json "postgres.affinity=$node_affinity")" 0
out=$(render --show-only templates/postgres.yaml --set cluster.placement.nodeSelector.role=control --set postgres.nodeSelector.disk=ssd)
expect "postgres.nodeSelector replaces cluster.placement's" "$(grep -c "disk: ssd" <<<"$out")/$(grep -c "role: control" <<<"$out")" 1/0
out=$(render --show-only templates/postgres.yaml --set cluster.placement.nodeSelector.role=control)
expect "postgres falls back to cluster.placement.nodeSelector" "$(grep -c "role: control" <<<"$out")" 1
out=$(render --show-only templates/router.yaml --set-json "cluster.placement.affinity=$node_affinity")
expect "the routers get the affinity given" "$(grep -c "key: role" <<<"$out")" 1
out=$(render --show-only templates/postgres.yaml --set-json "postgres.affinity=$node_affinity")
expect "postgres gets the affinity given" "$(grep -c "key: role" <<<"$out")" 1

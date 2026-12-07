#!/usr/bin/env bash
# End-to-end test in kind with the real shim; only the inference server is a mock.
#   ./test.sh         create cluster (if needed), deploy, run tests
#   ./test.sh clean   remove the test resources (keeps the cluster)
set -euo pipefail
cd "$(dirname "$0")"
CLUSTER="${CLUSTER:-sandman}"
export CLUSTER
K="kubectl --context kind-$CLUSTER"

if [[ "${1:-}" == clean ]]; then
  $K delete -f test.yaml --ignore-not-found
  $K delete -f deploy/proxy.yaml -f deploy/rbac.yaml --ignore-not-found
  exit 0
fi

echo "== cluster"
if ! kind get clusters | grep -qx "$CLUSTER"; then
  make -C shim kind
fi

$K apply -f shim/runtimeclass.yaml

echo "== build shim and copy it into the kind node"
make -C shim dev

echo "== build + load proxy image"
docker build -t sandman-proxy:dev proxy
kind load docker-image sandman-proxy:dev --name "$CLUSTER"

echo "== deploy proxy"
$K apply -f deploy/rbac.yaml -f deploy/proxy.yaml
$K rollout restart deploy/sandman-proxy
$K rollout status deploy/sandman-proxy --timeout=180s

echo "== client pod (runtimeClass sandman)"
$K delete pod curler --ignore-not-found --wait
$K apply -f test.yaml
$K wait --for=condition=Ready pod/curler --timeout=120s
UID_=$($K get pod curler -o jsonpath='{.metadata.uid}')
echo "== control socket on node"
docker exec $CLUSTER-control-plane ls -l "/run/sandman/$UID_.sock"
sleep 2

# skip pods of the previous replica set that are still terminating
PROXY_IP=$($K get pods -l app=sandman-proxy -o go-template='{{range .items}}{{if not .metadata.deletionTimestamp}}{{.status.podIP}}{{end}}{{end}}')
PROXY="http://$PROXY_IP:8000"
req() { $K exec curler -- curl -sS -m 120 -w '\n[http %{http_code}, %{time_total}s]\n' "$@"; }

echo "== non-streaming (container frozen ~45s)"
req -X POST "$PROXY/v1/chat/completions" -H 'Content-Type: application/json' \
  -d '{"model":"mock","stream":false}'
sleep 2

echo "== streaming (container frozen ~45s, until [DONE])"
req -N -X POST "$PROXY/v1/chat/completions" -H 'Content-Type: application/json' \
  -d '{"model":"mock","stream":true}'
sleep 2

echo "== GET /v1/models (container must not freeze)"
req "$PROXY/v1/models"
sleep 2

echo "== upstream log"
$K logs deploy/sandman-proxy -c upstream
echo "== proxy log"
$K logs deploy/sandman-proxy -c proxy

echo "== heartbeat gaps > 30s in the client container (= frozen periods)"
GAPS=$($K exec curler -- cat /tmp/tick | awk 'NR>1 && $1-p>30 {printf "%.1f ", $1-p} {p=$1}')
echo "gaps: ${GAPS:-none}"

echo "== result"
N=$(wc -w <<<"$GAPS")
if [[ "$N" == 2 ]]; then
  echo "PASS: container was frozen exactly twice (the two generation requests)"
else
  echo "FAIL: expected 2 frozen periods, got $N"
  exit 1
fi

#!/usr/bin/env bash
# Memory footprint of N mock inference servers (each writes MEM_MIB of heap)
# while awake and while asleep, per sleep backend.
#   ./observe-mem.sh [backend...]   backends: freeze disk ramdisk (default: disk ramdisk)
#   ./observe-mem.sh clean          remove the mock-inference deployment
set -euo pipefail
cd "$(dirname "$0")"
CLUSTER="${CLUSTER:-sandman}"
NODE="$CLUSTER-control-plane"
K="kubectl --context kind-$CLUSTER"
# Backends mount/write below these node paths (see shim/backend.go).
declare -A DIRS=([disk]=/var/lib/sandman/checkpoints [ramdisk]=/run/sandman-ramdisk [freeze]=/nonexistent)

if [[ "${1:-}" == clean ]]; then
  $K delete -f deploy/mock-inference.yaml --ignore-not-found
  exit 0
fi
BACKENDS=("$@")
[[ ${#BACKENDS[@]} -eq 0 ]] && BACKENDS=(disk ramdisk)

node() { docker exec "$NODE" sh -c "$*"; }
node_used_mib() { node "awk '/MemTotal/{t=\$2} /MemAvailable/{a=\$2} END{printf \"%d\", (t-a)/1024}' /proc/meminfo"; }
store_mib() { node "du -sm ${DIRS[$1]} 2>/dev/null | cut -f1" || echo 0; }

# running mock containers and their summed working set, from the CRI
mock_stats() {
  node "crictl stats --output json 2>/dev/null" | python3 -c '
import json, sys
rows = []
for s in json.load(sys.stdin).get("stats", []):
    a = s["attributes"]
    if a["metadata"]["name"] == "mock" and a["labels"].get("io.kubernetes.pod.name", "").startswith("mock-inference"):
        rows.append(int(s.get("memory", {}).get("workingSetBytes", {}).get("value", 0)) / 2**20)
print(f"{len(rows)} running containers, working set {sum(rows):.0f} MiB")
'
}
restarts() { live '(index .status.containerStatuses 0).restartCount' | awk '{s+=$1} END{print s+0}'; }
# live pods only: skip ones of the previous replica set that are still terminating
live() { $K get pods -l app=mock-inference -o go-template="{{range .items}}{{if not .metadata.deletionTimestamp}}{{$1}}{{\"\\n\"}}{{end}}{{end}}"; }
pod_uids() { live .metadata.uid; }
each_pod() { # each_pod <command>
  local start=$SECONDS
  for uid in $(pod_uids); do node "ctl /run/sandman/$uid.sock $1" >/dev/null; done
  echo "  $1 of all pods took $((SECONDS - start))s"
}
report() { echo "  $1: $(mock_stats); node in use $(node_used_mib) MiB; store $(store_mib "$2") MiB; restarts $(restarts)"; }

echo "== build ctl and copy into node"
(cd tools/ctl && CGO_ENABLED=0 go build -o ctl .) && docker cp tools/ctl/ctl "$NODE:/usr/local/bin/ctl"
make -C shim dev >/dev/null

echo "== client pod for probing"
$K apply -f test.yaml >/dev/null
$K wait --for=condition=Ready pod/curler --timeout=120s >/dev/null

echo "== deploy mock inference servers"
$K apply -f deploy/proxy.yaml >/dev/null   # refresh the ConfigMap
$K apply -f deploy/mock-inference.yaml
$K rollout restart deploy/mock-inference >/dev/null
$K rollout status deploy/mock-inference --timeout=300s
until [[ $($K get pods -l app=mock-inference --no-headers | wc -l) -eq 10 ]]; do sleep 2; done # old replicas gone
sleep 20 # ballast written, stats settled

for b in "${BACKENDS[@]}"; do
  echo "== backend: $b"
  node "mkdir -p /etc/sandman && echo backend=$b > /etc/sandman/config"
  report "awake" "$b"
  each_pod sleep
  sleep 5
  report "asleep" "$b"
  each_pod unsleep
  sleep 10
  report "awake again" "$b"
  # still serving?
  OK=$(live .status.podIP |
    while read -r ip; do $K exec curler -- curl -s -m 5 "http://$ip:9000/v1/models" 2>/dev/null; done | grep -c '"mock"' || true)
  echo "  $OK/10 mock servers answer after wake-up"
done

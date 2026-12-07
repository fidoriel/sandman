#!/usr/bin/env bash
# ./multi.sh record|sleep|nosleep     10 challenges against the cache proxy (cachesim)
#   record : proxy does not sleep, cachesim records (CACHE_MODE=auto), the challenges run one after another
#   sleep  : proxy sleeps the pods (disk backend), cachesim replays (CACHE_MODE=replay), all pods are created at once
#   nosleep: like sleep, but the proxy does not sleep or resize: pods that do not fit wait Pending
# The pods request 2Gi (agent.yaml), the node has ~5.5Gi allocatable: only two fit at a time unless they sleep.
# Env: PROBLEMS (space separated), MAX_TURNS (15), MODEL_NAME, TIMEOUT (seconds, 5400), OUT, SLEEP_DELAY (proxy SANDMAN_SLEEP_DELAY, 0s)
set -uo pipefail
cd "$(dirname "$0")"
PHASE="${1:?record|sleep|nosleep}"
K="kubectl --context kind-${CLUSTER:-sandman}"
PROBLEMS="${PROBLEMS:-putnam_1962_a1 putnam_1964_a1 putnam_1965_a1 putnam_1966_a1 putnam_1967_a1 putnam_1968_a1 putnam_1969_a1 putnam_1970_a1 putnam_1971_a1 putnam_1972_a1}"
OUT="${OUT:-results/putnam-multi-$PHASE-$(date +%Y%m%d-%H%M%S)}"
mkdir -p "$OUT"
export MODEL_API_KEY="$($K get secret model-api -o jsonpath='{.data.key}' | base64 -d)"
export MODEL_NAME="${MODEL_NAME:-mistral-large-4-0}" MAX_TURNS="${MAX_TURNS:-15}" KEEP=1
export MODEL_URL=http://sandman-proxy.default:8000/v1

case $PHASE in record) SLEEP=false MODE=auto;; sleep) SLEEP=true MODE=replay;; nosleep) SLEEP=false MODE=replay;; *) echo "bad phase"; exit 2;; esac
docker exec "${CLUSTER:-sandman}-control-plane" sh -c 'echo backend=disk > /etc/sandman/config'
$K set env deploy/cachesim CACHE_MODE=$MODE >/dev/null
$K set env deploy/sandman-proxy-remote SANDMAN_SLEEP=$SLEEP SANDMAN_SLEEP_DELAY="${SLEEP_DELAY:-0s}" >/dev/null
# fresh pods: their logs then hold only this run (an env value that does not change would not restart them)
$K rollout restart deploy/cachesim deploy/sandman-proxy-remote >/dev/null
$K rollout status deploy/cachesim --timeout=120s >/dev/null
$K rollout status deploy/sandman-proxy-remote --timeout=120s >/dev/null
until [[ $($K get pods -l app=sandman-proxy --no-headers | wc -l) -eq 1 ]]; do sleep 2; done
$K delete pods -l app=agent --wait >/dev/null 2>&1

echo "phase=$PHASE problems=$(echo $PROBLEMS | wc -w) sleep_delay=${SLEEP_DELAY:-0s} out=$OUT"
START=$(date +%s); echo $START > "$OUT/start"
# sampler: pod phases, summed requests of non-finished pods, node memory
# requests_mib: spec requests (what the pods ask for, incl. a resize the node has not granted yet)
# allocated_mib: status allocatedResources (what the node actually granted)
echo "t,pending,running,done,requests_mib,allocated_mib,node_mem" > "$OUT/timeline.csv"
(
  while true; do
    $K get pods -l app=agent -o jsonpath='{range .items[*]}{.status.phase} {.spec.containers[0].resources.requests.memory} {.status.containerStatuses[0].allocatedResources.memory}{"\n"}{end}' 2>/dev/null |
      awk -v t="$(date +%s)" 'function mib(x,  u){if(x=="")return 0; u=x; gsub(/[0-9.]/,"",u); gsub(/[A-Za-z]/,"",x); if(u=="Gi")return x*1024; if(u=="Ki")return x/1024; if(u=="")return x/1048576; return x}
        {if($1=="Pending")p++; else if($1=="Running"){r++; s+=mib($2); a+=mib($3)} else d++} END{printf "%d,%d,%d,%d,%.1f,%.1f,", t, p, r, d, s, a}' >> "$OUT/timeline.csv"
    docker stats --no-stream --format '{{.MemUsage}}' "${CLUSTER:-sandman}-control-plane" 2>/dev/null | awk '{print $1}' >> "$OUT/timeline.csv" || echo >> "$OUT/timeline.csv"
    sleep 2
  done
) &
SAMPLER=$!
trap 'kill $SAMPLER 2>/dev/null' EXIT

if [[ $PHASE == record ]]; then
  for p in $PROBLEMS; do LOG="$OUT/$p.log" ./run-challenge.sh "$p" > "$OUT/$p.out" 2>&1; echo "exit=$?" >> "$OUT/$p.out"; echo "  $p done ($(( $(date +%s) - START ))s)"; done
else
  pids=()
  for p in $PROBLEMS; do LOG="$OUT/$p.log" ./run-challenge.sh "$p" > "$OUT/$p.out" 2>&1 & pids+=($!); done
  # run-challenge.sh waits for its pod; give up after TIMEOUT
  ( sleep "${TIMEOUT:-5400}"; kill "${pids[@]}" 2>/dev/null ) & WD=$!
  wait "${pids[@]}" 2>/dev/null; kill $WD 2>/dev/null
fi
END=$(date +%s); echo $END > "$OUT/end"
kill $SAMPLER 2>/dev/null
$K get pods -l app=agent -o json > "$OUT/pods.json"
$K logs deploy/sandman-proxy-remote | grep "generation request" > "$OUT/proxy.log" || true
$K logs deploy/sandman-proxy-remote | grep -i "error\|warn" > "$OUT/proxy.err" || true
$K logs deploy/cachesim > "$OUT/cachesim.log"
echo "makespan $((END - START))s -> $OUT"
python3 summarize.py "$OUT" | tee "$OUT/summary.txt"

#!/usr/bin/env bash
# N agents (each MEM_MIB of resident memory) make one 45s generation request each,
# at uniformly random times within WINDOW seconds. Records the memory over time.
#   ./load-test.sh [backend]     backend: none | freeze | disk | ramdisk (default: freeze)
#                                none = without sandman: plain runtime, proxy never sleeps
#   ./load-test.sh clean         remove agents and proxy
# Env: SPACING (10: agent i is dispatched at i*SPACING s; 0: random within WINDOW), SCHEDULE (random|pods), AGENTS (10), MEM_MIB (1024), WINDOW (45), RESIZE (true: in-place resize of the requests while asleep)
set -euo pipefail
cd "$(dirname "$0")"
CLUSTER="${CLUSTER:-sandman}"
NODE="$CLUSTER-control-plane"
K="kubectl --context kind-$CLUSTER"
BACKEND="${1:-freeze}"
AGENTS="${AGENTS:-10}"
MEM_MIB="${MEM_MIB:-1024}"
WINDOW="${WINDOW:-45}"
SPACING="${SPACING:-10}"   # seconds between two agents; 0: random times within WINDOW
RESIZE="${RESIZE:-true}"
SCHEDULE="${SCHEDULE:-random}"   # random: agents idle, requests spread over WINDOW | pods: baseline without sandman, pods created one after another that only run as capacity allows
GEN_SECONDS=45

if [[ "$BACKEND" == clean ]]; then
  $K delete -f deploy/agents.yaml -f deploy/agent-script.yaml --ignore-not-found
  $K delete pods -l app=agent --ignore-not-found
  $K delete -f deploy/proxy.yaml -f deploy/rbac.yaml --ignore-not-found
  exit 0
fi

OUT="results/$BACKEND$([[ $SCHEDULE == pods ]] && echo -pods || true)-$(date +%Y%m%d-%H%M%S)"
mkdir -p "$OUT"

echo "== build shim and proxy, deploy proxy"
make -C shim dev >/dev/null
if [[ "$BACKEND" == disk || "$BACKEND" == ramdisk ]]; then make -C shim node >/dev/null; fi
# VM limit: 4 GiB for the whole node, and Kubernetes reports the pod share of it
make -C shim limit
SLEEP=true; RUNTIME_LINE=''
if [[ "$BACKEND" == none ]]; then SLEEP=false; RUNTIME_LINE='/runtimeClassName: sandman/d'; fi
docker build -q -t sandman-proxy:dev proxy >/dev/null
kind load docker-image sandman-proxy:dev --name "$CLUSTER" >/dev/null
$K apply -f shim/runtimeclass.yaml -f deploy/rbac.yaml >/dev/null
sed -e "s/SANDMAN_SLEEP, value: \"true\"/SANDMAN_SLEEP, value: \"$SLEEP\"/" -e "s/SANDMAN_RESIZE, value: \"true\"/SANDMAN_RESIZE, value: \"$RESIZE\"/" deploy/proxy.yaml | $K apply -f - >/dev/null
$K rollout restart deploy/sandman-proxy >/dev/null
$K rollout status deploy/sandman-proxy --timeout=180s >/dev/null
until [[ $($K get pods -l app=sandman-proxy --no-headers | wc -l) -eq 1 ]]; do sleep 2; done
PROXY_IP=$($K get pods -l app=sandman-proxy -o jsonpath='{.items[0].status.podIP}')

echo "== backend: $BACKEND"
if [[ "$BACKEND" != none ]]; then
  docker exec "$NODE" sh -c "mkdir -p /etc/sandman && echo backend=$BACKEND > /etc/sandman/config"
fi

echo "== deploy $AGENTS agents ($([[ $SCHEDULE == pods ]] && echo "pods created one after another every ${SPACING}s, started as capacity allows" || echo "requests every ${SPACING}s (0: random within ${WINDOW}s)"))"
$K delete -f deploy/agents.yaml --ignore-not-found --wait >/dev/null
$K delete deploy agents --ignore-not-found --wait >/dev/null   # left by older versions
$K delete pods -l app=agent --ignore-not-found --wait >/dev/null
$K apply -f deploy/agent-script.yaml >/dev/null
START_AT=$(( $(date +%s) + 60 ))
if (( SPACING > 0 )); then SPAN=$(( (AGENTS - 1) * SPACING )); else SPAN=$WINDOW; fi
AGENT_WINDOW=$WINDOW   # pods of the baseline are created at their time and work at once
if [[ "$SCHEDULE" == pods ]]; then AGENT_WINDOW=0; fi
SUBST=(-e "$RUNTIME_LINE" -e "s|__WAKE_MEM__|$((MEM_MIB + 32))Mi|" -e "s|__PROXY_URL__|http://$PROXY_IP:8000|"
       -e "s|MEM_MIB, value: \"1024\"|MEM_MIB, value: \"$MEM_MIB\"|" -e "s|WINDOW_SECONDS, value: \"[0-9]*\"|WINDOW_SECONDS, value: \"$AGENT_WINDOW\"|")
if [[ "$SCHEDULE" != pods ]]; then SUBST+=(-e "s|SPACING_SECONDS, value: \"[0-9]*\"|SPACING_SECONDS, value: \"$SPACING\"|"); fi
if [[ "$SCHEDULE" == pods ]]; then
  # No sandman: the pods do not exist yet. They are created below, one after
  # another at uniformly random times, and start working when they run.
  START_AT=$(date +%s)
else
  sed "${SUBST[@]}" -e "s|__START_AT__|$START_AT|; s|replicas: 10|replicas: $AGENTS|" deploy/agents.yaml | $K apply -f - >/dev/null
  $K rollout status statefulset/agents --timeout=300s >/dev/null
  until [[ $($K get pods -l app=agent --no-headers | wc -l) -eq $AGENTS ]]; do sleep 2; done
  echo "   $AGENTS agent pods ready, requests start in $(( START_AT - $(date +%s) ))s"
fi

# Summed memory requests of the agents as Kubernetes sees them (host side), and
# how many pods wait to be scheduled.
echo "t,requests_mib,pending" > "$OUT/requests.csv"
(
  while true; do
    $K get pods -l app=agent -o jsonpath='{range .items[*]}{.status.phase} {.spec.containers[0].resources.requests.memory}{"\n"}{end}' 2>/dev/null |
      awk -v t="$(date +%s)" '$1=="Succeeded"||$1=="Failed"{next} {if($1=="Pending")p++; v=$2; u=v; gsub(/[0-9.]/,"",u); gsub(/[A-Za-z]/,"",v); if(u=="Gi")v*=1024; else if(u=="Ki")v/=1024; else if(u=="")v/=1048576; s+=v} END{printf "%d,%.2f,%d\n", t, s, p}' >> "$OUT/requests.csv"
    sleep 2
  done
) &
REQ_SAMPLER=$!

# pods mode: create the pods one after another at uniformly random times
CREATOR=""
if [[ "$SCHEDULE" == pods ]]; then
  if (( SPACING > 0 )); then
    OFFSETS=$(python3 -c "print(' '.join(str(i * $SPACING) for i in range($AGENTS)))")
  else
    OFFSETS=$(python3 -c "import random; print(' '.join('%.2f' % x for x in sorted(random.uniform(0, $WINDOW) for _ in range($AGENTS))))")
  fi
  echo "   creating $AGENTS pods at offsets (s): $OFFSETS"
  (
    prev=0; i=0
    for off in $OFFSETS; do
      sleep "$(python3 -c "print(max(0, $off - $prev))")"; prev=$off; i=$((i + 1))
      sed "${SUBST[@]}" -e "s|__START_AT__|$START_AT|; s|__NAME__|agent-$((i - 1))|" deploy/agents-pod.yaml | $K apply -f - >/dev/null
    done
  ) &
  CREATOR=$!
fi

# Sampler runs inside the node: one line per second.
if [[ "$SCHEDULE" == pods ]]; then
  # as many at a time as fit on the node (2 with 1 GiB each in the 4 GiB node)
  DURATION=$(( SPAN + ((AGENTS + 1) / 2) * (GEN_SECONDS + 10) + 90 ))
else
  DURATION=$(( START_AT - $(date +%s) + SPAN + GEN_SECONDS + 90 ))
fi
echo "== sampling for ${DURATION}s"
docker exec "$NODE" sh -c "
echo t,node_used_mib,agent_mib,agents_running,store_mib > /tmp/timeline.csv
end=\$((\$(date +%s) + $DURATION))
while [ \$(date +%s) -lt \$end ]; do
  t=\$(date +%s)
  used=\$(awk '/MemTotal/{t=\$2} /MemAvailable/{a=\$2} END{printf \"%d\", (t-a)/1024}' /proc/meminfo)
  read ws n <<EOF
\$(crictl stats 2>/dev/null | tr -d '\033' | awk '\$2==\"agent\"{v=\$4; u=v; gsub(/[0-9.]/,\"\",u); gsub(/[A-Za-z]/,\"\",v); if(u==\"GB\")v*=1024; else if(u==\"kB\")v/=1024; else if(u==\"B\")v/=1048576; s+=v; c++} END{printf \"%.1f %d\", s, c}')
EOF
  store=\$(du -sm /var/lib/sandman/checkpoints /run/sandman-ramdisk 2>/dev/null | awk '{s+=\$1} END{print s+0}')
  echo \$t,\$used,\${ws:-0},\${n:-0},\$store >> /tmp/timeline.csv
  sleep 1
done"
kill "$REQ_SAMPLER" 2>/dev/null || true
[[ -n "$CREATOR" ]] && wait "$CREATOR" || true
docker exec "$NODE" cat /tmp/timeline.csv > "$OUT/timeline.csv"
echo "$START_AT" > "$OUT/start_at"
$K logs deploy/sandman-proxy -c proxy | grep "generation request" > "$OUT/proxy.log" || true
$K logs -l app=agent --prefix --tail=-1 > "$OUT/agents.log" 2>&1 || true

echo "== per-request latency (proxy view, ms; upstream is ${GEN_SECONDS}000)"
python3 - "$OUT/proxy.log" <<'PY'
import re, sys
rows = [dict(re.findall(r"(\w+)=(\S+)", l)) for l in open(sys.argv[1])]
if not rows:
    print("  none (proxy does not sleep, nothing to log)"); sys.exit(0)
def col(k): return sorted(int(r[k]) for r in rows)
print(f"  requests: {len(rows)}")
for k in ("sleep_ms", "unsleep_ms", "total_ms"):
    v = col(k); print(f"  {k:<11} min {v[0]:>6}  median {v[len(v)//2]:>6}  max {v[-1]:>6}")
PY
echo "== agent-side check: response and memory intact after wake-up?"
python3 - "$OUT/agents.log" "$AGENTS" <<'PY' | tee "$OUT/summary.txt"
import re, sys
lines = open(sys.argv[1]).read().splitlines()
n = int(sys.argv[2])
done = [l for l in lines if "request done" in l]
failed = [l for l in lines if "request FAILED" in l]
ok = [l for l in done if "status=200" in l and "body_ok=True" in l and "ballast_ok=True" in l]
print(f"  agents: {n}, completed: {len(done)}, failed: {len(failed)}")
print(f"  status 200 + body correct + ballast intact: {len(ok)}/{n}")
ts = lambda pat: [float(m.group(1)) for l in lines for m in [re.search(pat, l)] if m]
starts, dones = ts(r"\] (\d+\.\d+) \S+ request start"), ts(r"\] (\d+\.\d+) \S+ request done")
lats = ts(r"latency=(\d+\.\d+)s")
if starts and dones and lats:
    print(f"  total duration (first request start -> last request done): {max(dones) - min(starts):.1f}s")
    print(f"  request latency in the agent: mean {sum(lats)/len(lats):.2f}s, min {min(lats):.2f}s, max {max(lats):.2f}s")
for l in failed + [l for l in done if l not in ok]:
    print("  !", l[:220])
sys.exit(0 if len(ok) == n else 1)
PY
echo "== results in $OUT"

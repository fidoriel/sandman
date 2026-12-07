#!/usr/bin/env bash
# ./run-challenge.sh putnam_1962_a1     env: MODEL_URL (required), MODEL_NAME, MODEL_API_KEY, MAX_TURNS, IMAGE, CLUSTER, PROMPT (file), KEEP=1, LOG (file, default: stdout)
# Creates the ConfigMap with the challenge file, templates agent.yaml, waits for the pod and
# exits with its exit code: 0 = compiles and proves the theorem, 1 = not.
set -euo pipefail
cd "$(dirname "$0")"
T="$1"; NAME=$(echo "$T" | tr '_' '-' | tr 'A-Z' 'a-z')
K="kubectl --context kind-${CLUSTER:-sandman}"
: "${MODEL_URL:?set MODEL_URL, e.g. http://sandman-proxy.default:8000/v1}"
IMAGE="${IMAGE:-putnam-agent:dev}"
# the key goes into a Secret, never into the pod spec or the log
$K create secret generic model-api --from-literal=key="${MODEL_API_KEY:-}" --dry-run=client -o yaml | $K apply -f - >/dev/null
$K create configmap "challenge-$NAME" --from-file=problem.lean="PutnamBench/lean4/src/$T.lean" --dry-run=client -o yaml | $K apply -f - >/dev/null
if [[ -n "${PROMPT:-}" ]]; then $K create configmap prompt --from-file=prompt.md="$PROMPT" --dry-run=client -o yaml | $K apply -f - >/dev/null; fi
$K delete pod "agent-$NAME" --ignore-not-found --wait >/dev/null
sed -e "s|__NAME__|$NAME|g" -e "s|__IMAGE__|$IMAGE|" -e "s|__MODEL_URL__|$MODEL_URL|" -e "s|__MODEL_NAME__|${MODEL_NAME:-mistralai/Leanstral-1.5-119B-A6B}|" -e "s|__MAX_TURNS__|${MAX_TURNS:-30}|" agent.yaml | $K apply -f - >/dev/null
until [[ $($K get pod "agent-$NAME" -o jsonpath='{.status.phase}') =~ ^(Succeeded|Failed)$ ]]; do sleep 5; done
if [[ -n "${LOG:-}" ]]; then $K logs "agent-$NAME" -c agent > "$LOG"; echo "log: $LOG ($(wc -l < "$LOG") lines)"; else $K logs "agent-$NAME" -c agent; fi
code=$($K get pod "agent-$NAME" -o jsonpath='{.status.containerStatuses[0].state.terminated.exitCode}')
[[ -n "${KEEP:-}" ]] || $K delete pod "agent-$NAME" --wait=false >/dev/null
exit "$code"

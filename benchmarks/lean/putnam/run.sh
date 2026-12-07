#!/usr/bin/env bash
# ./run.sh <task-name> [command...]   e.g. ./run.sh putnam_1962_a1 bash
# PROMPT=path/to/prompt.md mounts the prompt at /task/prompt.md. Mounts only that task (read-only) and a work dir. The agent writes /work/solution.lean.
set -euo pipefail
cd "$(dirname "$0")"
T="$1"; shift
mkdir -p "work/$T"; cp -n "PutnamBench/lean4/src/$T.lean" "work/$T/solution.lean"
PROMPT_MOUNT=(); [[ -n "${PROMPT:-}" ]] && PROMPT_MOUNT=(-v "$(realpath "$PROMPT"):/task/prompt.md:ro")
docker run --rm -it --memory "${MEM:-4g}" --cpus "${CPUS:-2}" --pids-limit 512 \
  -v "$PWD/PutnamBench/lean4/src/$T.lean:/task/problem.lean:ro" -v "$PWD/work/$T:/work" "${PROMPT_MOUNT[@]}" \
  putnam-lean "${@:-bash}"

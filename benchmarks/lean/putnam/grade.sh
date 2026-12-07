#!/usr/bin/env bash
# ./grade.sh <task-name>: check work/<task>/solution.lean against the original task, in a fresh container.
set -euo pipefail
cd "$(dirname "$0")"
T="$1"
docker run --rm --network none --memory 4g \
  -v "$PWD/PutnamBench/lean4/src/$T.lean:/task/problem.lean:ro" -v "$PWD/work/$T/solution.lean:/work/solution.lean:ro" \
  putnam-lean check.py /task/problem.lean /work/solution.lean

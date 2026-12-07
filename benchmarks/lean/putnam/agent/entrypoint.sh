#!/usr/bin/env bash
# Runs Mistral Vibe (own agent "putnam" with the built-in Lean system prompt) on /task/problem.lean, then checks the result.
# exit 0: the solution compiles and proves the theorem, exit 1: otherwise.
# Env: MODEL_URL (OpenAI-compatible base URL, e.g. http://sandman-proxy:8000/v1)
#      MODEL_NAME (default mistralai/Leanstral-1.5-119B-A6B), MAX_TURNS (optional)
#      CHALLENGE (optional): name of the challenge, appended to the prompt. The prompt is otherwise the same for
#      every challenge, which the cache proxy (cachesim, KEY_MODE=trajectory) needs to tell the runs apart.
set -uo pipefail
: "${MODEL_URL:?set MODEL_URL}"
MODEL_NAME="${MODEL_NAME:-mistralai/Leanstral-1.5-119B-A6B}"
PROMPT_FILE=/task/prompt.md; [[ -f $PROMPT_FILE ]] || PROMPT_FILE=/etc/agent-prompt.md

export RUST_BACKTRACE=full
cd /project
cp /task/problem.lean solution.lean

mkdir -p ~/.vibe/agents
sed -e "s|__MODEL_URL__|$MODEL_URL|" -e "s|__MODEL_NAME__|$MODEL_NAME|g" /etc/putnam.toml > ~/.vibe/agents/putnam.toml

# Vibe in programmatic mode (auto-approves tools). Everything goes to stdout: the event stream, then export.json (tokens, cost, stop reason).
vibe --output streaming --output-dir /tmp/vibe-export ${MAX_TURNS:+--max-turns "$MAX_TURNS"} -p "$(cat "$PROMPT_FILE")${CHALLENGE:+$'\n\nChallenge: '$CHALLENGE}" || echo "vibe exited with $?"

echo "== vibe logs"
for f in $(find ~/.vibe/logs -maxdepth 1 -type f 2>/dev/null); do echo "-- $f"; tail -n 60 "$f"; done

echo "== export.json"
cat /tmp/vibe-export/export.json 2>/dev/null || echo "(no export.json)"
echo

echo "== check"
timeout 150 python3 /usr/local/bin/check.py /task/problem.lean /project/solution.lean

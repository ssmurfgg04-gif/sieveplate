#!/usr/bin/env bash
# Block until every workflow run for <branch> <sha> finishes, then print a
# compact summary: one line per workflow, plus failing tests / panics only.
# One tool call instead of many polling turns (each turn resends the whole
# agent context). Usage: tools/ci_wait.sh <branch> <sha> [max_minutes=55]
set -u
B=$1; S=$2; MAX=${3:-55}; R=ssmurfgg04-gif/sieveplate
DIR=$(cd "$(dirname "$0")" && pwd)
end=$((SECONDS + MAX*60))
sleep 20   # let workflows register after a push
while :; do
  out=$(python3 "$DIR/ci_status.py" "$B" "$S")
  echo "$out" | grep -q '^ALL_DONE' && break
  [ $SECONDS -ge $end ] && { echo "TIMEOUT after ${MAX}m"; echo "$out"; exit 2; }
  # gh run watch blocks cheaply on one unfinished run, then we re-check
  id=$(echo "$out" | grep -v ' completed ' | grep -o 'run=[0-9]*' | head -1 | cut -d= -f2)
  if [ -n "$id" ]; then timeout $(( end - SECONDS > 0 ? end - SECONDS : 1 )) gh run watch "$id" -R "$R" --interval 30 >/dev/null 2>&1; else sleep 30; fi
done
echo "$out"
for id in $(echo "$out" | grep ' failure ' | grep -o 'run=[0-9]*' | cut -d= -f2); do
  echo "--- failures in run $id:"
  gh run view "$id" -R "$R" --log-failed 2>/dev/null | sed 's/^[^\t]*\t[^\t]*\t[^ ]* //' \
    | grep -E -- '---- |panicked at|FAILED|^error(\[|:)|##\[error\]' | head -25
done

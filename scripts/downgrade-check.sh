#!/usr/bin/env bash
# Going back to 1.0.0 after a compaction, which leaves a checkpoint of all
# cells:
#   scripts/downgrade-check.sh <1.0.0-sieve> <new-sieve>
# With few cells it is in the old form, and 1.0.0 opens the directory. With
# many it is in segments, which 1.0.0 cannot read: it must say that the data
# is too new, and not stop on a decode error.
set -euo pipefail
OLD=$(readlink -f "$1"); NEW=$(readlink -f "$2")
W=$(mktemp -d); trap 'rm -rf "$W"' EXIT
cd "$W"

# spec <cells>
spec() {
  printf '[system]\nname = "down"\n'
  for i in $(seq 1 "$1"); do
    printf '\n[[cell]]\nname = "c%s"\nvat = "core"\ntemplate = "builtin:counter"\npersist_on_turn = true\n' "$i"
  done
}
# run <sieve> <dir>: start it, stop it with Ctrl-C once it is up
run() {
  "$1" run -f "$2/s.toml" --root "$2/data" > "$2/out" 2>&1 &
  local pid=$!
  for _ in $(seq 1 300); do
    grep -q running "$2/out" && break
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
  done
  kill -INT "$pid" 2>/dev/null || true
  wait "$pid"
}
format() { python3 -c "import json,sys; print(json.load(open(sys.argv[1]))['format'])" "$1/data/FORMAT"; }

for n in 20 400; do
  mkdir "$n"; spec "$n" > "$n/s.toml"
  run "$NEW" "$n" || { cat "$n/out"; exit 1; }
  "$NEW" store compact --root "$n/data" | head -1
  echo "$n cells: format $(format "$n")"
done
[ "$(format 20)" = 2 ] && [ "$(format 400)" = 3 ]

run "$OLD" 20 || { cat 20/out; echo "1.0.0 did not open a directory of 20 cells"; exit 1; }
if run "$OLD" 400; then
  cat 400/out; echo "1.0.0 opened a checkpoint it cannot read"; exit 1
fi
grep "reads up to format" 400/out || { cat 400/out; exit 1; }
run "$NEW" 400 || { cat 400/out; echo "the new build does not open its own data"; exit 1; }
echo "DOWNGRADE OK"

#!/usr/bin/env bash
set -euo pipefail

ROOT="${1:-/tmp/sieveplate-solar-pilot}"
ASSETS="${2:-200}"
DAYS="${3:-20}"
EVERY="${4:-5}"

echo "== Sieveplate solar pilot =="
echo "root=$ROOT assets=$ASSETS days=$DAYS checkpoint_every=$EVERY"
rm -rf "$ROOT"

cargo build --release -p sieveplate-ctl --example solar

./target/release/examples/solar run "$ROOT" "$ASSETS" "$DAYS" "$EVERY" > /tmp/solar-pilot-run.log 2>&1 &
PID=$!

for i in $(seq 1 120); do
  if [ -f "$ROOT/checkpoint.json" ]; then
    echo "checkpoint found; killing process to simulate crash"
    sleep 1
    kill -9 "$PID" 2>/dev/null || true
    wait "$PID" 2>/dev/null || true
    break
  fi
  if ! kill -0 "$PID" 2>/dev/null; then
    wait "$PID" || true
    break
  fi
  sleep 1
done

if kill -0 "$PID" 2>/dev/null; then
  kill -9 "$PID" 2>/dev/null || true
  wait "$PID" 2>/dev/null || true
fi

echo "== recover =="
./target/release/examples/solar recover "$ROOT" "$ASSETS"
echo "== done =="

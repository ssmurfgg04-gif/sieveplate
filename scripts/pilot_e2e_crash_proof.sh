#!/usr/bin/env bash
set -euo pipefail

# End-to-end proof (one script):
# many small durable actors/devices, crash-safe, can sleep/wake, isolated, one host can hold a lot.
#
# Phases:
# 1) create N devices, send durable pipelined telemetry, checkpoint manifest, evict, shutdown
# 2) restart, restore from manifest, verify exact totals (sleep/wake + restart restore)
# 3) durable crash probe: kill -9 mid-telemetry repeatedly, restart, verify no torn values

ROOT="${1:-/tmp/sp-e2e-proof}"
DEVICES="${2:-1000}"
MSGS="${3:-10000}"
CONC="${4:-128}"
CRASH_ITERS="${5:-5}"

rm -rf "$ROOT"
mkdir -p "$ROOT"

cargo build --release -p sieveplate-engine --example device_gateway
cargo build --release -p sieveplate-engine --example durable_crash_probe

GW=./target/release/examples/device_gateway
PROBE=./target/release/examples/durable_crash_probe

echo "== phase 1: create + durable pipelined telemetry + checkpoint =="
$GW run "$ROOT/gw" "$DEVICES" "$MSGS" "$CONC"

echo "== checkpoint manifest =="
wc -l "$ROOT/gw/manifest.tsv"
TOTAL_BEFORE=$(awk -F'\t' '{s+=$3} END{print s+0}' "$ROOT/gw/manifest.tsv")
echo "total_before=$TOTAL_BEFORE"

echo "== phase 2: restart + restore + verify exact totals =="
$GW verify "$ROOT/gw" "$DEVICES" "$TOTAL_BEFORE"

echo "== phase 3: kill mid-telemetry crash probe (no torn values) =="
for i in $(seq 1 "$CRASH_ITERS"); do
  echo "-- crash iter $i --"
  $PROBE run "$ROOT/probe" 100 200 32 1 >/tmp/sp-probe-run.log 2>&1 & PID=$!
  sleep 0.$(( (RANDOM % 5) + 1 ))
  kill -9 "$PID" 2>/dev/null || true
  wait "$PID" 2>/dev/null || true
  $PROBE verify "$ROOT/probe" 100 1 | tee -a "$ROOT/probe-verify.log"
done
BAD=$(grep -c "bad=[1-9]" "$ROOT/probe-verify.log" || true)
echo "crash_probe_bad=$BAD"
if [ "$BAD" != "0" ]; then
  echo "E2E CRASH PROOF FAILED: torn values"
  exit 2
fi

echo "== E2E PROOF OK =="
echo "devices=$DEVICES messages=$MSGS concurrency=$CONC crash_iters=$CRASH_ITERS total=$TOTAL_BEFORE"

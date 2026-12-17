#!/usr/bin/env bash
set -euo pipefail

# Local shard failover demo (simulates two machines sharing nothing except operator action).
# Shard 0 dies mid-run; we restart it from its own root and verify state.

BASE="${1:-/tmp/sieveplate-shard-failover}"
DEVICES="${2:-1000}"
MSGS="${3:-2000}"

rm -rf "$BASE"
mkdir -p "$BASE"

cargo build --release -p sieveplate-engine --example device_gateway

half=$((DEVICES/2))
msgs_half=$((MSGS/2))

echo "== shard 0 start =="
./target/release/examples/device_gateway run "$BASE/shard0" "$half" "$msgs_half" > "$BASE/shard0-run.log" 2>&1 &
P0=$!
echo "== shard 1 start =="
./target/release/examples/device_gateway run "$BASE/shard1" "$half" "$msgs_half" > "$BASE/shard1-run.log" 2>&1 &
P1=$!

# simulate shard 0 host failure during run
sleep 1
kill -9 "$P0" 2>/dev/null || true
wait "$P0" 2>/dev/null || true
echo "== shard 0 killed (simulated host loss) =="

wait "$P1"
echo "== shard 1 finished =="

echo "== shard 0 failover restart/verify =="
# killed mid-run: total may be lower than msgs_half (uncommitted in-flight turns lost)
# but state must be readable and not torn.
./target/release/examples/device_gateway verify "$BASE/shard0" "$half" 0 || {
  echo "shard 0 verify after kill failed"
  echo "showing shard 0 log tail:"
  tail -n 20 "$BASE/shard0-run.log" || true
  exit 1
}

echo "== shard 1 verify =="
./target/release/examples/device_gateway verify "$BASE/shard1" "$half" "$msgs_half"

echo "== shard failover demo ok =="

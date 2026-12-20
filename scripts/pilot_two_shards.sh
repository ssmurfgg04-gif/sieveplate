#!/usr/bin/env bash
set -euo pipefail

# Simple 2-shard proof: split device IDs across two independent Sieveplate hosts/roots.
# Each shard is independent (own store, own host process). This models separate machines.

BASE="${1:-/tmp/sieveplate-two-shards}"
DEVICES="${2:-2000}"
MSGS="${3:-4000}"

rm -rf "$BASE"
mkdir -p "$BASE"

cargo build --release -p sieveplate-engine --example device_gateway

half=$((DEVICES/2))
msgs_half=$((MSGS/2))

echo "== shard 0 =="
./target/release/examples/device_gateway run "$BASE/shard0" "$half" "$msgs_half" &
P0=$!
echo "== shard 1 =="
./target/release/examples/device_gateway run "$BASE/shard1" "$half" "$msgs_half" &
P1=$!

wait "$P0"
wait "$P1"

echo "== verify shard 0 =="
./target/release/examples/device_gateway verify "$BASE/shard0" "$half" "$msgs_half"
echo "== verify shard 1 =="
./target/release/examples/device_gateway verify "$BASE/shard1" "$half" "$msgs_half"

echo "== two-shard demo ok =="

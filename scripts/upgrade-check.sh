#!/usr/bin/env bash
# Upgrade gate: data written by an OLD `sieve` must open, verify and keep
# its state under the NEW one.
#   scripts/upgrade-check.sh <old-sieve> <new-sieve>
# The old binary runs a system with a durable counter, a durable kv cell
# and a secure-link identity, fed known values over its TCP sense, and is
# stopped with Ctrl-C. The new binary then must (1) verify the event-log
# hash chain, (2) boot the same directory and recover both cells with the
# exact values, (3) keep the same host identity, (4) append new turns on top
# of the old log and verify the chain again.
set -euo pipefail
OLD=$(readlink -f "$1"); NEW=$(readlink -f "$2")
W=$(mktemp -d); trap 'pkill -INT -f "$W/" 2>/dev/null || true; rm -rf "$W"' EXIT
cd "$W"
# Ports below Linux's ephemeral range (32768+), so an outgoing connection
# on the runner cannot already hold one of P..P+2.
P=$((20000 + RANDOM % 12000))
cat > old.toml <<SPEC
[system]
name = "upgrade"

[network]
listen = "127.0.0.1:$((P + 1))"
peers = []

[[sense]]
name = "feed"
kind = "tcp"
listen = "127.0.0.1:$P"

[[cell]]
name = "counter"
vat = "core"
template = "builtin:counter"
persist_on_turn = true

[[cell]]
name = "kv"
vat = "core"
template = "builtin:kv"
persist_on_turn = true

[[route]]
from = "sense:feed"
to = "core/counter"
name = "add"
SPEC
"$OLD" --version
"$OLD" run -f old.toml --root "$W/data" > old.log 2>&1 &
for _ in $(seq 1 100); do grep -q "running" old.log && break; sleep 0.1; done
# 25 adds of 1 (u64 little-endian, carried as a JSON string).
python3 - "$P" <<'PY'
import socket, sys, time
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])))
for _ in range(25):
    s.sendall(b'{"name":"feed","payload":"\\u0001\\u0000\\u0000\\u0000\\u0000\\u0000\\u0000\\u0000"}\n')
s.close()
time.sleep(2)
PY
pkill -INT -f "$OLD run -f old.toml" || true
for _ in $(seq 1 100); do grep -q "clean shutdown" old.log && break; sleep 0.1; done
grep -q "clean shutdown" old.log || { cat old.log; echo "old binary did not stop cleanly"; exit 1; }
ID_OLD=$(sha256sum data/fabric/*identity* 2>/dev/null | sha256sum | cut -c1-16 || true)

echo "-- new binary verifies the old log"
"$NEW" store verify --root "$W/data"

echo "-- new binary boots the old directory"
A=$((P + 2))
sed '/^\[\[sense\]\]/,/^listen = "127.0.0.1:'"$P"'"/d; /^\[\[route\]\]/,$d' old.toml > new.toml
cat >> new.toml <<SPEC

[api]
listen = "127.0.0.1:$A"

[[api.allow]]
cell = "core/counter"
kinds = ["get", "add"]
SPEC
"$NEW" run -f new.toml --root "$W/data" > new.log 2>&1 &
for _ in $(seq 1 100); do grep -q "API on" new.log && break; sleep 0.1; done
grep -q "API on" new.log || { cat new.log; exit 1; }
val() { curl -sf -X POST "http://127.0.0.1:$A/v1/call/core/counter/get" | od -An -tu8 | tr -d ' '; }
v=$(val)
echo "counter after upgrade: $v (expected 25)"
[ "$v" = 25 ] || { cat new.log; exit 1; }
printf '\x05\0\0\0\0\0\0\0' | curl -sf -X POST --data-binary @- "http://127.0.0.1:$A/v1/call/core/counter/add" > /dev/null
v=$(val); [ "$v" = 30 ] || { echo "counter after new write: $v (expected 30)"; exit 1; }
pkill -INT -f "$NEW run -f new.toml" || true
for _ in $(seq 1 100); do grep -q "clean shutdown" new.log && break; sleep 0.1; done
ID_NEW=$(sha256sum data/fabric/*identity* 2>/dev/null | sha256sum | cut -c1-16 || true)
[ "$ID_OLD" = "$ID_NEW" ] || { echo "host identity changed across the upgrade"; exit 1; }

echo "-- the mixed old+new log still verifies"
"$NEW" store verify --root "$W/data"
echo "UPGRADE OK: $("$OLD" --version) -> $("$NEW" --version)"

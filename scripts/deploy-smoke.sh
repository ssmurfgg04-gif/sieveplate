#!/usr/bin/env bash
# Smoke test of deploy/docker-compose.yml: three nodes + MinIO come up,
# writes go through any node, the owner of a cell is killed (SIGKILL) and
# another is stopped (SIGTERM), and the cell's value survives both.
set -euo pipefail
cd "$(dirname "$0")/../deploy"
export SIEVE_API_TOKEN=${SIEVE_API_TOKEN:-smoke-token-$(date +%s%N)}
C="docker compose -f docker-compose.yml"
trap '$C logs --tail 40 n1 n2 n3 || true; $C down -v || true' EXIT
$C up -d --build
auth=(-H "Authorization: Bearer $SIEVE_API_TOKEN")
ports=(7791 7792 7793)
for p in "${ports[@]}"; do
  for _ in $(seq 1 120); do curl -sf "http://127.0.0.1:$p/v1/ready" > /dev/null && break; sleep 1; done
  curl -sf "http://127.0.0.1:$p/v1/ready"
done
call() { # port kind [payload-file]
  curl -sf --location-trusted --retry 30 --retry-delay 1 --retry-all-errors -X POST "${auth[@]}" \
    ${3:+--data-binary @$3} "http://127.0.0.1:$1/v1/call/core/orders/$2"
}
printf '\x01\0\0\0\0\0\0\0' > /tmp/one
for i in 1 2 3; do call "${ports[$((i % 3))]}" add /tmp/one > /dev/null; done
get() { call "$1" get | od -An -tu8 | tr -d ' '; }
for p in "${ports[@]}"; do [ "$(get "$p")" = 3 ] || { echo "node $p disagrees"; exit 1; }; done
echo "3 writes, every node answers 3"
owner() { for i in 1 2 3; do
  s=$(curl -s -o /dev/null -w '%{http_code}' -X POST "${auth[@]}" "http://127.0.0.1:779$i/v1/call/core/orders/get")
  if [ "$s" = 200 ]; then echo "$i"; return 0; fi; done; return 1; }
o=$(owner); echo "owner: n$o"
curl -sf "${auth[@]}" "http://127.0.0.1:779$o/metrics" | grep -E "^sieveplate_(up|cluster_owned_cells)"
$C kill -s SIGKILL "n$o"
other=$(( o % 3 + 1 ))
t0=$(date +%s)
[ "$(get "779$other")" = 3 ] || { echo "value lost after SIGKILL"; exit 1; }
echo "after SIGKILL of n$o: value 3 on n$other ($(( $(date +%s) - t0 )) s)"
call "779$other" add /tmp/one > /dev/null
o2=$(owner)
$C stop -t 20 "n$o2"
last=$(for i in 1 2 3; do if [ "$i" != "$o" ] && [ "$i" != "$o2" ]; then echo "$i"; fi; done)
[ "$(get "779$last")" = 4 ] || { echo "value lost after SIGTERM"; exit 1; }
echo "after SIGTERM of n$o2: value 4 on n$last"
echo "DEPLOY SMOKE OK"

#!/usr/bin/env bash
# What HTTPS costs: the same work over http and https on one machine, taking
# turns. Saving a cell to MinIO, and calling the API (with connections kept
# open, and with a new one per call). Needs wrk, and two MinIO on the same
# disk as set up by .github/workflows/tls.yml.
#   scripts/tls-cost.sh <sieve> <sieveplate-validate> <certs dir>
set -euo pipefail
sieve=$1 validate=$2 certs=$3
out=$(mktemp -d); trap 'kill $(jobs -p) 2> /dev/null || true; rm -rf "$out"' EXIT
export SIEVE_S3_BUCKET=cost SIEVE_S3_ACCESS_KEY=minioadmin SIEVE_S3_SECRET_KEY=minioadmin
export SIEVE_S3_CA_FILE=$certs/ca.pem
declare -A s3=([http]=http://127.0.0.1:9000 [https]=https://127.0.0.1:9443)
for round in 1 2 3; do for over in http https; do
  for size in 4096 262144; do
    SIEVE_S3_ENDPOINT=${s3[$over]} $validate tier-bench "s3:cost$round" 300 $size |
      sed -n 's/^RESULT //p' | jq -c "select(.mode==\"durable\") | {over:\"$over\", size:$size, p50:.ack_p50_us, p95:.ack_p95_us}" >> "$out/s3"
  done
done; done

cat > "$out/system.toml" <<'EOF'
[system]
name = "cost"
[[cell]]
name = "n"
vat = "core"
template = "builtin:counter"
[api]
listen = "127.0.0.1:7799"
[[api.allow]]
cell = "core/n"
kinds = ["get"]
EOF
echo 'wrk.method = "POST"' > "$out/post.lua"
echo 'wrk.method = "POST"; wrk.headers["Connection"] = "close"' > "$out/close.lua"
export SIEVE_API_TLS_CERT=$certs/127.0.0.1.pem SIEVE_API_TLS_KEY=$certs/127.0.0.1.key
SIEVE_API_LISTEN=127.0.0.1:7798 $sieve run -f "$out/system.toml" --root "$out/s" > /dev/null &
env -u SIEVE_API_TLS_CERT -u SIEVE_API_TLS_KEY "$sieve" run -f "$out/system.toml" --root "$out/p" > /dev/null &
for u in http://127.0.0.1:7799 https://127.0.0.1:7798; do
  for _ in $(seq 60); do curl -sf --cacert "$certs/ca.pem" $u/v1/ready > /dev/null && break; sleep 0.5; done
done
declare -A api=([http]=http://127.0.0.1:7799 [https]=https://127.0.0.1:7798)
for round in 1 2 3; do for over in http https; do for how in post close; do
  wrk -t2 -c32 -d4s --latency -s "$out/$how.lua" "${api[$over]}/v1/call/core/n/get" > "$out/w"
  ! grep -E "Non-2xx|Socket errors" "$out/w"
  echo "$over $how $(awk '/Requests\/sec/{r=$2} /50%/{p=$2} END{print r, p}' "$out/w")" >> "$out/api"
done
  for how in open close; do
    [ $how = open ] && h=() || h=(-H "Connection: close")
    wrk -t2 -c32 -d3s --latency ${h[@]+"${h[@]}"} "${api[$over]}/v1/health" > "$out/w"
    echo "$over health-$how $(awk '/Requests\/sec/{r=$2} END{print r, 0}' "$out/w")" >> "$out/api"
  done
done; done

mid() { sort -g | sed -n 2p; } # of three
echo "| $(nproc) cores, median of 3 rounds | http | https |"
echo "|---|---|---|"
for size in 4096 262144; do for q in p50 p95; do
  echo -n "| Save a cell of $((size / 1024)) KiB to MinIO, $q, ms |"
  for over in http https; do
    echo -n " $(jq -r "select(.over==\"$over\" and .size==$size) | .$q / 1000" "$out/s3" | mid | xargs printf %.2f) |"
  done; echo
done; done
for how in post close health-open health-close; do
  case $how in *close) w="a new connection each" ;; *) w="connections kept open" ;; esac
  case $how in health*) c="requests that reach no cell" ;; *) c="calls to one cell" ;; esac
  echo -n "| API, $c, per second, 32 callers, $w |"
  for over in http https; do
    echo -n " $(awk -v o=$over -v h=$how '$1==o && $2==h {print $3}' "$out/api" | mid | xargs printf %.0f) |"
  done; echo
done

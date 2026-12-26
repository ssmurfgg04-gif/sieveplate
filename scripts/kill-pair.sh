#!/usr/bin/env bash
# One rig of cluster-scale.yml: <nodes> <s3|quorum>. Needs bin/validate,
# bin/validate-base, sudo, docker or network access for MinIO.
set -euo pipefail
N=$1
STORE=$2
chmod +x bin/* scripts/netns-cluster.sh
{ nproc; grep -m1 'model name' /proc/cpuinfo; uname -r; } | tee machine.txt
: > results.txt

export MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin
case $STORE in
  s3) ports="9000" ;;
  quorum) ports="9101 9102 9103" ;;
esac
if curl -sfL -o /tmp/minio https://dl.min.io/server/minio/release/linux-amd64/minio; then
  chmod +x /tmp/minio
  for p in $ports; do
    mkdir -p "/tmp/m$p"
    nohup /tmp/minio server "/tmp/m$p" --address ":$p" > "/tmp/m$p.log" 2>&1 &
  done
  echo "MinIO: binary"
else
  img=""
  for cand in cgr.dev/chainguard/minio:latest pgsty/minio:latest; do
    if docker pull -q "$cand"; then img=$cand; break; fi
  done
  test -n "$img"
  for p in $ports; do
    docker run -d --name "m$p" -p "$p:9000" -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD "$img" server /data
  done
  echo "MinIO: docker $img"
fi
for p in $ports; do
  for _ in $(seq 1 60); do curl -sf "http://127.0.0.1:$p/minio/health/live" && break; sleep 1; done
  curl -sf "http://127.0.0.1:$p/minio/health/live"
done

sudo ./scripts/netns-cluster.sh up "$N" 0.25 0 0
ips=$(for i in $(seq 0 $((N - 1))); do printf '10.77.0.%d,' $((10 + i)); done)
as_root() {
  sudo env "SIEVE_NODE_ADDRS=${ips%,}" 'SIEVE_NODE_WRAP=ip netns exec sv{i}' \
    "SIEVE_PARTITION_CMD=$PWD/scripts/netns-cluster.sh {action} {i}" SIEVE_REQUIRE_NETNS=1 \
    "SIEVE_S3_ACCESS_KEY=$SIEVE_S3_ACCESS_KEY" "SIEVE_S3_SECRET_KEY=$SIEVE_S3_SECRET_KEY" \
    "SIEVE_S3_ENDPOINT=$SIEVE_S3_ENDPOINT" "SIEVE_S3_BUCKET=$SIEVE_S3_BUCKET" "$@"
}
case $STORE in
  s3) ttl=1000 hold=1000 ;;
  quorum) ttl=3000 hold=3000 ;;
esac
port=7400
run() { # label bin mode cells_per_node [NAME=value ...]
  local label=$1 bin=$2 mode=$3 cells=$4
  shift 4
  # Every row starts on an empty bucket: the trials end by killing all nodes
  # at once, and what that leaves behind is work for the next ones.
  local B=s3@10.77.0.1:9000/r$port
  if [ "$STORE" = quorum ]; then
    B=quorum-fast:s3@10.77.0.1:9101/r$port,s3@10.77.0.1:9102/r$port,s3@10.77.0.1:9103/r$port
  fi
  echo "== $label $STORE nodes=$N cells/node=$cells mode=$mode $*"
  as_root "$@" "$PWD/bin/$bin" failover "$B" 3 $ttl $hold "$cells" $((16 * N)) 10 "$N" $port "$mode" \
    2> >(grep -E "LOSS|DUP|STALE|WARN|rror" >&2) \
    | sed "s/^RESULT {/RESULT {\"build\":\"$label\",/" | tee -a results.txt \
    || echo "== $label $mode: ended with an error (recorded)"
  port=$((port + 50))
}
mkdir -p logs
end=$((SECONDS + 720))
k=0
while [ $SECONDS -lt $end ]; do
  k=$((k + 1)); port=$((7400 + k % 400 * 50 % 20000))
  B=quorum-fast:s3@10.77.0.1:9101/k$k,s3@10.77.0.1:9102/k$k,s3@10.77.0.1:9103/k$k
  if as_root SIEVE_SAVE_ACK=second-machine RUST_LOG=warn,sieveplate_engine::cluster=debug,sieveplate_engine::saver=debug \
      "$PWD/bin/$BIN" failover "$B" 3 3000 3000 16 48 10 3 $port kill-pair > logs/$k.out 2> logs/$k.err; then
    echo "ok $k $(grep -o '"all_cells_back_ms":[0-9]*' logs/$k.out | tr '\n' ' ')" >> results.txt
    grep -a "cells wait\|LOSS\|DUP" logs/$k.err | sed "s/^/  /" | tee -a waited.txt || true
    grep -a RESULT logs/$k.out | grep -o '"[a-z_]*\(loss\|dup\|lost\)[a-z_]*":[0-9]*\|"acked[a-z_]*":[0-9]*' | tr '\n' ' '; echo
    rm -f logs/$k.err
  else
    echo "FAIL $k $(grep -a "^Error" logs/$k.err)" | tee -a results.txt
    tail -400 logs/$k.err | cut -c1-260
  fi
done
sort results.txt | cut -d' ' -f1 | uniq -c

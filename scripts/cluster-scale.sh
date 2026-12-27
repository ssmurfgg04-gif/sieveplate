#!/usr/bin/env bash
# One rig of cluster-scale.yml or, with `join`, of cluster-join.yml:
# <nodes> <s3|quorum> [join]. Needs bin/validate, bin/validate-base (not for
# `join`), sudo, docker or network access for MinIO.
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
second="SIEVE_SAVE_ACK=second-machine"
if [ "${3:-}" = join ]; then
  # The last node joins under load; <cells> is what each has in the end.
  for cells in 16 64; do
    run "bucket ack" validate join $cells
    run "second machine" validate join $cells $second
  done
  for mode in join-kill-giver join-kill-joiner; do
    run "bucket ack" validate $mode 64
    run "second machine" validate $mode 64 $second
  done
  exit 0
fi
run 1.0.0 validate-base kill 16
run "bucket ack" validate kill 16
run "second machine" validate kill 16 $second
run 1.0.0 validate-base kill 64
run "bucket ack" validate kill 64
run "second machine" validate kill 64 $second
for mode in pause partition bucket-partition; do
  run "bucket ack" validate $mode 16
  run "second machine" validate $mode 16 $second
done
run "second machine" validate kill-pair 16 $second
# With the claims `sieve run` has if the spec says nothing (sysdef/spec.rs).
(
  ttl=3000 hold=0
  for mode in kill pause partition bucket-partition; do
    run "default claims" validate $mode 16
  done
)
port=$((port + 200)) # (taken in the subshell)
if [ "$N" = 3 ]; then
  # Node 1 still runs 1.0.0; every node is killed once.
  run "upgrading" validate kill 16 "SIEVE_OLD_NODE_EXE=$PWD/bin/validate-base"
fi

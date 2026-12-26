#!/usr/bin/env bash
# Start one MinIO per given port (user and password `minioadmin`, data in
# /tmp/m<port>) and wait until each answers. For CI rigs.
set -euo pipefail
export MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin
if curl -sfL -o /tmp/minio https://dl.min.io/server/minio/release/linux-amd64/minio; then
  chmod +x /tmp/minio
  for p in "$@"; do
    mkdir -p "/tmp/m$p/sieve"
    nohup /tmp/minio server "/tmp/m$p" --address ":$p" > "/tmp/m$p.log" 2>&1 &
  done
  echo "MinIO: binary"
else
  img=""
  for cand in cgr.dev/chainguard/minio:latest pgsty/minio:latest; do
    if docker pull -q "$cand"; then img=$cand; break; fi
  done
  test -n "$img"
  for p in "$@"; do
    docker run -d --name "m$p" -p "$p:9000" -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD "$img" server /data
  done
  echo "MinIO: docker $img"
fi
for p in "$@"; do
  for _ in $(seq 1 60); do curl -sf "http://127.0.0.1:$p/minio/health/live" && break; sleep 1; done
  curl -sf "http://127.0.0.1:$p/minio/health/live"
done

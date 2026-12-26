# Running sieveplate in production

## Container image

```bash
docker build -t sieveplate .
docker run -d --name sieve -p 7790:7790 -v sieve-data:/data \
  -e SIEVE_API_TOKEN="$(head -c 24 /dev/urandom | base64)" \
  -v "$PWD/system.toml:/etc/sieve/system.toml:ro" sieveplate
```

The image runs `sieve run -f /etc/sieve/system.toml --root /data` as an
unprivileged user, keeps all state in the `/data` volume, has a
`HEALTHCHECK` on `/v1/ready`, and stops cleanly on SIGTERM (`docker stop`):
last checkpoints, leases released, state on disk.

## Three-node cluster with docker compose

`deploy/docker-compose.yml` runs three nodes in [cluster mode](cluster-mode.md)
over one MinIO, with `deploy/cluster.toml` as the shared spec:

```bash
export SIEVE_API_TOKEN=$(head -c 24 /dev/urandom | base64)
docker compose -f deploy/docker-compose.yml up -d --build
curl -s --location-trusted -X POST -H "Authorization: Bearer $SIEVE_API_TOKEN" \
  http://127.0.0.1:7791/v1/call/core/orders/get | od -An -tu8
```

`scripts/deploy-smoke.sh` (CI: `deploy` workflow) brings it up, writes
through every node, kills the owner of a cell with SIGKILL and stops
another with SIGTERM, and checks the value survives both.

One MinIO is a single point of failure. For production use three MinIO
(or S3-compatible) instances on separate machines and
`bucket = "quorum-fast:s3@m1:9000/cells,s3@m2:9000/cells,s3@m3:9000/cells"`.

## systemd

`deploy/sieve.service` runs one node under systemd with a hardened
sandbox (`ProtectSystem=strict`, `NoNewPrivileges`), secrets from
`/etc/sieve/env` and state in `/var/lib/sieve`.

## HTTPS

The API and the connection to the bucket are plain HTTP until you give them
certificates: [tls.md](tls.md). `deploy/docker-compose.tls.yml` does it for the
three-node example, and `scripts/deploy-smoke.sh` with `TLS=1` tests that:

```bash
deploy/make-certs.sh deploy/certs minio n1=n1,127.0.0.1 n2=n2,127.0.0.1 n3=n3,127.0.0.1
chmod 644 deploy/certs/{minio,n1,n2,n3}.key
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.tls.yml up -d --build
```

Across machines, use it (or a proxy with TLS in front of the API): without it
the token and all data can be read on the way.

## Health and metrics

| Endpoint | Use |
|---|---|
| `GET /v1/health` | liveness: 200 while the process runs |
| `GET /v1/ready` | readiness: 200 once booted, 503 while shutting down |
| `GET /metrics` | Prometheus text: turn, commit and delivery counters, latency summaries, `sieveplate_up`, and in cluster mode `sieveplate_cluster_owned_cells`, `sieveplate_cluster_saved_calls_total`, `sieveplate_cluster_save_batches_total`, `sieveplate_cluster_save_batches_second_machine_total`, `sieveplate_cluster_replica_fallbacks_total` and `sieveplate_cluster_undelivered_messages` (bearer token if one is set) |

Prometheus scrape config with the token:

```yaml
scrape_configs:
  - job_name: sieve
    authorization: { credentials_file: /etc/prometheus/sieve-token }
    static_configs: [{ targets: ["10.0.0.11:7790", "10.0.0.12:7790", "10.0.0.13:7790"] }]
```

## Backups and upgrades

`sieve store backup --root /data --destination /backups/$(date +%F)` takes a
verified backup (refused while the host runs; in cluster mode the shared
store holds the cells, so back that up too). Upgrades need no migration:
see [upgrades.md](upgrades.md).

## Known limits

- No automatic rebalancing when nodes join (cells move on failover only).

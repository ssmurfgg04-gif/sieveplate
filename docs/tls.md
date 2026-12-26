# HTTPS

sieveplate can encrypt every connection it makes and takes itself, without a
proxy in front:

| Connection | How | Set up with |
|---|---|---|
| Clients to the API of `sieve run` and `sieve kit run` | HTTPS | `SIEVE_API_TLS_CERT`, `SIEVE_API_TLS_KEY` |
| Cluster nodes bringing each other messages (`POST /v1/peer`) | HTTPS, the same listener | the above, and an `https://` address in `SIEVE_API_URL` |
| Nodes to their storage (S3, MinIO) | HTTPS | an `https://` address in `SIEVE_S3_ENDPOINT` |
| Saves confirmed by a second machine (`SIEVE_REPLICA_LISTEN`) | ChaCha20-Poly1305, always on | nothing; its key travels through the storage, so reach that over `https://` |
| Links between hosts (`[network]`) | SIEVE1, always on | [ADR-0004](adr/0004-sieve1-hybrid-pq-links.md) |

Plain HTTP stays the default, because a certificate needs a name. A node whose
API can be reached from other machines without encryption says so when it
starts.

## The API

```bash
export SIEVE_API_TLS_CERT=/etc/sieve/tls/node.pem   # the certificate, then any intermediate ones
export SIEVE_API_TLS_KEY=/etc/sieve/tls/node.key
sieve run -f system.toml --root /var/lib/sieve      # ... API on https://0.0.0.0:7790
```

- The address then speaks HTTPS and nothing else. A plain HTTP request gets a
  `400` that says so. The token is needed as before.
- **Renewing:** replace the two files. New connections get the new certificate
  within 10 seconds, without a restart. If the new files are of no use (half
  written, or a key of another certificate), the old certificate stays and a
  warning is logged.
- The files are PEM, as certbot and most tools write them. One without the
  other, or a key that belongs to another certificate, stops the start.

These are environment variables, not part of the spec, because each machine
has its own and a cluster shares one spec.

## A cluster

Give every node (of `sieve run` or `sieve kit run --cluster`) a certificate for
the host in its `SIEVE_API_URL`, and make that an `https://` address:

```bash
export SIEVE_API_URL=https://10.0.0.11:7790
export SIEVE_PEER_CA_FILE=/etc/sieve/tls/ca.pem     # only with certificates of your own
```

A node hands messages only to a node whose certificate it trusts. Otherwise
they wait, and are counted in `sieveplate_cluster_undelivered_messages`.

To move a running cluster to HTTPS, restart node after node with its
certificate and its new address. Nothing is lost on the way, but what goes to a
node that has not been moved yet is still readable on the network. Clients
have to follow redirects from `https://` to `http://` until the last one is.

## The storage

```bash
export SIEVE_S3_ENDPOINT=https://minio.internal:9000
export SIEVE_S3_CA_FILE=/etc/sieve/tls/ca.pem       # only with certificates of your own
```

Buckets named in the spec without a scheme, as in
`quorum-fast:s3@m1:9000/cells,...`, are reached the way `SIEVE_S3_ENDPOINT` is.
`s3@https://m1:9000/cells` says it for one bucket.

There is no way to switch the check of certificates off, and no falling back
to plain HTTP.

## Whom it trusts

Without a CA file: the public authorities that Mozilla trusts, in the list
built into the program (it is as old as the program). With one:
the authorities in that file **and no others**. To trust the
system's list, name it: `/etc/ssl/certs/ca-certificates.crt` on Debian and
Ubuntu. CA files are read at the start.

TLS 1.3 and 1.2 are spoken, through [rustls](https://github.com/rustls/rustls)
with the aws-lc library. The key exchange is hybrid post-quantum
(X25519MLKEM768) where the other side can do it, as on the links between
hosts, and P-384 where it cannot. Both follow what browsers and the NSA
advise since December 2026, when 256-bit elliptic curves (P-256, X25519
alone) came to be held weaker than thought. So get certificates with P-384 or
RSA-3072 keys; `deploy/make-certs.sh` makes P-384 ones. P-256 ones still work.

Certificates of clients are not asked for: clients show the token.

## Certificates of your own

For machines without public names, `deploy/make-certs.sh` makes an authority
and a certificate per machine (it needs `openssl`):

```bash
deploy/make-certs.sh certs 10.0.0.11 10.0.0.12 10.0.0.13 minio=minio.internal,10.0.0.5
```

Copy `ca.pem` to every machine and client, each key only to its own machine,
and keep `ca.key` off all of them. The certificates are good for 397 days; run
it again with the same folder to renew them.

[`deploy/docker-compose.tls.yml`](../deploy/docker-compose.tls.yml) turns the
three-node example into one that uses HTTPS everywhere.

## Clients

| Client | Trusting your own authority |
|---|---|
| curl | `--cacert ca.pem` (with `--location-trusted` in a cluster) |
| Python kit: `connect("https://...")` | `SSL_CERT_FILE=ca.pem` in the environment |
| TypeScript kit: `connect({ url: "https://..." })` | `NODE_EXTRA_CA_CERTS=ca.pem` when Node starts |
| Prometheus | `scheme: https` and `tls_config: { ca_file: ca.pem }` |

## What it costs

On a 4-core GitHub runner, everything on that one machine, median of three
rounds ([run](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51756274893),
`scripts/tls-cost.sh`):

| | http | https |
|---|---|---|
| Save a cell of 4 KiB to MinIO, median | 3.96 ms | 4.01 ms |
| Save a cell of 256 KiB to MinIO, median | 10.41 ms | 10.44 ms |
| API requests per second that reach no cell, connections kept open | 155,705 | 131,152 |
| The same with a new connection for each request | 29,796 | 3,362 |

- Saves cost the same: the connections to the storage stay open.
- Calls that reach a cell are limited by the cell and the disk (1,000 to 3,500
  a second for one cell there), not by HTTPS.
- **New connections are what costs.** Keep them open. The client measured here
  cannot do the post-quantum exchange, which is the slow case: it needs a
  second round trip and P-384.
- The program is about 3 MB larger (the one in the kits for Linux on x86-64:
  13.4 to 16.6 MB).
- Plain HTTP costs what it did.

## What is tested

- Certificates that are expired, not valid yet, for another name, from another
  authority, or not from a public one: refused, with no request sent
  (`crates/sieveplate-store/tests/s3_tls.rs`).
- The API over HTTPS only, renewal while running, settings that cannot work,
  and cluster messages between nodes that trust each other and nodes that do
  not (`crates/sieveplate-ctl/tests/https.rs`).
- The storage contract against real MinIO over HTTPS, one and three of them,
  and a MinIO that is not trusted (`.github/workflows/tls.yml`).
- Three nodes and MinIO in containers, all over HTTPS, with one node killed
  and one stopped (`scripts/deploy-smoke.sh`, `TLS=1`).
- Both kits against `https://` (`kits/*/test*`).

Not tested: AWS S3 itself.

## Not encrypted

- Data on disk and in the bucket. For the bucket, turn on the store's own
  encryption at rest.
- Senses (`tcp`, `modbus`): those protocols have none. Keep them on a network
  you trust.

# Cluster mode (`[cluster]`)

Several `sieve run` nodes can share one object store and run one set of
cells between them. Every node runs the **same spec**; each cell is owned
by exactly one node at a time, and when a node dies its cells move to the
others by themselves. No Rust needed.

```toml
[cluster]
bucket = "quorum-fast:s3@10.0.0.5:9000/cells,s3@10.0.0.6:9000/cells,s3@10.0.0.7:9000/cells"
lease_ttl_ms = 5000     # a silent owner keeps its cells this long
loss_hold_ms = 5000     # then this much longer before another node claims

[api]
listen = "0.0.0.0:7790"
token_env = "SIEVE_API_TOKEN"

[[cell]]
name = "meter-17"
vat = "core"
template = "builtin:counter"

[[api.allow]]
cell = "core/meter-17"
kinds = ["add", "get"]
read_kinds = ["get"]    # answered without a store write
```

Per node, from the environment (the spec stays identical everywhere):

```bash
export SIEVE_NODE=n1                          # unique node name
export SIEVE_API_URL=http://10.0.0.11:7790    # where clients reach this node
export SIEVE_API_LISTEN=0.0.0.0:7790          # optional: overrides [api] listen
export SIEVE_S3_ENDPOINT=... SIEVE_S3_BUCKET=... SIEVE_S3_ACCESS_KEY=... SIEVE_S3_SECRET_KEY=...
export SIEVE_API_TOKEN=...
sieve run -f cluster.toml --root /var/lib/sieve
```

## What happens

| Event | Behaviour |
|---|---|
| Nodes start (any order, all at once) | Each declared cell is claimed by exactly one node (conditional lease write). A cell with a checkpoint in the store is adopted from it, so a full cluster restart keeps every cell's state. |
| A call reaches the owner | The turn runs; for kinds not in `read_kinds` the reply is sent only after the store confirmed the cell's new state (survives the loss of this node). |
| A call reaches another node | `307 Temporary Redirect` to the owner's `SIEVE_API_URL` (most HTTP clients follow it, body included). Clients drop the `Authorization` header when the redirect goes to another host or port, so send the token again: `curl --location-trusted`, or follow the `Location` yourself. |
| A cell is being taken over | `503` with `Retry-After: 1`. |
| A node is killed or cut off | Its leases lapse after `lease_ttl_ms`; after `loss_hold_ms` another node claims each cell, fences the old owner out, and imports the last acknowledged state. A cut-off node stops serving before its lease can be claimed (safety margin), so two nodes never serve one cell. |
| A node stops (Ctrl-C or SIGTERM) | Last checkpoint of each cell, leases released, node marked gone: the others take over within a scan (about 0.1 s in tests). |

Store choices for `bucket`: `fs:<dir>` (one machine, or a shared POSIX
file system with working `flock`), `s3:<prefix>` / `s3@host:port/<prefix>`
(any S3-compatible store), `quorum:<m>,<m>,<m>` / `quorum-fast:<m>,...`
(Paxos over independent buckets: a minority of them may be down).

Measured on GitHub runners (simulated multi-host, see
[RESULTS-multi-node.md](../RESULTS-multi-node.md)): zero acknowledged writes
lost and zero duplicates across kills, silent partitions and
store-only partitions, at 3, 5 and 8 nodes.

## Limits

- Cells are placed by whichever node claims them first; there is no
  rebalancing yet when a node joins (new nodes take cells only on
  failover).
- Senses (`[[sense]]`) feed cells owned by the node they run on.
- Every write is one checkpoint of the whole cell to the store: keep
  per-cell state small, or use read kinds for reads.

# Cluster mode (`[cluster]`)

Several `sieve run` nodes can share one object store and run one set of
cells between them. Every node runs the **same spec**; each cell is owned
by exactly one node at a time, and when a node dies its cells move to the
others by themselves. No Rust needed.

```toml
[cluster]
bucket = "quorum-fast:s3@10.0.0.5:9000/cells,s3@10.0.0.6:9000/cells,s3@10.0.0.7:9000/cells"
lease_ttl_ms = 3000     # default: a silent owner loses its cells after this
loss_hold_ms = 0        # default: wait this much longer first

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

Between machines, use `https://` for the API and the store
([tls.md](tls.md)): a certificate per node, and the addresses above changed.

Optional, for much faster saves: acknowledge a write once a **second
machine** has it on disk, and let the store follow within 200 ms. Set it on
every node:

```bash
export SIEVE_SAVE_ACK=second-machine          # default: bucket
export SIEVE_REPLICA_LISTEN=10.0.0.11:7792    # takes other nodes' saves here
export SIEVE_REPLICA_ADDR=10.0.0.11:7792      # only if others reach it elsewhere
```

What that trades away, and the other settings:
[durability-tiers-and-fencing.md](durability-tiers-and-fencing.md#where-a-save-is-acknowledged).
In short: losing one machine loses nothing; if two machines die within the
same moment, the cells wait for the second one's disk to come back.

## What happens

| Event | Behaviour |
|---|---|
| Nodes start (any order, all at once) | Each declared cell is claimed by exactly one node (conditional lease write). A cell with a checkpoint in the store is adopted from it, so a full cluster restart keeps every cell's state. |
| A call reaches the owner | The turn runs; for kinds not in `read_kinds` the reply is sent only after the cell's new state was saved: confirmed by the store, or by a second machine if so configured. Calls that arrive together share one write. |
| A call reaches another node | `307 Temporary Redirect` to the owner's `SIEVE_API_URL` (most HTTP clients follow it, body included). Clients drop the `Authorization` header when the redirect goes to another host or port, so send the token again: `curl --location-trusted`, or follow the `Location` yourself. |
| A cell is being taken over | `503` with `Retry-After: 1`. |
| A node is killed or cut off | Once another node has seen its claim unrenewed for `lease_ttl_ms` (plus `loss_hold_ms`, if set) it ends the claim for good, and the remaining nodes share its cells out, each starting from the last acknowledged state. That takes 3 to 5 s with the defaults. A cut-off node stops serving before that: it counts the same time from an earlier moment, on its own clock, so two nodes never serve one cell. |
| A node joins | It asks the node with the most cells for some, up to 16 at a time, until every node has its share. A cell that moves finishes its calls first; whoever calls it meanwhile waits, or is sent on (307), and gets an answer. |
| A node restarts after a crash | It ends its own earlier claim at once and takes part again; no waiting. |
| A node stops (Ctrl-C or SIGTERM) | Last checkpoint of each cell, leases released, node marked gone: the others take over within a scan (about 0.1 s in tests). |

Store choices for `bucket`: `fs:<dir>` (one machine, or a shared POSIX
file system with working `flock`), `s3:<prefix>` / `s3@host:port/<prefix>`
(any S3-compatible store), `quorum:<m>,<m>,<m>` / `quorum-fast:<m>,...`
(Paxos over independent buckets: a minority of them may be down).

Measured on GitHub runners (simulated multi-host, see
[multi-node-results.md](multi-node-results.md)): zero acknowledged writes
lost and zero duplicates across kills, silent partitions and
store-only partitions, at 3, 5 and 8 nodes.

## Sharing cells out

Whenever a node has fewer cells than its share (all cells divided by the
number of nodes, give or take one), it takes some from the node with the most.
So a new machine gets work as soon as it is up, a restarted one gets its part
back, and if one node was first at the start and claimed everything, that
evens out too.

- A move follows the same rules as any change of owner: the cell's last state
  goes to the shared store, its claim is released, and the new node takes the
  claim before it serves the cell. A machine that dies half way leaves the
  cell with its old owner, or free for the next one to take.
- Cells only ever go from a node above the average to one below it, so they do
  not wander back and forth. Nothing moves while a node is being taken over.
- A node that cannot start a cell it was given (its data directory lacks the
  module, say) hands it back, logs a warning, and asks again later and later.
- `SIEVE_REBALANCE=off` keeps a node out of it: it neither takes nor gives. It
  still takes over from nodes that die. A node without `SIEVE_API_URL` is out
  as well, because the others cannot reach it.
- What is counted is **cells, not how busy they are**. A few busy cells on one
  node stay there as long as the numbers are even.

`sieveplate_cluster_owned_cells`, `..._cells_moved_in_total` and
`..._cells_moved_out_total` in the [metrics](deploy.md) show it at work.

## Process and WebAssembly cells

They run in a cluster like any other cell: saved with every write, shared out,
and taken over when their node dies, with the messages they send. The sandbox
and the permissions are the same as on one machine.

- **Every node needs what it runs.** A `wasm:<file>` module has to be in each
  node's module directory (`SIEVE_WASM_MODULE_DIRS`, or `<root>/modules`), and
  a process cell's template in each node's `sieve`. A node that lacks one says
  so at start; one that is offered such a cell by another gives it back.
- **A slow one holds up its vat**, that is, the cells that share its `vat`
  name on that node, because its state is saved together with theirs. Give
  slow cells a `vat` of their own. A process that takes longer than 30 seconds
  over one message is ended and the message fails; a module runs until its
  fuel is used up.
- A process starts with its cell's first message on a node and ends after
  `sleep_after_ms` without one, if that is set.
- A module keeps only `/state/state.bin` between messages, and cannot pass on
  its caller's promise (a `send` with a `reply_to`). `#deterministic` modules
  run with the same restrictions as elsewhere, but their state is saved with
  each write instead of being replayed from the log.

## Python and TypeScript

`sieve kit run --cluster` does the same for apps written with the
[language kits](kits.md#several-machines): no cluster file, the app says which
cells there are.

## Messages between cells

A cell of a cluster can send to any other cell of it (`ctx.send`, with a
capability as always), wherever that one runs at the moment. A message is
saved together with the sender's new state and leaves only once that save is
acknowledged. It is settled when the receiver's state, with the message
applied, is saved too. If a node dies in between, the next owner of the
sender sends again, and the receiver (or its next owner) drops what it had
already applied. So no message is lost or applied twice, and one cell's
messages to another are applied in the order they were sent.

- Nodes hand each other messages at `SIEVE_API_URL` (`POST /v1/peer`,
  sealed with a key each node publishes in the bucket), so the nodes must be
  able to reach each other there. A node without that variable cannot
  exchange messages with others; they wait.
- A message to a cell on another node costs one more save there, like a
  client's write; many messages share one. Cells on the same node go ahead
  with a message while the sender's state is on its way, and all of them are
  saved in one write, or not at all: a chain of five cells takes one save.
  Nobody outside sees an answer before that save is confirmed.
- `sieveplate_cluster_undelivered_messages` in the
  [metrics](deploy.md) counts what is still under way.
- A message whose handler fails, or whose receiver is unknown for a minute,
  is given up. A cell with 10,000 undelivered messages fails further turns
  that send, until some arrive.
- Replies and piped calls live in memory, and a message to a host outside
  the cluster counts as delivered when the link has taken it.

## Limits

- Cells are shared out by number, not by load, and a single cell always runs
  on one node: more machines do not make one busy cell faster.
- Senses (`[[sense]]`) feed cells owned by the node they run on.
- A write saves what it changed, once the state is larger than 16 KiB
  ([how](durability-classes.md#states-saved-as-what-changed)). A cell that
  changes all of its state each time still saves all of it. Cells written
  together share one store write (up to 64 KiB in total; two writes above
  that).

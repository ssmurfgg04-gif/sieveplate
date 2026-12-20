# Durability classes: Fast vs Durable

`sieveplate_core::Durability` is set per cell (`CellSpec::with_durability`,
or `durability: fast|durable` in a system spec; it maps onto
`persist_on_turn`). It decides when a caller's reply (the ack) is released.

| Class | Ack released after | On node death | Maps to |
|---|---|---|---|
| `fast` | the in-memory turn (audit `turn.ok` flushed once per batch, after delivery) | turns since the last passivation/snapshot are lost | `persist_on_turn = false` |
| `durable` | snapshot + outbox objects fsynced, `turn.ok` appended and the event log fsynced (group commit: one store flush + one log flush per vat batch of up to 64 queued turns) | nothing acked is lost; undelivered outbox items are redelivered by the relay | `persist_on_turn = true` |

Per-send durability is not offered: the class is a property of the cell.

## Measured tradeoff

GitHub `ubuntu-latest` runner, ext4 root disk, `sieveplate-validate vat-perf`
(workflow `vat-perf`, run 49610328555, commit 68df532; baseline 08e0cb4 built
and run on the same runner). Workload: builtin `kv` `put` calls via
`fabric.call`; "serial" = 1 call in flight (300 calls), "burst" = 5000 calls
with up to 2048 in flight.

| Class | Load | Cells | Turns/s | Ack p50 | Ack p99 | Turns/s before (08e0cb4) |
|---|---|---|---|---|---|---|
| fast | serial | 1 | 4,914 | 0.17 ms | 0.27 ms | 7,056 |
| fast | burst | 1 | 116,278 | 16.5 ms | 17.7 ms | 6,989 |
| fast | burst | 64 | 113,631 | 17.0 ms | 18.4 ms | 7,228 |
| durable | serial | 1 | 1,667 | 0.57 ms | 0.92 ms | 2,171 |
| durable | burst | 1 | 12,664 | 154 ms | 167 ms | 2,265 |
| durable | burst | 64 | 12,594 | 160 ms | 162 ms | 2,166 |

Reading it:
- Under a queued burst the durable class pays ~9x in throughput vs fast
  (one fsync pair per batch of up to 64 turns instead of zero), and the
  burst ack latency is queueing: 5000 calls / ~12.6k turns/s.
- Group commit is what makes durable bursts 5.6x faster than before; the
  per-batch audit flush is what makes fast bursts 16x faster.
- Serial (1 in flight) runs are short (300 calls, ~0.1-0.2 s), so the
  before/after serial throughput difference (fast 7.1k -> 4.9k, durable
  2.2k -> 1.7k/s) is within single-sample runner noise and is not a
  measured regression or improvement; no repeated runs were taken.

## Incremental state: delta commits

A cell may implement the optional `Cell` methods `delta_begin`,
`take_delta` (redo + undo) and `apply_delta`; `builtin:kv` does (dirty keys
since the turn began). For such a durable cell the vat no longer
serializes the whole state, neither for the pre-turn rollback point nor
for the commit:

- the turn's redo delta is written as a payload object plus a small delta
  **head** object `{base, prev, dseq, delta, delta_len, chain_bytes}`
  (`sieveplate_store::deltachain`); `turn.ok` carries `snap` = the head
  hash plus `base`, `delta`, `dseq`. A turn that changed nothing re-commits
  the current head (no new object).
- a full checkpoint (new base) is written after 64 links or when the
  chain's delta bytes would exceed max(base/2, 4 KiB), and for the first
  durable turn after inject/restore/tx abort.
- recovery, wake, respawn, `restore_cell` and tx abort materialize base +
  deltas in order, every link hash-verified and sequence-checked
  (`restore_from_store`); exports, migration, replication and facet
  restore always ship a materialized full snapshot. `get_snapshot` refuses a
  delta head rather than returning its JSON.
- gc/scrub/backup reach the whole chain through the head (closure walk over
  embedded hashes); `--keep-snapshots` releases old `base`/`delta` attrs
  but a kept head still roots its chain.
- a failed group commit applies each staged turn's undo delta in reverse
  and restores the chain position, so memory equals the last committed
  state and the next link chains onto the committed head (test
  `delta_commit_crash`, failpoint `vat.commit.before_turn_ok`).

Measured (workflow `delta-ab`, main 3d49057 vs branch, same runner, median
of 3 interleaved rounds), durable small kv put vs state size:

| kv state | p50 before | p50 after | ops/s before | ops/s after |
|---|---|---|---|---|
| 1 KB | 461 µs | 378 µs | 2,127 | 2,594 |
| 100 KB | 1,707 µs | 384 µs | 585 | 2,528 |
| 1 MB | 7,165 µs | 389 µs | 140 | 2,541 |
| 10 MB | 61,916 µs | 361 µs | 16 | 2,583 |

YCSB single-cell durable: A 78->1,229 ops/s, B 79->2,253, C 79->2,260,
F 53->1,334. Recovery cost now includes replaying at most 64 deltas.

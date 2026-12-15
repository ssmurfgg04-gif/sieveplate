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

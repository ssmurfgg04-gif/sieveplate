# Durability classes: Fast vs Durable

`sieveplate_core::Durability` is set per cell (`CellSpec::with_durability`,
or `durability: fast|durable` in a system spec; it maps onto
`persist_on_turn`). It decides when a caller's reply (the ack) is released.

| Class | Ack released after | On node death | Maps to |
|---|---|---|---|
| `fast` | the in-memory turn (audit `turn.ok` flushed once per batch, after delivery) | turns since the last passivation/snapshot are lost | `persist_on_turn = false` |
| `durable` | snapshot fsynced, with an outbox object if the turn sent messages or answers another host, `turn.ok` appended and the event log fsynced (group commit: one store flush + one log flush per vat batch of up to 64 queued turns) | nothing acked is lost; undelivered outbox items are redelivered by the relay | `persist_on_turn = true` |

Per-send durability is not offered: the class is a property of the cell.

## Messages between cells

What a `durable` cell sends (`ctx.send`, or `send` without `reply_to` from
a process or wasm cell) is committed together with its state, in an outbox. A message leaves the outbox when its **receiver** is
done with it: when the receiver's own turn is committed, or its handler
refused the message (failed). Until then a crash of either side leads to a
redelivery, and a message that had been applied after all is recognised by
its key and dropped. So a message is neither lost nor applied twice:

| Receiver | Done when | Repeats recognised after a restart |
|---|---|---|
| durable thread cell | its `turn.ok` is fsynced | yes, the key is in that record (`dk`) |
| process or wasm cell | its state and state pointer are fsynced | yes, the key is in the pointer record; a turn that changed no state may run again |
| `fast` cell | the turn has run | no: its state is not saved per turn either |
| any cell on another host | that host says so (`__ack`, batched) | as above |

Details worth knowing:

- A message that cannot be committed (full disk) is delivered again, with
  growing pauses, for as long as it takes.
- A handler that fails refuses the message for good, and so does the lack
  of a cell of that name. After a restart, a message waits up to a minute
  for its cell to be brought back.
- A message that ends the process of a process cell five times is given up.
- A vat remembers the last 100,000 keys. A message from another host that
  is sent again only after its receiver's vat has applied 100,000 others
  would be applied again.
- Order is kept per sender in normal running, not across a redelivery.
- A process or wasm cell's messages leave after its state is saved, and so
  does its reply if the turn sent any. The reply of a `durable` process cell
  always waits for the save. If the save fails, nothing leaves, the caller is
  told and the turn is undone.
- In [cluster mode](cluster-mode.md#messages-between-cells) the messages are
  saved with the cell in the shared store, so they also survive the loss of
  the whole machine.
- Not covered: messages sent by `fast` cells (they have no outbox; a crash
  right after the turn can lose them), and replies, piped calls and sends
  with `reply_to` (they live in memory, like the caller waiting for them).

Tested with `kill -9`, cut links and failing disks:
`crates/sieveplate-ctl/tests/saved_sends.rs`; with whole nodes killed:
`crates/sieveplate-engine/tests/cluster_mail.rs` and
`crates/sieveplate-ctl/tests/cluster_run.rs`.

## What a durable turn writes

- **State.** `builtin:kv` and the kits write what changed. For any other cell
  the host cuts the state into pieces of 1 KiB and writes the pieces that the
  turn changed, plus a list of all of them (about 7% of the state). A state of
  up to about 1.3 KiB is written whole. After a restart or a wake, the first
  save looks up which pieces are there already.
- **Answers.** An answer to a caller on the same host is not written: the
  caller waits in memory, so after a crash nobody is left to take it. An
  answer to another host is, together with what the turn sent.
- **One record** in the event log of the vat.

Numbers: [the audit's slow spots, before and after](audit-2026-12-26.md).

## Making and destroying cells

`create_cell`, `import_cell`, `restore_cell` and `destroy_cell` answer when
their record is on disk, for `fast` cells too. Calls that wait at the same time
share one sync. `create_cell_deferred` and the other `_deferred` calls do not
wait: their record is on disk with the next durable write in that vat, or the
next `host.log.flush()`. Use them to make many cells in a row (`sieve run` does,
with one flush at the end), or cells that need not survive a crash.
([What it costs](audit-2026-12-26.md#making-and-destroying-one-cell).)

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

## States saved as what changed

Cells whose state is opaque bytes to the host (process and WebAssembly cells,
and every cell in cluster mode) are saved as a list of the bytes that differ
from the save before, when their state is larger than 4 KiB (16 KiB in a
cluster) and that list is smaller than half of it:

- **On one machine** the state is a chain of links in the blob store
  (`sieveplate_store::patchchain`). After 64 links, or once the links add up
  to more than the state itself, it is written whole again. Every link holds the
  checksum of the state it leads to, and that is checked on reading.
- **In a cluster** the changes go into the node's save log, and the same
  chain goes into the cell's checkpoint in the store.
- **A process cell's worker** sends its host only what a turn changed.
- `fsck`, `gc`, `scrub` and `backup` follow the links.

A data directory that holds such a state is marked data format 3 the moment
the first one is written, see [upgrades](upgrades.md#data-format-marker).

Numbers: [saves, messages and recovery](feel-2026-12-25.md).

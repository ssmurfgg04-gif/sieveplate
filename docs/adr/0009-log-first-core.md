# ADR-0009: Log-first persistence core

Status: accepted, in progress
Date: 2026-12-16

## Context

Until December 2026 the source of truth for a cell was its **latest full
state snapshot** in the content-addressed store; the hash-chained event log
was an index (snapshot pointers, specs) and an audit trail. One log served
every vat on a host.

Every measured limit after the Dec 15–16 fix rounds traces back to that choice:

| Measured limit | Root cause |
|---|---|
| Durable turn 1.2 ms on a tiny cell, 16.5 ms on a ~1 MB cell | each durable turn writes the whole state |
| Durable throughput falls with vats (3,093/s at 1 vat, 1,543/s at 8) | all vats fsync one host log |
| Replication ships blobs | replicas need full snapshots |
| Savina 11–54x behind Akka | every message pays snapshot + audit record unconditionally |

## Decision

The **log is the source of truth**; snapshots become **checkpoints**.

1. **Per-vat log shards + cross-vat group commit.** Each vat appends to its
   own hash-chained shard; one fsync coordinator per host batches flush
   requests from all vats into one round. Old single-file logs are read as
   a legacy shard.
2. **Delta commits.** A durable turn appends what changed (cells opt in via
   an incremental-state API; `builtin:kv` tracks dirty keys). A full
   checkpoint is written every K deltas or when delta bytes grow past a
   fraction of state size. Materialize = checkpoint + deltas, hash-verified.
3. **Deterministic replay for wasm cells.** Deterministic wasm cells log
   only their *inputs* (plus recorded clock/random values). Recovery and
   replication replay from the last checkpoint; a periodic state digest
   detects nondeterminism and quarantines the cell instead of diverging.
   Outputs are never re-emitted during replay.
4. **Guarantees are per-cell knobs**, all defaulting to today's behaviour:
   - durability: `fast` | `durable` | `replay` (wasm)
   - audit: `full` | `sampled:N` | `none`. Durability never depends on
     audit; `none` only removes per-turn audit records of non-durable turns.
5. **Consensus over storage.** Multi-node durability uses a quorum store
   over 3 or 5 independent object stores (majority conditional writes,
   Disk-Paxos-style ballots via incarnation numbers), with leader election
   and a replicated log on top. Crash-stop model; safety under any timing;
   liveness needs a majority.

## Consequences

- Durable cost tracks change size, not state size; replication ships logs.
- Wake/recovery may replay up to K deltas or inputs; K bounds it.
- Cells that want cheap durability must implement the incremental API or
  be deterministic wasm; others keep full snapshots (correct, slower).
- More moving parts in recovery (shards, chains, replay). Every path keeps
  the "fail loud, never silently diverge" rule and gets crash tests.
- Rejected for now: peer-to-peer Raft per shard group (lower latency,
  heavier operations; revisit if millisecond-commit multi-node becomes a
  requirement) and a thread-per-core runtime rewrite (revisit after the
  turn path is profiled clean).

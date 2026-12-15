# Durability hardening — 2026-12-15

Branch: `durability-hardening`. This document maps each reviewer finding to
the exact fix, the verification performed locally (2-vCPU container,
overlayfs), and what the new CI runs on GitHub-hosted runners.

## Reviewer findings -> fixes

| # | Finding | Fix | Local verification |
|---|---------|-----|--------------------|
| 1 | Reply/outbox delivered before the new snapshot is durable | `vat.rs`: single pre-delivery commit boundary — snapshot `put_deferred` -> `store.flush()` -> `turn.ok` append -> `log.flush()` all error-propagating; only then reply + outbox. Log-flush failure = failed-but-durable-state-persisted (no publish, no delivery; orphan CAS object is GC-reaped). `proc_cell.rs`: snapshot pump flushes before advancing `state_hash` (was advancing first; failure also wiped `state_hash` — a data-loss bug, fixed). `wasm_cell.rs`: had the exact reported pattern — now fsyncs before returning guest messages; failure fails the caller's promise fast instead of hanging to timeout | 5 new core tests incl. failure injection (deleted store root) and `reply_delivery_implies_flushed_verified_snapshot`; engine wasm persist-failure test; core 16/16, engine 7/7 |
| 2 | `put()` didn't fsync the containing directory | Verified already present at HEAD (shard dir + `objects/` + `tmp/` + root); preserved and documented | unit tests + docs |
| 3 | Existence shortcut mistakes unflushed deferred or corrupt objects for durable | `put()` on existing object: length-verify -> repair-by-rewrite (mismatch/zero-length) or verified fsync (file `sync_all` + shard dir + `objects/` + root), with inode-stability recheck against concurrent same-byte `put_deferred` renames | `put_repairs_truncated_and_zero_length_objects`, `put_on_unflushed_deferred_takes_verified_sync_path` |
| 4 | GC deletes concurrently written objects | Maintenance lock converted to `RwLock`: GC takes exclusive `write()` for its whole delete phase; `put`/`put_deferred`/`flush` take shared `read()` (writers no longer serialize against each other). Pending guard kept; single-process caveat documented | `gc_with_concurrent_writer_never_loses_a_returned_put` (20 standalone runs, no flake) |
| 5 | Event-log segment creation/rotation dir durability | New segment: `sync_all` + dir fsync before any append into it can be acked. Rotation: sealed fdatasync + new `sync_all` + parent dir fsync, before the batch write. Compaction dir fsync: verified already present, refactored onto named `fsync_dir` helper | 3 new tests incl. per-rotation dir-sync counting; 32/32 store tests |
| 6 | Multi-open EventLog | Already landed upstream (flock); kept intact | existing flock tests |
| 7 | Benchmark reused one store across configs | `storage_bench.rs`: fresh root per configuration; separate counters for real writes vs existence hits; logical vs physical bytes per config | corrected rerun: `objects_existing: 0` in every config |
| 8 | Power loss unproven | New `crash_harness` example (SIGKILL, 16/16 iterations locally) + `powerloss_ci` probe + CI: `durability.yml` runs SIGKILL matrix on ext4/xfs/btrfs loop volumes AND dm-flakey `drop_writes` power-loss simulation on ext4. The probe asserts the contract invariants (never silently corrupt; acked-before-window survives; unflushed deferred may vanish) | harness 16/16 local; power-loss verified by CI on runners |
| 9 | Clippy failures | All clippy lints fixed (`collapsible_if` in wasm_cell, `ptr_arg` x2, `unnecessary_cast`); manifest warnings cleaned (unused deps/fields removed) | `cargo clippy --workspace --all-targets -- -D warnings` passes clean |

## New capability (P2 economics)

- `compress.rs` — zstd-framed compression (`ZSP1` magic + original length;
  decompress verifies framing and length). Level 3 recommended for snapshots.
- `chunkdedup.rs` — incremental snapshots via chunk-level dedup:
  `put_chunks` stores only missing 1 KiB chunks (hash-addressed, reused from
  the CAS), `materialize` reassembles + verifies every chunk hash,
  `put_manifest`/`get_manifest` persist the `ChunkManifest` as a CAS object.
- `economics_bench` — three workloads with fresh stores each: random-unique
  4 KiB (zstd overhead ~0.5%), structured-compressible (24.5x), 100-byte
  incremental modifications (73.1% fewer stored bytes vs full snapshots;
  final state materializes byte-identical).

## What CI now proves on runners

- `durability.yml`: SIGKILL crash-recovery on ext4/xfs/btrfs; dm-flakey
  power-loss on ext4; store + core unit tests.
- `validation-benches.yml`: corrected storage benchmark, economics
  benchmark, 100k and 1M cell-density probes, default-fs SIGKILL harness —
  each uploads raw JSON/logs as artifacts.

## Known limits (stated, not hidden)

- dm-flakey models a lying device (writes dropped while fsync "succeeds");
  it is the standard VM-grade power-loss proxy, not hardware proof.
- GC/maintenance locking is single-process; multi-process store sharing
  remains out of scope (documented in cas.rs).
- Chunk-level dedup is a store-layer primitive; engine adoption (wiring
  vat snapshots through `put_chunks`) is a follow-up so the flag can be
  measured independently.

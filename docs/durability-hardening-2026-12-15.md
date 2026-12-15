# Durability hardening — 2026-12-15

Landed on `main` (tip `ab897ae`, plus the round-2 fixes below). This document
maps each reviewer finding to the exact fix, the verification performed
locally (2-vCPU container, overlayfs), and what CI proves on GitHub-hosted
runners.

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

## What CI proved on runners (all green at `ab897ae`; re-verified green at `719f1ab`)

- **Round-2 re-verification at `719f1ab`** (the content-hash + flush
  serialization fixes): `ci.yml` #39, `durability.yml` #11 (SIGKILL
  matrix + dm-flakey) and `validation-benches.yml` #11 all **success**.
  `heavy-benchmarks.yml` #7: `bench (all + linux suites)`,
  `solar fleet destructive test` and the `deathstarbench attempt` job
  **success**; the `savina attempt` job fails on a pre-existing external
  cause — Maven 3.8+ blocks plain-HTTP repositories and Savina's POM
  resolves `habanero-java-lib` from HTTP-only repos
  (`maven-default-http-blocker`) — unrelated to this repo's code.
- `durability.yml`: SIGKILL crash-recovery (8 iterations) on loop-mounted
  ext4, xfs and btrfs; dm-flakey `drop_writes` power-loss simulation on
  ext4 (10 s write windows / 3 s drop windows, writer killed mid-window,
  fsck, verify mode asserts the contract invariants); store + core unit
  tests in release mode. **Result: success.**
- `ci.yml`: rustfmt check, `cargo clippy --workspace --all-targets
  -- -D warnings`, full workspace tests. **Result: success.**
- `validation-benches.yml`: corrected storage benchmark (fresh store per
  configuration; `objects_existing: 0` in every configuration), economics
  benchmark (24.5x compression on structured-compressible data; 73.1%
  fewer bytes on the 100-byte incremental-modify workload with 14,632
  reused vs 5,372 new chunks and a byte-identical final state), 100k and
  1M cell-density probes (1M cells at 507 B/cell awake and asleep, wake
  p99 27 us, create p99 11 us) and the SIGKILL harness on the default fs.
  **Result: success; raw JSON/logs uploaded as artifacts** (archived
  locally as `download/bench_data/`).

## Round 2 — re-review fixes (2026-12-15, same day)

A second review pass found four remaining concerns. Two were concrete code
defects and are fixed here; the other two are scope boundaries and are now
stated explicitly under "Known limits".

| # | Finding | Fix | Verification |
|---|---------|-----|--------------|
| 10 | `put_deferred()` trusted an existing object path without any integrity check (`put()` checked length only) | Existing-path now verifies the **content hash** (streaming, 64 KiB buffer, constant memory) in both `put` and `put_deferred`. In `put_deferred`: intact object → handle **re-queued** for the next flush (dedup by inode, so same-process duplicates add no handle); corrupt / wrong-length / unreadable → replaced via the deferred write. Re-queueing closes the survivor hole: an unflushed `put_deferred` from a crashed run whose file survived is now actually fsynced by the next flush instead of being reported durable on presence alone | new tests `put_repairs_same_length_corruption`, `put_deferred_repairs_corrupt_existing`, `put_deferred_requeues_existing_survivor`; all 39 store tests pass; clippy `-D warnings` clean |
| 11 | Concurrent `flush()` calls were not serialized: a racing flush could `mem::take` the caller's just-enqueued handle, so the caller's flush returned `Ok(0)` while that sync was still in flight — undermining durability-before-acknowledgement | New `flush_lock: Mutex<()>` held for the whole flush body. Guarantee now: any flush that *begins* after a `put_deferred` returned has synced that object when it returns (either it took the handle itself, or an earlier flush took it — and earlier flushes complete fully before later ones start). The only uncovered window is a put racing a *running* flush, unchanged and documented. (`EventLog::flush` needed no change: it serializes through the single writer thread via `Msg::Flush` + reply channel.) | new stress test `flush_serialized_under_concurrent_puts` (8 threads × 25 put_deferred+flush rounds, all objects verified, nothing left pending); pre-existing idempotence test unchanged and passing |

## Known limits (stated, not hidden)

- **Device semantics, precisely.** On devices that honor `fsync` and the
  write/order guarantees of ext4/xfs/btrfs, no acknowledged write is lost.
  The dm-flakey `drop_writes` job models a *lying* device (writes dropped
  while fsync "succeeds"): there the contract is no corruption, clean
  recovery (WAL repair + verify-on-read) and not-everything-lost — it
  deliberately permits writes lost inside the failed window. Green CI
  therefore does **not** mean zero acknowledged-write loss on a device
  that lies about fsync. It is the standard VM-grade power-loss proxy,
  not hardware proof.
- **Outbox delivery window.** A crash after the state commit but before
  outbox messages are delivered can lose those messages. The fix path is
  the transactional-outbox pattern: persist delivery intent in the same
  commit as the state, then a background relay with at-least-once
  delivery and idempotent consumption. Not yet implemented.
- **Foundations, not complete systems.** The transaction, timer,
  migration and replication modules are foundations (interfaces, local
  machinery, tests), not complete distributed implementations.
- GC/maintenance locking is single-process; multi-process store sharing
  remains out of scope (documented in cas.rs).
- Chunk-level dedup is a store-layer primitive; engine adoption (wiring
  vat snapshots through `put_chunks`) is a follow-up so the flag can be
  measured independently.

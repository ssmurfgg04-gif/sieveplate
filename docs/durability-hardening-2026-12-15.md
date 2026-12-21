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

## Round 3 — the five unfinished areas, implemented (2026-12-15)

The "unfinished" list from rounds 1–2 was executed end to end. Each item
below states what exists now, what it guarantees, and where its boundary
still is.

### 1. Transactional outbox + relay (was: not implemented)

A crash between a turn's commit and its fabric deliveries used to lose the
reply and every send. Now the vat serializes the turn's delivery set (the
auto-reply plus every send, sender stamped) into a **second CAS object
written in the same store flush as the snapshot**, pinned by the `turn.ok`
record (`outbox`/`oseq`/`n` attrs). The log flush remains the commit
point: before it neither the turn nor its outbox exists; after it both are
durable. Delivery happens right after the commit; anything the fabric
rejects (dead peer, host down) is handed to the **relay**, which retries
until accepted and appends an `outbox.del` mark (best-effort — losing a
mark costs one redelivery, never a loss). On boot, `RelayService::recover`
re-queues committed-but-unmarked outboxes from the event log and gives
each vat its durable `oseq` watermark. **Guarantee: at-least-once.**
Boundaries: `persist_on_turn = false` keeps an explicit at-most-once path
(documented); consumers tolerate redelivery of an envelope id (idempotent
verbs, promise resolution). Commits `a124848`.

### 2. Durable 2PC transactions (was: ledger only)

`TransactionCoordinator` existed; nothing drove participants. The vat now
implements the participant protocol (`__tx_prepare` / `__tx_commit` /
`__tx_abort`, system kinds that never reach cell handlers): prepare holds
a caller-supplied rollback snapshot hash (validated against the CAS),
commit is an idempotent stash clear, abort **restores the cell from the
held rollback point and persists the restored state durably** (an undo
that only rewound memory would be silently undone by the next wake).
`Host::transact` drives it over the fabric: begin (idempotent by key) →
prepare round → on refusal: ledger abort (fsynced) + undo to acked
participants → all acked: prepare+commit fsynced **before** participants
learn the decision. Boot recovery aborts every in-doubt transaction —
safe because commit is recorded only after a full prepare round.
Boundaries: participant stashes are in-memory (a participant crash loses
its undo ability — needs a durable participant journal, future work);
blocking-if-coordinator-down is inherent 2PC. Commit `1fc14db`.

### 3. Durable timers (was: queue without firing)

`TimerQueue` persisted schedule/cancel/due; nothing fired. `TimerService`
now delivers due timers through the fabric and removes a timer from the
durable queue **only after the fabric accepted** the envelope — a crash
between delivery and removal refires on the next boot (at-least-once,
same contract as the relay). Boot re-arm is free: the queue reloads from
disk, so timers scheduled before a restart fire after it.
`TimerQueue::schedule` now compares semantic content (deadline/target/
kind/payload), not the generated id, so resubmitting the same intent with
a fresh id is the intended no-op. Boundaries: at-least-once firing —
consumers dedup via the idempotency key. Commit `7063d16`.

### 4. Migration: state chains + host-to-host relocation (was: single-hop registry)

`MigrationRegistry::migrate` now composes registered single-hop functions
into a chain (BFS): 1→2 + 2→3 upgrades 1→3 without a direct registration;
no-path is an explicit error. Cell relocation is real: `VatCtrl::ExportState`
produces a portable bundle (template, **serialized capability table**,
persist policy, fsynced snapshot hash) — valid for evicted cells too;
`Host::export_cell`/`import_cell` are the serializable wire format
(`CellExport`), import verifies the snapshot hash by content addressing
and rebuilds the cell **with its capabilities** (restores no longer lose
them); `migration::relocate_cell` orchestrates export → import → destroy.
Boundary: relocation is not atomic — a crash between import and destroy
leaves both copies (source owns routing; retry the destroy). Commit
`3e3666f`.

### 5. Replication: data actually ships (was: ledger only)

`replicate_cell` ships the leader's export bundle to replica hosts: each
replica stores it in its own CAS as a **cold copy** (no live cell, so
routing never splits), the leader records a durable ack per replica, and
quorum is evaluated and audited. `promote_replica` materializes a cold
replica from its stored bundle (located via the `replica.receive` audit
event), with the snapshot hash re-verified on the way up. Boundary:
same-process replica hosts here; cross-process callers ship the
`CellExport` bundle with their own transport and ack via the ledger.
Commit `3259520`.

### 6. Lying devices: detection at ack time (was: explicitly limited)

> **Superseded (2026-12-21, review I2):** the read-back verification described below was removed. It read the page cache, not the device, so it could not catch a dropped write, and it doubled the read work of every durable commit. A failed fsync is now never retried: the object is rewritten into a fresh file (review I1). See SECURITY.md and `crates/sieveplate-store/src/cas.rs`.

Round 1's honest statement was: green CI does not prove zero
acknowledged-write loss on a device that lies about fsync. The store now
**verifies at ack time**: `sync_verify_and_repair` fsyncs, reads the
content back through the same handle, and hash-compares it. A dropped
write is caught at the moment durability was claimed: the original
content (retained per pending object) is rewritten once and re-verified;
if that fails too, the flush **fails loudly** (`flush_verify_failures`
counter + error) — the caller must never be told data is durable when the
device is not honoring its acks. Wired into both write paths (group-commit
flush, single- and multi-thread; synchronous `put`). Remaining boundary
(physics, not software): a device that lies about *reads* as well —
serving stale bytes that hash to the expected value — is undetectable at
this layer. Commit `a21ca69`.

### 7. Savina benchmark (was: external Maven failure)

Root cause: Maven 3.8+ blocks plain-HTTP repositories, and Savina's pom
declares `http://scala-tools.org` and `http://www.cs.rice.edu/...` for
`habanero-java-lib` 0.1.3. Verified before changing anything: the Rice
repo is **alive over https** (jar serves, 391 KB; its pom deps are all on
Central) and every scala-tools artifact Savina needs moved to Central. The
workflow now writes a user `settings.xml` that neutralizes the default
blocker and mirrors the two dead-HTTP repo ids to their live https homes;
validated locally with `mvn dependency:resolve` (Maven 3.9.9): all three
previously-unresolvable artifacts fetch. Commit `efe2d52`.

## Known limits (stated, not hidden)

- **Device semantics, precisely.** On devices that honor `fsync` and the
  write/order guarantees of ext4/xfs/btrfs, no acknowledged write is lost.
  Since round 3, the store detects and repairs a dropped write at ack
  time (read-back verification) and fails loudly if the repair cannot
  stick. What remains impossible at this layer: a device that lies about
  *reads* too — serving stale bytes that hash to the expected value. The
  dm-flakey `drop_writes` job models the lying device: the contract is no
  corruption, clean recovery (WAL repair + verify-on-read) and
  not-everything-lost. It is the standard VM-grade power-loss proxy, not
  hardware proof.
- **Outbox delivery is at-least-once, not exactly-once.** Round 3 closed
  the loss window (commit and delivery intent are now one durable unit;
  a relay completes interrupted deliveries). Redelivery after a crash is
  possible by design; consumers must stay idempotent. `persist_on_turn =
  false` remains an explicit at-most-once path.
- **Transactions are real 2PC with the protocol's inherent limits:**
  participants block while the coordinator is down; participant undo
  stashes are in-memory (a participant crash between prepare and abort
  loses its undo ability — a durable participant journal is future work).
- **Timers, migration and replication are implemented with their
  boundaries stated:** at-least-once timer firing (idempotency-key dedup),
  non-atomic relocation (crash between import and destroy leaves both
  copies until the destroy is retried), and same-process replication
  shipping (cross-process callers use the serializable `CellExport`
  bundle with their own transport).
- GC/maintenance locking is single-process; multi-process store sharing
  remains out of scope (documented in cas.rs).
- Chunk-level dedup is a store-layer primitive; engine adoption (wiring
  vat snapshots through `put_chunks`) is a follow-up so the flag can be
  measured independently.

# Round 4: recovery, participant journal, dedup, remote replication

Branch `validation-and-fixes-2026-12-15`. All results below come from tests
that run in CI on GitHub runners.

## What changed

| Area | Change | Test |
|---|---|---|
| Cell recovery | Log carries `cell.spec` + snapshot pointers (`turn.ok.snap`, `cell.evict.snap`, ...). `Host::recover_cells()` rebuilds thread cells as sleeping stubs at their last committed snapshot; `checkpoint_cells()` bounds replay. `sieve run` recovers before creating declared cells and refuses to boot on a missing snapshot. | `ctl/tests/restart_recovery.rs` |
| 2PC participant | `tx.prepared` is journaled and flushed BEFORE the prepare ack; boot resolves each open prepare against the coordinator ledger (Committed -> retire, Aborted/undecided -> undo; unknown ledger -> stays armed, reported `tx_in_doubt`). | `ctl/tests/tx_participant_crash.rs` |
| Chunk dedup | `put_snapshot_deferred` / `get_snapshot`: states >= 4 KiB are stored as verified 1 KiB chunks + manifest; snapshot hash is the manifest hash. Wired into vat commit/evict/snapshot/export, host export/import/restore, tx undo. Every chunk still goes through `put_deferred` (re-verified on disk). | `store/chunkdedup.rs`, `restart_recovery.rs::large_state_*` |
| Replication | `replicate_cell_remote`: bundle shipped over the fabric (`__replica_put`), replica vat stores durably + journals `replica.receive`, acks with content hash; leader records only verified acks. | `ctl/tests/replication_remote.rs` |
| Store tooling | `store verify/query` read-only; `gc/backup/restore` take the log lock barrier; verified/atomic backups. | `store_cmd` tests, `store/backup.rs` |

## Round 5 additions (all four former limits closed)

- **Duplicate delivery**: outbox sends carry an idempotency key
  (`Envelope.dedup`, `host/vat/bootnonce/id`), recorded as `dk` in `turn.ok`.
  Receivers drop repeats; the seen-set is rebuilt from the log at boot.
  Limits: window of 100k keys; non-persisting cells keep it in memory only;
  the envelope gained a trailing field, so hosts must be upgraded together;
  call/reply and unkeyed envelopes are not deduplicated.
- **`store gc`** now computes reachability (log attrs, sidecars, chunk closure;
  `--keep-snapshots N`, `--dry-run`, refuses without a verified log unless
  `--force`). Test: gc never breaks recovery.
- **Process and wasm cells** are recovered from `cell.spec` / `cell.pstate`.
- **Remote coordinator in-doubt**: participants send `__tx_inquire`; unknown
  verdict means presumed abort; pending or unreachable keeps retrying.
  Assumes participant and coordinator share the vat name.

## Round 6 (Dec 16): every item from the round-4 "known limits" list is closed

| Former limit | Status | Where |
|---|---|---|
| Duplicate delivery (relay at-least-once, no receiver dedup) | Closed in round 5: durable idempotency key on the wire, seen-set rebuilt from the log | `ctl/tests/duplicate_delivery.rs` |
| `store gc` kept everything | Closed in round 5: reachability roots + chunk closure | `ctl/tests/restart_recovery.rs::gc_never_breaks_recovery` |
| Process/wasm cells not recovered | Closed in round 5 | `ctl/tests/out_of_vat_recovery.rs` |
| Remote coordinator in-doubt stays armed | Closed in round 5: `__tx_inquire`, presumed abort | `ctl/tests/tx_remote_inquiry.rs` |
| Log compaction safety was a documented rule | Closed: `Host::compact_log` / `sieve store compact` clamp to checkpoint, oldest unacked send, oldest open prepare | `ctl/tests/compaction_scrub.rs` |

Also closed this round, each with tests on GitHub runners: O(N) idle sweep
(deadline index), per-cell eviction flush (batched), per-turn log flush
(group commit), event-log double record build (single pass), capabilities lost
on restore, wall-clock timer drift and double fire after restart, unbounded
blocked senders in wake storms (typed `Overloaded` shedding), cold bitrot
(`sieve store scrub`), 13 of 17 security findings (all Critical/High).

## Known limits (still open)

Measured or design limits that remain. Nothing below is hidden in the README.

- **Sharded event log built** (branch `validation-sharded-log`): each vat
  appends to its own hash-chained shard (`events.jsonl.shards/<vat>/`), host
  records to the base file (`_host`); seqs are host-wide and causal; readers
  verify each chain and merge by seq. *Consensus limit closed (branch
  `validation-consensus`):* `QuorumStore` runs Paxos over N
  independent buckets (crash-stop, not Byzantine; safe under any timing;
  live with a majority), and `QuorumLog` adds ballot-fenced leader election
  and a replicated log. One bucket (minority) failing no longer stops
  durable acks or takeover; a majority outage fails writes cleanly, never
  acks. Still open: a backend that rolls back acknowledged writes is not
  tolerated; membership is static (no reconfiguration); log has no
  truncation. See "Quorum mode" in `durability-tiers-and-fencing.md`.
- **Takeover is lease-bound**: 10.8 s p50 at the default 10 s hold; 320 ms at
  250/100 ms lease constants. Measured with two processes on one runner, not
  two machines.
- **Object-store client**: `http://` endpoints only (https refused), blocking
  I/O inside async code, fs backend locks are single-machine (not NFS).
  Bucket restore re-imports checkpoints; event-log segments are copied for
  audit, not replayed. Placement "least loaded" counts live cells only.
- **Durability is chosen per cell**, not per message (`fast` | `durable`).
  `fast` acks can be lost if the node dies before the next group commit.
- **Migrate-on-idle** only notifies a placement hook; Host installs none, so
  idle cells passivate in place.
- **Dedup window** is 100k keys per vat; non-persisting cells keep it in
  memory only; call/reply envelopes are not deduplicated; the envelope gained
  a field, so mixed-version hosts must upgrade together.
- **Security**: all 17 audit findings closed (SA-12/15/16/17 on branch
  `validation-security-close`). Residual: worker namespaces depend on
  unprivileged userns; where the host forbids it (stock Ubuntu 24.04
  AppArmor) workers fall back to shared namespaces and the sandbox report
  says why. Default sealed-frame limit is 4 MiB: larger single envelopes
  need `LinkConfig::with_max_frame`. See `docs/security-audit-2026-12-15.md`.
- **Background scrubber**: start/stop tested; detection is tested through
  `sieve store scrub`, not through the background thread.
- **Event log with many writers**: 8 writers sharing one log were still below
  1 writer in `storage_bench` (225k vs 1.60M rec/s); the dedicated A/B bench
  did not report 8 writers, so this is unconfirmed either way.
- **Raw `EventLog::compact`** stays an unchecked primitive; only the
  host/CLI entry points enforce safety.
- **Power loss** is simulated (dm-flakey on ext4 in CI). One dm-flakey run
  failed once and passed on an unchanged re-run; cause not found. No btrfs or
  real hardware power-cut runs.
- ~~**Durable turns cost more as cell state grows**~~ — CLOSED for cells
  with incremental state (branch `validation-delta-commit`): `builtin:kv`
  commits a delta chained to a base snapshot (full checkpoint every 64
  links or when deltas exceed half the base). Small durable kv put, p50:
  1 KB 461->378 µs, 100 KB 1.71 ms->384 µs, 1 MB 7.16 ms->389 µs, 10 MB
  61.9 ms->361 µs (workflow `delta-ab`, same runner). Still open for cells
  that do not implement `delta_begin/take_delta/apply_delta` (counter,
  wasm, process cells): they keep whole-state snapshots. See
  docs/durability-classes.md.
- **Durable throughput with more vats: partly closed.** Built: per-vat
  log shards, one writer thread, a host-wide fsync coordinator (inline
  sync when no round runs, timed audit flushes off the vat thread) and
  ticketed content-store group commit. A/B on one runner (sharded-log-ab
  3a04016, median of 5, interleaved), durable turns/s main -> branch:
  x4 senders 1/2/4 vats 2,467/2,772/2,575 -> 2,451/2,764/2,659;
  x16 senders 1/2/4/8 vats 7,345/4,799/4,927/3,291 ->
  7,256/4,938/5,317/3,929 (8x16 p99 16.4 -> 13.2 ms). Non-durable rows
  are within noise of main; 8x1 p99 91 -> 62 us. Still open: at 16
  senders, 2+ vats are slower than 1 vat. Each vat then batches fewer
  turns per commit, and the per-turn snapshot cost does not shrink.
- **Message throughput is below Akka/Erlang**: Savina PingPong 2.1x slower
  than Akka and 15x slower than Erlang; ThreadRing, Counting, Fork-Join,
  Chameneos 11-54x slower than Akka (same runner). Every message is a
  transactional, audited turn.
- **Non-durable audit records** can lose up to ~5 ms on a crash (lazy flush);
  durable turns are unaffected.
- Benchmarks: `docs/benchmarks-standard-2026-12-15.md`.


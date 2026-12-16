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

Updated Dec 16 (evening) after all validation branches were merged onto
main (`validation-integration-1216`). Measured or design limits that remain;
nothing below is hidden in the README. Numbers:
`docs/benchmarks-standard-2026-12-15.md`, section "Integration".

Closed in this merge, with tests on GitHub runners:

- Consensus: `QuorumStore` (Paxos over N buckets, crash-stop) and
  `QuorumLog` (ballot-fenced leader, replicated log). A minority of buckets
  failing no longer stops durable acks or takeover.
- Sharded event log: per-vat hash-chained shards, host-wide fsync
  coordinator, timed audit flush off the vat thread, ticketed content-store
  group commit. Durable 4-sender throughput now rises 1 → 2 → 4 vats
  (1,237 → 1,424 → 1,795 turns/s); no row worse than main beyond noise.
- Delta commits for `builtin:kv` (durable put on a 10 MB cell 118.9 ms ->
  0.77 ms p50; YCSB A on one durable cell 44 -> 630 ops/s; same-runner
  A/B against main).
- Deterministic-replay wasm cells, and compaction now clamps to each replay
  cell's newest `cell.rckpt` (it used to be able to drop inputs a replay
  cell still needed).
- Audit levels per cell (`full | sampled:N | none`); Savina x0.1 with
  audit off: PingPong 0.4× Akka's time.
- All 17 security findings closed (SA-12/15/16/17 in this merge).
- Power-loss flake root-caused and fixed: a dm-flakey dropped block in the
  middle of the active log segment left unparseable bytes before valid
  records, and the log refused to open. The log now truncates to the last
  verified record (a consistent prefix) and logs the repair. Test:
  `eventlog::power_loss_dropped_block_in_active_segment_recovers_to_prefix`.
- Quorum test flake fixed (a straggling accept made the frozen stale
  snapshot out of date).

Still open:

- **Quorum**: a backend that rolls back acknowledged writes is not
  tolerated; membership is static (no reconfiguration); the replicated log
  has no truncation. See "Quorum mode" in `durability-tiers-and-fencing.md`.
- **Durable throughput at 16 senders**: 2+ vats are slower than 1 vat
  (4,027 at 1 vat vs 2,766 / 2,746 / 2,583 at 2 / 4 / 8 vats). Each vat
  batches fewer turns per commit, and the per-turn snapshot cost does not
  shrink.
- **Deltas only for `builtin:kv`**: counter, wasm and process cells still
  write whole-state snapshots per durable turn. Recovery time of long delta
  chains (up to 64 links) is not measured.
- **Message throughput below Akka/Erlang** with audit on: Savina 1.0–1.6×
  Akka on PingPong, 4–35× on ThreadRing, Counting, Fork-Join, Chameneos;
  8–18× below Erlang. With audit off, PingPong beats Akka and the rest stay
  1.5–24× behind (x0.1 sizes). Every message is still a transactional turn.
- **Replay cells**: recovery reads the whole merged host log, not only the
  cell's shard; followers poll the log (no push shipping) and nothing
  promotes a follower automatically; a guest that `stat`s a file it wrote
  in the same turn sees the real mtime; recovery with 1,000 turns since a
  checkpoint takes 4.1 s for a 1 MiB kv guest (pick K accordingly).
- **Non-durable audit records** can lose up to ~5 ms on a crash (timed
  flush); durable turns are unaffected. With `audit: none` there is no audit
  record for non-durable turns at all.
- **Memory is only partly returned**: in the scale ladder (up to 25M
  cells) RSS does not drop when cells sleep, and after every cell is
  destroyed it is still 74–89% of the awake peak (the allocator trim after
  bulk evictions returns the rest). Sleeping cells cost the same map slot
  as awake ones (184 B times the hash map's overhead); boxing live entries
  would halve a sleeping cell's slot but costs awake cells more, so it was
  measured and not kept. The wake-all slowdown at 5M+ cells is fixed by
  bulk wake (~99k cells/s at 10M).
- **Disk after compaction** keeps up to one 16 MiB active segment per log
  shard (37 MB at 10M cells over 4 vats, vs 7.6 MB with one log).
- **One-by-one eviction** is one fsync per cell (133–457 µs/cell on
  GitHub runners, varying run to run); use bulk eviction for many cells.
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
- **Security residuals**: worker namespaces depend on unprivileged userns;
  where the host forbids it (stock Ubuntu 24.04 AppArmor) workers fall back
  to shared namespaces and the sandbox report says why. Default sealed-frame
  limit is 4 MiB. See `docs/security-audit-2026-12-15.md`.
- **Background scrubber**: start/stop tested; detection is tested through
  `sieve store scrub`, not through the background thread.
- **Raw `EventLog::compact`** stays an unchecked primitive; only the
  host/CLI entry points enforce safety.
- **Power loss** is simulated (dm-flakey on ext4 in CI). No btrfs or real
  hardware power-cut runs.
- **Per-message cost is in the audit record path**: with audit on, the
  log writer thread takes 37–50% of CPU in Savina (SHA-256 chain, a JSON
  round trip and hex strings per record); with audit off, per-turn
  bookkeeping (metrics keyed by `String`, SipHash lookups) leads. Neither is
  optimised yet. Profile: "Where the time goes" in the benchmarks doc.

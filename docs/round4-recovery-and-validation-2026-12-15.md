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

## Known limits (as of Dec 17)

> Some of these were closed since (for example, one claim per node instead of
> one lease per cell). The current list is [LIMITATIONS.md](LIMITATIONS.md).

Updated Dec 16 (evening) after all validation branches were merged onto
main (`validation-integration-1216`). Measured or design limits that remain;
nothing below is hidden in the README. Numbers:
`docs/benchmarks-standard-2026-12-15.md`, section "Integration".

Update Dec 17 (branch `validation-failover-durable-savina`): multi-node
failover measured, durable 16-sender scaling fixed, audit-record cheap wins.
Numbers: `docs/benchmarks-standard-2026-12-15.md`, section "Dec 17".

- **Failover measured**: three nodes under durable write load, one node
  SIGKILLed or SIGSTOPped, five trials per row. Takeover p50 14.2 s at the
  default leases (5 s TTL, 10 s hold), 2.3 s at 1 s / 1 s, 1.1 s at
  500 / 250 ms; zero acknowledged-write loss and zero duplicates in all 55
  trials. At 480 cells, takeover p50 went from 19.6 s to 5.0 s (orphan scan
  reads leases concurrently). Bucket-acked durable writes went from ~430–530
  to ~750–910 writes/s (two bucket requests per write instead of four).
- **Durable throughput at 16 senders**: one host-wide committer syncs every vat's
  durable batches as one round. At 16 senders, 8 vats went from 2,842 to
  4,833 turns/s (+70%) and 2,335 to 3,322 (+42%) on two runners, same-job
  A/B against main; throughput now rises from 2 to 8 vats and 8 vats beats
  1 vat. 1-sender rows stay within 2% of main on quiet runners.
- **Audit record path**: records are binary (format 2) with raw 32-byte
  hashes, and per-turn metrics are fixed counters. Savina x0.1 gains
  +10–22% on five of six benches with audit full and +11–23% on
  all six with audit none (same-job run against main; PingPong with audit
  full is unchanged within its bimodal noise). Old JSON logs stay readable; mixed segments
  work; downgrading to a build that only reads JSON does not. See
  `docs/event-log-format.md`.

Closed in the Dec 16 merge, with tests on GitHub runners:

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
- **Durable throughput**: at 16 senders, 2 vats is still 7–15% below 1 vat
  (one vat gets all senders into one batch), and 2 vats × 4 senders is
  4–7% below main. On a very fast local disk the multi-vat gain mostly
  disappears. Every durable
  turn on a counter, wasm or process cell still writes one content-store
  object and syncs it, so throughput is bounded by file syncs, not by the
  log.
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
- **Takeover is lease-bound**: about remaining TTL + loss hold + one orphan
  scan. Three nodes under load: 14.2 s p50 at the defaults, 2.3 s at
  1 s / 1 s, 1.1 s at 500 / 250 ms (two-process standby without load: 320 ms
  at 250 / 100 ms). All on one runner with one MinIO, not separate machines.
- **Lease renewal scales with cells**: every owned cell renews its own lease
  (one conditional write per cell every ttl/3). At 160 cells per node,
  takeover p95 is 6.9 s and the worst cell 11.9 s at 1 s / 1 s leases, and
  throughput drops to 516 writes/s. A per-node lease is not built.
- **Quorum mode is slow and needs longer leases**: on three MinIO servers on
  one runner, ~95–160 durable writes/s with one-round reads (`quorum-fast:`)
  and ~50/s with consensus reads; takeover 4.5 s at 1 s / 1 s and 16.6 s at
  the defaults. Leases under ~1 s expire while cells are created, and at
  160 cells per node (2 s / 2 s) renewals fall behind and a cell stayed
  unreachable for 30 s, so that row has no result.
- **Pause is detected by timeout**: a SIGSTOPped node keeps its connections
  open, so clients learn only after their reply timeout (pause takeover
  3.2 s vs kill 2.3 s at 1 s / 1 s). An fs bucket's flock is held by a
  stopped process, so the pause rows run on MinIO only.
- **Object-store client**: `http://` endpoints only (https refused), a new
  TCP connection per request (no keep-alive), blocking I/O inside async code, fs backend locks are single-machine (not NFS).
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
- **Per-message cost**: the JSON round trip, hex strings and String-keyed
  metrics are gone (Dec 17), but every message is still a transactional
  turn with a SHA-256-chained record when audit is on. Savina stays
  3.8–38× (audit full) and 1.5–20× (audit none) behind Akka. Savina PingPong is bimodal on
  shared runners (samples cluster at 18–19 ms or 23–31 ms in both builds),
  so single PingPong ratios move ±20% run to run.

# Limitations found in December 2026, and what became of them

> **This is a record, not the current state.** Most of what the first half
> lists was fixed since: the table under "Status update" and the notes after
> it say what, and with which test. What is open today is in
> [LIMITATIONS.md](LIMITATIONS.md).

## The validation sprint (Dec 15, commit `4e05ce9`)

Machine for all local [M] numbers: i5-8350U (4C/8T), 15.9 GiB RAM, powersave governor, load 2-12 during sprint (agents serialized by flock for measured runs, builds still contended). Published BENCHMARKS.md numbers use a performance-governor cloud core — **not reproduced locally**; do not mix the two sets.

## Not measured this sprint (lock starvation / cutoff) [NM]
- **A EventLog scaling matrix** (vats 1-16 × senders 1-32, p50/p95/p99, ceiling): harnesses built in worktree `/tmp/opencode/sieve-A` (`eventlog_scaling.rs`, `multivat_turns.rs`), batch timed out 1h on lock, relaunched 18:13, sprint closed before runs. Partial evidence only: storage_bench append x1 72,170 rec/s, x4 47,647 rec/s, flush/200 15,363 rec/s [M].
- **B full durable-txn matrix** (complete CAS+EventLog+ack latency; 16/64KiB unique; 16/32 writers): first harness run 0-byte failure, rerun queued. Evidence available is storage_bench durable-put-fsync + deferred-flush rows [M].
- **C full batch sweep** (100/500/1000 in-harness): only batch-10 deferred flush [M] + agent-reported batch-1000 parallel ≈2.3ms/obj cross-check.
- **Full workspace `cargo test` counts** @4e05ce9: not run. (Store+core CI-equivalent DID complete post-cutoff: 59/59 pass, EXIT=0, 111.7s [M, BASE addendum]; ctl targeted suites 15/15 via G [M].)
- **G solar attempt 2, dm-flakey local run**: pending at cutoff (solar2 phase-1 in progress; attempt 1 vacuous+discarded).
- **Savina / DeathStarBench runs**: impossible here (no JDK/Maven/Docker) and no Sieveplate adapter exists in either suite — no universal-suite numbers for Sieveplate exist anywhere.
- **Kaggle turn/scale-to-zero rows**: anomalous (2,547µs / 5,387µs p50) vs same-run Linux rows normal and vs local runs — treat as throttling/first-run artifact until clean rerun.

## Proven [M] (this sprint, @4e05ce9)
- Store/core/ctl targeted suites pass locally; crash_harness SIGKILL×8 on btrfs 8/8 (page cache survived — **not** power loss).
- 1M realistic cells: create/sleep/wake/resurrect rates, RSS 2,253 B/cell sleeping, disk 1,765 B/cell, 0 errors; 8-vat gains real (turns 8.1× @100k).
- Wake storms: blocking backpressure, 0 dropped at 1M burst; sustained ~1,720 cycles/s flat to 1M.
- SIGKILL+restart @100k: ready 21.26s, sampled loss/dup 0.
- Group-commit/small-flush pathology on btrfs quantified; per-object fsync 59 ops/s x1 → 363 ops/s x8.

## Partially proven
- dm-flakey power-loss: CI ext4-only, contract allows losing acked-during-window writes; survivors reclassified. No btrfs record.
- Fsync-lie detection: proven for CAS (simulated); EventLog has fdatasync-only + open-time repair, no read-back.
- Bitrot: verify-on-read/repair-on-put proven; cold sleeping objects unchecked until read (no scrub).
- Multi-cell atomicity: 2PC boot-abort with graceful-shutdown simulation; participant undo in-memory (participant crash loses undo).
- Timers after graceful restart proven; after SIGKILL / wall-clock jumps unproven (SystemTime).
- Replication/promotion same-process only; cross-process transport is caller's job, untested.
- Economics: model [E] on [M] inputs that predate fresh B/C/D runs for some rows; dominant uncertainty = real bytes per durable change (~100× swing).

## Unproven / contradicted
- **Zero idle CPU at population scale: contradicted** — 30.9% of a core @1M sleeping cells (linear scan).
- Sleep/restore rates on real disk at scale: btrfs 35.1/s sleep → 1M ≈7.9h [C]. Tmpfs rates must not be quoted as disk rates.
- Published 31-43µs wake / 15µs turn: not reproduced with realistic cells (210-305µs wake baseline; 43µs turn contended local; 2,547µs Kaggle anomaly).
- Caps survive restore: caps lost on restore_cell path (host.rs:753).
- Host auto-resurrection on start: Host::start never recreates cells; needs external manifest driver (proven only at 1k via solar manifest).
- 1M host-restart resurrection correctness; migration crash-window atomicity; replica crash mid-ship; true hardware power-loss mid-fsync on deployment fs.
- GPU anything in stock runtime: no GPU code path exists.

## Requires physical hardware / customer participation
True power-loss (hardware power-cut rig on target fs/NVMe), perf-governor idle-machine reruns for quotable absolutes, cloud-NVMe flush ceilings, real solar-fleet ingest (bytes/change, GC steady state), Savina adapter validation by an actor-framework user, any multi-process/multi-host durability claim.

## Status update — Dec 16, 2026 (after the fix rounds; measured on GitHub runners)

The sprint record above is kept as written. This section says what changed
since; numbers are from `ubuntu-latest` runners (ext4), not the sprint laptop,
so compare ratios within a run, not absolutes across machines.

| Sprint finding | Now | Evidence |
|---|---|---|
| Idle CPU 30.9% of a core @1M (O(N) sweep) | **Fixed.** Deadline index; sleeping cells cost nothing per tick. 100k sleeping: 1.6% → 0.1% of a core (counter floor) | `vat-perf` workflow; `vat::tests` sweep-cost test |
| Sleep-to-disk 35/s (per-cell flush) | **Fixed.** Batched eviction, one flush per batch: 1,028 → 16,047 cells/s; 100k cells asleep 32.9 s → 2.3 s (ext4 runner; btrfs not re-run) | `vat-perf` |
| Per-turn log flush dominates durable numbers | **Fixed.** Group commit: durable bursts 2.2k → 12.6k turns/s, fast bursts 7.0k → 116k turns/s; serial unchanged (6.9k fast / 2.2k durable) | `docs/durability-classes.md` |
| EventLog double record build, decline with senders | **Fixed** (single pass, backpressure instead of forced flush): 1 writer 181k → 1.60M rec/s, 4 writers ~310k → ~1.6M rec/s | `eventlog-ab` workflow (retired Dec 21; `fix-ab` reruns it) |
| Caps lost on restore (host.rs:753) | **Fixed**, also across restart and for snapshot hashes of destroyed cells | `caps_survive_snapshot_destroy_restore_and_restart` |
| Storm: 959k blocked senders, +3.5 GiB, blocking-only | **Fixed.** Per-vat waiter limit (default 65,536); beyond it typed `Overloaded`; relay retries. Bounded waiters and zero loss are tested; the 1M-storm RSS has not been re-measured | `storm_is_shed_with_bounded_waiters_and_no_loss`, `relay_retries_overloaded_until_all_arrive` |
| Timers on SystemTime, no clock-jump tests | **Fixed.** Monotonic scheduling, wall deadlines persisted, `timer.fired` fencing | `wall_jump_forward_does_not_fire_early`, `wall_jump_backward_does_not_stall`, `restart_with_overdue_timer_fires_exactly_once`, `fence_blocks_double_fire_after_restart` |
| Host::start never resurrects cells | **Fixed** in round 4 (`recover_cells`), including process and wasm cells | `restart_recovery.rs`, `out_of_vat_recovery.rs` |
| 2PC participant undo in memory | **Fixed** in round 4 (journaled `tx.prepared`), remote coordinator inquiry in round 5 | `tx_participant_crash.rs`, `tx_remote_inquiry.rs` |
| Replication same-process only | **Fixed**: cross-process shipping (round 4) and an object-store tier with lease fencing | `replication_remote.rs`, `fencing_cluster.rs` |
| Cold bitrot latent until read | **Fixed**: `sieve store scrub` (+ optional background scrubber) | `compaction_scrub.rs` |
| Migration crash-window atomicity | **Tested**: failpoint + crash at every handoff step, zero loss, never two owners | `fencing_cluster.rs` |
| Savina/DeathStarBench: no Sieveplate numbers anywhere | **Measured** natively on cells vs Akka and Erlang on one runner — see below | `docs/benchmarks-standard-2026-12-15.md` |
| EventLog vats × senders matrix not measured | **Measured** (1/2/4/8 vats × 1/4/16 senders) | same |
| Multi-node failover timing not measured ("any multi-process/multi-host durability claim") | **Measured** (Dec 17): 3 nodes on one runner, node killed under durable load, 5 trials per row. Takeover p50 14.2 s at default leases, 2.3 s at 1 s / 1 s, 1.1 s at 500 / 250 ms; 0 acked writes lost, 0 duplicates in 55 trials; 750–910 bucket-acked writes/s. Separate machines not measured | `failover` workflow; `docs/benchmarks-standard-2026-12-15.md` "Dec 17" |

Still open: see "Known limits" in
`docs/round4-recovery-and-validation-2026-12-15.md`. Still requires hardware:
true power-cut on NVMe/btrfs, performance-governor idle-machine absolutes,
real solar-fleet ingest.
Update, Dec 16 evening (all validation branches merged on main): the
durable-cost-vs-state limit is closed for `builtin:kv` by delta commits
(10 MB cell put 118.9 ms -> 0.77 ms p50, same-runner A/B); durable throughput now rises
1 -> 2 -> 4 vats at 4 senders (1,237 -> 1,424 -> 1,795 turns/s) but at 16
senders 2+ vats are still below 1 vat; Savina is 1.0-1.6x Akka's time on
PingPong and 4-35x on the other benches with audit on, and PingPong beats
Akka with `audit: none`. 25M cells ran on one 16 GB runner. Details:
`docs/benchmarks-standard-2026-12-15.md` (section "Integration") and the
known-limits list in `docs/round4-recovery-and-validation-2026-12-15.md`.
Update, Dec 17: multi-node failover is measured (row above); durable
turns at 16 senders now rise from 2 to 8 vats and 8 vats beats 1 vat
(+42–78% at 8 vats vs main on three runners; 2 vats is still 7–15% below
1 vat); audit records are binary with raw hashes and metrics are fixed
counters: Savina +10–23% (PingPong with audit full unchanged), still 3.8–38× behind
Akka with audit on.
Details: `docs/benchmarks-standard-2026-12-15.md` (section "Dec 17").
Update, Dec 21 (code review, PRs #41, #42, #44): two critical bugs fixed
with tests that failed before the fix. A failed event-log write (disk
full) used to leave `flush()` returning Ok and lose acknowledged records
on reopen; the shard is now poisoned, truncated to its last durable byte
and every later append or flush fails (real 64 KiB tmpfs test in the
`durability` workflow). `sieve exec` used to allow network, leave
processes running after a timeout and report a false timeout on large
output; it now blocks network by default (seccomp, Landlock net on ABI 4+),
kills the whole process tree and refuses to run without Landlock unless
told to. fsync is never retried on the same handle (event log poisons;
content store rewrites into a fresh file). The content store's read-back
after fsync is gone: it could not catch a lying disk (the page cache
answers the read), so the "Fsync-lie detection: proven for CAS" line above
no longer applies; fsync lies stay undetectable in software and are covered
only by the dm-flakey power-loss runs. Measured cost of all fixes: none;
durable turns +2–23%, sleep rate ~2x (`docs/benchmarks-review-fixes-2026-12-21.md`).
Update, Dec 26 (outside code audit of `004ac28`): six bugs fixed, each with a
test that failed before. A two-phase abort whose undo failed was answered "ok"
when retried. A commit, prepare, begin or abort that could not be written to
the transaction ledger stayed in memory, so a retry was acknowledged without a
save. Batch creates and destroys reported success when their log record could
not be written. Promises without a waiter stayed in memory for good. A
follow-up message that could not be delivered left its promise pending. Found
on the way: a call that failed on another host, and a refused transaction step
on the same host, were never reported to the caller, who waited out its time
limit; a sleeping cell whose state could not be read when it was woken was
gone until the next restart; and a restart undid an undecided transaction even if it could not save
the decision to abort (`lost_failures.rs`).
The audit's five slow spots, Dec 26: whole-state saves, the transaction ledger,
waking many cells and memory after destroying cells are fixed; the event log
was not what held durable messages up, answers written to disk were
([causes and numbers](audit-2026-12-26.md)).
Making, moving in or destroying a single cell did not wait for the disk, so a
power cut right after the answer could undo it, and a cell moved to another
host could be lost on both; all four wait since Dec 26. A cell made anew while
its predecessor was being destroyed could be logged before the end of the old
one and was gone after the next restart (`lost_failures.rs`).

## Fixed on December 30, 2026

- **Process cells answered before their save was on disk**, unless the turn
  also sent a message, so a crash at that moment lost a change that was
  already answered. The answer of a `durable` process cell now waits for the
  save, and says so if it fails (`proc_cell.rs`,
  `a_durable_cell_answers_once_its_state_is_saved`).
- **`ctx.pipe` in a process cell sent nothing.** It now works as in a thread
  cell (`a_worker_pipes_onto_its_own_calls_only`). The promise ids a worker
  sends are now translated by the host. Before, a hostile worker could put
  somebody else's id into a call or a pipe, and so settle or fail that
  caller's promise.

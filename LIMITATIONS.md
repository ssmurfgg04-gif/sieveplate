# Sieveplate sprint — Limitations: proven vs unproven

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

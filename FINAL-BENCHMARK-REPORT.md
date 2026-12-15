# Sieveplate Final Benchmark & Commercial Validation Sprint — Report

Commit: `4e05ce9` (verified local == remote `origin/HEAD` at sprint start). Machine: Intel i5-8350U 4C/8T, 15.9 GiB RAM, Arch Linux, NVMe Samsung PM981, **CPU governor: powersave** (all local absolute latencies inflated vs published performance-governor cloud-core numbers; within-run ratios are the evidence). Measured runs serialized via `/tmp/opencode/sievebench.lock`. Raw outputs: `RAW-RESULTS/` (copied from `bench-sprint/raw/`). Companion: `LIMITATIONS.md`, `ECONOMICS.md`, workstream notes in `bench-sprint/`.

Labels: **[M]** measured this sprint · **[C]** calculated from measured · **[E]** estimated/assumption · **[NM]** not measured (see Limitations).

## Headline findings

1. **1M realistic cells are feasible on one small box** [M]: create 107,523/s, sleeping RSS 2,253 B/cell (2.11 GiB @1M), disk 1,765 B/cell, 0 errors (D+E).
2. **"Zero idle CPU" fails at scale** [M]: idle sweep scans all entries (vat.rs:782); sleeping-pool CPU 0.6% core @10k → 4.1% @100k → **30.9% @1M**.
3. **Tmpfs ≠ disk** [M]: scale-to-zero on tmpfs 3,554/s @1M vs **35.1/s on btrfs** (p50 28.4ms, n=2000) → 1M sleep-to-disk ≈7.9h [C]. Per-cell evict flush (vat.rs:824-838) + per-turn `log.flush()` (vat.rs:533) dominate.
4. **8 vats really help** [M] @100k: create 2.0×, awake turns **8.1×** (50,089 vs 6,148/s), sleep 2.1×, burst-concurrent 2.5×.
5. **Group commit is not optional on btrfs** [M]: deferred flush batch-10 (4KiB): ~131-179 obj/s plateau, p50 75ms (x1 writer) → 455ms (x8); per-object fsync put: 59 ops/s x1 (p50 15.0ms) scaling ~linearly to 363 ops/s x8 (p50 22.3ms). Sequential small flushes are the bottleneck; batching is survival.
6. **Wake storms queue, never drop** [M]: spawn-all burst throughput ~17-22k/s (1-vat) / 54,416/s (8-vat @100k) at all scales; p50 latency is pure queueing (1M burst p50 27.6s, 959,566 blocked senders, **0 dropped**). Sustained closed-loop ~1,720 cycles/s flat 10k→1M, 0 errors in ~1.28M cycles. Backpressure = senders block in `deliver().await` (router.rs:496); mailbox capped 4096/vat. Cost: 1M storm sampler RSS peak 5.54 GiB (+3.5 GiB blocked tasks).
7. **Sequential wake is scale-flat but slower than claimed** [M]: p50 127µs @1k → 124µs @1M driver-bound (~7.7k/s); realistic 500B-cell baseline wake 210-305µs — the published 31-43µs empty-cell number did **not** reproduce.
8. **SIGKILL+restart @100k** [M] (process-kill, NOT power loss): time-to-ready **21.26s** (start 5.43s + restore 15.83s), 0 loss/duplication in 1000 sampled states; **caps lost on restore path** (host.rs:753).
9. **Recovery suites pass locally** [M]: sieveplate-store 41/41, sieveplate-core 18/18, ctl targeted 15/15, crash_harness SIGKILL×8 8/8 PASS on btrfs. Solar SIGKILL attempt 1 vacuous (discarded); attempt 2 + dm-flakey local + workspace counts **[NM]** at cutoff.
10. **GPU: none used, latency path never can** [M]: zero GPU code in repo (grep 0 hits). Kaggle 2×Tesla T4: batch-sweep proxy speedup 0.11× @1k, 2.1× @10k, 19× @100k, 28× @1M, 48× @10M; launch overhead 9.85µs ≈ a whole CPU turn. Stock Sieveplate on Kaggle CPU measured (see §Numbers); turn row anomalous (2,547µs) — flagged, not quoted as representative.
11. **Solar economics** [E on M inputs]: 1M assets $17–$1,173/mo (10 durable changes/day, 30d retention) = $0.00002–$0.00117/asset/mo; dominant driver = retained durable bytes, not RAM/CPU. See ECONOMICS.md.
12. **EventLog scaling matrix [NM]**: no pre-existing harness covered vats×senders with percentiles on the fire-and-forget writer; agent-built harnesses exist (worktree `/tmp/opencode/sieve-A`) but the measured batch starved on the shared lock (1h timeout @17:03-18:03, relaunched 18:13, sprint closed before runs). Partial evidence from `storage_bench` today [M]: append-only x1 72,170 rec/s, x4 47,647 rec/s (declines with senders), flush-every-200 15,363 rec/s. A-agent smoke only (harness correctness, tmpfs): append+barrier B2 21,596/s p50 40.8µs p95 67.1µs p99 88.2µs — **not results**.

## Numbers (measured, this sprint unless noted)

### Baseline suites @4e05ce9, i5-8350U powersave, contended (coordinator run, adopted by BASE)
turn p50 43µs · wake 55µs (p95 65) · store put 4KiB 113µs · get+verify 47µs · create 32µs · scale-to-zero 112µs · kv scan 1000: 381µs · jail spawn p50 128µs / p95 2,760µs (bimodal) · jail first turn 116µs · SIEVE1 handshake 9,179µs · linux same-run: UDS 24µs, TCP 32µs, pipe 33µs, fork+exec 923µs, sealed 39µs (×1.62 vs UDS).
Clean `--suite linux` ×2 under lock: repeatability poor for TCP (+103% run-to-run), pipe/fork/sealed within ±7% [M].
Documented cloud-core (BENCHMARKS.md, performance governor, NOT reproduced here): turn 15µs, wake 29µs, create 20µs, store put 3µs, jail spawn 1.14ms, handshake 3.6ms.

### Kaggle (Xeon 2GHz, shared) @4e05ce9 [M]
linux: UDS 19µs, TCP 29µs, pipe 25µs, fork+exec 872µs, sealed 54µs. all: wake 109µs, create 62µs, store put 168µs, get 30µs, kv scan 2,799µs, jail spawn p50 222µs/p95 2,837µs, handshake 5,336µs. ⚠️ turn 2,547µs + scale-to-zero 5,387µs anomalous — see Limitations.

### D+E cells & storms [M] (500B snapshots, 2 caps/cell, timers pending)
100k: create 67,383/s (1-vat) / 136,142/s (8-vat); sleep 3,045/s p50 21ms / 6,293/s; RSS sleeping 2,254 B/cell; disk 1,801 B/cell.
1M: create 107,523/s; sleep 3,554/s (281s, tmpfs); RSS 2,253 B/cell; disk 1,765 B/cell.
btrfs sleep: 35.1/s p50 28.4ms (n=2000).
Wake sequential: p50 124-127µs scale-flat, ~7.7k/s driver-bound.
Burst p50 latency: 25.8ms@1k, 335ms@10k, 2.33s@100k, 27.6s@1M; dropped 0.
Sustained 60s: 1,632/s@10k, 1,738/s@100k, 1,721/s@1M @p50 ~9.7ms, 0 errors/~1.28M cycles.
8-vat @100k vs 1-vat: create 2.0×, turns 8.1×, sleep 2.1×, burst-conc 2.5× (54,416/s, quiescence 1.84s vs 4.58s).
Kill+restart @100k: ready 21.26s, loss 0, dup 0 sampled, caps lost on restore.

### B+C storage cross-check [M] (storage_bench, this box/btrfs unless noted)
durable_put_fsync_per_object_4k: x1 59 ops/s p50 15,050µs p95 25,518 p99 32,754 · x2 109/s 17,860/22,494/25,249 · x4 198/s 20,229/26,961/34,461 · x8 363/s 22,333/29,709/31,271.
deferred_put_flush_10obj_4k (batch-10 group commit): x1 131 obj/s (13.1 tx/s) p50 74,732µs p95 99,476 p99 104,608 · x2 177/s 112,165 · x4 179/s 228,385 · x8 179/s 455,212µs p50. Physical == logical bytes (no amplification measured; objects_new all, existing 0).
event_log: append x1 72,170 rec/s · x4 47,647 rec/s · flush-every-200 15,363 rec/s · compact 102,425,222 B log in 0.288s.
Group-commit curve [M, storage_bench]: batch-10 flush p50 123ms / 83 obj/s (12.3ms/obj, sequential path <16 pending) → batch-1000 p50 2,271ms / 442 obj/s (2.3ms/obj, parallel ≤32 sync+readback-verify threads); knee at batch 16 (code `clamp(len/4,1,32)` workers ≥16 pending), saturation ≈batch 500 — 5.3× throughput for 18× latency b10→b1000; b500/b1000 n_flush=4 (tails nominal). Full B matrix (complete txn incl ack, 16/64KiB, up to 32 writers) and per-object-ack C rows **[NM]** — harness written (`bc_durable_bench.rs`, worktree sieve-BC) but compile unverified after two lock timeouts.

### G recovery [M]
store 41/41 (101s) · core 18/18 (57s) · ctl targeted 15/15 (1218s wall incl first build; exec ≤5s/binary) · crash_harness SIGKILL×8 btrfs 8/8 PASS (9s). Post-cutoff addendum [M]: BASE relaunched `cargo test --release -p sieveplate-store -p sieveplate-core` completed EXIT=0 — **59 passed / 0 failed, 111.7s** (durability.yml store-tests equivalent; not full workspace/fmt/clippy). Solar attempt2 / dm-flakey local / full workspace counts **[NM]**. Gap table: LIMITATIONS.md + bench-sprint/G-recovery-reliability.md §4.

### GPU [M]
2×Tesla T4 15GB, torch 2.11.0+cu130. Proxy (int64 state transition, NOT sieveplate code): N=1k 0.11×, 10k 2.08×, 100k 19.1×, 1M 27.9×, 10M 47.5×. Launch overhead 9.85µs.

## Established universal suites
Savina (github.com/shamsimam/savina @52e5469): upstream+mirrors live (efe2d52 verified), **cannot run here** (no JDK/Maven; EXIT=127), CI is compile-only probe, **no Sieveplate adapter exists** — numbers would measure Akka/Scalaz, not Sieveplate. Name collision: Savina `sieve` workload is unrelated. DeathStarBench (@6ecb097): CI green on runners, **cannot run here** (no Docker), 24-service graph, Sieveplate not in path. No vs-Akka/Erlang claim is supported by anything measured. Details: bench-sprint/BASE-baseline-ci.md §7.

## Improvements (evidence-tied, prioritized)

**P0 — measured blockers**
1. Idle sweep O(N): replace 50ms full-scan (vat.rs:782) with deadline/next-event index. Kills 30.9%-core idle @1M sleeping.
2. Batch eviction flush: per-cell evict flush (vat.rs:824-838) → group-commit sleep path. btrfs sleep 35/s makes 1M-scale sleep/restore commercially unviable (7.9h).
3. Per-turn flush cost (vat.rs:533): quantify/optimize `log.flush()` per durable turn; storage_bench shows flush path dominates everything.
4. EventLog writer single-pass record build (peek+push double hash/serde today); investigate append x4 < x1 decline (queue 8192 try_send→flush-barrier on full).
5. Persist capabilities with snapshot: caps lost on `restore_cell` (host.rs:753) breaks authority-after-restart claims.
6. Storm admission control: bound outstanding wake tasks / shed with explicit error instead of 959k blocked senders (+3.5GiB RSS). Blocking-only backpressure is a footgun for callers.

**P1 — correctness/scale gaps**
7. Automatic manifest resurrection at host start (Host::start never recreates cells) + 1M restart-correctness run; solar manifest proves 1k only.
8. Durable participant undo for 2PC (in-memory today); migration import/destroy crash-window test.
9. Replication across processes/network tests (today same-process only); stale-generation fencing.
10. Timer clock discipline: monotonic+wall handling, jump tests (SystemTime today); fencing epochs vs zombie fires after resurrection.
11. Dormant-corruption scrub: periodic verify of sleeping cells (bitrot today only on read/put).
12. dm-flakey on btrfs (deployment fs; CI ext4-only) + finish solar attempt 2 + workspace test counts @4e05ce9.

**P2 — measurement hygiene & ecosystem**
13. Run A matrix + full B/C on idle performance-governor machine; commit bench harnesses (`eventlog_scaling.rs`, `multivat_turns.rs`, BC harness, `de_cells.rs`) into repo so they survive worktrees. Re-run Kaggle turn anomaly (2,547µs) clean.
14. Bench suite: add p99 (today p50/p95 int-µs only), multivat rows, durable-turn row (`persist_on_turn=false` today — quoted turns exclude durability), realistic-state wake row (500B cells: 210-305µs vs empty-cell claim).
15. Savina adapter for Sieveplate (pingpong/threadring at matched counts) if any Akka comparison is ever claimed; DeathStar service adapter likewise. Until then, no universal-suite claims.
16. Solar: measure real bytes/change (snapshot growth + event record) via solar demo ingest — ~100× economics swing; GC retained-bytes steady state; cloud-NVMe deferred-flush ceiling vs laptop btrfs.
17. Long-lived obligations: code/schema migration story for sleeping cells over decades (template rot), external root anchoring for dormant cells.
18. GPU only for batched work if ever: sweep/hash-verify/datalog-join offload above ~10k-element crossover; never the turn path.

Stop condition honored: no features implemented in this sprint; improvements above are recommendations from evidence, not a backlog being built.

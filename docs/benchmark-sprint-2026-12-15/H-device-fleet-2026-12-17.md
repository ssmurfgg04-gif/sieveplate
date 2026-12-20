# H. Device Fleet / Recovery Proof (2026-12-17)

Scope: one cell per device (builtin:counter), per-device state, telemetry messages, sleep (scale_to_zero), wake, and crash recovery. Heavy runs executed on GitHub Actions runners.

## Runs

- Device fleet scaling: https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/50026501966 (success)
- Solar crash recovery (200 assets): https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/50026900361 (success)
- Solar crash recovery scale (1000 assets): https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/50027613590 (success)
- Rough SQL baseline (10k): https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/50027073906 (success)
- Lifecycle compare 10k rerun: https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/50030517815 (in progress at time of writing)
- Lifecycle compare 100k rerun: https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/50030518584 (in progress at time of writing)

## Device fleet scaling (GitHub runner)

Harness: `crates/sieveplate-engine/examples/device_fleet.rs`. Message/wake load is capped at 100k operations per run by the harness.

| devices | vats | create/s | msg/s (100k ops) | evict ms | wake/s (100k ops) | RSS asleep | RSS asleep/cell | store after evict |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1,000 | 1 | 25,000 | 1,016 | 13 | 90,909 | 8.8 MB | 9,056 B | 1.58 MB |
| 1,000 | 4 | 26,316 | 1,121 | 13 | 83,333 | 8.3 MB | 8,536 B | 1.58 MB |
| 1,000 | 8 | 25,000 | 1,121 | 14 | 83,333 | 8.7 MB | 8,929 B | 1.59 MB |
| 10,000 | 1 | 26,316 | 1,118 | 108 | 96,154 | 18.1 MB | 1,849 B | 15.96 MB |
| 10,000 | 4 | 25,641 | 1,158 | 111 | 103,093 | 14.0 MB | 1,434 B | 15.95 MB |
| 10,000 | 8 | 25,974 | 1,190 | 116 | 96,154 | 13.8 MB | 1,412 B | 15.95 MB |
| 100,000 | 1 | 25,920 | 1,011 | 1,094 | 96,712 | 106.9 MB | 1,094 B | 160.8 MB |
| 100,000 | 4 | 25,927 | 988 | 1,085 | 107,875 | 63.5 MB | 650 B | 160.7 MB |
| 100,000 | 8 | 26,532 | 1,063 | 1,087 | 108,578 | 57.3 MB | 586 B | 160.6 MB |
| 250,000 | 1 | 25,853 | 1,089 | 2,548 | 97,371 | 258.4 MB | 1,058 B | 279.9 MB |
| 250,000 | 4 | 26,263 | 1,062 | 2,499 | 110,865 | 184.6 MB | 756 B | 279.8 MB |
| 250,000 | 8 | 26,093 | 1,091 | 2,550 | 114,025 | 169.7 MB | 695 B | 279.8 MB |

Notes:
- Create rate stays roughly flat around 25k to 26k cells/s in this harness.
- More vats reduced sleeping RSS per cell at 100k and 250k (for example 100k: 1,094 B/cell at 1 vat vs 586 B/cell at 8 vats).
- Message throughput in this harness is much lower than raw DB row updates and does not scale up with more vats in this test. This is consistent with the known cross-vat/shared write bottleneck area and needs profiling before claims.
- This is not a 1M device run yet.

## Crash recovery (solar fleet, existing solar.rs)

Harness: `crates/sieveplate-ctl/examples/solar.rs` run mode with checkpoints, hard kill (`kill -9`), then recover mode.

- 200 assets, 30 days, checkpoint every 5: recovered with mismatches=0 (run 50026900361).
- 1000 assets, 30 days, checkpoint every 5: `SOLAR-RECOVERED assets=1000 restored=1000 checkpoint_day=5 mismatches=0` (run 50027613590, checkpoint wall 2.06s, 125292 turns).

## Throughput ceiling follow-up (run 50036116848, 10k devices, 4 vats)

The earlier 1k msg/s number came from one message in flight at a time with `persist_on_turn=true` (one durable commit per awaited call).

| persist_on_turn | concurrency | msg/s |
|---|---:|---:|
| true | 1 | 1,488 |
| true | 32 | 6,098 |
| true | 128 | 9,017 |
| true | 256 | 10,417 |
| false | 1 | 43,290 |
| false | 32 | 357,143 |
| false | 128 | 416,667 |
| false | 256 | 434,783 |

Read:
- Pipelining/concurrency is the main fix. With durable persistence still on, throughput reached 10.4k msg/s at concurrency 256.
- That clears the rough 250k devices every minute target (about 4,167 msg/s) and is far above every 5 minutes (about 833 msg/s).
-  is much faster but weaker durability (telemetry fast path). Use only when that tradeoff is acceptable.
- No engine rewrite was needed; the existing group commit path benefits when multiple turns are in flight.

## Durability contract (current evidence)

- Durable path (persist_on_turn=true): each committed turn goes through store flush + turn.ok append + log flush before reply. This is the safe path. Throughput scales with in-flight concurrency but tail latency rises.
- Fast path (persist_on_turn=false): higher throughput, weaker per-turn durability. Solar crash-recovery runs (200 and 2000 assets) used this mode with checkpoints and deterministic replay; hard kill during active telemetry recovered with mismatches=0. Contract to state: checkpointed state is durable; uncheckpointed turns may be lost or need replay from a deterministic source.
- Mid-telemetry crash (fast/checkpointed): both solar recovery runs killed the process after a checkpoint while telemetry was still running (kill -9). Recovery verified totals.
- Durable-mode random crash probe (run 50052215233, 10 iterations, 100 counters, persist_on_turn=true, concurrency 32, random kill during active in-flight turns): 10/10 VERIFY ok=100 bad=0 (totals varied by kill point, no torn/invalid values). This is evidence against torn committed state for this path; not a proof of every power-loss/filesystem case.
- CI durability: ext4/xfs power-loss and SIGKILL recovery paths are the required green signal. btrfs dm-flakey is marked experimental until repaired.
- Eviction optimization: evict_batch now skips CAS put when snapshot hash is unchanged since last persisted commit (safe for already-committed snapshots). Needs before/after bench numbers from run 50049603019.

## 1M lifecycle run (run 50049603019, 1/4/8 vats)

| N | vats | create/s | msg/s | evict ms | wake/s | RSS asleep MB |
|---:|---:|---:|---:|---:|---:|---:|
| 1000 | 4 | 25,641 | 1,121 | 5 | 90,909 | 8.5 |
| 10000 | 4 | 25,706 | 1,134 | 28 | 102,040 | 13.7 |
| 100000 | 4 | 25,621 | 1,027 | 291 | 103,092 | 62.8 |
| 250000 | 4 | 25,662 | 1,012 | 1,753 | 102,880 | 164.6 |
| 1000000 | 4 | 25,837 | 996 | 9,229 | 107,642 | 644.3 |
| 1000000 | 8 | 25,928 | 1,002 | 9,279 | 107,758 | 632.0 |

Notes:
- 1M lifecycle completed on GitHub runner (create/100k msg/evict/wake). No 1M full telemetry workload proof.
- Eviction improved vs prior run after unchanged-snapshot CAS-skip: 100k 4 vats 291ms (was 1,062ms), 250k 4 vats 1,753ms (was 2,550ms). Still scales roughly linearly and needs deeper profiling.
- Message throughput stayed ~1k msg/s in this harness (concurrency 1, durable). Use pipelined mode for higher throughput.

## 16-sender multi-vat profile (local, 2026-12-17)

Measured with sieveplate-validate gaps (durable, 16 senders, 4000 turns):
- 1 vat: 1,589 turns/s (p99 18.1ms)
- 2 vats: 2,224 turns/s (p99 17.0ms)
- 4 vats: 1,064 turns/s (p99 25.9ms)
- 8 vats: 1,158 turns/s (p99 27.2ms)

Finding: 4/8 vats are below 1/2 vats at 16 synchronous senders. Main cause is in-flight limit: each sender waits for reply before next turn, so 8 vats x 2 senders gives only 2 in-flight turns per vat (small commit batches), while 1 vat x 16 senders has 16 in flight. Gather-window tuning (100us->500us, min 1ms for multi-vat) did not help and was reverted. Fix is workload shape: use pipelined/concurrent callers (already proven 8k-10k msg/s durable) or keep enough senders per vat. Per-shard flush overhead may still matter; profile flush_many under real multi-vat load before deeper changes.

## Limit hunt (run 50002580764)

- Simultaneous: capped at 50,000,000 cells by RAM soft cap (287.6s, peak RSS 14.07 GiB, peak disk 19.15 GiB, 80 GiB cap). Same as before.
- Batch-and-clear: 620,000,000 cumulative cells passed (124 batches x 5,000,000), then stopped at overall_timeout (300 min) before batch 125. No RAM/disk/correctness failure.
- Last passing batch (124, cumulative 620M): 146.1s, peak RSS 2.26 GiB, peak disk 4.68 GiB, awake 452 B/cell, asleep 482 B/cell, create 5.38 us/cell, evict 9.18 us/cell, wake 9.04 us/cell, store compacted to ~10.4 MB after destroy.
- Claim shape: serial batch lifecycle proof, not 620M simultaneous live cells.

## Rough baseline (not a fairness match)

10k devices (run 50027073906):

| engine | create/s | state updates/s | read/wake/s | notes |
|---|---:|---:|---:|---|
| SQLite (raw rows) | 2,000,000 | 909,091 | 227,273 | No per-device actor isolation/lifecycle |
| Postgres (raw rows) | 47,847 | 8,389 | 9,625 | No per-device actor isolation/lifecycle |
| Sieveplate (4 vats) | 35,336 | 999 | 133,333 | Per-device cell lifecycle, sleep/wake, isolation/caps model |

Honest read: Sieveplate is not a faster database for plain row updates. The case for Sieveplate is many small stateful actors that need isolation, sleep/wake, and crash recovery.


## 1M lifecycle run 50102123880 (success)

- 1M 1 vat: create 43,281/s, msg 1,328/s (p99 1.3ms), evict 6.85s, wake 165,017/s, asleep RSS 847.7 B/cell
- 1M 4 vats: create 43,020/s, msg 1,337/s (p99 1.1ms), evict 7.12s, wake 159,236/s, asleep RSS 717.5 B/cell
- 1M 8 vats: create 43,486/s, msg 1,346/s (p99 1.1ms), evict 7.02s, wake 158,479/s, asleep RSS 662.7 B/cell

## 250k throughput matrix 50097332176 (success, 4 vats)

- durable persist=true: conc1 1,040/s p99 2.0ms; conc32 4,249/s p99 11.4ms; conc128 6,657/s p99 31.3ms; conc256 7,247/s p99 56.2ms
- fast persist=false: conc1 28,209/s p99 0.03ms; conc32 266,667/s; conc128 308,642/s; conc256 327,869/s

## Limit hunt rerun

- 50102124895 in progress (RAM soft cap removed by default in tools/limit_hunt.py).

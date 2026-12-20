# Workstream B+C — Durable transaction performance + Group commit

**Status: PARTIAL. Cross-check MEASURED; full B and C matrices NOT MEASURED (pending lock rerun).**
Coordinator stopped the sprint before the flock queue released a second slot. Nothing below is fabricated: every number is labelled measured / calculated / not measured.

## Provenance
- Repo: `~/Projects/sieveplate-gpu`, HEAD `4e05ce9aaab920062ec69802512f1a00844ce679` ("test: fix timer idempotency test's hidden now_ms dependency"). `git ls-remote origin HEAD` = same `4e05ce9aaab9…` — remote had not moved; stayed on 4e05ce9.
- Worktree: `/tmp/opencode/sieve-BC` at 4e05ce9 (detached). `CARGO_TARGET_DIR=/tmp/opencode/sieve-target-BC`.
- Driver script: `/tmp/opencode/run-bc.sh` (wait for real bench binary → `exec 9>/tmp/opencode/sievebench.lock; flock -w 3600 9` → build → run). First flock acquisition 2026-12-15 17:21:27 +03:00.

## Machine (measured, captured 16:37–17:26 +03:00)
- CPU: Intel Core i5-8350U @ 1.70 GHz, 4 cores / 8 threads (`lscpu`: 4/socket, 2 threads/core). RAM 15,852 MiB total.
- Kernel: `7.3.8-1-cachyos` x86_64. CPU governor: **powersave** (`scaling_governor`) — turbo behaviour not pinned; latency tails may include frequency ramp.
- Disk: NVMe `SAMSUNG MZVLB256HBHQ-00007` (256 GB, PM981 family), rotational=0.
- **Filesystem of test dir: btrfs** (`df -T`: `/dev/nvme0n1p2` btrfs mounted at `/home`). All measured data under `~/Projects/sieveplate-gpu/docs/benchmark-sprint-2026-12-15/raw/BC/data-storage/` — real fsync semantics (btrfs transaction commits), NOT tmpfs. Note `/tmp` on this machine is tmpfs, where fsync is ~a no-op: any bench defaulting to `std::env::temp_dir()` does not measure durability here (see `flush_batches` caveat below).
- Machine was concurrently used by other sprint agents (shared host); runs below were flock-serialized against sprint benches, but general host load was non-zero (12 GB RAM in use at capture).

## Harness inventory (existing, reused first per instructions)
| Harness | What it measures | Limits for B/C |
|---|---|---|
| `crates/sieveplate-ctl/src/bench.rs` (`bench --suite all\|linux`) | in-proc turns, wake, CAS put/get 4 KiB (warm, tmp roots), jail, handshake, linux calibration | CAS rows are not fsync-isolated; no EventLog, no writer/batch sweep. Per BENCHMARKS.md honesty rule: in-proc ≠ durable. |
| `crates/sieveplate-store/examples/storage_bench.rs` | **MEASURED below.** Durable put (fsync/obj), deferred+flush 10-obj tx, flush-batch scaling 10–1000, EventLog append + fdatasync/200 + compact. Fresh root per config; xorshift pseudo-random unique payloads; takes base-dir arg | 4 KiB only; writers ≤8; no EventLog in the CAS tx; fs field reports "?" (exact-mount-match bug — base is btrfs per `df -T`) |
| `crates/sieveplate-store/examples/flush_batches.rs` | flush batch 10–1000 + concurrent writers at batch 1000 | Uses `temp_dir()` → **tmpfs on this machine: would not measure fsync. Not run.** Payload is zero-filled with label prefix (compressible/dedup-adjacent — wrong payload class vs task spec). |
| `crates/sieveplate-store/examples/economics_bench.rs`, `crash_harness.rs`, `powerloss_ci.rs` | economics / crash / power-loss harnesses | Out of B/C scope; not run. |
| Unit tests | `cas.rs`: 14 tests (put_deferred visible-then-flush, flush serialized under concurrent puts, read-back repair…); `eventlog.rs`: 11 tests | Behavioural, not perf. |

### New harness written (bench-only, worktree only)
- **Added:** `/tmp/opencode/sieve-BC/crates/sieveplate-store/examples/bc_durable_bench.rs` (only file added; no library changes). Design, ready to run:
  - **B(i)** durable `put` fsync/object: sizes 4/16/64 KiB × writers 1/2/4/8/16/32, fresh root per config, warmup excluded, latency around `put` only.
  - **B(ii)** COMPLETE transaction: `put_deferred` + `EventLog::append` + CAS `flush()` + EventLog `flush()` → ack measured end-to-end (mirrors the vat commit boundary, below). Same size×writer grid; `log.verify()` at end of each config.
  - **C** group-commit sweep batches 1/10/50/100/500/1000 (single writer, 4 KiB): per-object ack latency (put start → batch flush ack), per-batch and flush-only latency, objects/s, tx/s, amplification from apparent **and allocated (st_blocks×512)** bytes for CAS dir and EventLog.
  - Payloads: xorshift pseudo-random unique bytes (same generator family as `storage_bench::unique_data`), generated **before** each timed section; unique SHA-256 per object → no dedup hits, no existence shortcut (fresh roots enforced). CAS stores raw bytes (compression is a separate store path), so incompressibility is not load-bearing; uniqueness is.
- **Build status: NOT YET COMPILE-VERIFIED.** First build (17:22, under flock) failed on one format-string arg-count error in an `eprintln!` (`new={}` missing arg) in the C section. One-line fix applied in worktree. Attempt 2 (17:26) timed out after 3600 s waiting for the flock (held by workstream G's solar run from 18:05, then A queued ahead; `fuser` showed G PID 89010/103272 holding, A PID 105607 waiting). Attempt 3 was killed on coordinator stop order before acquiring the lock, so the fix has not been compiled. **The harness source is complete and expected to compile after that single fix; this is estimated, not measured.**

## Method — fsync path traced in code (2ad318b, c9e116f, a21ca69)
Complete-transaction ack = the vat's commit boundary (`crates/sieveplate-core/src/vat.rs` ~L410): snapshot → CAS `put_deferred` → outbox object → **`store.flush()`** → EventLog append("turn.ok") + **`log.flush()`** → only then reply/delivery. c9e116f converted turn/snapshot/evict persists to this deferred+flush form; note the per-turn `persist_on_turn` snapshot at vat.rs:379 is `put_deferred` **without** an immediate flush (durable only at the next flush — commit point there is the later turn/snapshot/evict flush).

CAS (`crates/sieveplate-store/src/cas.rs`, 2ad318b):
- `put()` (durable): temp file → `sync_all` → atomic rename → fsync shard dir + `objects/` + `tmp/` + root. Existing-object path: verify via fsync + read-back before returning.
- `flush()` (group commit): serialized by `flush_lock`; takes a **snapshot** of the pending list (puts racing a running flush are NOT covered by it — they wait for the next flush; this is included in measured latency). Each pending file: `sync_all` **+ read-back + SHA-256 compare + repair-on-mismatch** (`sync_and_verify`, a21ca69 — catches devices lying about fsync). **Sequential when pending < 16**; parallel scoped threads `clamp(len/4, 1, 32)` when ≥16 — code comment records the rationale: on btrfs sequential sync forces one transaction commit per file (~5 ms each in their earlier raw measurement), concurrent syncs coalesce. Then deduplicated directory fsyncs.

EventLog (`crates/sieveplate-store/src/eventlog.rs`, 2ad318b):
- Dedicated writer thread owns the segment file; `append()` is fire-and-forget onto a bounded `sync_channel(8192)` (no reply; full queue → flush-barrier + retry). Writer drains with `try_recv` into **one `write_all` per batch** per wakeup.
- `flush()` = barrier message → writer `sync_data()` (fdatasync) on active segment → reply. Concurrent flush callers queue as separate barriers (each gets its own fdatasync; no caller coalescing beyond writer-loop sequencing). Clean shutdown does one final fdatasync.

## MEASURED — existing `storage_bench` cross-check (this machine, btrfs, 4 KiB unique random, fresh roots)
Run 2026-12-15 17:22–17:24 +03:00 under flock (attempt 1). Raw: `docs/benchmark-sprint-2026-12-15/raw/BC/storage_bench.json` (+ `.stderr.log`). All rows `objects_existing=0` (uniqueness verified by the harness itself). Physical bytes = apparent size (that harness reports no allocated-blocks figure).

Durable put, fsync per object:
| writers | obj/s (measured) | p50 | p95 | p99 |
|---|---|---|---|---|
| 1 | 59 | 15.1 ms | 25.5 ms | 32.8 ms |
| 2 | 109 | 17.9 ms | 22.5 ms | 25.2 ms |
| 4 | 198 | 20.2 ms | 27.0 ms | 34.5 ms |
| 8 | 363 | 22.3 ms | 29.7 ms | 31.3 ms |

Deferred + flush, 10 objects/tx (CAS only, no EventLog):
| writers | obj/s | tx/s | tx p50 | tx p95 | tx p99 |
|---|---|---|---|---|---|
| 1 | 131 | 13.1 | 74.7 ms | 99.5 ms | 104.6 ms |
| 2 | 177 | 17.7 | 112.2 ms | 126.2 ms | 128.8 ms |
| 4 | 179 | 17.9 | 228.4 ms | 245.2 ms | 246.6 ms |
| 8 | 179 | 17.9 | 455.2 ms | 501.5 ms | 547.1 ms |

Flush-batch scaling (single writer, CAS only) — **the key group-commit curve**:
| batch | flush p50 | flush p95 | flush p99 | obj/s durable (calc. from mean) | per-obj flush cost (calc. p50/batch) |
|---|---|---|---|---|---|
| 10 | 122.9 ms | 169.4 ms | 184.3 ms | 83 | 12.3 ms |
| 50 | 268.2 ms | 406.3 ms | 415.1 ms | 196 | 5.4 ms |
| 100 | 490.2 ms | 685.1 ms | 702.9 ms | 230 | 4.9 ms |
| 500 | 1428.1 ms | 1800.9 ms | 1800.9 ms | 473 | 2.9 ms |
| 1000 | 2270.9 ms | 2903.9 ms | 2903.9 ms | 442 | 2.3 ms |

EventLog (append is write-back only until flush): append throughput 72,170 rec/s (1T), 47,647 (4T), 64,792 (8T) — writer-thread bound, single writer serializes; append+fdatasync every 200 records: 15,363 rec/s (measured). Compact(keep≥80k): 1 segment deleted in 0.29 s.

Amplification (measured, apparent bytes): physical == logical in **every** row (ratio 1.00) — CAS objects stored raw, one file per object, no dedup copies or compression overhead at apparent-size accounting. Allocated-blocks amplification (btrfs extent/metadata overhead for 4 KiB files) was **not** measured by this harness; the new BC harness computes it but did not run.

### Saturation analysis (from measured rows above; mechanism from code)
- **Small-batch regime (batch < 16): sequential sync.** `flush()` syncs files one-by-one below 16 pending, and each `sync_all` on btrfs forces its own transaction commit. Measured: 12.3 ms/object at batch 10, throughput *worse than* per-object durable `put` at 1 writer would suggest once EventLog is added. This is the saturation knee's left wall: group commit does not help until the parallel path engages.
- **Parallel regime (batch ≥ 16, workers = clamp(len/4,1,32)):** concurrent syncs coalesce into shared btrfs commits + parallel read-back verify. Per-object cost falls 5.4 ms (b50) → 4.9 (b100) → 2.9 (b500) → 2.3 ms (b1000); obj/s plateaus ≈440–470 between 500 and 1000 (**measured saturation ≈ batch 500** on this device; calculated from two points, treat ± as wide — n_flush only 4 at b500/b1000, so p95/p99 there are thin).
- **Writer scaling, CAS tx of 10:** throughput saturates at 2 writers (177→179 obj/s) while p50 latency grows ~linearly with writers (75 ms → 455 ms at 8): flush serialization (`flush_lock` + snapshot semantics) turns extra writers into queueing, not parallelism. Durable `put` scales throughput to 8 writers (59→363 obj/s) because btrfs coalesces *independent* fsyncs without the flush-lock convoy.
- **Latency/throughput trade (measured points):** batch 10 → 83 obj/s at 123 ms flush p50; batch 100 → 230 obj/s at 490 ms; batch 1000 → 442 obj/s at 2271 ms. ~5.3× throughput for ~18× batch latency. The knee is batch ≈50–100 (parallel path engaged, latency still sub-second).
- Caveats on absolute values: powersave governor, shared host, and read-back-verify inside every flush sync all inflate vs a raw fdatasync microbench; the *shape* (sequential→parallel knee at 16, plateau ~500) is the durable finding.

## NOT MEASURED (pending lock rerun — do not quote)
- **Experiment B full matrix:** 16 KiB / 64 KiB sizes; writers 16/32; **complete transaction (CAS flush + EventLog flush + ack)** at any size/writer combo. (CAS-only 4 KiB proxies above are measured; adding the EventLog fdatasync barrier will add ≥1 segment fdatasync per tx — expected to worsen p50, especially multi-writer where flush barriers queue on the single writer thread. Estimated, not measured.)
- **Experiment C full sweep:** batch=1 (per-object durable asymptote with EventLog interleaved), per-object ack-latency percentiles (harness records put-start→batch-ack; storage_bench does not), allocated-bytes amplification, EventLog-inclusive batch flush cost.
- `bc_durable.json` is **0 bytes** — first run failed rc=127 (binary missing) because the build failed (format-string error, above). Honest empty artefact, retained in raw/.

## Repro commands
```sh
# measured cross-check (existing harness; base MUST be on btrfs, not /tmp):
cargo run -p sieveplate-store --release --example storage_bench -- \
  ~/Projects/sieveplate-gpu/docs/benchmark-sprint-2026-12-15/raw/BC/data-storage
#   → raw/BC/storage_bench.json (stdout) + .stderr.log. Note: fs field prints "?" (exact-match bug); verify with df -T.

# pending B/C harness (after the 1-line format fix; compile not yet verified):
git -C ~/Projects/sieveplate-gpu worktree add /tmp/opencode/sieve-BC 4e05ce9
#   place bc_durable_bench.rs (worktree copy) under crates/sieveplate-store/examples/
CARGO_TARGET_DIR=/tmp/opencode/sieve-target-BC \
cargo run -p sieveplate-store --release --example bc_durable_bench -- \
  ~/Projects/sieveplate-gpu/docs/benchmark-sprint-2026-12-15/raw/BC/data
#   → human table stderr, JSON stdout. Run under the sprint flock after waiting out sieveplate-ctl.
```

## Files added/changed (complete list)
- Added (worktree only, bench-only): `crates/sieveplate-store/examples/bc_durable_bench.rs` in `/tmp/opencode/sieve-BC` (1-line uncompiled fix pending verification).
- Added (repo, untracked sprint dir): `docs/benchmark-sprint-2026-12-15/BC-durable-groupcommit.md` (this file), `docs/benchmark-sprint-2026-12-15/raw/BC/{storage_bench.json, storage_bench.stderr.log, build.log, bc_durable.json (0 B), bc_durable.stderr.log, data/, data-storage/}`.
- Driver (outside repo): `/tmp/opencode/run-bc.sh`.
- **No library code changed. No features added.**

## Caveats
1. Absolute latencies are on a loaded shared host with powersave governor; re-run on a quiet host for shippable numbers. Shapes/knees are more trustworthy than absolutes.
2. storage_bench batch rows at 500/1000 have n_flush=4 — p95/p99 nominal only.
3. Apparent-size amplification = 1.00 everywhere; allocated-space amplification unmeasured (expect >1 for 4 KiB objects on btrfs due to extent/metadata, unquantified here).
4. The mandated pgrep wait (`-f "sieveplate-ctl.*bench"`) also matches other agents' *poller* shells whose cmdlines contain the pattern; the driver waits on the exact `sieveplate-ctl` binary instead — flock remains the authoritative serializer.
5. `flush_batches.rs` must not be cited for fsync numbers on this machine (tmpfs + zero payloads).

# Sieveplate DE — Cell scalability (D) + Wake storms (E) + sustained storm + kill/restart

Workstream D+E, Sieveplate Final Benchmark & Commercial Validation Sprint.
Commit pinned: `4e05ce9` ("test: fix timer idempotency test's hidden now_ms dependency").
Initial `git ls-remote origin HEAD` = same `4e05ce9aaab920062ec69802512f1a00844ce679`
(remote had not moved; stayed on 4e05ce9 regardless, per instructions). Note: a later
ls-remote inside the driver failed with DNS resolution error (network flake at 17:24);
initial verification above is the recorded one.
Worktree: `/tmp/opencode/sieve-DE` @ 4e05ce9. `CARGO_TARGET_DIR=/tmp/opencode/sieve-target-DE`.
All measured runs executed under `flock -w 3600 /tmp/opencode/sievebench.lock` (driver queued
behind other workstreams, ran 17:24–18:05 +03:00). Raw outputs: `docs/benchmark-sprint-2026-12-15/raw/DE/`
(JSON per run, `.log`, RSS sampler CSV per run, `driver.log`, `machine-spec.txt`,
harness+driver copies, kill manifest). Labels: **measured** = timed/sampled during the run;
**calculated** = arithmetic on measured values; **estimated** = extrapolation (btrfs probe).

## Machine (measured, see raw/DE/machine-spec.txt)
Intel i5-8350U 4C/8T @1.70GHz (3.6GHz max), 15Gi RAM, NVMe btrfs `/home` (235G),
`/tmp` tmpfs 7.8G, `/dev/shm` tmpfs 7.8G, cachyos-x8664 7.3.8-1. USER_HZ=100 (getconf).
Loadavg at each run start (driver.log): 4.86 / 4.52 / 2.91 / 1.89 / 3.38 / 1.78 / 2.46 —
other sprint agents were mostly done building by then; flock serializes bench runs but
not builds, so a residual load caveat applies to all latencies below.

## Inventory (existing benches/tests reused)
- `crates/sieveplate-ctl/src/bench.rs` `--suite million`: sequential create of empty `builtin:kv`
  (no caps, `persist_on_turn:false`), then 100 sampled scale/wake pairs only. No RSS, no storm,
  no timers, no realistic state. `--suite all` wake = single cell ×200; `cells` = 200 empty echo.
- `crates/sieveplate-engine/examples/million_cells.rs` (closest prior harness): current-thread
  runtime, empty `builtin:echo`, caps=[], sequential create/evict/wake/destroy, latencies for
  first 400 cells only, RSS endpoints + total disk. No concurrency, no multi-vat, no storm offer-load,
  no sustained phase, no kill/restart.
- BENCHMARKS.md million-cell section + prior CortexM (e283dae, empty cells): 1vat create 34.5k/s,
  scale0 21.1k/s, wake p50 41–43µs; 8vat wake-concurrent 62k/s p50 248µs; RSS 79MB@100k.
  Those used empty cells (identical snapshots ⇒ CAS dedup) — not reproduced here by design (see below).
- Correctness tests for scale/wake/timers: vat.rs unit tests, `tests/timers.rs`, `tests/migration.rs`.
  Solar example (`crates/sieveplate-ctl/examples/solar.rs`) is the in-tree kill/restart pattern:
  external atomic manifest + `restore_cell` per entry — `Host::start` alone does **not** resurrect
  thread cells (no cell.create replay into vats anywhere in host.rs::start).

## Files added/changed (bench-only; no library changes)
- ADDED (worktree only) `crates/sieveplate-engine/examples/de_cells.rs` (copy: raw/DE/de_cells.rs.txt);
  modes `full|probe|build-hold|recover`, public Host/Fabric APIs only. `git status` in worktree: only this file.
- ADDED (outside repo) `/tmp/opencode/de-driver.sh`, `/tmp/opencode/de-rss.py` (copies in raw/DE/).
- This notes file + raw/DE outputs. No library source changed.

## Cell payload definition (identical across scales unless noted)
- Template `builtin:kv` (BTreeMap state), Thread isolation, tokio multi-thread driver.
- State/cell: 3 seed puts (`persist_on_turn:false`; scale-to-zero still snapshots) —
  `profile` ~160B, `state` ledger+232 hex ≈256B, `meta` ≈30B. Every value embeds the cell
  index ⇒ unique snapshot/cell (no CAS dedup). **Measured snapshot c0 = 500B** in every run.
- Caps: 2/cell at create (`send`→`c0` same vat, `call+send`→`c1`), carried in live CapTable
  and in the sleeping `CellStub.caps`.
- Timers: durable timer (kind `len`, deadline now+3600s) every 100th cell capped at 1000/run
  (TimerQueue::persist rewrites timers.json per schedule — stated cap). Pending at sleep/storm time.
- Pending promises at storm: burst roots mint one promise per offered wake (fabric.call);
  outstanding = offered−completed sampled from atomics (see queue-depth caveat below).
- `sleep_after_ms:None` (manual scale-to-zero), `max_restarts:3`, mailbox 4096/vat (ctl-bench value),
  conc=64 closed-loop build/seed/sleep drivers (32 at 1k), sequential driver burst-seq,
  spawn-all burst-conc, 32 workers sustained.

## Method
Per `full` run: single-cell wake baseline (same 500B cell ×200 scale→wake) → create (conc) →
seed (conc) + sample verify → awake-turn probe (20k closed-loop `len` calls) → timers →
RSS awake → scale-to-zero all → RSS sleeping + disk walk → idle CPU 10s (/proc/self/stat
utime+stime Δ) → wake-on-message sample (1k `get` to sleeping cells, then resleep sample) →
burst-seq (sequential host.wake ×N) → resleep → burst-conc (spawn-all host.wake ×N) → resleep →
sustained storm (32 workers loop wake-on-message `len` + scale_to_zero, round-robin pool) →
final RSS/disk → destroy (≤100k). RSS: internal /proc/self/status at phase points **and** external
sampler (VmRSS q200ms, `raw/DE/*-rss.csv`; sampler crashed once at the very end of the 1M run
on an exit race — internal RSS is primary, sampler peak corroborates). Roots: tmpfs
(/tmp/opencode; 1M on /dev/shm for separate tmpfs cap) — **sync≈no-op, same class as prior
temp_dir benches** — plus btrfs probe n=2000 conc=1 on /home for real-fsync pricing.
**Disk caveat (load-bearing):** evict = `put_deferred + flush()` per cell (vat.rs:824-838) +
`log.flush()` (vat.rs:864); every turn also does `log.append("turn.ok") + log.flush()`
even with persist_on_turn=false (vat.rs:519-540, barrier+fdatasync per turn).
Disk bytes/cell = logical file-length sum (calculated), not block allocation.

## Backpressure code paths (cited; observed behaviour in Results)
1. Vat mailbox: bounded tokio mpsc (`mpsc::channel(mailbox_capacity)`, vat.rs:248), one
   sequential consumer per vat (vat.rs:297-314), Ctrl+Env share the FIFO channel.
   `Fabric::deliver_local` `tx.send().await` (router.rs:496) — **sender blocks when full,
   nothing dropped there**; the 5s call timeout starts only after deliver returns
   (router.rs:420-422), so blocked-in-deliver calls have **no timeout**.
2. Event log: single writer thread + bounded `sync_channel(8192)` (eventlog.rs:816);
   `append` try_send → on Full `flush()` barrier → retry → blocking send (eventlog.rs:853-888);
   `flush()` is a barrier ack after the writer drains its queued batch (hash-chained records).
   Every turn/evict flushes ⇒ writer is the cross-vat serializer for turns (ping/wake path
   appends **without** flush, vat.rs:1079-1085 — much cheaper).
3. Store `flush()`: serialized by `flush_lock` (cas.rs:581); parallel sync (≤32 threads)
   only helps when ≥16 objects are pending at once (cas.rs:608) — per-cell evict flushes
   with pending=1, so batching benefit is lost on that path.
4. Promises: settled tombstone cache capped at 4096 (promise.rs:66) — not a memory factor.
   On call timeout the waiter is cancelled (router.rs:428) but an already-enqueued envelope
   still processes. "Dropped" below = driver-visible Err/timeout count (0 in all storm runs).
Queue depth: **no public mailbox-length accessor exists.** Reported depth is *driver-side
outstanding = offered − completed* from atomic counters (calculated from measured counters,
100ms samples in each JSON `queue_samples_100ms`). Mailbox occupancy proper is bounded by
4096/vat once senders block; it is not directly measurable via public API.

## Results — D: cell scalability (measured; bytes/cell calculated)
| run | create/s | seed total | sleep/s (p50) | RSS awake B/cell | RSS sleeping B/cell | disk after sleep B/cell | idle CPU |
|---|---|---|---|---|---|---|---|
| 1k v1 | 109,103 | 0.62s | 2,652 (12.2ms) | 4,227 | 4,263 | 2,371 | 0.4%·core (5s) |
| 10k v1 | 85,649 | 1.26s | 2,972 (21.6ms) | 2,901 | 2,901 | 2,256 | 0.6% |
| 100k v1 | 67,383 | 51.5s | 3,045 (21.0ms) | 2,248 | 2,254 | 1,801 | 4.1% |
| 100k v8 | 136,142 | 6.14s | 6,293 (8.6ms) | 2,145 | 2,148 | 1,800 | 7.6% |
| **1M v1** | **107,523** | **557.8s** | **3,554 (21.1ms)** | **2,278** | **2,253** | **1,765** | **30.9%** |
Details: snapshot 500B/cell; disk after sleep 100k=180,125,072B, 1M=1,765,385,039B (CAS +
event-log records, logical bytes); RSS sleeping total 1M=2,207,652kB (~2.11GiB, sampler peak
5.54GiB during burst-conc, see E). Sleeping RSS ≈ awake RSS: eviction does not return
allocator pages (malloc arenas retained) and stubs keep name+caps — measured, not theoretical.
Seed verify: 0 mismatches (200 sampled @100k/1M). Errors: 0 in every phase of every run.
Idle CPU scales linearly with pool size — sweep() iterates **all** entries every 50ms
(vat.rs:782-794; stubs filtered but still iterated): 100k→4.1% of one core, 1M→30.9%.
At 10k idle ticks=6 in 10s. "Scale to zero" is not CPU-zero at 1M under this sweep.
Awake-turn probe (20k ops, closed-loop conc64): 100k v1 6,148/s p50 10.8ms; v8 50,089/s
p50 347µs — per-turn log.flush barrier serializes a single vat (see Backpressure §2).

## Results — E: wake storms
### Burst (a) sequential driver (host.wake ×N, no queueing — service time)
| N (vats) | thru | p50 | p95 | p99 | max | err |
|---|---|---|---|---|---|---|
| 1k (1) | 7,801/s | 127µs | 171µs | 196µs | 267µs | 0 |
| 10k (1) | 5,524/s | 152µs | 322µs | 360µs | 608µs | 0 |
| 100k (1) | 7,302/s | 132µs | 258µs | 334µs | 641µs | 0 |
| 100k (8) | 6,688/s | 136µs | 282µs | 341µs | 3,482µs | 0 |
| 1M (1) | 7,677/s (130.3s) | 124µs | 283µs | 361µs | 9,245µs | 0 |
Wake-on-message sample (1k `get`→sleeping, sequential): p50 237–303µs at all scales, 0 err.
Single-cell baseline (same 500B cell, ×200, this harness): p50 210–305µs across runs.
**The 31–43µs empty-cell number from prior work is not reproduced here**: with 500B state,
caps in stub, store.get+verify+restore, and sprint load, same-cell p50 is ~210µs (1M run)
and sequential-at-scale service p50 ~124–152µs. Service time does **not** degrade with N
(124µs @1M vs 127µs @1k) — a sequential driver is the bottleneck (~70µs/call round-trip
overhead beyond vat ping processing).
### Burst (b) concurrent spawn-all (offer all N at once; latency = queueing+service)
| N (vats) | offer done | to quiescence | thru | p50 | p95 | p99 | peak outstanding | err |
|---|---|---|---|---|---|---|---|---|
| 1k (1) | 0.002s | 0.059s | 17,091/s | 25.8ms | 53.7ms | 55.6ms | 943 | 0 |
| 10k (1) | 0.044s | 0.521s | 19,206/s | 335ms | 461ms | 474ms | 9,744 | 0 |
| 100k (1) | 0.84s | 4.58s | 21,847/s | 2.33s | 3.60s | 3.71s | 97,421 | 0 |
| 100k (8) | 0.44s | 1.84s | 54,416/s | 579ms | 1.04s | 1.26s | 92,198 | 0 |
| 1M (1) | 4.28s | 57.1s | 17,511/s | 27.6s | 50.2s | 51.9s | 959,566 | 0 |
Reading: p50 ≈ (N/2)/throughput — pure queueing behind blocked senders. The vat mailbox
never holds more than 4096/vat; the other ~N outstanding are **driver-side tasks blocked in
`deliver().await`** (Backpressure §1), which is also where the memory goes: 1M spawn-all
sampler RSS peak 5,807,984kB @t≈1366s (burst-conc window) vs 2,207,652kB sleeping —
≈3.5GiB extra for 1M blocked sender tasks/promises/envelopes (measured peak, calculated Δ).
Zero errors even at 1M: blocked-in-deliver has no timeout, and post-enqueue mailbox wait
(≤4096 messages) stays ≪5s waiter timeout. Recovery to quiescence = "to quiescence" column
(all futures complete; sampled turns succeed after — wake-on-msg/resleep phases 0 err).
Degradation vs single-cell: at 1M all-at-once, median wake completes 27.6s after offer
(~130,000× the 210µs same-cell service) — entirely offer-side queueing, not slower wakes.
### Sustained storm (follow-up: closed-loop 32 workers, wake+resleep cycle, round-robin)
| pool | window | cycles/s (completed) | call p50/p95/p99 | peak driver outstanding | call err / resleep err |
|---|---|---|---|---|---|
| 1k v1 | 20s | 1,628/s (32,736) | 9.64/11.5/12.0ms | 32 | 0 / 0 |
| 10k v1 | 60s | 1,632/s (98,061) | 9.66/11.5/12.1ms | 32 | 0 / 0 |
| 100k v1 | 60s | 1,738/s (104,483) | 9.21/10.6/11.2ms | 32 | 0 / 0 |
| 100k v8 | 60s | 8,697/s avg (521,956) | 0.90/6.10/11.4ms | 21 | 0 / 0 |
| 1M v1 | 60s | 1,721/s (103,471) | 9.81/10.9/11.6ms | 31 | 0 / 0 |
Per-10s slices are in each JSON (`sustained.slices_10s`); v1 slices are flat
(10k: 1,553–1,747/s; 100k: 1,658–1,998/s; 1M: 1,635–1,779/s — no drift, no accumulation).
100k-v8 slices 0–2 steady ~5.3k/s then jump to ~14.5k/s in slices 4–5 (p50 1.5ms→0.56ms):
non-stationary, cause not isolated (concurrent load change on the box is plausible) —
conservative sustained v8 rate is ~5.3k/s (≈3.1× v1), not the 8.7k/s window average.
Queue depth: 100ms samples (`queue_samples_100ms`, ~600/run) show outstanding
offered−completed **bounded by worker count (≤32) for the whole window** — closed-loop by
construction, so no growth curve exists to report beyond this bound; offered load
(calculated) = completed + outstanding, and backpressure manifests as worker tasks blocked
in call/resleep, **never** as drops (0 errors in ~1.28M sustained cycles total).
Sustained call latency (~9.7ms v1) is dominated by queueing behind resleep evicts in the
same vat mailbox + per-turn log flush — the cycle is evict-bound, not wake-bound.
1M sustained covered 103,471 cycles = 10.3% of pool (round-robin prefix) in 60s — stated, not hidden.

## 1-vat vs 8-vat comparison (100k, same payload/conc64/mailbox4096) — measured
| phase | 1 vat | 8 vats | ratio |
|---|---|---|---|
| create | 67,383/s | 136,142/s | 2.0× |
| seed (3 puts/cell) | 51.5s | 6.14s | 8.4× (see caveat) |
| awake turns | 6,148/s p50 10.8ms | 50,089/s p50 347µs | 8.1× |
| scale-to-zero | 3,045/s | 6,293/s | 2.1× |
| burst-seq (1 driver) | 7,302/s | 6,688/s | 0.92× (driver-bound) |
| burst-conc spawn-all | 21,847/s, quiesce 4.58s | 54,416/s, quiesce 1.84s | 2.5× |
| sustained cycles | 1,738/s p50 9.2ms | ~5.3k/s steady (8.7k avg) | ~3.1× |
| idle CPU (sleeping) | 4.1%·core | 7.6%·core | sweep per vat |
**Answer: yes, multiple vats genuinely improve throughput** for concurrent work (2–8×),
because vat loops + log-flush barriers run in parallel; the shared event-log writer thread
and store flush_lock cap the gain below 8× on flush-heavy phases, and a single sequential
driver gets nothing (burst-seq). Caveat: the 100k-v1 seed (51.5s) was anomalously slow vs
its own 10k/1k runs and the kill-build run (40.9s @same scale) — treat seed ratio as ≤8.4×.

## Recovery: SIGKILL + restart @100k (**process-kill, NOT power-loss**)
build-hold (100k sleeping, manifest via `export_cell` — `snapshot_cell` returns NotFound on
stubs, vat.rs:994; manifest_entries=100,000) → driver `kill -9` (rc=137) → new process:
Host::start **5.43s** (store open + event-log replay of the build's records) →
`restore_cell` ×100k sequential **15.83s** (158µs/cell; p50 148µs, p99 333µs, max 24.2ms, 0 err) →
**time-to-ready 21.26s** (start+restore), time-to-first-verified turns 21.47s.
Loss: 0 — 1000/1000 sampled `meta` values match pre-kill expectations, 0 verify errors.
Duplication: 0 observed — restored count = manifest count; timers pending 1000 before and
after (deadlines +1h, so no refire/duplication was exercised — stated limit). RSS after
recover 241,636kB. Caveats: `restore_cell` injects an **empty CapTable** (host.rs:753) —
caps do not survive this recovery path (state does); tmpfs root means survival of process
kill is near-trivial for data files (no power-loss/fsync-ack claim is made or implied);
graceful shutdown was not exercised on the killed process.

## Degradation analysis (31–43µs single-cell wake under storm)
1. Service time is scale-flat: sequential wake p50 124µs @1M ≈ 127µs @1k (measured).
   Our same-cell baseline (500B state) is 210–305µs, already ~5× the prior empty-cell
   41–43µs — payload restore+verify, stub cap clone, and box load; prior number not reproduced.
2. All-at-once latency degrades **linearly with N** purely from offer queueing:
   p50 = 25.8ms (1k) → 335ms (10k) → 2.33s (100k) → 27.6s (1M), throughput roughly
   constant 17–22k/s (1 vat). Senders block in deliver (mailbox cap 4096/vat); memory for
   1M blocked senders ≈ +3.5GiB measured. No drops at any scale (blocked ≠ dropped).
3. Sustained latency is evict/log-flush-bound (~9.7ms v1), flat over time and pool size;
   8 vats cut it to ~1.5ms (steady slices) by parallelizing vat loops and flush barriers.
4. Idle cost grows with pool: sweep scans all entries/50ms ⇒ 0.6% core @10k, 4.1% @100k,
   30.9% @1M with every cell asleep. Sleeping ≠ free at 1M on this build.

## btrfs real-disk probe (measured n=2000 conc=1; scale figures estimated)
Create 45,008/s p50 17µs. Seed 26.5s (13.2ms/cell — per-turn log fdatasync).
Sleep **35.1/s, p50 28.4ms** (per-cell store flush + log flush on btrfs).
Estimated (calculated extrapolation at probe rate): 100k sleep ≈47min, 1M ≈7.9h —
i.e. **1M on real disk is infeasible in this timebox with per-cell evict flush**, and the
tmpfs headline sleep rates (3.0–3.6k/s) must not be quoted as disk rates. Disk logical
bytes/cell on btrfs probe: 1,804B (consistent with tmpfs runs). This is the single largest
gap between tmpfs bench numbers and production-disk behaviour found in D+E.

## Repro commands
```
git -C ~/Projects/sieveplate-gpu worktree add /tmp/opencode/sieve-DE 4e05ce9
CARGO_TARGET_DIR=/tmp/opencode/sieve-target-DE cargo build -p sieveplate-engine --release --example de_cells --manifest-path /tmp/opencode/sieve-DE/Cargo.toml
flock -w 3600 /tmp/opencode/sievebench.lock bash /tmp/opencode/de-driver.sh    # copy: raw/DE/de-driver.sh.txt
# single run:
/tmp/opencode/sieve-target-DE/release/examples/de_cells --mode full --n 100000 --vats 1 --conc 64 --root /tmp/opencode/de-100k-data --sustained-secs 60 --idle-secs 10 --turn-ops 20000
# kill/restart: --mode build-hold ... (prints DE_READY_FOR_KILL) ; kill -9 <pid> ; --mode recover --root <same> --manifest <manifest>
```

## Caveats (consolidated)
- tmpfs main runs (fsync≈free) + btrfs probe for real-disk pricing; do not quote tmpfs
  sleep/seed rates as disk rates. 1M on btrfs estimated infeasible (~7.9h sleep alone).
- Concurrent tenants: flock serializes benches; loadavg 1.8–4.9 at run starts (driver.log).
  100k-v1 seed and 100k-v8 sustained slices 4–5 show unexplained non-stationarity — flagged, not smoothed.
- Timers capped at 1000/run (persist O(n²)); +1h deadlines ⇒ kill/restart refire-duplication untested.
- Caps lost on `restore_cell` recovery path (host.rs:753). Mailbox occupancy not directly observable.
- RSS sampler crashed once on exit race in 1M run (internal /proc RSS unaffected).
- Single-cell 210µs vs prior 41µs: different payload (500B vs empty) + load — not a like-for-like regression claim.

## Latest validation run (2026-12-20, main)

Source: GitHub Actions validation-benches run 50680861373 (commit , success). Artifact: .

100k:
- awake 388 B/cell, asleep 415 B/cell
- create 4.0 us/cell (p50 2us), evict 136.9 us/cell, wake-all 7.7 us/cell (129410 cells/s), destroy 2.2 us/cell
- RSS base 6680 kB -> awake 44576 kB -> asleep 47212 kB -> re-awake 48536 kB -> after-delete 41616 kB
- disk 92234627 B total (922.3 B/cell), compact 25126297 B (removed 4 segments in 0.17s)

1M:
- awake 537 B/cell, asleep 562 B/cell
- create 4.4 us/cell (p50 3us), evict 134.9 us/cell, wake-all 9.1 us/cell (109888 cells/s), destroy 2.7 us/cell
- RSS base 6616 kB -> awake 531712 kB -> asleep 556276 kB -> re-awake 557756 kB -> after-delete 443952 kB
- disk 928348762 B total (928.3 B/cell), compact 22387926 B (removed 54 segments in 2.16s)

Crash harness (default fs, same run): 10 iterations, 10 passed, 0 failed.

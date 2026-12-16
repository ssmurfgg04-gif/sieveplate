# Workstream A — EventLog scaling (fire-and-forget writer, @4e05ce9)

## STATUS: NOT MEASURED (lock starvation) — harness built + smoke-passed, matrix never ran

The full vats×senders matrix was **not measured**. No throughput/percentile
numbers in this note (except the single labelled smoke row below) are
results. The measured batch starved on the global bench lock:

- 16:55 batch #1 launched (worktree + both harnesses built release OK).
- 17:03–18:03 batch #1 blocked in `flock -w 3600` behind workstream G's
  powerloss batch + other queued sprint agents; timed out, exited, zero
  measured runs (`raw/A/run.log`).
- 18:13 batch #2 relaunched with a bounded retry loop around the same
  prescribed `flock -w 3600`; still queued at sprint close, terminated
  by coordinator instruction. It never acquired the lock.
- Raw dir `docs/benchmark-sprint-2026-12-15/raw/A/` therefore contains only `machine.txt`
  (specs captured at batch start) and `run.log` — no result JSONs.

Commit verified at start: local HEAD `4e05ce9`, `git ls-remote origin HEAD`
= `4e05ce9aaab920062ec69802512f1a00844ce679` (remote had not moved; stayed
on 4e05ce9 in worktree `/tmp/opencode/sieve-A`).

## What exists for rerun (bench-only, worktree-only, uncommitted)

No library code was changed. Two example harnesses were added in the
worktree `/tmp/opencode/sieve-A` (preserved there;
`CARGO_TARGET_DIR=/tmp/opencode/sieve-target-A`):

1. `crates/sieveplate-store/examples/eventlog_scaling.rs`
   - Phase A: append-only, storage_bench §4 record shape
     (`"bench"`, t/i/payload=48×'x'), sender threads {1,4,8,16,32} × 200k
     records, per-append ns-clock latency, post-join barrier/flush/verify.
   - Phase B: `append("turn.ok", cell/msg/us/vat)` + `flush()` per iter
     (vat commit-path log cost minus CAS), conc {1,4,8,16,32} × 20k.
   - Phase B2: append + `len()` barrier (write-visible, no fdatasync),
     conc {1,8} × 10k — decomposes writer processing vs fdatasync.
   - Args: `--scale N --phase A|B|B2|ALL --only K --tag L --out F.json`
2. `crates/sieveplate-engine/examples/multivat_turns.rs`
   - Real Host: vats {1,2,4,8,16} × closed-loop callers {1,8,32}, one
     `builtin:counter` cell/vat, `persist_on_turn=false` 20k turns/config,
     plus persist=true subset {(1,8),(8,8)} 10k. Latency = `fabric.call` RTT.
   - Args: `--scale N --tag L --out F.json`
3. Driver: `/tmp/opencode/sieve-A-run.sh` (wait-out → build ctl → flock →
   smoke → measured ALL + ceiling repeats A8/A32/B8/B32 + ctl
   `bench --suite turns|linux` reference rows → `raw/A/`).

Rerun (when the box is free):
```bash
git -C ~/Projects/sieveplate-gpu worktree add /tmp/opencode/sieve-A 4e05ce9  # if absent; harness files above must be present
CARGO_TARGET_DIR=/tmp/opencode/sieve-target-A cargo build --release -p sieveplate-store --example eventlog_scaling -p sieveplate-engine --example multivat_turns --manifest-path /tmp/opencode/sieve-A/Cargo.toml
TMPDIR=<btrfs path under /home> bash /tmp/opencode/sieve-A-run.sh   # see caveat: default temp_dir is tmpfs
```
Note: both harnesses place logs/host roots under `std::env::temp_dir()`.
On this box `/tmp` is tmpfs — for disk-realistic numbers set `TMPDIR` to a
btrfs directory on the NVMe (`/home` fs) before rerunning.

## Existing-harness inventory (inspected before writing anything)

| Harness | What it measures | Gap vs this experiment |
|---|---|---|
| `crates/sieveplate-ctl/src/bench.rs` (`bench --suite all\|turns\|wake\|store\|cells\|jail\|handshake\|linux\|million`) | 1-vat Host (`vats: vec!["core"]`): turns (2000 sequential, `persist_on_turn=false`), wake, CAS put/get, linux primitives | Single vat; no multivat; no direct EventLog row; `summarize()` = p50/p95 only (integer µs), no p99 |
| `crates/sieveplate-store/examples/storage_bench.rs` §4 | EventLog append throughput threads {1,4,8}, 48B payload; append+flush/200; verify/compact | No 16/32 threads; no per-append percentiles (wall only); no per-record flush mode |
| `crates/sieveplate-store/examples/flush_batches.rs` | CAS group-commit batches/concurrency | CAS side only (ceiling contrast) |
| @e283dae multivat baseline (BENCHMARKS.md prose) | 1-vat create 34.5k/s, wake ~21k/s p50 41–43µs; 8-vat wake conc 62k/s | Predates fire-and-forget writer (52ea5a8+); perf governor; script not in tree |

## Method (as designed, for rerun)

Code read first (`eventlog.rs` @4e05ce9): single writer thread owns
file/seq/chain-head; `append()` = `try_send` on bounded
`sync_channel(8192)` → on Full, `flush()` barrier → retry → blocking send;
provisional record returned (seq 0). Writer `try_recv`-drains all queued
msgs into one `write_all`, **no fdatasync per batch**; `flush()` = barrier
+ `sync_data`. Rotation at 16 MiB fdatasyncs sealed segment + new inode +
dir. Vat mapping: one Host EventLog shared by all vats (`host.rs:165`
clone per `spawn_vat`, one tokio task per vat `vat.rs:263`); every durable
turn does `append("turn.ok",…)` then `flush()` (`vat.rs:617`, `:519`) —
so production ceiling candidates: writer-thread CPU, 8192-queue
backpressure, serialized `sync_data` actions, CAS group commit
(`put_deferred`+`store.flush()`, cas.rs:437/576). No mutex on append path.

Machine (from `raw/A/machine.txt`): i5-8350U 4C/8T, kernel
7.3.8-1-cachyos, governor **powersave** (prior @e283dae baseline used
performance — rerun numbers would not be directly comparable), 16 GB RAM,
`/home` = btrfs on NVMe, `/tmp` = tmpfs.

## Smoke evidence (labelled smoke — NOT measured results)

One direct smoke run of the built harness completed (unlocked, scale 0.05,
`--phase B2 --only 1`, 500 append+barrier iterations, logs on tmpfs,
powersave; file preserved at `/tmp/opencode/smoke2.json`):

| phase | conc | n | ops/s | p50 µs | p95 µs | p99 µs |
|---|---|---|---|---|---|---|
| B2 append+barrier (smoke) | 1 | 500 | 21,596 | 40.8 | 67.1 | 88.2 |

Smoke status: `eventlog_scaling` compiles/runs, seq accounting exact
(550 = 50 warmup + 500). `multivat_turns` smoke never executed (its only
attempts were lock-blocked). No other numbers exist; none are claimed.

## Ceiling analysis

**Not determined — matrix not measured.** Unverified hypotheses from code
reading only (estimated/inferred, do not cite as measurements): (1) writer
thread builds each record twice (peek-length pass + push pass), each with
clone + serde_json + sha256 + canonical serialize — a single-thread CPU
term likely capping append-only throughput; (2) commit-path turns still
pay a serialized `flush()`/`sync_data` per turn on the writer, partially
coalesced when multiple flush actions drain in one batch; (3) at high
sender counts the 8192 queue fills and appends take the flush-barrier
backpressure path (`append()` Full branch). Phase A/B/B2 decomposition in
the rerun harness is designed to separate exactly these.

## Caveats

- Governor powersave; `/tmp` tmpfs unless `TMPDIR` redirected (above).
- Phase A latency includes fresh attrs construction (stated per-row in
  harness JSON as `latency_scope`); rotation records inflate final_seq
  (+1/16 MiB, reported as `inferred_rotations`).
- Batch #1's 7m42s `sieveplate-ctl` build succeeded in target-A; rerun
  build is incremental.

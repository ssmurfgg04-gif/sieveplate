# Benchmark history

The measurements that used to be in the README, kept as they were
written. The README has the current summary.

## Measured at 1M cells (Dec 2026 validation sprint, commit `4e05ce9`)

Laptop-class CPU (i5-8350U, powersave governor, loaded box — conservative).
Full tables, raw CSV/JSON, and caveats: [FINAL-BENCHMARK-REPORT.md](FINAL-BENCHMARK-REPORT.md),
[limitations-history.md](limitations-history.md), [ECONOMICS.md](ECONOMICS.md).

| Claim | Measured |
|---|---|
| Sleeping footprint, realistic cells (500 B snapshot, 2 caps, timers each) | **2,253 B/cell** (2.11 GiB for 1M), 1,765 B/cell on disk, 0 errors |
| Wake latency | 55 µs p50 wake cycle; sequential wake scale-flat ~124 µs to 1M cells |
| 8 vats vs 1 | awake turns **8.1×** (50,089 vs 6,148/s @100k) |
| Wake storm @1M | **0 dropped**; ~1,720 sustained wakes/s, 0 errors in ~1.28M cycles (sprint used blocking backpressure; now bounded, see below) |
| Kill + restart @100k | ready in **21.3s**, 0 loss/duplication sampled (process-kill, not power-loss; the capabilities-on-restore bug found here is fixed) |
| Safe writes | per-object fsync p50 15–22ms (363/s @8 writers); batch-1000 group commit 442 obj/s |
| Sleep-to-real-disk | **35/s on btrfs** at the sprint — per-cell flush; fixed since (batched eviction, below) |

## Fixed since the sprint (Dec 16, GitHub `ubuntu-latest` runners, ext4)

Before/after on the same runner in the same job. Runner absolutes differ from
the laptop numbers above; compare within a row.

| Sprint finding | Before | After |
|---|---|---|
| Idle CPU, 100k sleeping cells | 1.6% of a core | **0.1%** (counter floor) — deadline index, no per-tick scan |
| Put 100k cells to sleep | 32.9 s | **2.3 s** — batched eviction, one flush per batch |
| Sleep rate (1 KiB state) | 1,028 cells/s | **16,047 cells/s** |
| Durable turns, 2,048 in flight | 2.2k/s | **12.6k/s** (ack p99 167 ms) — group commit |
| Fast turns, 2,048 in flight | 7.0k/s | **116k/s** (ack p99 18 ms) |
| Event log, 1 writer | 181k rec/s | **1.60M rec/s** — single-pass record build |
| Event log, 4 writers, fully written | ~310k rec/s | **~1.6M rec/s** |
| Capabilities after restore | lost | **kept**, also across restart |
| Wake storm | unbounded blocked senders | **bounded** (65,536/vat default), typed `Overloaded`, relay retries |
| Lease takeover (holder killed) | — | **10.8 s** p50 at default 10 s hold; **320 ms** at 250/100 ms leases (two processes, no load) |
| Multi-node failover under durable load (3 nodes, one killed, 5 trials) | not measured | takeover **14.2 s** p50 at default leases, **2.3 s** at 1 s / 1 s, **1.1 s** at 500 / 250 ms; **0** acked writes lost, **0** duplicates; 750–910 bucket-acked writes/s |

Full list: [limitations-history.md](limitations-history.md) (status update
section) and
[docs/round4-recovery-and-validation-2026-12-15.md](round4-recovery-and-validation-2026-12-15.md).

Standard suites, main before vs after merging the validation branches
(ratios to Akka are from the same run; details in
[docs/benchmarks-standard-2026-12-15.md](benchmarks-standard-2026-12-15.md),
section "Integration"):

| Row | Before | Now |
|---|---|---|
| Non-durable turns/s, 8 vats x 16 senders (same-runner A/B) | 361,806 | **628,559** |
| Durable turns/s, 1 / 2 / 4 vats x 4 senders (same-runner A/B) | 1,214 / 1,372 / 1,713 | **1,237 / 1,424 / 1,795** |
| Durable kv put on a 10 MB cell, p50 (delta commits, same-runner A/B) | 118.9 ms | **0.77 ms** |
| YCSB A, one cell, durable (same-runner A/B) | 44 ops/s | **630 ops/s** |
| Savina PingPong vs Akka, same runner | 2.1× slower | **1.0–1.6× slower**; audit off: **0.4× (faster)** |
| Savina Counting vs Akka, same runner | 29× slower | **8–9× slower**; audit off at x0.1: 4–5× |
| Cells on one 16 GB runner (scale ladder, 4 vats, minimal cells: no app state) | 25M; wake-all 80k cells/s | **25M** created, slept, woken, destroyed; 382 B/cell (same as main); wake-all **93k cells/s** |
| Bytes per sleeping cell, THP never / always | — | 544 / 543 (no effect) |

Dec 17, same-job A/B against main `7c385dc` (details: section "Dec 17" of
the benchmarks doc):

| Row | Main | Now |
|---|---|---|
| Durable turns/s, 1 / 2 / 4 / 8 vats x 16 senders (runner A) | 3,868 / 2,741 / 2,762 / 2,842 | **4,048 / 3,753 / 4,152 / 4,833** |
| Durable turns/s, 8 vats x 16 senders, p99 (runner A) | 18.6 ms | **6.2 ms** |
| Savina, audit full, 5 of 6 benches (PingPong unchanged) | — | **+10–22%** msgs/s |
| Savina, audit none, all 6 benches | — | **+11–23%** msgs/s |

Dec 21, review fixes (two critical, 19 smaller; same-job A/B against
`8a0676b`, two runners, details in
[docs/benchmarks-review-fixes-2026-12-21.md](benchmarks-review-fixes-2026-12-21.md)).
The fixes made writes safer without slowing anything; dropping the
content store's read-back after fsync made the durable path faster:

| Row | Before | After |
|---|---|---|
| Durable turns/s, 1 / 8 / 16 senders (1, 8, 1 vats; runner A) | 1,873 / 2,453 / 6,614 | **2,255 / 3,008 / 7,508** (+20% / +23% / +14%) |
| Durable turns/s, 8 vats x 16 senders, runner A / B | 6,562 / 3,332 | **7,043 / 3,502** |
| Sleep rate, 1 KiB state, runner A / B | 4,246 / 8,334 cells/s | **8,273 / 21,009** cells/s |
| Durable turn, 1 in flight, p99, runner A / B | 5.4 / 2.3 ms | **1.3 / 1.4 ms** |
| Event log, 1 writer, rec/s, runner A / B | 3.48M / 2.19M | 3.48M / 2.18M (unchanged) |
| Fast turns/s, 8 vats x 16 senders, runner A / B | 373,667 / 376,239 | 381,452 / 377,200 (unchanged) |

Economics at 1M assets (10 durable changes/day): **$17–$1,173/month total**
($0.00002–$0.00117 per asset) vs ~$40,000/month for a conventional
per-site MQTT+TSDB shape — model-estimated, assumptions in ECONOMICS.md.
GPU: none used, deliberately — a kernel launch (~10µs) costs a whole turn;
GPU only wins on batched sweeps (28× @1M elements in a proxy kernel).

## How it compares

Closest twin: **Agoric SwingSet** (vats, transactional cranks with rollback,
capability pipelining — Sieveplate is that architecture native, CAS-backed
and µs-scale). Closest self-hosted cousin: **WasmKeep** (Wasm actors,
hibernation, bucket replication — more operationally complete, ~0.5–2ms
wake, no rollback/capability/datalog story). Honest matrix, gaps included:
[docs/compared-with.md](compared-with.md).

**Message throughput, measured** (Savina, one runner, same job; details in
[docs/benchmarks-standard-2026-12-15.md](benchmarks-standard-2026-12-15.md)):
on two runners Sieveplate was **1.0–1.6× Akka's time** and about 10× Erlang/OTP's
on PingPong, and 4–35× slower than Akka on ThreadRing, Counting, Fork-Join
and Chameneos. After the Dec 17 audit-path changes (binary records, raw
hashes, fixed counters) it is 0.9× Akka on PingPong and 3.8–38× behind on
the rest with audit on (run 50012217528). Every Sieveplate message is a transactional turn (rollback
snapshot, capability-checked sends, hash-chained audit record); Akka and
Erlang messages are not. Cells that do not need the per-message audit
record can set `audit: none` (or `sampled:N`): PingPong then runs in 0.4× of
Akka's time, and the other benches 1.5–24× behind it (x0.1 sizes). Before
this round's fixes the PingPong gap to Akka was 148×.

**Against Rust and .NET actor frameworks** (Dec 22, three GitHub runners,
every framework on the same machine, plus the previous Sieveplate code
interleaved on the same machines; method and full tables in
[comparisons/actors](../comparisons/actors/RESULTS.md)): rounds of fixes
found by these benchmarks made fan-out 7.1× faster, then ring 1.31× and
mixed spawn/message/stop 1.27×, then mixed another 1.09× and supervision
1.12× (fewer allocations per client send and per cell creation; the
shared stats cell, suspected before, turned out not to be the limit).
Sieveplate is **faster than Kameo on ping-pong (Kameo 0.64×)**, level with
Kameo on fan-out, pressure and supervision (0.95–1.07×) and level with
Ractor on ping-pong. It has **not** shown superiority on the rest: Kameo
is 1.6× faster on ring and 1.8× on mixed, Ractor 1.4–3.0× faster on ring,
fan-out, pressure, supervision and mixed; Actix is 1.3–11× faster with
its actors on one arbiter and 0.18–3.5× with them spread over cores.
Sieveplate was ahead of Orleans on ping-pong, ring, fan-out, pressure and
mixed, lost no queued messages under supervised failures (Ractor lost
about 46%), and kept memory bounded under overload where Ractor's mailbox
grew to about a million messages. Between two nodes Sieveplate's remote
asks/s were 1.2× Ractor's and 3.2× Kameo's, behind Orleans' client-to-silo
asks. The largest remaining gaps are per-message work on cross-vat
hand-offs (ring) and per-session CPU in spawn/stop (mixed: a logged,
recoverable cell, a rollback snapshot per turn, ~36 allocations).

## The README's "cost curve" (until Dec 25)

These come from different machines and dates (mostly a laptop in mid-December,
minimal cells), which is why they disagree with each other and with the
README. Its wake figure of 31 µs stood beside 55 µs at the top of the same
page. Since Dec 22 every push to main measures wake, turn and spawn on a
GitHub runner (`bench-vs-linux`); over the last 14 runs the medians were 27 to
53 µs for a wake, 14 to 29 µs for a turn and 0.2 to 1.1 ms for starting a
process cell.

Most systems charge you an environment per unit of work — a container per
service, a VM per tenant, a database row plus a process per object. Sieveplate
inverts the economics: **the cost of giving one thing its own governed
environment drops to microseconds and hundreds of bytes**, so "one
environment per thing" stops being aspirational. The claims below are scoped
to what is measured (release build; local i5-8350U at the performance
governor unless stated, and the `ubuntu-latest` CI runner in
[BENCHMARKS.md](../BENCHMARKS.md)).

| Unit of isolation | Measured cost (p50) | Comparison |
|---|---|---|
| In-process cell turn | 11 µs external p50 (7–9 µs internal metric) | same-machine pipe IPC 26–48 µs; UDS 12 µs |
| Cell create (in-process) | 16 µs (5.3 µs sequential probe) | bare fork+exec floor 449 µs here (~28× cheaper) |
| Sleeping cell wake | 31 µs (100k-scale external: p50 18 µs current-thread / 29 µs multi-thread, p95 35/47 µs, p99 47/86 µs) | Lambda cold start is industry-typical 100–500 ms |
| Process cell spawn (seccomp jail) | 1.51 ms (`bench --suite jail`) | ~3.4× the bare fork+exec floor on this machine |
| Hybrid-PQ handshake (SIEVE1 full) | 4.9 ms | sealed round-trip 24 µs vs raw UDS 12 µs (×2 here) |

Million-cell probe (minimal cells; see [BENCHMARKS.md](../BENCHMARKS.md) for
methodology): awake RSS was 341 B/cell at 100k cells; asleep RSS after the
single-map live/stub redesign was 352 B/cell (about 352 MB per million).
These exclude application state, populated queues, capabilities and other
production workload data. The separate one-million-cell destructive cycle
measured create at 27.9 µs/cell, scale-to-zero at 31.1 µs/cell and cold
restore in about 63 seconds; verification was sampled, not exhaustive.
The event log used 468 B/cell for create/evict records; identical snapshots
deduplicated in the CAS. Wake-all at 100k measured p50 18 µs
current-thread / 29 µs multi-thread (p99 47/86 µs). Eight-vat throughput
was about 2.7× sequential: the dedicated event-log writer is still a
cross-vat serialization ceiling, not a global event-log mutex.
A 2026-12-17 GitHub runner limit hunt (80 GiB disk cap, 90% RAM soft cap)
hit RAM at 50,000,000 simultaneous cells before completion (287.6s, peak RSS
14.07 GiB, peak store 19.15 GiB, exit -15). Batch-and-clear runs are the
larger cumulative path.
Per-object costs scale with each cell's own state size; the floor above is
the governed-environment overhead itself.

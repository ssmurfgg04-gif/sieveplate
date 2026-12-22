# Results: Sieveplate vs Kameo, Ractor, Actix and Orleans

Run [50986783191](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/50986783191)
of the `actor-comparison` workflow, Dec 22 2026, Sieveplate at commit
`72a1c74` (the fan-out work, pull requests #59 and #61). Same workflow,
workloads, settings, three machines and two passes as before, plus one new
row: `sieveplate-base` is the previous code (`df308f5`, main after #57)
built and run interleaved on the same machines, so the before/after below
compares code, not runner CPUs. Method, workload definitions, framework
settings and fairness rules: [README.md](README.md). Raw RESULT lines:
[results/run-50986783191.log](results/run-50986783191.log); aggregated:
[results/run-50986783191.json](results/run-50986783191.json). The run of
the fan-out commit alone (#59, `3701da3`, also with the baseline row) is
[50986780099](results/run-50986780099.json); earlier runs are kept beside
them ([50973282377](results/run-50973282377.json),
[50886872586](results/run-50886872586.json),
[50880549804](results/run-50880549804.json)).

## In short

On the same machines, Sieveplate now moves **7.1× more messages in
`fanout`** than the previous code, and 6–18% more on the other single-node
workloads. Kameo's lead on fan-out fell from about 8.9× to 1.25× and
Ractor's from about 23× to 3.2×. Kameo and Ractor are still faster on
ring, fan-out, pressure, supervision and mixed; Sieveplate stays ahead of
Kameo on ping-pong and within 6% of Ractor there:

| workload | Kameo | Ractor | Actix (spread / one arbiter) | Orleans |
|---|---|---|---|---|
| pingpong | 0.79× (old code 0.92×) | 1.06× (1.23×) | 6.3× / 6.4× | 0.14× |
| ring | 3.5× (4.0×) | 5.5× (6.4×) | 0.27× / 32× | 1.33× |
| fanout | 1.25× (8.9×) | 3.2× (23×) | 0.59× / 2.7× | 0.71× |
| pressure | 1.25× (1.33×) | 1.72× (1.83×) | 1.56× / 2.45× | 0.52× |
| supervision | 1.35× (1.48×) | 3.3× (3.6×) | 1.38× / 2.0× | 1.21× |
| mixed (spawn, message, stop) | 2.8× (3.3×) | 4.6× (5.4×) | 5.0× / 2.2× | 0.24× |

(Throughput relative to default Sieveplate, same machine and pass, median
of six machine × pass pairs; above 1 means faster than Sieveplate. In
brackets: the same ratio against the previous Sieveplate code on the same
machines, derived from the `sieveplate-base` row. This run's machines
were slower on cross-vat hand-offs than run 50973282377's, so its ring
and fan-out ratios for the old code are higher than that run published;
the bracketed figures are the like-for-like ones.)

Where Sieveplate does hold up:

- **Message semantics under failure.** In `supervision` Sieveplate rolls
  the failed turn back and keeps every queued message (0 lost). Ractor's
  restart drops the failed actor's mailbox: about 119,000 messages lost
  per 200,000 sent in this run. Kameo, Actix and Orleans also lost none.
- **Bounded memory under overload.** In `pressure` Sieveplate's vat mailbox
  held the backlog at about 1,030 messages with no RSS growth. Ractor's
  unbounded mailbox reached about 993,000 queued messages (+38 MiB).
- **Against Kameo** on ping-pong (Sieveplate 1.27× faster), **against
  Orleans** on ping-pong, fan-out, pressure and mixed, and against Actix
  with spread placement on ring and fan-out.
- **Between two nodes** Sieveplate's remote asks/s on an always-encrypted
  link were level with Ractor's plain TCP (0.99×), and 2.3× Kameo's;
  Orleans' client-to-silo asks were 2.0×. This work did not change the
  two-node path.

Turning the per-message audit record off (`audit: none`) adds 9–19% on the
single-node workloads.

## What changed

Sieveplate against its previous code on the same machines and passes (the
`sieveplate-base` row; ratio = new ÷ old, median of six pairs):

| workload | old code (`df308f5`) | new (`72a1c74`) | change | fan-out commit alone (#59) |
|---|---|---|---|---|
| pingpong | 1,571,664 msgs/s | 1,747,862 msgs/s | 1.16× | 1.12× |
| ring | 298,305 hops/s | 350,426 hops/s | 1.16× | 1.06× |
| fanout | 216,109 msgs/s | 1,517,166 msgs/s | 7.1× | 5.3× |
| pressure | 864,141 msgs/s | 917,955 msgs/s | 1.06× | 1.05× |
| supervision | 1,300,796 msgs/s | 1,420,762 msgs/s | 1.10× | 1.12× |
| mixed | 127,258 sessions/s | 148,506 sessions/s | 1.18× | 1.02× |

(The last column is run 50986780099, the same comparison for #59 before
#61's two changes.)

What was slow, and what changed:

| issue | fix | where it showed |
|---|---|---|
| Every send scanned the sender's whole capability table: the fan-out dispatcher holds 1,000 caps, so one round was ~1,000,000 port compares | `CapTable` keeps a target index from 16 slots (small tables stay a bare `Vec`, so a cell entry does not grow; serialized bytes unchanged) | fanout round 9.2 ms → 1.3 ms |
| Every turn on every vat added to the same metrics counters and took the same series mutex | fixed counters and series striped per thread (8 shards) | all workloads |
| Every send took its id from one process-wide atomic | ids handed out from per-thread blocks of 1,024 | all workloads |
| Every turn cloned (and dropped) the shared fabric and promise `Arc`s | the turn context borrows them | all workloads |
| Every delivery took the fabric's mailbox-table read lock and the proxy-table read lock, both shared by all vats | mailbox table behind a per-thread-sharded read lock; "no proxies" is an atomic load | cross-vat delivery |
| Every turn looked its cell up twice more for its policy and read the clock twice more | policy read once; one clock read at the end of the turn | all workloads |
| Every event-log record (cell spec, `cell.create`, `cell.destroy`, audit batches) woke the log's writer thread | the writer, woken from idle by an append, waits up to 200 µs for the next ones; barriers and flushes wake it at once, so flush latency is unchanged | mixed |
| Every idle wait of a vat registered a new timer for the same audit-flush deadline | one timer per vat, re-armed only when the deadline changes | ring |

Durable turns keep their commit order, group commit and relay handover,
appends stay fire-and-forget until a flush (as before), and the
1-allocation-per-hop gate (`alloc_per_hop.rs`) still passes. Regression
tests: `grants_is_not_a_scan_on_large_tables`, `index_matches_scan` and
`wire_form_unchanged` (`crates/sieveplate-core/src/cap.rs`),
`sharded_counters_sum_across_threads` (`metrics.rs`),
`ids_are_unique_across_threads` (`ids.rs`), `barrier_is_not_delayed_by_append_coalescing`
and `unflushed_appends_are_written_after_the_window`
(`crates/sieveplate-store/src/eventlog/tests.rs`).

## Where Sieveplate's time goes now

- **Cross-vat hand-off** (ring, and the rest of fan-out). The same ring in
  one vat is 4.4× faster than spread over four. Each vat is a task on the
  tokio runtime; after a few hand-offs in a row tokio stops running the
  woken vat on the same thread and wakes an idle worker instead (a futex
  wake and a thread switch, ~30% of a local ring profile). Kameo and Ractor run
  on the same scheduler but do far less per message, so they pay it less
  often per second of work.
- **The fan-out dispatcher is one vat.** Its 1,000 sends and 1,000 reply
  turns per round run in order on one thread at about 0.7 µs per turn
  (rollback point, capability check, outbox, audit record).
- **Creating and destroying a cell is a logged, recoverable operation**
  (mixed): a spec record so the cell survives a restart, plus `cell.create`
  and `cell.destroy`. The other frameworks' spawn and stop keep nothing.
- The one allocation left per hop is the boxed future of `Cell::handle`
  (the cell interface is an `async_trait`).

## Fixed in earlier rounds (found by these benchmarks)

- The turn path allocated 19–47 times per hop; now once (run 50973282377,
  #57; `alloc_per_hop.rs` fails CI above 2.0).
- Cross-host links had no `TCP_NODELAY` and wrote each frame as two small
  writes: ~88 ms per remote call, now ~0.09 ms on localhost
  (`crates/sieveplate-ctl/tests/link_latency.rs`); the link writer
  coalesces frames (~94,000 → ~195,000 one-way msgs/s).
- Every local delivery built a `vat/cell` key string, and `parse_port`
  collected into a `Vec` on every send (`parse_port_forms`).

## What this does not show

- **Many machines.** The two-node rows are two containers on one runner
  (separate cores, Docker bridge network). GitHub-hosted runners cannot
  reach each other, so throughput across many machines was not measured.
- **Durable cells.** All Sieveplate rows use the in-memory class; durable
  turns (fsynced group commit) are in [BENCHMARKS.md](../../BENCHMARKS.md).
- **Tuning.** Every framework runs with its defaults, except where the spec
  needs a setting (bounded mailboxes, supervision).
- **`supervision` throughput** is driver-bound (one sender) and noisy across
  machines; read that table for the semantics columns.

## Full tables (run 50986783191)

Machines (each ran every configuration, interleaved):

- actor-compare-dist-machine-1 (machine 1): 2 threads, Intel(R) Xeon(R) 6973P-C
- actor-compare-dist-machine-2 (machine 2): 2 threads, Intel(R) Xeon(R) 6975P-C
- actor-compare-dist-machine-3 (machine 3): 2 threads, AMD EPYC 9V45 96-Core Processor
- actor-compare-machine-1 (machine 1): 4 threads, INTEL(R) XEON(R) PLATINUM 8573C
- actor-compare-machine-2 (machine 2): 4 threads, AMD EPYC 7763 64-Core Processor
- actor-compare-machine-3 (machine 3): 4 threads, AMD EPYC 7763 64-Core Processor

Versions: sieveplate 0.1.1+72a1c742515c4b2bd7b5ac716a37b74a01a762f4, sieveplate-audit-none 0.1.1+72a1c742515c4b2bd7b5ac716a37b74a01a762f4, sieveplate-1vat 0.1.1+72a1c742515c4b2bd7b5ac716a37b74a01a762f4, sieveplate-base 0.1.1+df308f5fe69e304f4cf8754ef7ff0c97b7e9650e, kameo 0.22.2, ractor 0.16.6, actix 0.13.6, actix-local 0.13.6, orleans 9.1.2

Each cell: median over every machine × pass (each itself the median of 5 timed iterations after 1 warmup); the bracket is the lowest–highest of those medians. `× sieveplate` is that row's throughput divided by the default Sieveplate row (above 1 = faster than Sieveplate), computed on the same machine and pass and then the median taken; the bracket after it is the lowest–highest of those ratios.

### pingpong (asks=20,000, roundtrips=200,000)

| config | msgs/s | range | × sieveplate | ask p50 µs | ask p99 µs |
|---|---|---|---|---|---|
| sieveplate | 1,747,862 | 1,712,127–1,981,417 | 1.00× (1.00–1.00) | 28.6 | 50.3 |
| sieveplate-audit-none | 2,090,002 | 2,027,153–2,263,433 | 1.17× (1.13–1.22) | 27.8 | 46.0 |
| sieveplate-1vat | 1,768,220 | 1,723,608–1,986,915 | 1.00× (0.98–1.03) | 28.5 | 49.9 |
| sieveplate-base | 1,571,664 | 1,377,584–1,709,734 | 0.86× (0.80–0.91) | 26.9 | 47.1 |
| kameo | 1,359,974 | 1,241,555–1,540,007 | 0.79× (0.63–0.89) | 25.1 | 40.5 |
| ractor | 1,964,292 | 1,826,436–2,062,957 | 1.06× (1.00–1.19) | 25.4 | 40.5 |
| actix | 10,983,566 | 6,165,314–11,325,131 | 6.34× (3.11–6.50) | 22.2 | 35.5 |
| actix-local | 10,972,182 | 6,054,480–11,273,422 | 6.35× (3.06–6.48) | 20.0 | 35.5 |
| orleans | 246,154 | 243,933–254,168 | 0.14× (0.12–0.14) | 4.15 | 6.55 |

### ring (actors=1,000, hops=1,000,000)

| config | hops/s | range | × sieveplate | spawn 1k ms |
|---|---|---|---|---|
| sieveplate | 350,426 | 336,086–355,755 | 1.00× (1.00–1.00) | 62.9 |
| sieveplate-audit-none | 416,772 | 394,996–500,884 | 1.19× (1.13–1.44) | 62.4 |
| sieveplate-1vat | 1,500,309 | 1,471,124–1,825,063 | 4.38× (4.17–5.25) | 62.9 |
| sieveplate-base | 298,305 | 296,042–309,234 | 0.86× (0.85–0.89) | 69.8 |
| kameo | 1,186,950 | 888,850–1,378,392 | 3.47× (2.53–3.90) | 1.85 |
| ractor | 1,953,340 | 1,417,575–2,019,031 | 5.54× (4.08–5.97) | 2.11 |
| actix | 95,604 | 73,398–98,090 | 0.27× (0.21–0.29) | 24.7 |
| actix-local | 11,151,628 | 7,577,073–11,397,422 | 31.77× (21.39–33.35) | 18.7 |
| orleans | 463,272 | 366,524–477,396 | 1.33× (1.03–1.38) | 8.66 |

### fanout (rounds=100, work=100, workers=1,000)

| config | msgs/s | range | × sieveplate | round p50 µs | round p99 µs |
|---|---|---|---|---|---|
| sieveplate | 1,517,166 | 1,507,353–1,523,948 | 1.00× (1.00–1.00) | 1,320 | 1,529 |
| sieveplate-audit-none | 1,709,322 | 1,702,590–1,726,428 | 1.13× (1.12–1.15) | 1,160 | 1,293 |
| sieveplate-1vat | 1,401,800 | 1,374,629–1,560,999 | 0.93× (0.91–1.04) | 1,410 | 1,572 |
| sieveplate-base | 216,109 | 213,073–297,834 | 0.14× (0.14–0.20) | 9,206 | 9,847 |
| kameo | 1,891,560 | 1,346,648–1,916,097 | 1.25× (0.89–1.26) | 1,039 | 1,265 |
| ractor | 4,925,456 | 3,199,546–5,043,000 | 3.24× (2.11–3.32) | 394 | 490 |
| actix | 891,366 | 754,543–922,929 | 0.59× (0.50–0.61) | 2,255 | 2,621 |
| actix-local | 4,088,013 | 3,225,793–4,124,742 | 2.69× (2.14–2.72) | 484 | 524 |
| orleans | 1,074,962 | 1,058,162–1,119,836 | 0.71× (0.70–0.73) | 1,739 | 2,388 |

### pressure (capacity=1,024, msgs=1,000,000, producers=16, work=200)

| config | msgs/s | range | × sieveplate | bounded | max backlog | peak RSS MiB |
|---|---|---|---|---|---|---|
| sieveplate | 917,955 | 835,123–924,859 | 1.00× (1.00–1.00) | 1.00 | 1,032 | 0.00 |
| sieveplate-audit-none | 999,908 | 881,394–1,008,034 | 1.09× (1.06–1.09) | 1.00 | 1,025 | 0.00 |
| sieveplate-1vat | 920,110 | 831,775–923,647 | 1.00× (1.00–1.01) | 1.00 | 1,026 | 0.03 |
| sieveplate-base | 864,141 | 744,606–865,841 | 0.94× (0.89–0.95) | 1.00 | 1,026 | 0.01 |
| kameo | 1,155,230 | 858,135–1,177,063 | 1.25× (1.02–1.27) | 1.00 | 1,024 | 0.00 |
| ractor | 1,585,518 | 1,319,735–1,610,228 | 1.72× (1.58–1.75) | 0.00 | 993,346 | 38.4 |
| actix | 1,438,266 | 1,057,624–1,454,142 | 1.56× (1.27–1.59) | 1.00 | 1,036 | 0.00 |
| actix-local | 2,263,503 | 2,016,538–2,266,523 | 2.45× (2.40–2.47) | 1.00 | 1,039 | 0.00 |
| orleans | 480,523 | 465,763–487,973 | 0.52× (0.51–0.58) | 1.00 | 0.00 | 36.2 |

### supervision (msgs=200,000, poison_every=1,000)

| config | msgs/s | range | × sieveplate | failures handled | restarts | msgs lost | resent |
|---|---|---|---|---|---|---|---|
| sieveplate | 1,420,762 | 963,647–1,507,605 | 1.00× (1.00–1.00) | 200 | 0.00 | 0.00 | 0.00 |
| sieveplate-audit-none | 1,631,724 | 944,530–1,879,749 | 1.17× (0.98–1.30) | 200 | 0.00 | 0.00 | 0.00 |
| sieveplate-1vat | 1,446,620 | 945,607–1,680,364 | 1.02× (0.95–1.14) | 200 | 0.00 | 0.00 | 0.00 |
| sieveplate-base | 1,300,796 | 868,576–1,372,020 | 0.91× (0.86–1.03) | 200 | 0.00 | 0.00 | 0.00 |
| kameo | 1,977,110 | 1,141,800–2,261,546 | 1.35× (1.18–1.53) | 200 | 200 | 0.00 | 0.00 |
| ractor | 4,835,777 | 2,898,356–4,958,559 | 3.28× (3.01–3.64) | 146 | 146 | 118,878 | 146 |
| actix | 1,969,522 | 1,687,823–2,226,068 | 1.38× (1.14–2.31) | 200 | 200 | 0.00 | 0.00 |
| actix-local | 2,412,273 | 1,982,029–2,902,826 | 2.00× (1.55–2.31) | 200 | 200 | 0.00 | 0.00 |
| orleans | 1,644,866 | 1,060,610–2,125,649 | 1.21× (1.02–1.41) | 200 | 0.00 | 0.00 | 0.00 |

### mixed (clients=64, sessions_per_client=1,000, work=1,000)

| config | sessions/s | range | × sieveplate | session p50 µs | session p99 µs | peak RSS MiB |
|---|---|---|---|---|---|---|
| sieveplate | 148,506 | 146,326–152,115 | 1.00× (1.00–1.00) | 319 | 1,234 | 0.95 |
| sieveplate-audit-none | 172,621 | 140,466–175,684 | 1.16× (0.96–1.17) | 279 | 991 | 2.04 |
| sieveplate-1vat | 90,572 | 80,768–92,504 | 0.60× (0.55–0.62) | 708 | 923 | 0.96 |
| sieveplate-base | 127,258 | 124,151–130,165 | 0.85× (0.84–0.86) | 376 | 1,452 | 0.78 |
| kameo | 425,284 | 314,640–426,489 | 2.82× (2.15–2.88) | 140 | 372 | 0.00 |
| ractor | 684,686 | 549,325–691,998 | 4.55× (3.75–4.63) | 72.9 | 167 | 0.00 |
| actix | 744,498 | 570,992–883,414 | 5.03× (3.75–5.98) | 62.5 | 121 | 0.36 |
| actix-local | 325,694 | 274,440–327,303 | 2.16× (1.86–2.22) | 193 | 224 | 0.36 |
| orleans | 36,354 | 32,437–42,956 | 0.24× (0.22–0.29) | 1,291 | 3,290 | 165 |

### distributed (asks=20,000, flood=200,000)

| config | asks/s | range | × sieveplate | remote ask p50 µs | remote ask p99 µs | one-way msgs/s |
|---|---|---|---|---|---|---|
| sieveplate | 14,578 | 13,869–16,323 | 1.00× (1.00–1.00) | 71.3 | 93.7 | 386,737 |
| kameo | 6,126 | 5,193–6,825 | 0.44× (0.35–0.47) | 162 | 200 | 24,339 |
| ractor | 15,375 | 11,114–16,479 | 0.99× (0.80–1.13) | 63.5 | 96.7 | 408,305 |
| orleans | 30,240 | 28,072–34,142 | 1.99× (1.87–2.46) | 32.2 | 47.9 | 86,588 |


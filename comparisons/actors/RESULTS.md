# Results: Sieveplate vs Kameo, Ractor, Actix and Orleans

Run [51034078262](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51034078262)
of the `actor-comparison` workflow, Dec 22 2026, Sieveplate at commit
`2a81532` (the ring and mixed work, pull request #63). Same workflow,
workloads, settings, three machines and two passes as before, with the
`sieveplate-base` row: the previous code (`7653fb5`, main after #59, #60
and #61) built and run interleaved on the same machines, so the
before/after below compares code, not runner CPUs. Method, workload
definitions, framework settings and fairness rules: [README.md](README.md).
Raw RESULT lines: [results/run-51034078262.log](results/run-51034078262.log);
aggregated: [results/run-51034078262.json](results/run-51034078262.json).
Earlier runs are kept beside them
([50986783191](results/run-50986783191.json),
[50986780099](results/run-50986780099.json),
[50973282377](results/run-50973282377.json),
[50886872586](results/run-50886872586.json),
[50880549804](results/run-50880549804.json)).

## In short

On the same machines, Sieveplate now passes **1.31× more ring hops** and
completes **1.27× more mixed sessions** than the previous code, and 5–13%
more on the other single-node workloads. Kameo's lead on ring fell from
2.7× to 2.0× and on mixed from 2.2× to 1.75×; Ractor's from 3.7× to 2.8×
(ring) and from 3.7× to 3.0× (mixed). Kameo and Ractor are still faster on
ring and mixed. Sieveplate is now **ahead of Kameo on fan-out** (Kameo
0.85×) and ping-pong (0.68×), **level with Kameo on mailbox pressure**
(0.99×) and **level with Ractor on ping-pong** (0.99×):

| workload | Kameo | Ractor | Actix (spread / one arbiter) | Orleans |
|---|---|---|---|---|
| pingpong | 0.68× (old code 0.76×) | 0.99× (1.10×) | 3.3× / 3.2× | 0.11× |
| ring | 2.0× (2.7×) | 2.8× (3.7×) | 0.17× / 15.9× | 0.71× |
| fanout | 0.85× (0.96×) | 2.1× (2.4×) | 0.53× / 2.1× | 0.64× |
| pressure | 0.99× (1.04×) | 1.58× (1.65×) | 1.33× / 2.35× | 0.50× |
| supervision | 1.21× (1.33×) | 3.1× (3.1×) | 1.71× / 1.73× | 1.02× |
| mixed (spawn, message, stop) | 1.75× (2.2×) | 3.0× (3.7×) | 3.55× / 1.57× | 0.21× |

(Throughput relative to default Sieveplate, same machine and pass, median
of six machine × pass pairs; above 1 means faster than Sieveplate. In
brackets: the same ratio against the previous Sieveplate code on the same
machines, from the `sieveplate-base` row. These machines differ from run
50986783191's, so the bracketed figures, not that run's table, are the
like-for-like "before".)

Ring depends a lot on the CPU. On the Xeon 6975P-C runner the new code is
1.08× the old and Kameo leads by 1.34×; on the Xeon 8370C, 1.31× and 2.0×;
on the EPYC 7763, 1.79× and 2.0×. The gain was largest where the old
code's ring was slowest.

Where Sieveplate does hold up:

- **Message semantics under failure.** In `supervision` Sieveplate rolls
  the failed turn back and keeps every queued message (0 lost). Ractor's
  restart drops the failed actor's mailbox: about 97,000 messages lost
  per 200,000 sent in this run. Kameo, Actix and Orleans also lost none.
- **Bounded memory under overload.** In `pressure` Sieveplate's vat mailbox
  held the backlog at about 1,030 messages with no RSS growth. Ractor's
  unbounded mailbox reached about 994,000 queued messages (+39 MiB).
- **Against Kameo** on ping-pong (Sieveplate 1.47× faster) and fan-out
  (1.18×), **against Orleans** on ping-pong, ring, fan-out, pressure and
  mixed, and against Actix with spread placement on ring and fan-out.
- **Between two nodes** Sieveplate's remote asks/s on an always-encrypted
  link were 1.2× Ractor's plain TCP (Ractor 0.82×) and 3.1× Kameo's;
  Orleans' client-to-silo asks were 1.64×. The two-node machines differ
  from the last run's (two EPYC 7763 and a Xeon 8370C) and there is no
  before/after row for this workload; this work did not change the link,
  only the promise registry its replies resolve in.

Turning the per-message audit record off (`audit: none`) adds 6–17% on the
single-node workloads.

## What changed

Sieveplate against its previous code on the same machines and passes (the
`sieveplate-base` row; ratio = new ÷ old, median of six pairs, range in
brackets):

| workload | old code (`7653fb5`) | new (`2a81532`) | change |
|---|---|---|---|
| pingpong | 1,994,380 msgs/s | 2,287,414 msgs/s | 1.12× (1.11–1.15) |
| ring | 395,449 hops/s | 641,544 hops/s | 1.31× (1.07–1.81) |
| fanout | 1,505,176 msgs/s | 1,718,276 msgs/s | 1.13× (1.08–1.16) |
| pressure | 918,412 msgs/s | 962,894 msgs/s | 1.05× (1.03–1.06) |
| supervision | 1,165,717 msgs/s | 1,288,132 msgs/s | 1.09× (0.86–1.12) |
| mixed | 152,998 sessions/s | 202,224 sessions/s | 1.27× (1.21–1.33) |

Two earlier same-machine runs of only ring and mixed separate the steps:
[51022797072](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51022797072)
(the hand-off change alone: ring +13% on an EPYC 9V74, −2% on two Xeon
6975P-C, mixed unchanged) and
[51027286359](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51027286359)
(plus the turn, promise and logging changes: ring 1.46×, mixed 1.09× on
three AMD runners).

What was slow, and what changed:

| issue | fix | where it showed |
|---|---|---|
| A vat delivered each cross-vat send in the middle of its turn and then kept working (rest of the turn, batch bookkeeping); the woken vat was then often taken by another, parked worker thread, so a ring hop crossed cores | sends of committed non-durable turns to other vats are released at the end of the vat's batch, just before it yields; also before special turns, group commits and rollbacks, and after at most 64 queued sends or 64 same-vat turns | ring on AMD runners |
| Every turn looked its cell up three times, and every batch three more times per cell it touched | one lookup for the rollback point and the handler, one per touched cell for the restart check, idle deadline and evict check | all workloads |
| Every reply took the host-wide in-flight-call write lock, though only calls to other hosts are tracked there | skipped until the first remote call | ping-pong asks, mixed |
| The promise registry was one lock, taken 3–4 times per call, and a resolved outcome was cloned twice | 16 independently locked shards; the outcome is moved into the settled cache | mixed |
| A reply to a local caller went through the boxed async delivery path | settled directly, unless continuations are piped onto the promise (they still go through `deliver`, which fires them) | mixed, ping-pong asks |
| Every client send took the fabric's proxy-table read lock and cloned the mailbox sender (two shared counters) | the non-blocking mailbox send is tried first | mixed, pressure |
| Every `cell.spec`, `cell.create`, `cell.destroy` and `outbox.del` record built a `String` per attribute key and value and returned a record nobody used; the spec record also copied the cell's names before serializing | records are written from borrowed attributes (`EventLog::append_attrs`); the spec serializes from a borrowed copy of the same struct (byte-identical JSON) | mixed |
| Smaller per-message costs | special kinds rejected on the first byte; audit entry written in one pass without `fmt`; `parse_port` splits `host/vat/cell` with a byte scan; `send` builds the envelope in place; the vat table uses foldhash; rights parsing and the process-cell check on destroy no longer allocate | all workloads |

The same log records are written in the same order and flushed at the
same points as before; durable turns, their group commit and the relay are
unchanged; no message is dropped that was not dropped before; and the
1-allocation-per-hop gate still passes (1.00 same vat, 1.06 cross vat with
audit). Regression tests: `local_reply_settles_now_unless_piped`
(`crates/sieveplate-fabric/src/router.rs`),
`stored_spec_ref_serializes_identically`
(`crates/sieveplate-engine/src/recovery.rs`) and
`turn_batch_full_entry_matches_generic_entry`
(`crates/sieveplate-store/src/eventlog/tests.rs`). Profiles behind these
changes came from the new `actor-profile` workflow (perf on a GitHub
runner) and callgrind instruction counts: a cross-vat ring hop went from
about 9,000 to about 7,700 instructions, a mixed session from about
110,000 to about 100,000 (callgrind runs SHA-256 in software, about 1,400
of a hop; runners use the CPU's SHA instructions).

## Where Sieveplate's time goes now

- **Per-message work** (ring). A ring hop costs Sieveplate about 3× the
  instructions of a Kameo hop: a rollback snapshot of the cell, a boxed
  handler future, the capability check, the audit entry, metrics and the
  vat's batch bookkeeping, and a 264-byte envelope that is copied about 20
  times between the handler and the next vat. In one vat, without the
  hand-off, Sieveplate's ring is 2.8× faster than spread over four.
- **The vat that holds the shared stats cell** (mixed). With round-robin
  placement (the rule in [README.md](README.md)) the `stats` cell lands on
  vat 0 next to a quarter of the sessions, so vat 0 handles about 1.7× the
  messages of each other vat and the run waits on it: on a profiled runner
  Sieveplate kept about 2.7 of 4 cores busy in mixed, Kameo and Ractor
  about 3.8. They run every session actor as its own task.
- **Creating and destroying a cell is a logged, recoverable operation**
  (mixed): a spec record so the cell survives a restart, plus `cell.create`
  and `cell.destroy`, each hashed into the log's chain by its writer
  thread. The other frameworks' spawn and stop keep nothing.
- The one allocation left per hop is the boxed future of `Cell::handle`
  (the cell interface is an `async_trait`).

## Fixed in earlier rounds (found by these benchmarks)

- Every send scanned the sender's whole capability table, every turn
  wrote to counters, locks and an id counter shared by all vats, and every
  event-log record woke the log's writer: fan-out 7.1× faster (run
  50986783191, #59 and #61).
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

## Full tables (run 51034078262)

Machines (each ran every configuration, interleaved):

- actor-compare-dist-machine-1 (machine 1): 2 threads, AMD EPYC 7763 64-Core Processor
- actor-compare-dist-machine-2 (machine 2): 2 threads, AMD EPYC 7763 64-Core Processor
- actor-compare-dist-machine-3 (machine 3): 2 threads, Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz
- actor-compare-machine-1 (machine 1): 4 threads, Intel(R) Xeon(R) 6975P-C
- actor-compare-machine-2 (machine 2): 4 threads, Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz
- actor-compare-machine-3 (machine 3): 4 threads, AMD EPYC 7763 64-Core Processor

Versions: sieveplate 0.1.1+2a8153226b8197243ead911f5a17934e0ac7f213, sieveplate-audit-none 0.1.1+2a8153226b8197243ead911f5a17934e0ac7f213, sieveplate-1vat 0.1.1+2a8153226b8197243ead911f5a17934e0ac7f213, sieveplate-base 0.1.1+7653fb549361fee6433c30c43f5362889e61f094, kameo 0.22.2, ractor 0.16.6, actix 0.13.6, actix-local 0.13.6, orleans 9.1.2

Each cell: median over every machine × pass (each itself the median of 5 timed iterations after 1 warmup); the bracket is the lowest–highest of those medians. `× sieveplate` is that row's throughput divided by the default Sieveplate row (above 1 = faster than Sieveplate), computed on the same machine and pass and then the median taken; the bracket after it is the lowest–highest of those ratios.

### pingpong (asks=20,000, roundtrips=200,000)

| config | msgs/s | range | × sieveplate | ask p50 µs | ask p99 µs |
|---|---|---|---|---|---|
| sieveplate | 2,287,414 | 2,003,522–2,599,022 | 1.00× (1.00–1.00) | 28.1 | 47.4 |
| sieveplate-audit-none | 2,635,815 | 2,280,666–2,858,204 | 1.14× (1.09–1.15) | 26.6 | 42.9 |
| sieveplate-1vat | 2,296,049 | 1,984,493–2,634,977 | 1.00× (0.99–1.02) | 27.8 | 46.5 |
| sieveplate-base | 1,994,380 | 1,794,095–2,324,958 | 0.89× (0.87–0.90) | 27.5 | 47.0 |
| kameo | 1,397,736 | 1,370,085–1,756,676 | 0.68× (0.61–0.70) | 24.6 | 40.0 |
| ractor | 2,078,800 | 1,937,886–2,771,805 | 0.99× (0.91–1.07) | 23.7 | 39.9 |
| actix | 8,483,528 | 6,511,031–11,230,780 | 3.27× (2.84–5.61) | 18.4 | 30.9 |
| actix-local | 8,387,186 | 6,462,013–11,334,657 | 3.23× (2.83–5.63) | 17.8 | 28.8 |
| orleans | 253,632 | 235,755–283,520 | 0.11× (0.10–0.13) | 4.15 | 6.95 |

### ring (actors=1,000, hops=1,000,000)

| config | hops/s | range | × sieveplate | spawn 1k ms |
|---|---|---|---|---|
| sieveplate | 641,544 | 515,773–974,188 | 1.00× (1.00–1.00) | 59.6 |
| sieveplate-audit-none | 751,690 | 648,329–1,080,160 | 1.17× (1.11–1.28) | 59.7 |
| sieveplate-1vat | 2,080,710 | 1,761,301–2,463,616 | 2.76× (2.50–4.02) | 61.3 |
| sieveplate-base | 395,449 | 352,675–905,886 | 0.76× (0.55–0.94) | 61.1 |
| kameo | 1,277,858 | 1,048,185–1,316,194 | 1.99× (1.34–2.06) | 1.59 |
| ractor | 1,993,369 | 1,449,638–2,038,500 | 2.82× (2.08–3.12) | 1.85 |
| actix | 95,442 | 85,714–217,673 | 0.17× (0.15–0.22) | 23.8 |
| actix-local | 10,600,961 | 8,227,455–11,227,423 | 15.92× (10.86–17.50) | 19.4 |
| orleans | 412,645 | 366,692–487,571 | 0.71× (0.42–0.76) | 7.65 |

### fanout (rounds=100, work=100, workers=1,000)

| config | msgs/s | range | × sieveplate | round p50 µs | round p99 µs |
|---|---|---|---|---|---|
| sieveplate | 1,718,276 | 1,697,560–2,068,660 | 1.00× (1.00–1.00) | 1,158 | 1,330 |
| sieveplate-audit-none | 1,914,158 | 1,858,001–2,254,486 | 1.09× (1.08–1.14) | 1,059 | 1,125 |
| sieveplate-1vat | 1,677,162 | 1,569,359–2,043,799 | 0.97× (0.92–0.99) | 1,178 | 1,356 |
| sieveplate-base | 1,505,176 | 1,471,458–1,911,474 | 0.88× (0.86–0.92) | 1,330 | 1,550 |
| kameo | 1,592,914 | 1,441,197–1,898,197 | 0.85× (0.77–1.12) | 1,249 | 1,326 |
| ractor | 3,832,258 | 3,509,352–5,060,351 | 2.08× (1.85–2.97) | 521 | 592 |
| actix | 1,030,473 | 856,222–1,405,619 | 0.53× (0.50–0.83) | 1,948 | 2,334 |
| actix-local | 4,124,198 | 3,299,543–4,353,264 | 2.10× (1.94–2.43) | 481 | 501 |
| orleans | 1,122,703 | 1,070,221–1,348,030 | 0.64× (0.63–0.67) | 1,676 | 2,220 |

### pressure (capacity=1,024, msgs=1,000,000, producers=16, work=200)

| config | msgs/s | range | × sieveplate | bounded | max backlog | peak RSS MiB |
|---|---|---|---|---|---|---|
| sieveplate | 962,894 | 901,836–1,065,419 | 1.00× (1.00–1.00) | 1.00 | 1,027 | 0.00 |
| sieveplate-audit-none | 1,031,239 | 940,860–1,123,890 | 1.06× (1.03–1.07) | 1.00 | 1,033 | 0.00 |
| sieveplate-1vat | 962,678 | 907,453–1,067,993 | 1.00× (0.99–1.01) | 1.00 | 1,026 | 0.00 |
| sieveplate-base | 918,412 | 863,506–1,014,953 | 0.95× (0.94–0.97) | 1.00 | 1,034 | 0.00 |
| kameo | 927,358 | 900,189–1,167,488 | 0.99× (0.86–1.21) | 1.00 | 1,024 | 0.00 |
| ractor | 1,526,594 | 1,428,208–1,572,287 | 1.58× (1.43–1.63) | 0.00 | 994,251 | 38.8 |
| actix | 1,206,260 | 1,169,205–1,445,108 | 1.33× (1.10–1.50) | 1.00 | 1,036 | 0.00 |
| actix-local | 2,262,634 | 2,026,404–2,582,622 | 2.35× (2.22–2.42) | 1.00 | 1,039 | 0.00 |
| orleans | 484,709 | 431,180–598,316 | 0.50× (0.47–0.56) | 1.00 | 0.00 | 24.3 |

### supervision (msgs=200,000, poison_every=1,000)

| config | msgs/s | range | × sieveplate | failures handled | restarts | msgs lost | resent |
|---|---|---|---|---|---|---|---|
| sieveplate | 1,288,132 | 1,181,154–1,441,353 | 1.00× (1.00–1.00) | 200 | 0.00 | 0.00 | 0.00 |
| sieveplate-audit-none | 1,478,171 | 1,186,636–1,787,295 | 1.15× (0.97–1.49) | 200 | 0.00 | 0.00 | 0.00 |
| sieveplate-1vat | 1,326,209 | 1,182,662–1,484,347 | 1.01× (0.99–1.08) | 200 | 0.00 | 0.00 | 0.00 |
| sieveplate-base | 1,165,717 | 1,076,912–1,594,956 | 0.92× (0.90–1.16) | 200 | 0.00 | 0.00 | 0.00 |
| kameo | 1,439,990 | 1,362,837–2,301,127 | 1.21× (0.99–1.67) | 200 | 200 | 0.00 | 0.00 |
| ractor | 3,732,392 | 2,697,448–4,932,714 | 3.13× (2.13–3.55) | 160 | 160 | 96,632 | 159 |
| actix | 2,185,658 | 1,977,044–2,635,275 | 1.71× (1.44–2.23) | 200 | 200 | 0.00 | 0.00 |
| actix-local | 2,230,366 | 1,428,865–2,665,683 | 1.73× (0.99–2.25) | 200 | 200 | 0.00 | 0.00 |
| orleans | 1,281,058 | 1,118,703–1,784,677 | 1.02× (0.93–1.30) | 200 | 0.00 | 0.00 | 0.00 |

### mixed (clients=64, sessions_per_client=1,000, work=1,000)

| config | sessions/s | range | × sieveplate | session p50 µs | session p99 µs | peak RSS MiB |
|---|---|---|---|---|---|---|
| sieveplate | 202,224 | 185,479–229,103 | 1.00× (1.00–1.00) | 223 | 1,226 | 1.15 |
| sieveplate-audit-none | 222,739 | 196,088–245,303 | 1.07× (1.06–1.10) | 206 | 1,049 | 2.10 |
| sieveplate-1vat | 113,944 | 104,295–124,336 | 0.56× (0.54–0.57) | 561 | 760 | 0.84 |
| sieveplate-base | 152,998 | 146,382–190,066 | 0.79× (0.75–0.83) | 311 | 1,122 | 1.24 |
| kameo | 383,641 | 323,752–428,035 | 1.75× (1.66–2.11) | 157 | 408 | 0.02 |
| ractor | 690,494 | 543,285–700,625 | 3.02× (2.90–3.46) | 77.0 | 157 | 0.00 |
| actix | 779,342 | 655,823–878,519 | 3.55× (3.41–4.35) | 67.8 | 123 | 0.36 |
| actix-local | 328,194 | 283,908–358,469 | 1.57× (1.51–1.63) | 192 | 218 | 0.36 |
| orleans | 40,062 | 37,202–55,384 | 0.21× (0.18–0.24) | 1,060 | 2,598 | 173 |

### distributed (asks=20,000, flood=200,000)

| config | asks/s | range | × sieveplate | remote ask p50 µs | remote ask p99 µs | one-way msgs/s |
|---|---|---|---|---|---|---|
| sieveplate | 9,046 | 8,965–13,879 | 1.00× (1.00–1.00) | 105 | 157 | 276,907 |
| kameo | 2,896 | 2,792–4,641 | 0.32× (0.31–0.34) | 342 | 414 | 10,818 |
| ractor | 7,350 | 7,197–11,527 | 0.82× (0.80–0.85) | 132 | 165 | 217,309 |
| orleans | 14,744 | 14,411–23,837 | 1.64× (1.59–1.72) | 63.9 | 99.2 | 34,779 |


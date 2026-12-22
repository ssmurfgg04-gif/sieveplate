# Results: Sieveplate vs Kameo, Ractor, Actix and Orleans

Run [50886872586](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/50886872586)
of the `actor-comparison` workflow, Dec 21 2026, Sieveplate at commit
`fae1b47` (this branch rebased onto `main` after the review-fix pull
requests #42, #44, #45 and #53). Method, workload definitions, framework
settings and fairness rules: [README.md](README.md). Raw RESULT lines:
[results/run-50886872586.log](results/run-50886872586.log); aggregated:
[results/run-50886872586.json](results/run-50886872586.json). The earlier
run on the pre-rebase commit (`5e0378e`, run
[50880549804](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/50880549804))
is kept beside it; how the two differ is under "Run to run" below.

## In short

Sieveplate has **not** shown superiority on the standard single-node actor
workloads. On the same machine, Kameo and Ractor move messages faster in
every throughput row, and Actix is faster again when its actors share one
arbiter:

| workload | Kameo | Ractor | Actix (spread / one arbiter) | Orleans |
|---|---|---|---|---|
| pingpong | 2.1× | 3.2× | 15.9× / 15.5× | 0.37× |
| ring | 5.2× | 8.5× | 0.42× / 48× | 2.1× |
| fanout | 6.2× | 16.3× | 2.7× / 14.5× | 3.9× |
| pressure | 1.9× | 2.6× | 2.3× / 3.9× | 0.86× |
| supervision | 2.35× | 5.3× | 3.4× / 3.3× | 2.2× |
| mixed (spawn, message, stop) | 4.7× | 7.8× | 9.4× / 3.8× | 0.48× |

(Throughput relative to default Sieveplate, same machine and pass, median
of six machine × pass pairs; above 1 means faster than Sieveplate.)

Where Sieveplate does hold up:

- **Message semantics under failure.** In `supervision` Sieveplate rolls
  the failed turn back and keeps every queued message (0 lost of 199,800).
  Ractor's restart drops the failed actor's mailbox: about 117,000 messages
  lost per 200,000 sent (94,000 in the earlier run). Kameo, Actix and
  Orleans also lost none.
- **Bounded memory under overload.** In `pressure` Sieveplate's vat mailbox
  held the backlog at 1,024 messages with no RSS growth. Ractor's unbounded
  mailbox reached about 994,000 queued messages (+39 MiB). A one-way Orleans
  flood in a first run queued ~900,000 messages, grew RSS by ~600 MiB and
  fell to ~5,000 msgs/s (the published row awaits each call instead).
- **Against Orleans** on pingpong (2.7× faster), mixed (2.1× faster) and
  pressure (1.16×), and against Actix with spread placement on ring (2.4×).

Between two nodes Sieveplate is close to Ractor but not ahead of it. After
the link fix below, its remote ask p50 was 71 µs (15,000 asks/s) with
323,000 one-way msgs/s on an always-encrypted link. Ractor (plain TCP) was
at 59.5 µs, 1.14× the asks/s and 406,000 one-way msgs/s; Kameo at 144 µs
and 0.46×; Orleans' client to silo asks at 33 µs and 2.0×. In the earlier
run, on a different mix of runner CPUs, Sieveplate's p50 was the lower of
the two (70 µs against Ractor's 86 µs).

Turning the per-message audit record off (`audit: none`) nearly doubles
pingpong throughput (1.90×, close to Kameo) and adds 7–24% on ring,
fanout, pressure and mixed. In `supervision` it was slower again (0.67×);
that row is driver-bound and noisy (see below).

## Run to run

Both runs used three fresh 4-thread GitHub runners and two passes (five timed iterations each); the
runner CPUs differed (see the machine lists). Ratios moved by up to about a
third between them (Actix pingpong 9.5× → 15.9×, Ractor fanout 11.5× →
16.3×, Kameo supervision 1.7× → 2.35×) but no row changed sides, except the
two-node comparison with Ractor described above. Sieveplate's own rows were
between 1% slower and 9% faster than in the earlier run, on different
hardware, so the review fixes merged in between did not slow it down.

## Where Sieveplate's time goes

Every Sieveplate message is a transactional turn: a rollback point, the
handler, capability-checked sends that collect in an outbox, the outbox
flush through the fabric, and an audit record. A callgrind profile of the
cross-vat `ring` (audit off) attributes about half of all instructions to
`malloc`/`free`: roughly 15 allocations per hop (port strings parsed and
cloned per send, the per-turn outbox and touched-cell sets, envelope
copies). Cross-vat delivery is the other cost: the same ring in one vat runs
2.7× faster than spread over four. Both live in the vat turn loop
(`crates/sieveplate-core/src/vat/`, split into modules in #44); reusing
per-turn buffers and interning port names there is the next step, and the
place the remaining gap is.

## Fixed in this round (found by these benchmarks)

| issue | before | after |
|---|---|---|
| Cross-host links had no `TCP_NODELAY` and wrote each frame as two small writes: Nagle + delayed ACK stalled every request/reply | ~88 ms per remote call | ~0.09 ms on localhost; 71 µs p50 between containers |
| Link writer: one write + flush per frame | ~94,000 one-way msgs/s (localhost, same measurement) | ~195,000 (coalesced writes, buffered reads) |
| Every local delivery built a `vat/cell` key string even with no process cells | one allocation per delivery | none |
| `parse_port` collected into a `Vec` on every send | one allocation per send | none (about +5% on ring and fanout) |

Regression tests: `crates/sieveplate-ctl/tests/link_latency.rs` (fails at
87 ms per call without the fix) and `parse_port_forms` in
`crates/sieveplate-core/src/port.rs`.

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

## Full tables

Machines (each ran every configuration, interleaved):

- run1: 4 threads, AMD EPYC 9V74 80-Core Processor
- run2: 4 threads, INTEL(R) XEON(R) PLATINUM 8573C
- run3: 4 threads, AMD EPYC 7763 64-Core Processor
- dist1 (two-node job): 2 threads, Intel(R) Xeon(R) 6975P-C
- dist2 (two-node job): 2 threads, Intel(R) Xeon(R) 6975P-C
- dist3 (two-node job): 2 threads, Intel(R) Xeon(R) 6975P-C

Versions: sieveplate 0.1.1+fae1b47cc3031130e7c49aca26971152768013b5, sieveplate-audit-none 0.1.1+fae1b47cc3031130e7c49aca26971152768013b5, sieveplate-1vat 0.1.1+fae1b47cc3031130e7c49aca26971152768013b5, kameo 0.22.2, ractor 0.16.6, actix 0.13.6, actix-local 0.13.6, orleans 9.1.2

Each cell: median over every machine × pass (each itself the median of 5 timed iterations after 1 warmup); the bracket is the lowest–highest of those medians. `× sieveplate` is that row's throughput divided by the default Sieveplate row (above 1 = faster than Sieveplate), computed on the same machine and pass and then the median taken; the bracket after it is the lowest–highest of those ratios.

### pingpong (asks=20,000, roundtrips=200,000)

| config | msgs/s | range | × sieveplate | ask p50 µs | ask p99 µs |
|---|---|---|---|---|---|
| sieveplate | 710,702 | 667,294–887,913 | 1.00× (1.00–1.00) | 23.7 | 45.6 |
| sieveplate-audit-none | 1,435,805 | 1,264,934–1,643,283 | 1.90× (1.85–2.03) | 27.2 | 43.8 |
| sieveplate-1vat | 701,372 | 664,365–866,213 | 0.99× (0.98–1.00) | 25.4 | 48.3 |
| kameo | 1,502,686 | 1,434,454–1,915,168 | 2.12× (2.05–2.30) | 24.6 | 39.4 |
| ractor | 2,253,300 | 1,906,073–2,993,449 | 3.17× (2.86–3.41) | 24.4 | 38.7 |
| actix | 10,928,270 | 6,678,436–14,140,697 | 15.86× (9.32–16.37) | 17.6 | 29.6 |
| actix-local | 10,502,392 | 6,520,563–14,277,144 | 15.48× (9.14–16.28) | 17.5 | 28.8 |
| orleans | 257,940 | 248,631–357,345 | 0.37× (0.36–0.41) | 3.80 | 6.00 |

### ring (actors=1,000, hops=1,000,000)

| config | hops/s | range | × sieveplate | spawn 1k ms |
|---|---|---|---|---|
| sieveplate | 234,002 | 183,963–284,258 | 1.00× (1.00–1.00) | 69.0 |
| sieveplate-audit-none | 239,033 | 227,086–304,955 | 1.07× (0.97–1.29) | 68.5 |
| sieveplate-1vat | 641,014 | 593,933–777,062 | 2.73× (2.53–3.47) | 66.6 |
| kameo | 1,269,195 | 986,899–1,398,031 | 5.22× (4.86–5.66) | 1.71 |
| ractor | 1,977,937 | 1,628,691–2,314,282 | 8.45× (8.05–9.06) | 1.92 |
| actix | 99,028 | 74,048–120,326 | 0.42× (0.40–0.43) | 24.2 |
| actix-local | 11,193,283 | 8,165,134–15,172,563 | 47.84× (43.43–53.38) | 20.9 |
| orleans | 475,052 | 393,061–612,858 | 2.12× (2.03–2.16) | 7.19 |

### fanout (rounds=100, work=100, workers=1,000)

| config | msgs/s | range | × sieveplate | round p50 µs | round p99 µs |
|---|---|---|---|---|---|
| sieveplate | 313,032 | 264,753–358,773 | 1.00× (1.00–1.00) | 6,380 | 7,685 |
| sieveplate-audit-none | 331,808 | 290,781–398,618 | 1.10× (1.04–1.11) | 5,975 | 7,192 |
| sieveplate-1vat | 338,392 | 244,351–363,229 | 0.94× (0.92–1.16) | 5,882 | 6,359 |
| kameo | 1,905,830 | 1,386,727–2,238,174 | 6.20× (4.36–7.21) | 1,023 | 1,217 |
| ractor | 4,929,942 | 3,494,672–5,850,814 | 16.32× (11.00–18.83) | 396 | 456 |
| actix | 896,599 | 845,775–928,082 | 2.70× (2.57–3.45) | 2,251 | 2,711 |
| actix-local | 4,056,000 | 3,521,347–5,213,994 | 14.53× (11.15–15.40) | 489 | 522 |
| orleans | 1,123,999 | 1,108,868–1,422,476 | 3.89× (3.55–4.23) | 1,648 | 2,287 |

### pressure (capacity=1,024, msgs=1,000,000, producers=16, work=200)

| config | msgs/s | range | × sieveplate | bounded | max backlog | peak RSS MiB |
|---|---|---|---|---|---|---|
| sieveplate | 582,522 | 535,281–703,388 | 1.00× (1.00–1.00) | 1.00 | 1,024 | 0.00 |
| sieveplate-audit-none | 738,060 | 631,649–873,137 | 1.24× (1.14–1.27) | 1.00 | 1,024 | 0.00 |
| sieveplate-1vat | 574,514 | 548,689–718,632 | 1.02× (0.98–1.03) | 1.00 | 1,025 | 0.00 |
| kameo | 1,154,764 | 909,909–1,351,818 | 1.92× (1.66–1.99) | 1.00 | 1,024 | 0.00 |
| ractor | 1,584,401 | 1,357,754–1,814,387 | 2.58× (2.46–2.76) | 0.00 | 993,980 | 38.9 |
| actix | 1,419,462 | 1,084,203–1,649,290 | 2.33× (1.97–2.47) | 1.00 | 1,036 | 0.00 |
| actix-local | 2,257,630 | 2,202,401–2,643,503 | 3.88× (3.75–4.11) | 1.00 | 1,039 | 0.00 |
| orleans | 502,007 | 473,263–603,778 | 0.86× (0.82–0.95) | 1.00 | 0.00 | 51.8 |

### supervision (msgs=200,000, poison_every=1,000)

| config | msgs/s | range | × sieveplate | failures handled | restarts | msgs lost | resent |
|---|---|---|---|---|---|---|---|
| sieveplate | 776,742 | 718,888–1,036,158 | 1.00× (1.00–1.00) | 200 | 0.00 | 0.00 | 0.00 |
| sieveplate-audit-none | 668,892 | 445,568–723,653 | 0.67× (0.56–0.89) | 200 | 0.00 | 0.00 | 0.00 |
| sieveplate-1vat | 836,518 | 749,510–1,051,816 | 1.03× (0.85–1.10) | 200 | 0.00 | 0.00 | 0.00 |
| kameo | 2,015,144 | 1,238,570–2,524,487 | 2.35× (1.68–2.69) | 200 | 200 | 0.00 | 0.00 |
| ractor | 4,898,144 | 3,251,075–5,808,845 | 5.29× (4.52–6.55) | 152 | 152 | 116,874 | 150 |
| actix | 2,802,794 | 2,156,945–3,050,253 | 3.43× (2.08–4.23) | 200 | 200 | 0.00 | 0.00 |
| actix-local | 2,520,750 | 1,866,073–4,852,614 | 3.28× (2.45–4.68) | 200 | 200 | 0.00 | 0.00 |
| orleans | 1,746,957 | 1,277,244–2,301,565 | 2.16× (1.62–2.40) | 200 | 0.00 | 0.00 | 0.00 |

### mixed (clients=64, sessions_per_client=1,000, work=1,000)

| config | sessions/s | range | × sieveplate | session p50 µs | session p99 µs | peak RSS MiB |
|---|---|---|---|---|---|---|
| sieveplate | 85,860 | 76,705–112,751 | 1.00× (1.00–1.00) | 465 | 3,041 | 0.66 |
| sieveplate-audit-none | 110,711 | 87,148–131,763 | 1.21× (1.11–1.32) | 397 | 1,804 | 1.26 |
| sieveplate-1vat | 56,017 | 50,421–72,948 | 0.65× (0.63–0.70) | 1,034 | 1,732 | 0.68 |
| kameo | 419,032 | 329,799–514,155 | 4.70× (4.19–4.96) | 142 | 370 | 0.00 |
| ractor | 686,412 | 588,264–857,463 | 7.82× (7.60–8.22) | 68.8 | 155 | 0.00 |
| actix | 867,402 | 679,375–1,014,238 | 9.38× (8.68–10.15) | 61.7 | 97.1 | 0.36 |
| actix-local | 326,222 | 299,694–381,854 | 3.80× (3.38–3.92) | 193 | 220 | 0.36 |
| orleans | 50,044 | 33,885–55,848 | 0.48× (0.39–0.68) | 869 | 2,735 | 183 |

### distributed (asks=20,000, flood=200,000)

| config | asks/s | range | × sieveplate | remote ask p50 µs | remote ask p99 µs | one-way msgs/s |
|---|---|---|---|---|---|---|
| sieveplate | 15,044 | 14,325–15,322 | 1.00× (1.00–1.00) | 71.2 | 106 | 323,113 |
| kameo | 6,849 | 6,702–7,015 | 0.46× (0.44–0.48) | 144 | 197 | 28,850 |
| ractor | 16,890 | 16,266–17,097 | 1.14× (1.06–1.18) | 59.5 | 87.3 | 405,804 |
| orleans | 29,710 | 28,873–30,318 | 2.01× (1.92–2.02) | 33.0 | 52.1 | 97,339 |


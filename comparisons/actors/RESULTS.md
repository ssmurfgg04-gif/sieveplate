# Results: Sieveplate vs Kameo, Ractor, Actix and Orleans

Run [50880549804](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/50880549804)
of the `actor-comparison` workflow, Dec 21 2026, Sieveplate at commit
`5e0378e` (branch `bench/actor-comparison`). Method, workload definitions,
framework settings and fairness rules: [README.md](README.md). Raw RESULT
lines: [results/run-50880549804.log](results/run-50880549804.log);
aggregated: [results/run-50880549804.json](results/run-50880549804.json).

## In short

Sieveplate has **not** shown superiority on the standard single-node actor
workloads. On the same machine, Kameo and Ractor move messages faster in
every throughput row, and Actix is faster again when its actors share one
arbiter:

| workload | Kameo | Ractor | Actix (spread / one arbiter) | Orleans |
|---|---|---|---|---|
| pingpong | 1.9× | 3.0× | 9.5× / 9.5× | 0.36× |
| ring | 4.9× | 7.7× | 0.45× / 43× | 2.1× |
| fanout | 4.6× | 11.5× | 2.8× / 11.4× | 3.7× |
| pressure | 1.6× | 2.5× | 2.0× / 4.0× | 0.91× |
| supervision | 1.7× | 5.0× | 2.7× / 2.9× | 1.75× |
| mixed (spawn, message, stop) | 4.3× | 7.5× | 8.6× / 3.8× | 0.63× |

(Throughput relative to default Sieveplate, same machine and pass, median
of six machine × pass pairs; above 1 means faster than Sieveplate.)

Where Sieveplate does hold up:

- **Message semantics under failure.** In `supervision` Sieveplate rolls
  the failed turn back and keeps every queued message (0 lost of 199,800).
  Ractor's restart drops the failed actor's mailbox: about 94,000 messages
  lost per 200,000 sent. Kameo, Actix and Orleans also lost none.
- **Bounded memory under overload.** In `pressure` Sieveplate's vat mailbox
  held the backlog at 1,024 messages with no RSS growth. Ractor's unbounded
  mailbox reached about 995,000 queued messages (+39 MiB). A one-way Orleans
  flood in the first run queued ~900,000 messages, grew RSS by ~600 MiB and
  fell to ~5,000 msgs/s (the published row awaits each call instead).
- **Against Orleans** on pingpong (2.8× faster), mixed (1.6× faster) and
  pressure (1.1×), and against Actix with spread placement on ring (2.2×).
- **Two nodes** (after the link fix below): remote ask p50 70 µs against
  Ractor's 86 µs and Kameo's 216 µs, and the highest one-way rate of the
  four (322,000 msgs/s), on an always-encrypted link. Orleans' client to
  silo asks were faster (40 µs p50, 1.7× the asks/s).

Turning the per-message audit record off (`audit: none`) doubles pingpong
throughput (1.93×, level with Kameo) and adds 11–27% on ring, fanout,
pressure and mixed. In `supervision` it was slower in this run (0.67×) and
faster in a local run; that row is driver-bound and noisy (see below).

## Where Sieveplate's time goes

Every Sieveplate message is a transactional turn: a rollback point, the
handler, capability-checked sends that collect in an outbox, the outbox
flush through the fabric, and an audit record. A callgrind profile of the
cross-vat `ring` (audit off) attributes about half of all instructions to
`malloc`/`free`: roughly 15 allocations per hop (port strings parsed and
cloned per send, the per-turn outbox and touched-cell sets, envelope
copies). Cross-vat delivery is the other cost: the same ring in one vat runs
2.8× faster than spread over four. Both live in the vat turn loop
(`crates/sieveplate-core/src/vat.rs`), which an open pull request is
splitting into modules; reusing per-turn buffers and interning port names
there is the next step, and the place the remaining gap is.

## Fixed in this round (found by these benchmarks)

| issue | before | after |
|---|---|---|
| Cross-host links had no `TCP_NODELAY` and wrote each frame as two small writes: Nagle + delayed ACK stalled every request/reply | ~88 ms per remote call | ~0.09 ms on localhost; 70 µs p50 between containers |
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

- dist1 (machine 1): 2 threads, AMD EPYC 9V74 80-Core Processor
- dist2 (machine 2): 2 threads, AMD EPYC 7763 64-Core Processor
- dist3 (machine 3): 2 threads, Intel(R) Xeon(R) 6975P-C
- run1 (machine 1): 4 threads, Intel(R) Xeon(R) 6975P-C
- run2 (machine 2): 4 threads, AMD EPYC 7763 64-Core Processor
- run3 (machine 3): 4 threads, INTEL(R) XEON(R) PLATINUM 8573C

Versions: sieveplate 0.1.1+5e0378e1221765ff12f2279c5e33e1a2f8afbf7a, sieveplate-audit-none 0.1.1+5e0378e1221765ff12f2279c5e33e1a2f8afbf7a, sieveplate-1vat 0.1.1+5e0378e1221765ff12f2279c5e33e1a2f8afbf7a, kameo 0.22.2, ractor 0.16.6, actix 0.13.6, actix-local 0.13.6, orleans 9.1.2

Each cell: median over every machine × pass (each itself the median of 5 timed iterations after 1 warmup); the bracket is the lowest–highest of those medians. `× sieveplate` is that row's throughput divided by the default Sieveplate row (above 1 = faster than Sieveplate), computed on the same machine and pass and then the median taken; the bracket after it is the lowest–highest of those ratios.

### pingpong (asks=20,000, roundtrips=200,000)

| config | msgs/s | range | × sieveplate | ask p50 µs | ask p99 µs |
|---|---|---|---|---|---|
| sieveplate | 672,609 | 644,439–891,181 | 1.00× (1.00–1.00) | 24.4 | 49.5 |
| sieveplate-audit-none | 1,391,525 | 1,224,819–1,730,166 | 1.93× (1.82–2.18) | 27.5 | 45.8 |
| sieveplate-1vat | 676,400 | 656,172–892,019 | 1.00× (0.98–1.03) | 24.4 | 50.2 |
| kameo | 1,459,904 | 1,224,456–1,700,337 | 1.91× (1.82–2.26) | 24.9 | 39.5 |
| ractor | 2,121,058 | 1,892,875–2,717,184 | 2.99× (2.90–3.38) | 25.1 | 40.8 |
| actix | 8,442,900 | 6,059,364–11,303,461 | 9.49× (9.40–16.82) | 18.1 | 32.1 |
| actix-local | 8,229,368 | 6,174,918–11,106,616 | 9.53× (9.17–16.52) | 18.0 | 29.7 |
| orleans | 249,510 | 240,938–284,826 | 0.36× (0.31–0.38) | 4.05 | 7.55 |

### ring (actors=1,000, hops=1,000,000)

| config | hops/s | range | × sieveplate | spawn 1k ms |
|---|---|---|---|---|
| sieveplate | 215,158 | 178,886–335,846 | 1.00× (1.00–1.00) | 71.0 |
| sieveplate-audit-none | 229,544 | 219,500–620,705 | 1.27× (1.02–1.86) | 69.9 |
| sieveplate-1vat | 605,186 | 591,208–793,395 | 2.80× (2.34–3.37) | 68.0 |
| kameo | 1,207,914 | 863,161–1,297,816 | 4.90× (3.80–5.62) | 1.79 |
| ractor | 1,952,854 | 1,367,778–2,073,062 | 7.67× (5.79–9.70) | 2.04 |
| actix | 95,924 | 73,115–204,301 | 0.45× (0.41–0.61) | 24.6 |
| actix-local | 10,641,690 | 7,681,232–11,237,858 | 43.06× (31.68–52.58) | 18.6 |
| orleans | 410,652 | 377,556–472,836 | 2.10× (1.21–2.21) | 7.30 |

### fanout (rounds=100, work=100, workers=1,000)

| config | msgs/s | range | × sieveplate | round p50 µs | round p99 µs |
|---|---|---|---|---|---|
| sieveplate | 290,095 | 261,108–382,704 | 1.00× (1.00–1.00) | 6,899 | 7,913 |
| sieveplate-audit-none | 318,994 | 286,256–433,578 | 1.11× (1.09–1.14) | 6,185 | 7,123 |
| sieveplate-1vat | 332,662 | 243,857–489,128 | 1.15× (0.93–1.29) | 5,999 | 6,347 |
| kameo | 1,554,388 | 1,323,786–1,889,801 | 4.58× (4.02–7.24) | 1,281 | 1,395 |
| ractor | 3,749,953 | 3,322,104–5,006,562 | 11.46× (9.81–19.17) | 530 | 607 |
| actix | 978,884 | 802,064–1,077,093 | 2.84× (2.73–3.78) | 2,057 | 2,496 |
| actix-local | 4,111,952 | 3,265,913–4,318,154 | 11.40× (11.21–15.85) | 482 | 507 |
| orleans | 1,100,138 | 1,063,909–1,355,967 | 3.70× (3.40–4.27) | 1,643 | 2,288 |

### pressure (capacity=1,024, msgs=1,000,000, producers=16, work=200)

| config | msgs/s | range | × sieveplate | bounded | max backlog | peak RSS MiB |
|---|---|---|---|---|---|---|
| sieveplate | 569,568 | 525,481–629,706 | 1.00× (1.00–1.00) | 1.00 | 1,024 | 0.01 |
| sieveplate-audit-none | 714,550 | 608,727–729,645 | 1.16× (1.13–1.29) | 1.00 | 1,024 | 0.00 |
| sieveplate-1vat | 571,014 | 517,506–644,692 | 1.01× (0.98–1.03) | 1.00 | 1,024 | 0.00 |
| kameo | 899,942 | 855,175–1,168,476 | 1.64× (1.42–2.05) | 1.00 | 1,024 | 0.00 |
| ractor | 1,517,870 | 1,320,517–1,609,329 | 2.52× (2.38–2.81) | 0.00 | 995,276 | 39.1 |
| actix | 1,090,385 | 1,065,431–1,420,774 | 2.03× (1.72–2.51) | 1.00 | 1,036 | 0.00 |
| actix-local | 2,250,901 | 2,031,624–2,582,152 | 3.95× (3.87–4.13) | 1.00 | 1,039 | 0.00 |
| orleans | 484,785 | 472,319–574,713 | 0.91× (0.83–0.93) | 1.00 | 0.00 | 33.6 |

### supervision (msgs=200,000, poison_every=1,000)

| config | msgs/s | range | × sieveplate | failures handled | restarts | msgs lost | resent |
|---|---|---|---|---|---|---|---|
| sieveplate | 787,880 | 698,080–859,051 | 1.00× (1.00–1.00) | 200 | 0.00 | 0.00 | 0.00 |
| sieveplate-audit-none | 530,708 | 420,157–653,470 | 0.67× (0.57–0.83) | 200 | 0.00 | 0.00 | 0.00 |
| sieveplate-1vat | 791,414 | 710,474–896,674 | 1.00× (0.98–1.14) | 200 | 0.00 | 0.00 | 0.00 |
| kameo | 1,303,353 | 1,151,230–2,207,124 | 1.67× (1.49–2.80) | 200 | 200 | 0.00 | 0.00 |
| ractor | 3,560,058 | 2,259,447–4,961,958 | 4.98× (2.63–6.18) | 200 | 200 | 93,956 | 199 |
| actix | 2,159,840 | 1,856,972–2,278,563 | 2.68× (2.27–3.13) | 200 | 200 | 0.00 | 0.00 |
| actix-local | 2,200,363 | 1,933,171–2,489,025 | 2.93× (2.36–3.31) | 200 | 200 | 0.00 | 0.00 |
| orleans | 1,298,474 | 1,164,342–1,749,709 | 1.75× (1.36–2.22) | 200 | 0.00 | 0.00 | 0.00 |

### mixed (clients=64, sessions_per_client=1,000, work=1,000)

| config | sessions/s | range | × sieveplate | session p50 µs | session p99 µs | peak RSS MiB |
|---|---|---|---|---|---|---|
| sieveplate | 84,815 | 72,789–92,979 | 1.00× (1.00–1.00) | 472 | 3,706 | 0.72 |
| sieveplate-audit-none | 108,074 | 85,089–113,290 | 1.22× (1.15–1.29) | 410 | 1,991 | 0.95 |
| sieveplate-1vat | 55,920 | 47,254–64,906 | 0.66× (0.65–0.70) | 1,033 | 1,732 | 0.75 |
| kameo | 377,556 | 311,791–422,929 | 4.28× (4.07–4.98) | 158 | 419 | 0.00 |
| ractor | 683,264 | 550,936–693,586 | 7.51× (7.42–8.14) | 79.9 | 176 | 0.01 |
| actix | 739,408 | 630,489–881,325 | 8.58× (7.95–10.37) | 67.4 | 138 | 0.36 |
| actix-local | 324,210 | 275,618–357,479 | 3.82× (3.71–3.88) | 194 | 223 | 0.36 |
| orleans | 49,386 | 36,214–63,331 | 0.63× (0.43–0.69) | 865 | 2,864 | 191 |

### distributed (asks=20,000, flood=200,000)

| config | asks/s | range | × sieveplate | remote ask p50 µs | remote ask p99 µs | one-way msgs/s |
|---|---|---|---|---|---|---|
| sieveplate | 13,788 | 8,740–15,551 | 1.00× (1.00–1.00) | 70.1 | 118 | 322,224 |
| kameo | 4,550 | 2,744–6,864 | 0.33× (0.31–0.44) | 216 | 263 | 16,558 |
| ractor | 11,410 | 7,427–16,704 | 0.85× (0.83–1.09) | 86.1 | 108 | 254,775 |
| orleans | 23,712 | 14,143–29,615 | 1.72× (1.62–1.90) | 40.1 | 60.2 | 41,712 |


# Results: Sieveplate vs Kameo, Ractor, Actix and Orleans

Run [50973282377](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/50973282377)
of the `actor-comparison` workflow, Dec 22 2026, Sieveplate at commit
`1ae0c9e` (the turn-path allocation work, pull request #57). Same workflow,
workloads, settings, three machines and two passes as before; method,
workload definitions, framework settings and fairness rules:
[README.md](README.md). Raw RESULT lines:
[results/run-50973282377.log](results/run-50973282377.log); aggregated:
[results/run-50973282377.json](results/run-50973282377.json). The two
earlier runs, before the allocation work, are kept beside it
([50886872586](results/run-50886872586.json) on `fae1b47`, the previous
published run, and [50880549804](results/run-50880549804.json)); how
Sieveplate moved between them is under "What changed" below.

## In short

Cutting the per-message allocations (19–47 per hop, now 1) raised default
Sieveplate's single-node throughput 1.4–3.4× over the last run (on
different runner CPUs; the same-machine ratios below agree). It is now
**faster than Kameo on ping-pong**. On the other single-node workloads
Kameo and Ractor are still faster, by smaller margins than before (fanout
moved least), and Actix with its actors on one arbiter is faster again:

| workload | Kameo | Ractor | Actix (spread / one arbiter) | Orleans |
|---|---|---|---|---|
| pingpong | 0.84× (was 2.1×) | 1.38× (3.2×) | 4.2× / 4.2× (15.9× / 15.5×) | 0.19× (0.37×) |
| ring | 2.0× (5.2×) | 3.2× (8.5×) | 0.27× / 14.5× (0.42× / 48×) | 1.11× (2.1×) |
| fanout | 4.8× (6.2×) | 11.2× (16.3×) | 2.5× / 9.6× (2.7× / 14.5×) | 3.2× (3.9×) |
| pressure | 1.18× (1.9×) | 1.62× (2.6×) | 1.6× / 2.6× (2.3× / 3.9×) | 0.61× (0.86×) |
| supervision | 1.20× (2.35×) | 2.8× (5.3×) | 1.85× / 2.0× (3.4× / 3.3×) | 1.35× (2.2×) |
| mixed (spawn, message, stop) | 2.6× (4.7×) | 4.3× (7.8×) | 5.0× / 2.2× (9.4× / 3.8×) | 0.32× (0.48×) |

(Throughput relative to default Sieveplate, same machine and pass, median
of six machine × pass pairs; above 1 means faster than Sieveplate. In
brackets: the previous run, 50886872586.)

Where Sieveplate does hold up:

- **Message semantics under failure.** In `supervision` Sieveplate rolls
  the failed turn back and keeps every queued message (0 lost of 199,800).
  Ractor's restart drops the failed actor's mailbox: about 96,000 messages
  lost per 200,000 sent (117,000 and 94,000 in the earlier runs). Kameo,
  Actix and Orleans also lost none.
- **Bounded memory under overload.** In `pressure` Sieveplate's vat mailbox
  held the backlog at about 1,024 messages with no RSS growth. Ractor's
  unbounded mailbox reached about 994,000 queued messages (+39 MiB).
- **Against Kameo** on ping-pong (Sieveplate 1.19× faster), **against
  Orleans** on ping-pong (5.3×), mixed (3.1×) and pressure (1.6×), and
  against Actix with spread placement on ring (3.7×).
- **Between two nodes** Sieveplate's remote asks/s on an always-encrypted
  link were 1.07× Ractor's (plain TCP) on the same machine (median of six
  pairs; ahead on two of the three machines, behind on the third, so the
  cross-machine medians are 14,752 against 15,870), and its one-way flood
  was ahead on the same two machines (median 372,000 against 327,000
  msgs/s). Ractor's ask p50 is still lower (62 vs 71 µs). Kameo made 0.33× Sieveplate's asks/s; Orleans' client-to-silo
  asks 1.8×. The two-node path was not changed by this work (network
  framing dominates there), so Sieveplate's own row is level with the last
  run (0.98×) and the ratios moved with the runners.

Turning the per-message audit record off (`audit: none`) now adds at most
22% (ring) and nothing on mixed (it was 1.9× on ping-pong before): the
audit record no longer allocates per turn.

## What changed

Sieveplate's own throughput against the previous published run (different
runner CPUs, so read the ratios above for same-machine comparisons):

| workload | before (run 50886872586) | after (run 50973282377) | change |
|---|---|---|---|
| pingpong | 710,702 msgs/s | 1,988,288 msgs/s | 2.80× |
| ring | 234,002 hops/s | 783,624 hops/s | 3.35× |
| fanout | 313,032 msgs/s | 446,865 msgs/s | 1.43× |
| pressure | 582,522 msgs/s | 1,033,817 msgs/s | 1.77× |
| supervision | 776,742 msgs/s | 1,678,651 msgs/s | 2.16× |
| mixed | 85,860 sessions/s | 168,260 sessions/s | 1.96× |
| distributed | 15,044 asks/s | 14,752 asks/s | 0.98× |

Heap allocations per message hop on the in-memory turn path, counted by
`crates/sieveplate-engine/tests/alloc_per_hop.rs` (a counting global
allocator around a two-cell ring) and located with DHAT:

| per hop | before | after |
|---|---|---|
| same vat, audit none | 19.0 | 1.00 |
| same vat, audit full | 34.1 | 1.04 |
| cross vat, audit none | 32.0 | 1.00 |
| cross vat, audit full | 47.1 | 1.06 |

What went: port names and message kinds are inline strings up to 24 bytes
(`compact_str`; serialized bytes unchanged), so parsing a send's target,
stamping the sender and copying an envelope no longer allocate; the vat
reuses its outbox, batch and bookkeeping buffers; audit records are packed
into their log value as each turn ends (same bytes as before); a
non-durable send is delivered without a copy; and a synchronous fast path
skips the boxed async call when the local mailbox has room. Durable turns
keep their commit order and relay handover. The test fails CI above 2.0
allocations per hop.

## Where Sieveplate's time goes now

The one allocation left per hop is the boxed future of `Cell::handle` (the
cell interface is an `async_trait`); removing it means changing that public
trait. A message with a payload also carries its own `Vec<u8>`, since the
API sends bytes; the comparison's Sieveplate cells pay that on every hop
that carries a value, where the other frameworks send typed structs.

The largest remaining gap is `fanout`: one dispatcher sending to 1,000
workers spread over every vat (Ractor 11×, Kameo 4.8×), and `ring` across
vats (the same ring in one vat is 2.9× faster than spread over four).
Both are cross-vat delivery: waking another vat's thread per message. That
is the next place to look.

## Fixed in the previous round (found by these benchmarks)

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

## Full tables (run 50973282377)

Machines (each ran every configuration, interleaved):

- actor-compare-dist-machine-x (machine 1): 2 threads, AMD EPYC 9V45 96-Core Processor
- actor-compare-dist-machine-x (machine 2): 2 threads, AMD EPYC 9V74 80-Core Processor
- actor-compare-dist-machine-x (machine 3): 2 threads, Intel(R) Xeon(R) 6975P-C
- actor-compare-machine-x (machine 1): 4 threads, Intel(R) Xeon(R) 6975P-C
- actor-compare-machine-x (machine 2): 4 threads, AMD EPYC 9V45 96-Core Processor
- actor-compare-machine-x (machine 3): 4 threads, AMD EPYC 9V74 80-Core Processor

Versions: sieveplate 0.1.1+1ae0c9e0c5ec459e6a72f27abbb4908fb0ecc80f, sieveplate-audit-none 0.1.1+1ae0c9e0c5ec459e6a72f27abbb4908fb0ecc80f, sieveplate-1vat 0.1.1+1ae0c9e0c5ec459e6a72f27abbb4908fb0ecc80f, kameo 0.22.2, ractor 0.16.6, actix 0.13.6, actix-local 0.13.6, orleans 9.1.2

Each cell: median over every machine × pass (each itself the median of 5 timed iterations after 1 warmup); the bracket is the lowest–highest of those medians. `× sieveplate` is that row's throughput divided by the default Sieveplate row (above 1 = faster than Sieveplate), computed on the same machine and pass and then the median taken; the bracket after it is the lowest–highest of those ratios.

### pingpong (asks=20,000, roundtrips=200,000)

| config | msgs/s | range | × sieveplate | ask p50 µs | ask p99 µs |
|---|---|---|---|---|---|
| sieveplate | 1,988,288 | 1,813,421–2,539,250 | 1.00× (1.00–1.00) | 17.4 | 26.2 |
| sieveplate-audit-none | 2,191,978 | 2,035,811–2,782,107 | 1.11× (1.10–1.15) | 17.8 | 26.5 |
| sieveplate-1vat | 2,021,214 | 1,835,405–2,523,873 | 1.01× (0.99–1.03) | 16.9 | 25.6 |
| kameo | 1,639,106 | 1,597,296–1,739,029 | 0.84× (0.68–0.88) | 16.3 | 23.4 |
| ractor | 2,688,350 | 2,492,650–2,858,702 | 1.38× (1.03–1.57) | 16.1 | 23.8 |
| actix | 9,465,936 | 8,361,564–14,236,767 | 4.22× (3.81–7.85) | 13.9 | 20.8 |
| actix-local | 9,407,212 | 8,253,191–13,624,401 | 4.18× (3.81–7.50) | 14.1 | 20.8 |
| orleans | 351,427 | 275,605–548,593 | 0.19× (0.14–0.23) | 2.95 | 4.45 |

### ring (actors=1,000, hops=1,000,000)

| config | hops/s | range | × sieveplate | spawn 1k ms |
|---|---|---|---|---|
| sieveplate | 783,624 | 433,606–836,071 | 1.00× (1.00–1.00) | 44.3 |
| sieveplate-audit-none | 912,339 | 650,324–1,039,388 | 1.22× (1.14–1.52) | 43.0 |
| sieveplate-1vat | 1,876,108 | 1,577,100–2,337,188 | 2.90× (2.34–3.76) | 41.8 |
| kameo | 1,417,899 | 1,241,853–1,752,181 | 2.04× (1.57–3.28) | 1.35 |
| ractor | 2,086,072 | 1,946,642–2,738,458 | 3.20× (2.45–4.86) | 1.80 |
| actix | 136,154 | 117,148–215,728 | 0.27× (0.17–0.27) | 16.7 |
| actix-local | 11,627,414 | 10,438,572–14,675,138 | 14.45× (13.08–33.82) | 14.6 |
| orleans | 605,475 | 388,482–894,636 | 1.11× (0.49–1.40) | 5.49 |

### fanout (rounds=100, work=100, workers=1,000)

| config | msgs/s | range | × sieveplate | round p50 µs | round p99 µs |
|---|---|---|---|---|---|
| sieveplate | 446,865 | 348,264–617,150 | 1.00× (1.00–1.00) | 4,472 | 4,667 |
| sieveplate-audit-none | 464,402 | 354,857–635,649 | 1.02× (0.99–1.04) | 4,291 | 4,483 |
| sieveplate-1vat | 400,391 | 309,179–533,840 | 0.89× (0.87–0.90) | 4,977 | 5,260 |
| kameo | 2,244,103 | 1,539,991–2,980,001 | 4.83× (3.44–6.37) | 876 | 1,033 |
| ractor | 5,729,254 | 3,762,336–7,074,974 | 11.23× (8.42–16.69) | 339 | 469 |
| actix | 1,057,185 | 938,986–1,522,652 | 2.47× (2.34–2.79) | 1,892 | 1,971 |
| actix-local | 4,919,752 | 4,294,459–5,202,862 | 9.62× (8.09–14.94) | 403 | 424 |
| orleans | 1,271,096 | 1,234,736–1,991,675 | 3.23× (2.76–3.59) | 1,427 | 2,145 |

### pressure (capacity=1,024, msgs=1,000,000, producers=16, work=200)

| config | msgs/s | range | × sieveplate | bounded | max backlog | peak RSS MiB |
|---|---|---|---|---|---|---|
| sieveplate | 1,033,817 | 924,528–1,356,182 | 1.00× (1.00–1.00) | 1.00 | 1,040 | 0.01 |
| sieveplate-audit-none | 1,097,048 | 980,185–1,420,400 | 1.06× (1.05–1.06) | 1.00 | 1,030 | 0.00 |
| sieveplate-1vat | 1,019,487 | 926,723–1,355,206 | 1.00× (0.97–1.02) | 1.00 | 1,033 | 0.05 |
| kameo | 1,360,786 | 899,517–1,593,640 | 1.18× (0.97–1.33) | 1.00 | 1,024 | 0.00 |
| ractor | 1,830,947 | 1,496,934–2,108,740 | 1.62× (1.55–1.78) | 0.00 | 993,670 | 39.1 |
| actix | 1,658,186 | 1,075,164–2,134,729 | 1.58× (1.16–1.62) | 1.00 | 1,036 | 0.00 |
| actix-local | 2,632,552 | 2,523,571–2,997,004 | 2.55× (2.21–2.73) | 1.00 | 1,039 | 0.00 |
| orleans | 596,402 | 561,682–856,647 | 0.61× (0.58–0.66) | 1.00 | 0.00 | 111 |

### supervision (msgs=200,000, poison_every=1,000)

| config | msgs/s | range | × sieveplate | failures handled | restarts | msgs lost | resent |
|---|---|---|---|---|---|---|---|
| sieveplate | 1,678,651 | 1,085,435–2,149,473 | 1.00× (1.00–1.00) | 200 | 0.00 | 0.00 | 0.00 |
| sieveplate-audit-none | 1,841,009 | 1,120,972–2,163,391 | 1.10× (1.00–1.13) | 200 | 0.00 | 0.00 | 0.00 |
| sieveplate-1vat | 1,662,401 | 1,072,517–2,272,964 | 1.00× (0.94–1.33) | 200 | 0.00 | 0.00 | 0.00 |
| kameo | 2,266,174 | 1,284,652–2,538,929 | 1.20× (1.01–1.53) | 200 | 200 | 0.00 | 0.00 |
| ractor | 5,501,284 | 2,418,651–5,631,878 | 2.77× (2.12–3.32) | 197 | 197 | 95,902 | 196 |
| actix | 3,116,780 | 1,937,474–3,877,388 | 1.85× (1.43–2.33) | 200 | 200 | 0.00 | 0.00 |
| actix-local | 3,242,993 | 2,192,869–4,503,899 | 2.01× (1.54–2.66) | 200 | 200 | 0.00 | 0.00 |
| orleans | 2,368,837 | 1,137,344–2,995,622 | 1.35× (1.00–1.53) | 200 | 0.00 | 0.00 | 0.00 |

### mixed (clients=64, sessions_per_client=1,000, work=1,000)

| config | sessions/s | range | × sieveplate | session p50 µs | session p99 µs | peak RSS MiB |
|---|---|---|---|---|---|---|
| sieveplate | 168,260 | 152,554–271,391 | 1.00× (1.00–1.00) | 242 | 1,051 | 0.75 |
| sieveplate-audit-none | 170,070 | 162,056–238,823 | 0.99× (0.88–1.08) | 231 | 1,077 | 1.66 |
| sieveplate-1vat | 102,396 | 92,743–145,711 | 0.59× (0.54–0.64) | 613 | 813 | 0.71 |
| kameo | 517,398 | 377,429–656,814 | 2.56× (2.41–3.27) | 116 | 302 | 0.00 |
| ractor | 848,260 | 664,620–1,051,316 | 4.34× (3.87–5.38) | 57.4 | 128 | 0.00 |
| actix | 993,946 | 745,051–1,250,443 | 4.96× (4.61–6.14) | 52.8 | 84.2 | 0.36 |
| actix-local | 379,677 | 352,996–418,858 | 2.20× (1.54–2.40) | 166 | 186 | 0.36 |
| orleans | 52,092 | 48,142–84,957 | 0.32× (0.27–0.36) | 709 | 2,110 | 192 |

### distributed (asks=20,000, flood=200,000)

| config | asks/s | range | × sieveplate | remote ask p50 µs | remote ask p99 µs | one-way msgs/s |
|---|---|---|---|---|---|---|
| sieveplate | 14,752 | 11,101–17,235 | 1.00× (1.00–1.00) | 70.7 | 98.7 | 371,885 |
| kameo | 5,752 | 3,561–6,582 | 0.33× (0.32–0.44) | 173 | 209 | 19,691 |
| ractor | 15,870 | 9,291–16,122 | 0.93× (0.84–1.10) | 62.2 | 91.7 | 327,470 |
| orleans | 28,892 | 18,590–31,533 | 1.81× (1.67–1.99) | 33.4 | 54.6 | 462,558 |


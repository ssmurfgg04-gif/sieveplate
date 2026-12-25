# Results: Sieveplate vs Kameo, Ractor, Actix and Orleans

## Dec 25: main again

Run [51721651806](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51721651806)
on main at `683f32d`, same workflow and settings, machines: two AMD EPYC 9V74
and an Intel Xeon 8573C. The README shows this table. Throughput relative to
default Sieveplate, same machine and pass, median of six pairs, lowest to
highest in brackets; above 1 is faster than Sieveplate.

| workload | Kameo | Ractor | Actix, spread | Actix, one arbiter | Orleans | Sieveplate at `eb29f3b` (Dec 22) |
|---|---|---|---|---|---|---|
| pingpong | 0.80 (0.55–0.83) | 1.15 (0.87–1.34) | 6.19 (2.85–6.72) | 6.41 (2.85–6.56) | 0.16 (0.11–0.17) | 1.03 (0.98–1.11) |
| ring | 1.96 (1.60–2.11) | 3.04 (2.80–3.26) | 0.17 (0.15–0.18) | 20.1 (15.3–21.4) | 0.83 (0.72–0.91) | 1.03 (0.95–1.09) |
| fanout | 1.14 (0.79–1.20) | 3.05 (2.03–3.18) | 0.47 (0.45–0.50) | 2.61 (2.04–2.95) | 0.72 (0.63–0.81) | 1.06 (1.02–1.11) |
| pressure | 1.18 (1.00–1.22) | 1.63 (1.51–1.72) | 1.42 (1.20–1.46) | 2.35 (2.28–2.55) | 0.55 (0.52–0.62) | 1.03 (1.00–1.09) |
| supervision | 1.28 (1.07–1.48) | 3.12 (2.34–4.02) | 1.86 (1.67–2.03) | 2.05 (1.39–2.20) | 1.14 (0.86–1.26) | 1.05 (0.97–1.33) |
| mixed | 1.94 (1.60–2.13) | 3.17 (2.81–3.55) | 3.79 (3.23–4.12) | 1.48 (1.39–1.60) | 0.23 (0.19–0.24) | 0.99 (0.74–1.05) |

The other frameworks look better here than in the run below mostly because the
machines differ: in the last column, the Dec 22 code on these same machines is
within 6% of main. Fan-out and pressure are the rows where main was not
faster in any pair. Ractor again lost queued messages in supervision (116,694
of 200,000); Sieveplate lost none. Between two nodes, Ractor made 0.91× and
Kameo 0.33× Sieveplate's remote asks per second, Orleans 1.76×.

Everything below describes the Dec 22 run and the rounds before it.

## Dec 22

Run [51055172775](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51055172775)
of the `actor-comparison` workflow, Dec 22 2026, Sieveplate at commit
`eb29f3b` (the mixed-workload work, pull request #67). Same workflow,
workloads, settings, three machines and two passes as before, with the
`sieveplate-base` row: the previous code (`8bfd75e`, main after #63) built
and run interleaved on the same machines, so the before/after below
compares code, not runner CPUs. This run's machines: an AMD EPYC 7763, an
AMD EPYC 9V45 and an Intel Xeon 6975P-C. Method, workload definitions,
framework settings and fairness rules: [README.md](README.md).
Raw RESULT lines: [results/run-51055172775.log](results/run-51055172775.log);
aggregated: [results/run-51055172775.json](results/run-51055172775.json).
Earlier runs are kept beside them
([51034078262](results/run-51034078262.json),
[50986783191](results/run-50986783191.json),
[50986780099](results/run-50986780099.json),
[50973282377](results/run-50973282377.json),
[50886872586](results/run-50886872586.json),
[50880549804](results/run-50880549804.json)).

## In short

On the same machines Sieveplate now completes **1.09× more mixed sessions**
than the previous code (1.08–1.10 per machine) and **1.12× more supervision
messages** (a driver-bound workload whose sender got cheaper); ping-pong,
ring, fan-out and pressure are unchanged (0.99–1.02×). Kameo still leads
mixed (1.84×) and ring (1.60×), Ractor leads ring, fan-out, pressure,
supervision and mixed. Sieveplate stays **ahead of Kameo on ping-pong**
(Kameo 0.64×), **level with Kameo on fan-out, pressure and supervision**
(1.07×, 1.06×, 0.95×) and **level with Ractor on ping-pong** (0.93×):

| workload | Kameo | Ractor | Actix (spread / one arbiter) | Orleans |
|---|---|---|---|---|
| pingpong | 0.64× (old code 0.64×) | 0.93× (0.94×) | 3.25× / 3.18× | 0.12× |
| ring | 1.60× (1.63×) | 2.56× (2.62×) | 0.18× / 11.3× | 0.85× |
| fanout | 1.07× (1.05×) | 2.60× (2.53×) | 0.52× / 2.10× | 0.65× |
| pressure | 1.06× (1.08×) | 1.44× (1.47×) | 1.43× / 2.30× | 0.52× |
| supervision | 0.95× (1.09×) | 2.28× (2.52×) | 1.32× / 1.30× | 1.01× |
| mixed (spawn, message, stop) | 1.84× (1.98×) | 2.95× (3.19×) | 3.50× / 1.44× | 0.21× |

(Throughput relative to default Sieveplate, same machine and pass, median
of six machine × pass pairs; above 1 means faster than Sieveplate. In
brackets: the same ratio against the previous Sieveplate code on the same
machines, from the `sieveplate-base` row. This run's machines differ from
run 51034078262's, so compare the brackets, not that run's table: on these
machines Kameo's ring lead was 1.63× before this change, not 2.0×.)

**What held mixed back was not the stats cell.** The last round's notes
said the vat holding the shared `stats` cell (vat 0, which also hosts a
quarter of the sessions) was the serial point the run waited on. Measured
on a GitHub runner (EPYC 7763, 4 cores), that vat was busy for 41% of the
run (595 of 1,443 ms; the others 30%), and moving the cell's neighbours
away made little difference: sessions placed off vat 0 entirely, 1 in 8
on vat 0, or on the vat with the shortest mailbox each changed throughput
by under 5% (177–184k sessions/s round robin, 181–191k with the others,
probe run
[51048269591](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51048269591)).
The run is CPU bound instead: `perf` on the same runner counted 3.5 of 4
cores busy, with about a fifth of the time in `malloc`/`free` and glibc's
arena-lock wake-ups. So this round cut per-session work, and placement
stays round robin as the README states.

Where Sieveplate does hold up:

- **Message semantics under failure.** In `supervision` Sieveplate rolls
  the failed turn back and keeps every queued message (0 lost). Ractor's
  restart drops the failed actor's mailbox: about 91,000 messages lost per
  200,000 sent in this run. Kameo, Actix and Orleans also lost none.
- **Bounded memory under overload.** In `pressure` Sieveplate's vat mailbox
  held the backlog at about 1,040 messages with no RSS growth. Ractor's
  unbounded mailbox reached about 993,000 queued messages (+39 MiB).
- **Between two nodes** Sieveplate's remote asks/s on an always-encrypted
  link were 1.2× Ractor's plain TCP (Ractor 0.82×) and 3.1× Kameo's;
  Orleans' client-to-silo asks were 1.63×. No before/after row for this
  workload; this round did not change the link.

Turning the per-message audit record off (`audit: none`) adds 5–11% on the
single-node workloads.

## What changed this round

Sieveplate against its previous code on the same machines and passes (the
`sieveplate-base` row; ratio = new ÷ old, median of six pairs, range in
brackets):

| workload | old code (`8bfd75e`) | new (`eb29f3b`) | change |
|---|---|---|---|
| pingpong | 2,616,940 msgs/s | 2,601,564 msgs/s | 1.00× (0.99–1.02) |
| ring | 976,738 hops/s | 973,910 hops/s | 1.00× (0.94–1.10) |
| fanout | 2,061,194 msgs/s | 2,067,334 msgs/s | 1.00× (0.95–1.00) |
| pressure | 1,053,298 msgs/s | 1,068,649 msgs/s | 1.02× (1.00–1.03) |
| supervision | 1,432,120 msgs/s | 1,633,505 msgs/s | 1.12× (1.10–1.28) |
| mixed | 225,783 sessions/s | 248,334 sessions/s | 1.09× (1.03–1.13) |

| issue | fix | where it showed |
|---|---|---|
| A send from outside a cell (a client `tell`, `Fabric::call`) went through the `Route` trait's boxed future even when the mailbox had room. The future holds the 264-byte envelope, so it was a large allocation each time, and glibc consolidated its free lists on it (~2.5% of mixed's CPU on its own) | `Fabric::deliver` (inherent) first tries `deliver_now`, the same synchronous admission the trait already used inside; only what that hands back (full mailbox, remote host, faults, piped replies) takes the boxed path | mixed, supervision (both drive the cells from outside) |
| Every cell creation encoded its `cell.spec` record into three fresh buffers (caps bytes, their base64, the JSON) | per-thread scratch buffers, the same bytes (`spec_json_matches_fresh_encoding`) | mixed |
| The vat cloned the cell name to insert a new cell | the name moves into the table | mixed |

Heap allocations per mixed session (one client, counted with a counting
allocator in the harness, whole process): 45.5 → 36.5. The supervision `restarts` column went from 0 to 25 (of 200 failed
turns): the vat respawns a cell when a processing batch *ends* on a failed
turn (README, supervision), and the cheaper sends fill the mailbox in
larger bursts, so more batches end on a poisoned message. Failures handled
(200) and messages lost (0) are unchanged. The same log records are
written in the same order; durable turns, recovery and the 1-allocation-
per-hop gate are untouched.

## Ring and mixed round (#63, run 51034078262)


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
- **Per-session CPU** (mixed). Not the vat holding the shared stats cell
  (see "In short"): a session costs Sieveplate about 2.4× the CPU of a
  Kameo session. The cell is created from a logged spec, every turn takes
  a rollback snapshot of the cell, and about 36 heap allocations per
  session, many freed on another thread, keep glibc's arena locks busy.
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

## Full tables (run 51055172775)

### pingpong (asks=20,000, roundtrips=200,000)

| config | msgs/s | range | × sieveplate | ask p50 µs | ask p99 µs |
|---|---|---|---|---|---|
| sieveplate | 2,601,564 | 2,002,303–3,235,154 | 1.00× (1.00–1.00) | 18.5 | 27.4 |
| sieveplate-audit-none | 2,809,913 | 2,259,139–3,445,212 | 1.09× (1.06–1.14) | 18.7 | 28.1 |
| sieveplate-1vat | 2,623,650 | 1,979,183–3,212,198 | 1.00× (0.97–1.02) | 18.5 | 27.3 |
| sieveplate-base | 2,616,940 | 1,970,072–3,207,805 | 1.00× (0.98–1.01) | 18.3 | 26.9 |
| kameo | 1,604,372 | 1,427,331–1,726,656 | 0.64× (0.50–0.74) | 16.6 | 23.6 |
| ractor | 2,595,910 | 1,863,720–2,713,144 | 0.93× (0.79–1.04) | 16.5 | 23.4 |
| actix | 9,049,950 | 8,433,278–11,321,073 | 3.25× (2.82–5.65) | 14.5 | 21.2 |
| actix-local | 9,218,917 | 8,228,947–11,262,166 | 3.18× (2.85–5.62) | 14.6 | 21.6 |
| orleans | 276,902 | 245,519–534,886 | 0.12× (0.10–0.17) | 3.05 | 6.30 |

### ring (actors=1,000, hops=1,000,000)

| config | hops/s | range | × sieveplate | spawn 1k ms |
|---|---|---|---|---|
| sieveplate | 973,910 | 518,151–1,021,123 | 1.00× (1.00–1.00) | 38.2 |
| sieveplate-audit-none | 1,055,910 | 724,831–1,078,634 | 1.11× (1.03–1.40) | 39.1 |
| sieveplate-1vat | 2,453,138 | 1,686,366–2,999,136 | 2.80× (2.47–3.32) | 39.9 |
| sieveplate-base | 976,738 | 497,673–1,027,763 | 1.00× (0.91–1.06) | 38.4 |
| kameo | 1,256,651 | 1,103,062–1,636,971 | 1.60× (1.28–2.13) | 1.40 |
| ractor | 1,974,440 | 1,956,948–2,652,027 | 2.56× (2.01–3.80) | 1.75 |
| actix | 126,948 | 96,353–213,721 | 0.18× (0.12–0.22) | 19.0 |
| actix-local | 11,308,774 | 10,588,991–11,692,931 | 11.29× (10.78–22.02) | 15.1 |
| orleans | 468,766 | 397,048–871,030 | 0.85× (0.41–0.91) | 5.56 |

### fanout (rounds=100, work=100, workers=1,000)

| config | msgs/s | range | × sieveplate | round p50 µs | round p99 µs |
|---|---|---|---|---|---|
| sieveplate | 2,067,334 | 1,699,376–2,631,603 | 1.00× (1.00–1.00) | 954 | 1,134 |
| sieveplate-audit-none | 2,293,778 | 1,881,687–2,778,039 | 1.11× (1.05–1.11) | 871 | 924 |
| sieveplate-1vat | 2,029,743 | 1,531,020–2,453,127 | 0.93× (0.90–0.99) | 976 | 1,049 |
| sieveplate-base | 2,061,194 | 1,698,109–2,728,656 | 1.00× (1.00–1.05) | 957 | 1,173 |
| kameo | 1,855,545 | 1,535,220–2,842,717 | 1.07× (0.75–1.10) | 1,065 | 1,264 |
| ractor | 4,967,982 | 3,665,916–6,913,726 | 2.60× (1.78–2.95) | 394 | 527 |
| actix | 1,053,254 | 883,228–1,639,387 | 0.52× (0.51–0.62) | 1,893 | 1,984 |
| actix-local | 4,339,108 | 4,115,231–4,958,953 | 2.10× (1.85–2.42) | 457 | 468 |
| orleans | 1,328,821 | 1,057,118–2,076,462 | 0.65× (0.62–0.80) | 1,482 | 1,966 |

### pressure (capacity=1,024, msgs=1,000,000, producers=16, work=200)

| config | msgs/s | range | × sieveplate | bounded | max backlog | peak RSS MiB |
|---|---|---|---|---|---|---|
| sieveplate | 1,068,649 | 972,267–1,436,606 | 1.00× (1.00–1.00) | 1.00 | 1,037 | 0.01 |
| sieveplate-audit-none | 1,122,818 | 1,055,551–1,485,533 | 1.05× (1.03–1.09) | 1.00 | 1,025 | 0.00 |
| sieveplate-1vat | 1,072,820 | 980,178–1,442,852 | 1.00× (0.98–1.01) | 1.00 | 1,041 | 0.04 |
| sieveplate-base | 1,053,298 | 953,521–1,422,890 | 0.98× (0.97–1.00) | 1.00 | 1,040 | 0.00 |
| kameo | 1,168,481 | 887,688–1,537,191 | 1.06× (0.82–1.20) | 1.00 | 1,024 | 0.00 |
| ractor | 1,568,722 | 1,507,384–2,077,419 | 1.44× (1.39–1.62) | 0.00 | 993,179 | 39.1 |
| actix | 1,434,849 | 1,103,460–2,065,711 | 1.43× (1.02–1.47) | 1.00 | 1,036 | 0.00 |
| actix-local | 2,581,964 | 2,243,370–2,913,126 | 2.30× (1.98–2.45) | 1.00 | 1,039 | 0.00 |
| orleans | 560,436 | 461,486–831,886 | 0.52× (0.47–0.58) | 1.00 | 0.00 | 90.0 |

### supervision (msgs=200,000, poison_every=1,000)

| config | msgs/s | range | × sieveplate | failures handled | restarts | msgs lost | resent |
|---|---|---|---|---|---|---|---|
| sieveplate | 1,633,505 | 1,423,862–2,473,024 | 1.00× (1.00–1.00) | 200 | 25.0 | 0.00 | 0.00 |
| sieveplate-audit-none | 1,851,746 | 1,504,863–2,498,818 | 1.02× (0.97–1.40) | 200 | 25.0 | 0.00 | 0.00 |
| sieveplate-1vat | 1,670,548 | 1,366,098–2,615,906 | 1.02× (0.88–1.06) | 200 | 25.0 | 0.00 | 0.00 |
| sieveplate-base | 1,432,120 | 1,108,702–2,234,828 | 0.90× (0.78–0.91) | 200 | 0.00 | 0.00 | 0.00 |
| kameo | 2,216,200 | 1,248,001–2,353,417 | 0.95× (0.85–1.43) | 200 | 200 | 0.00 | 0.00 |
| ractor | 4,890,086 | 2,037,499–5,662,147 | 2.28× (1.31–3.05) | 198 | 198 | 91,463 | 198 |
| actix | 2,136,200 | 1,950,430–3,653,681 | 1.32× (1.02–1.48) | 200 | 200 | 0.00 | 0.00 |
| actix-local | 2,419,491 | 1,974,509–3,279,766 | 1.30× (1.02–1.71) | 200 | 200 | 0.00 | 0.00 |
| orleans | 1,677,614 | 1,258,863–2,900,018 | 1.01× (0.87–1.17) | 200 | 0.00 | 0.00 | 0.00 |

### mixed (clients=64, sessions_per_client=1,000, work=1,000)

| config | sessions/s | range | × sieveplate | session p50 µs | session p99 µs | peak RSS MiB |
|---|---|---|---|---|---|---|
| sieveplate | 248,334 | 207,121–350,032 | 1.00× (1.00–1.00) | 184 | 1,270 | 0.95 |
| sieveplate-audit-none | 263,973 | 240,291–316,915 | 1.06× (0.89–1.16) | 174 | 807 | 2.15 |
| sieveplate-1vat | 128,372 | 115,811–194,049 | 0.55× (0.51–0.57) | 500 | 626 | 0.78 |
| sieveplate-base | 225,783 | 193,287–321,649 | 0.92× (0.89–0.97) | 203 | 1,245 | 0.94 |
| kameo | 425,220 | 374,896–628,920 | 1.84× (1.51–2.06) | 140 | 366 | 0.00 |
| ractor | 688,951 | 674,777–1,024,704 | 2.95× (2.72–3.35) | 72.1 | 149 | 0.00 |
| actix | 866,304 | 760,447–1,195,757 | 3.50× (3.06–4.16) | 61.4 | 99.6 | 0.36 |
| actix-local | 357,272 | 321,295–403,698 | 1.44× (1.13–1.58) | 177 | 188 | 0.36 |
| orleans | 60,314 | 34,170–74,870 | 0.21× (0.16–0.25) | 683 | 2,056 | 139 |

### distributed (asks=20,000, flood=200,000)

| config | asks/s | range | × sieveplate | remote ask p50 µs | remote ask p99 µs | one-way msgs/s |
|---|---|---|---|---|---|---|
| sieveplate | 9,113 | 8,618–14,008 | 1.00× (1.00–1.00) | 105 | 161 | 286,432 |
| kameo | 2,822 | 2,772–5,017 | 0.32× (0.30–0.36) | 349 | 428 | 10,795 |
| ractor | 7,508 | 6,987–10,712 | 0.82× (0.75–0.83) | 130 | 163 | 214,623 |
| orleans | 14,591 | 14,157–25,753 | 1.63× (1.59–1.84) | 64.5 | 99.9 | 67,326 |


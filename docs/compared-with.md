# Sieveplate, compared honestly

Who else does something like this, where each one is better, and where
Sieveplate is different. Numbers are linked to their source measurement;
hardware differs between studies, so treat cross-project numbers as
orders of magnitude. Sieveplate numbers are current main measured on
GitHub `ubuntu-latest` runners (4 vCPU, ext4), from
[benchmarks-standard-2026-12-15.md](benchmarks-standard-2026-12-15.md)
(sections "Dec 17" and "Integration"), the README tables "Fixed since the
sprint" and "Standard suites", and the status table in
[LIMITATIONS.md](LIMITATIONS.md). The Dec 2026 sprint numbers
([FINAL-BENCHMARK-REPORT.md](FINAL-BENCHMARK-REPORT.md), commit `4e05ce9`,
i5-8350U laptop) are kept there as history; several were fixed since.

## The closest twin: Agoric SwingSet

Same skeleton, different body. SwingSet vats are single-threaded,
cranks are transactional with rollback, the kernel persists vat state
(SwingStore snapshots), and messaging is pure capability `E()` eventual
send with real promise pipelining — the vocabulary is shared because
the lineage is shared. Differences: JavaScript cranks wake in
milliseconds rather than microseconds, storage is snapshots rather
than a content-addressed store, and there is no Datalog. Sieveplate is
that architecture taken native (Rust), CAS-backed, and µs-scale.

## Feature matrix

● present · ◐ partial / external / different mechanism · ○ absent

| Property | Sieveplate | Cloudflare DO | Orleans | Erlang/OTP | SwingSet | WasmKeep | celld (fork) |
|---|---|---|---|---|---|---|---|
| Fundamental unit = fused state+code+log+boundary+identity | ● | ◐ (code external) | ◐ (type+key) | ◐ (process, state external) | ◐ (vat heap) | ◐ (Wasm actor + own SQLite) | ◐ (cell + own SQLite) |
| Single-threaded turns | ● | ● (input gates) | ● (turn-based grains) | ● (per-process) | ● (cranks) | ● | ● |
| Atomic transaction + rollback as runtime primitive | ● | ◐ (storage tx only) | ◐ (optional ACID grains) | ○ | ● (crank rollback) | ○ | ◐ |
| Zero-idle sleep, state in CAS, µs wake | ● (see caveats) | ◐ (hibernation, SQLite) | ◐ (passivation + external store) | ○ (in-RAM) | ◐ (kernel snapshots) | ◐ (hibernate ~0.5–2ms wake) | ◐ |
| Capability-only communication | ● | ◐ (stub caps in RPC) | ○ | ○ | ● | ○ | ● (RPC capability graphs) |
| Promise pipelining | ● | ● (Workers RPC) | ○ | ○ | ● | ○ | ● |
| Datalog policy/query in the runtime | ● | ○ | ○ | ○ | ○ | ○ | ○ |
| Reboot persistence of live objects | ● (sprint-verified @100k) | ● (managed) | ◐ (opt-in persistence) | ◐ (Mnesia disc_copies, opt-in) | ● (kernel) | ● (bucket replication) | ● (bucket LTX) |
| Self-hostable on one cheap box | ● | ○ (Cloudflare only) | ● | ● | ● | ● | ● |
| Multi-node failover, measured | ● (3–8 nodes, kill under durable load: 2.5–3.0 s with 1 s claims, zero acked loss) | ● (managed) | ● | ● (clusters) | ◐ (blockchain consensus above) | ● (measured 9–16s takeover) | ● (measured 9–10s) |

## Where each one is better than Sieveplate today

- **Cloudflare Durable Objects** — managed multi-node operation, ecosystem,
  and storage transactions out of the box. Sieveplate is self-hosted and
  failover-measured on one runner only; DO is a cloud you rent.
- **Orleans / Erlang / Akka** — twenty-plus years of production hardening,
  clustering, hot code loading (Erlang), and ecosystems. Sieveplate's
  comparable paths are tested but young.
- **WasmKeep** — the most complete operational system in this class:
  multi-node failover with bucket replication, mTLS between nodes by
  default, any-language Wasm actors, placement-at-wake-up, and rigorous
  published benchmarks with per-commit result CSVs. Its measured costs:
  first request to a new actor 0.49ms p50 (Rust, Ryzen 7950X, tmpfs
  counter), resident read 61µs p50 over HTTP, 250KB per resident actor,
  bucket-ack durable write 2.31ms median / ~1,710 writes/s on three
  nodes, dead-node takeover 15–16s. Sieveplate's three-node rig (nodes,
  clients and one MinIO bucket on one 4 vCPU GitHub runner) brings a killed
  node's cells back in 2.5 s with 1 s claims and a 1 s confirmed-loss hold;
  the defaults (5 s claim, 5 to 10 s hold) add 8 to 13 s to that. Durable writes: 6,110/s
  acknowledged by the bucket at 7.6 ms p50, or 17,605/s at 2.6 ms with the
  second-machine option, which promises less. Zero acknowledged writes lost
  or duplicated. The rate comes from saving many cells in one bucket write:
  under many concurrent writers it is higher than WasmKeep's ~1,710/s, but a
  lone writer still waits for one bucket round trip, and WasmKeep's numbers
  come from separate machines while ours share one runner. Compare the
  shape, not the absolute.
- **celld (and the dvse/candensa forks)** — runs real Workers/Durable
  Objects code unchanged; capability RPC with pipelined promises across
  processes is its specialty (the dvse patch series ports workerd's
  cross-node RPC semantics: disposable capabilities, exactly-once
  session sequences, alarm timeouts breaking exported caps). Measured
  (upstream, by WasmKeep): bucket-mode durable 1,857 writes/s 3-node on
  disk, takeover 9–10s, node start ~0.1s. Durability requires an
  S3/GCS/Azure bucket; Sieveplate's store is local-first.
- **Hobbyist builds worth knowing:** solid-objects (SQL-backed virtual
  actors, production claim at 100k users), raftor (Rust Orleans-style
  grains, activated on first call), troupe (event-sourced TS actors),
  StateKeep (live version migration of waiting workflow actors),
  go-durable-objects (solo Go DO clone), rans_golang (thoughtful
  passivation + incarnation-fenced checkpoint contract; shipped store
  is in-memory only), uFork (pure ocap actor VM, no persistence),
  Phantom OS / CapROS (persistent-OS lineage: capability-only +
  reboot-transparent objects at whole-OS granularity).

## Where Sieveplate is different (measured)

- **Wake:** 51.5µs p50 for a cell with 500 B of state (53.1µs empty,
  gap rows; the sprint measured 55µs p50 and 124µs scale-flat sequential
  wake) — µs-class because native cells don't
  spin up a Wasm instance or open a database per wake. (Empty-cell
  29–43µs claims did not reproduce with realistic 500B state:
  210–305µs same-cell baseline. We publish both.)
- **Sleeping footprint:** 382–544 B per cell resident in the scale
  ladder (100k to 25M cells, 4 vats, one 16 GB runner), ~1,030–1,520 B/cell
  on disk; the 184-byte map slot is held by a unit test. The sprint's
  2,253 B/cell included 500 B snapshots, 2 caps and pending timers per
  cell and is not comparable. Either way it is three orders of magnitude
  below ~250KB for a resident WasmKeep actor (different accounting: stub
  vs instance).
- **Rollback:** a failed turn (Err *or panic*) restores the pre-turn
  snapshot inside the vat — whole-turn atomicity, not storage-only
  transactions.
- **Durable write honesty:** on local disk a lone durable turn takes
  1.2 ms p50 (gap rows, ext4 runner), and group commit reaches
  3,300–4,800 turns/s at 8 vats × 16 senders
  on two quiet runners (+42–70% over main in the same job). Replicated through a bucket (three nodes, one
  MinIO on the same runner), 48 concurrent writers get 4,854 writes/s at
  8.5 ms p50, against WasmKeep's 2.31 ms / ~1,710 writes/s and celld's
  ~1,857 writes/s on other hardware. Until 1.0.0 it was 500–900 writes/s:
  each write was two bucket requests of its own on a fresh connection; now
  one request saves every cell that is waiting. Quorum mode (Paxos over
  three buckets) reaches 1,679 writes/s, up from 88 in the same job. The sprint's
  15–22 ms btrfs fsync and 35 sleeps/s are fixed (README, "Fixed since
  the sprint": 16,047 cells/s to sleep).

## What we borrowed / would borrow

- From WasmKeep: durability *tiers* as public API (fast non-durable
  `exec` vs bucket-acked durable), placement-at-wake-up, per-commit
  benchmark CSVs with a preflight script, had-THP-off-for-the-server
  memory accounting, and this very compared-with format.
- From celld: LTX-style segment upload to object storage with lease
  fencing as an optional durability tier; capability-session semantics
  (disposables, exactly-once sequences, alarm-broken caps) as the
  checklist for cross-host promises; atomic facet/subtree clone.
- From rans_golang: pluggable per-entity idle policy and an
  incarnation-fenced checkpoint contract with fence tests, to replace
  our hard-coded idle sweep (currently O(N) — 30.9% of a core at 1M
  sleeping cells) and to fence restores.
- From solid-objects: per-release benchmark tables with ranges and
  durability settings as named knobs.
- From peren: a compatibility contract — refuse what can't be
  represented safely instead of silently approximating it.
- From StateKeep: live version migration semantics for in-flight cells.
- From troupe: virtual-time testkit and seeded fault rehearsal for
  mesh/logic testing (complementing, not replacing, kill tests).

## What we deliberately do not claim

Failover numbers from separate machines (ours are three processes and
one MinIO on one runner), quotable absolutes from a quiet
performance-governor machine (all current numbers are shared GitHub
runners; compare within a run), hardware power-loss durability
(dm-flakey in CI only), and any number measured on tmpfs as if it were
disk. See [LIMITATIONS.md](LIMITATIONS.md).

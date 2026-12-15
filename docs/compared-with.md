# Sieveplate, compared honestly

Who else does something like this, where each one is better, and where
Sieveplate is different. Numbers are linked to their source measurement;
hardware differs between studies, so treat cross-project numbers as
orders of magnitude. Sieveplate numbers: [FINAL-BENCHMARK-REPORT.md](../FINAL-BENCHMARK-REPORT.md)
(commit `4e05ce9`, i5-8350U laptop, powersave governor, contended box —
conservative by construction).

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
| Multi-node failover, measured | ◐ (mesh exists; takeover unmeasured at scale) | ● (managed) | ● | ● (clusters) | ◐ (blockchain consensus above) | ● (measured 9–16s takeover) | ● (measured 9–10s) |

## Where each one is better than Sieveplate today

- **Cloudflare Durable Objects** — managed multi-node operation, ecosystem,
  and storage transactions out of the box. Sieveplate is self-hosted and
  single-node-proven; DO is a cloud you rent.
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
  nodes, dead-node takeover 15–16s. Sieveplate wakes in µs and sleeps
  at 2,253 B/cell, but has no measured multi-node takeover yet.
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

- **Wake:** 55µs p50 wake cycle (powersave, contended) and 124µs
  scale-flat sequential wake — µs-class because native cells don't
  spin up a Wasm instance or open a database per wake. (Empty-cell
  29–43µs claims did not reproduce with realistic 500B state:
  210–305µs same-cell baseline. We publish both.)
- **Sleeping footprint:** 2,253 B/cell resident at 1M cells
  (2.11 GiB total), 1,765 B/cell on disk, 0 errors — vs ~250KB for a
  resident WasmKeep actor. Different accounting (stub vs instance),
  but the order of magnitude is the point.
- **Rollback:** a failed turn (Err *or panic*) restores the pre-turn
  snapshot inside the vat — whole-turn atomicity, not storage-only
  transactions.
- **Durable write honesty:** per-object fsync p50 15–22ms on btrfs
  (363 ops/s @8 writers) is *worse* than WasmKeep/celld's ~2.3–2.7ms
  bucket-ack medians; batched group commit reaches 442 obj/s at
  2.3ms/obj. Sleep-to-btrfs at 35.1/s is our weakest measured number
  and is listed as such in LIMITATIONS.md.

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

Multi-node failover timing, EventLog scaling ceiling (matrix built,
runs pending on a quiet performance-governor machine), hardware
power-loss durability (proxy-tested only), and any number measured on
tmpfs as if it were disk. See [LIMITATIONS.md](../LIMITATIONS.md).

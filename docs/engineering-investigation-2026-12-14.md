# Sieveplate engineering investigation

**Date:** 2026-12-14
**Revision examined:** `e283dae` (`main`)
**Scope:** Repository, current tests and benchmark sources, latest GitHub CI and
heavy-benchmark runs, plus the execution environment available for this review.

## Executive assessment

Sieveplate has meaningful evidence for a single-host cell runtime: process
isolation tests, a 1M-cell create/evict/cold-restore exercise, a destructive
solar-fleet process-kill recovery demonstration, mesh tests, and current green
CI. Those establish useful mechanisms, not production readiness.

The three questions in the backlog remain open:

1. **Scale:** 1M-cell lifecycle/restore is demonstrated, but sustained,
   heterogeneous active-cell scheduling and large wake storms are not. The
   measured multi-vat path is still bounded by a single event-log writer.
2. **Trust:** ordinary process-kill recovery is demonstrated, but the code does
   not currently make a successful cell-turn acknowledgement equivalent to
   durable storage. Power-loss behavior, concurrent GC safety, and independent
   security review remain unproven.
3. **Economics:** current microbenchmarks are carefully scoped, but official
   Savina/YCSB/DeathStarBench runs and like-for-like managed-service comparisons
   are absent. The cost model is a scenario, not customer evidence.

**P0 implementation status:** persisted `Vat::turn` commits now wait for
`ContentStore::flush` and `EventLog::flush` before reporting success, and
persistence failure rolls the turn back. Immediate `ContentStore::put` syncs
the file and temporary, shard, object and root directories. GC is serialized
against CAS puts and flushes, and GC/compaction now fsync removed-directory
paths. This narrows the backlog's core API ambiguity, but it is not proof of
power-loss correctness: abrupt-machine loss, disk-full writes, interrupted
temporary-file/rename/directory states, and concurrent GC recovery still need
dedicated fault tests. The exact code paths are
`crates/sieveplate-core/src/vat.rs`, `crates/sieveplate-store/src/cas.rs`,
and `crates/sieveplate-store/src/eventlog.rs`.

## Evidence and measurement limits

- Latest `ci` and `heavy-benchmarks` runs on revision `e283dae` completed
  successfully. The heavy workflow ran its benchmark suite and destructive
  solar recovery job. This is CI evidence, not an independent replication.
- The repository benchmark report contains 100k memory/wake probes and a
  1M-cell destructive lifecycle/restore result. It explicitly says the 1M
  restore mismatch check was sampled, not exhaustive.
- The execution host exposes **one CPU**, about **2.9 GiB RAM**, an ext4
  `/dev/vdb` virtual block device reporting rotational, and no `/dev/kvm`.
  The underlying storage hardware is unknown. This is not a representative
  btrfs/NVMe/XFS/HDD comparison environment.
- `cargo test --workspace` completed successfully. A debug-profile full
  benchmark run also completed, but it is not comparable to the documented
  release results. Its 4 KiB CAS row mostly measures exists-hits after the
  first identical object.
- A new release-mode CAS harness measured unique 4 KiB deferred puts plus
  `flush()` on the available ext4 virtual block device. It ran 10 batches per
  setting. With only 10 samples, p95/p99 are the observed maximum, not
  statistically stable tail estimates. This is an environment-specific
  diagnostic, not power-loss evidence.
- The full release benchmark command was also attempted locally but the
  Wasmtime/Cranelift build was killed by the environment's memory limit.
  The store-only release harness did build and run; the latest GitHub release
  benchmark job passed.
- Benchmark values below are marked **repo-reported**, **measured here**,
  **estimate**, or **not demonstrated**. Estimates are models, not results.
- The supplied backlog's btrfs single-thread result (258 ops/s) differs from
  the repository benchmark appendix's unique-data put result (~89 ops/s,
  ~10 ms p50). Different operation definitions may explain it, but the raw
  run/configuration is needed before treating them as one series.

## Findings by backlog section

| # | Area | Finding and evidence status |
|---|---|---|
| 1 | Storage and durability | **Improved but incomplete.** CAS offers immediate and deferred APIs. Deferred writes are guaranteed after `flush`; immediate `put` syncs file and directories. Persisted vat turns now wait for CAS and event-log flushes and rollback on persistence failure. GC is serialized against puts/flushes and compaction fsyncs segment-directory deletion. Crash recovery still needs power-loss and interrupted-operation fault injection. Disk-full retry and multi-process event-log ownership remain open. |
| 2 | Million-cell scalability | **Partial.** Repo-reported: 341 B/cell awake at 100k; 352 B/cell asleep after redesign; 1M create/scale-to-zero/cold restore in ~63 s with sampled verification; 100k wake p50/p99 and 8-vat throughput are reported. This does not establish million heterogeneous live cells, sustained scheduling, populated queues/caps/timers, fairness, leaks, or complete verification. The 8-vat run is ~2.7x sequential and reports ~69k concurrent wakes/s and ~83k turns/s, with the single event-log writer as ceiling. |
| 3 | Distributed operation | **Messaging demonstrated; consistency absent.** Secure host communication, multi-hop routing, and three-runner demonstrations are implemented/tested. There is no demonstrated replicated state/log, persistent ownership, leader election, split-brain prevention, partition reconciliation, migration, or durable cross-host message delivery. Cell-level rollback is not multi-cell atomicity; no prepare/commit protocol or recovery coordinator is evidenced. |
| 4 | Security | **Mechanisms tested; independent assurance absent.** Capability enforcement, parent-boundary checks, jailed-process syscall denials, secure-link tests, identity rotation and corruption detection are represented in code/tests. No independent audit, systematic fuzzing of protocol/capability encodings, formal verification of this runtime, or complete cross-host authority review is present. The repo itself marks side channels and network denial-of-service as out of scope. The tests do not constitute an independent audit. |
| 5 | Jail/process isolation | **Functional, not optimized for pool economics.** The repo reports ~1.0–1.5 ms process spawn and ~70–90 µs first turn, depending on runner. No warm worker pool is present or benchmarked. Pool reuse would need an explicit security proof for state, credentials, capabilities and failure cleanup before performance claims. |
| 6 | Established benchmarks | **Not demonstrated.** The suite is an honest set of focused microbenchmarks, but no Savina, YCSB, or official DeathStarBench adapter/workload is in the repo. Rivet/Cloudflare figures in `BENCHMARKS.md` are cited external measurements, not matched reruns; persistence, hardware, networking, consistency and operational costs differ. No meaningful “x-times faster” conclusion follows. |
| 7 | Storage economics | **Model only for unique histories.** CAS deduplicates identical content, but there is no million-object unique-state/time-series storage benchmark. Lower-bound example below assumes one unique snapshot per cell and two event records (create+evict); filesystem metadata, directory/index overhead, backup copies and retained history are extra. |
| 8 | Cell evolution | **Basic snapshot versioning exists; migrations absent.** Hearth supports snapshots, branches, diffs and delta application. No population-scale schema/code migration, compatibility matrix, rollback-after-upgrade, or long-term event-log version migration test is evidenced. |
| 9 | Scheduling/time | **Basic event-driven timers; durable obligations not demonstrated.** Timer senses and reboot persistence exist as separate features. No reboot-safe durable timer queue, clock correction/drift policy, missed-deadline semantics, duplicate-firing prevention or long-duration timer test is evidenced. |
| 10 | AI-agent capabilities | **Underlying primitives only.** Cells/capabilities/transactions provide possible building blocks. No agent SDK, transactional outbox/idempotency layer, approval gates, bounded budget accounting, multi-agent recovery or measured agent economics is demonstrated. Cell isolation cannot ensure an agent reasons correctly. |
| 11 | OS/hardware | **Boot/build smoke, limited platform proof.** CI covers an Arch kernel/PID 1 QEMU path and a seL4/Microkit build+boot smoke. This environment has no KVM, so Firecracker/microVM launch is not measurable here. Real hardware, broad driver compatibility, block-error recovery and multi-core deployment are not established. |
| 12 | Operations/developer experience | **Useful early tools, production gaps.** CLI, tracing/metrics, a dashboard, store verification, configuration examples and CI are present. No complete backup/restore runbook, multi-host administration, SLO/alert suite, production upgrade/rollback procedure, SDK coverage or incident recovery playbook was found in the reviewed docs. |
| 13 | Reliability | **Short destructive/process-failure tests; long-duration claims absent.** Latest heavy CI passed a 1,000-asset SIGKILL/recover/resume exercise. The repo reports 100% restore for that workload and a 1M-cell sampled check. No 30/90-day run, VM power-cut, repeated machine failure, sustained GC, rolling-upgrade or real solar-site pilot evidence is present. |
| 14 | Privacy/governance | **Not demonstrated.** Transport encryption is not encryption at rest. Per-cell encryption/key rotation, crypto-shredding, GDPR deletion/export, consent change, backup deletion semantics and query privacy controls are not present as validated features. CAS deduplication makes deletion semantics a design issue, not just file removal. |
| 15 | Commercial validation | **Scenario modeling only.** The solar fleet and cloud cost appendix are useful hypotheses. No actual customer deployment, paid pilot, willingness-to-pay evidence, maintenance-cost data or validated pricing model is reported. |
| 16 | Documentation/credibility | **Material stale claims corrected in this checkout.** `README.md` had the old 766 B asleep-cell number, estimated redesign figures, a global-event-log-mutex claim, and an overbroad crash-consistency statement. `ARCHITECTURE.md` said WASM, identity rotation and mesh routing were absent despite current implementation/tests. Those statements have been updated; raw dataset publication and reproducible matched competitor data remain open. |
| 17 | Priority order | **Keep the P0 order.** First define and enforce durable acknowledgements, then make GC safe or maintenance-barrier-enforced, add interrupted-flush/rotation/compaction tests, shard/profile the event log, and define the absence (or semantics) of cross-cell atomicity. Next run heterogeneous active-cell and wake-storm measurements, then official benchmarks and independent security review. Distributed consensus and customer pilots depend on these foundations. |
| 18 | Decisive milestones | **No strict milestone is fully closed.** The 1M lifecycle test is meaningful partial evidence, not a sustained heterogeneous scheduler proof. Crash-safe concurrent durability, fair official benchmarks, independent audit, and paid production pilot are all outstanding. |

## Concrete estimates (not benchmark results)

### Unique-state storage floor

Decimal-to-binary conversion assumes 1,000,000 unique current snapshots,
one create and one evict record per cell, and the repository's reported
~234-byte event-record size. It excludes filesystem/CAS metadata, backup
copies, allocator/runtime memory and any additional versions.

| State per cell | Snapshot bytes (GiB) | + 2 event records/cell (GiB) | Lower bound |
|---:|---:|---:|---:|
| 4 KiB | 3.81 | 0.44 | 4.25 GiB |
| 16 KiB | 15.26 | 0.44 | 15.70 GiB |
| 64 KiB | 61.04 | 0.44 | 61.48 GiB |

Each *additional unique full snapshot* per cell adds the first column again.
At one new unique snapshot per cell per day, 365 days would therefore add
about 1.36 TiB of 4 KiB states (5.45 TiB at 16 KiB; 21.8 TiB at 64 KiB),
plus about 79.5 GiB of 234-byte event records, before filesystem overhead.
Compression/deltas/dedup may lower this; no workload data supports a tighter
estimate.

### Rotational disk and filesystem guesses

**HDD estimate, low confidence:** a consumer 7,200-RPM disk commonly incurs
roughly 6–15 ms for small durable random writes, implying about 70–165
single-thread durable operations/s before software, filesystem and metadata
costs. One million such operations would be roughly 1.7–4.0 hours. Parallel
group flush may improve batching but cannot be assigned a reliable multiplier
without the actual drive/controller/cache policy. Treat 100–300 objects/s as
a planning range, not a Sieveplate measurement.

No evidence here supports ranking ext4 against XFS or btrfs, or HDD against
NVMe. The btrfs numbers in the backlog and `BENCHMARKS.md` need their
workload/configuration reconciled first. The available ext4 virtual block
device is not a valid hardware comparison.

### Wake-storm bound

At the repo-reported 70k–83k event/turn operations per second, one million
serialized operations have an arithmetic floor of about 12–14 seconds; if a
wake requires two serialized records, about 24–29 seconds. This ignores
queueing, scheduler contention, state restore cost and tail effects, so it is
only a lower-bound illustration, not a latency prediction. No million-wake
storm result exists.

## Measurements from the available host

The reproducible command is
`cargo run --release -p sieveplate-store --example flush_batches`. It writes
unique 4 KiB objects, times the full put batch and `flush`, and reports
aggregate throughput. The batch-size run was:

| Batch | p50 ms | p95/p99 ms* | Objects/s |
|---:|---:|---:|---:|
| 10 | 6.724 | 13.775 | 1,316 |
| 50 | 8.005 | 9.859 | 6,173 |
| 100 | 10.975 | 11.955 | 9,021 |
| 500 | 42.757 | 45.016 | 11,645 |
| 1,000 | 95.407 | 98.883 | 10,558 |

With 1,000-object batches and concurrent producers:

| Producers | p50 ms | p95/p99 ms* | Objects/s |
|---:|---:|---:|---:|
| 1 | 100.444 | 116.733 | 9,824 |
| 2 | 98.859 | 130.588 | 9,825 |
| 4 | 135.619 | 161.529 | 7,040 |
| 8 | 132.064 | 163.229 | 7,372 |
| 16 | 128.893 | 136.522 | 7,700 |
| 32 | 129.035 | 140.774 | 7,642 |

*Ten samples per row; nearest-rank p95 and p99 are both the maximum.
Concurrency does not scale on this one-vCPU host; these data should not be
generalized to a real SSD/HDD or compared directly with btrfs. The benchmark
does not include the event log, and `flush()` success still does not simulate
device power loss.

The debug `sieve bench --suite all` run measured in-process turn p50/p95
82/140 µs, wake 139/185 µs, process spawn 3.565/3.922 ms, and hybrid-PQ
handshake 166/214 ms. The debug storage result was 59/63 µs for a mostly
already-existing 4 KiB object. These debug numbers are recorded for
environment context only; use the repo's release CI run for release claims.

## Implemented since the initial investigation

- Persistent transaction coordinator for prepare, commit, abort, recovery and
  idempotency keys.
- Persistent timer queue for reboot-safe deadlines and duplicate-firing keys.
- Cell migration registry for explicit version-to-version state transforms.
- Durable replication ownership/quorum ledger.
- Opt-in at-rest XChaCha20-Poly1305 envelope primitives.
- Runtime backup/restore CLI commands with a backup-v1 manifest.
- A `sieve bench --suite million` heterogeneous lifecycle probe.
- GC maintenance locking, directory fsync, and CAS pending-object protection.

These are code primitives and local tests, not proof of distributed consensus,
power-loss correctness, independent security assurance, a real customer
deployment or official benchmark equivalence.

## Run record and recommended next gate

The latest main-branch CI run and manual heavy-benchmark workflow at
`e283dae` were green. The checked-in benchmark suite does not produce the
hardware-class, heterogeneous-state or official competitor measurements
requested in the backlog. The new batch harness covers local CAS batches and
producer counts, but not every hardware class or filesystem. This review did
not invent missing measurements, dispatch new remote workflows, or claim an
independent audit.

Before a durable-production claim, retain the explicit API boundaries now
implemented, then add power-loss-style fault tests for CAS temporary files,
rename/directory sync, group commit, event-log rotation/compaction and
partially completed flushes. Repeat GC and compaction failure tests with
writers active, add disk-full/backpressure coverage, and define multi-process
event-log ownership. Only after these pass should the multi-million active
workload and cross-system competitive benchmarks be treated as decisive.

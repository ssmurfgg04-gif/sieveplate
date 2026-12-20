# GitHub workflows index

What each workflow does and when it runs. Triggers verified from the
workflow files on Dec 16 2026. Branch-specific workflows only run on
their named branches, which is most of the confusion in this list.

| Workflow | Runs when | What it does |
|---|---|---|
| `ci` | Push to main, validation-* and security-* branches, and every PR | Format check, clippy with warnings as errors, full workspace tests, plus the sandbox job (jail and adversarial tests). This is the main gate. |
| `release` | GitHub release published, or manual with a tag input | Builds `sieve` (sieveplate-ctl) on ubuntu-latest x86_64 and uploads `sieve-linux-x86_64.tar.gz` + sha256 to the release. Use this instead of local builds. |
| `durability` | Push to main, durability-hardening, validation-*, security-*, PRs, manual | Crash harness across ext4/xfs/btrfs loop volumes, dm-flakey power-loss simulation on ext4, release store and core tests. |
| `security` | Push to main, security-*, validation-*, PRs, manual, weekly Mondays | Cargo deny and audit checks (dependency licenses and advisories). |
| `os` | Push to main on OS paths, manual | Boots the real OS image in QEMU and asserts the milestone chain (boot, cell created, restored after reboot, network, package install, app run, clean shutdown). |
| `three-host-demo` | Push to main on fabric/ctl paths, manual | Three-runner mesh demo over the GitHub issue bus with sealed frames and signed receipts. |
| `bench-vs-linux` | Push to main on ctl paths, manual, weekly Mondays | Sieveplate bench suites vs stock Linux primitives on the same runner. Results in the job summary. |
| `standard-benches` | Push to bench-suites and validation-integration branches, manual (iteration count input) | Savina vs Akka/Erlang, YCSB-style workloads, gap rows, workerd counter, huge-page memory. Per-commit result CSVs committed to bench-results/. |
| `validation-benches` | Push to main, durability-hardening, validation-*, security-*, PRs, manual | Crash harness default filesystem, million-cells probe (100k and 1M), corrected storage bench, economics bench. |
| `validation-probes` | Push to validation-* and security-* branches, manual (cell count input, default 250k) | Population and wake-storm probes at configurable cell counts. |
| `vat-perf` | Push to validation-* branches, manual | Pinned vat performance baseline harness. |
| `rehearsal` | Push to main, validation-*, security-*, PRs | Seeded fault rehearsal runs (testkit). |
| `objstore-fencing` | Push to validation-* branches, manual | Object-storage tier fencing tests (MinIO-backed). |
| `eventlog-ab` | Push to fix-eventlog-compaction-scrub branch, manual | Event log A/B comparisons for that branch's work. |
| `heavy-benchmarks` | Manual only | Probe jobs, not gates: solar SIGKILL demo, sieve bench build, Savina compile-only attempt, DeathStarBench attempt. |
| `delta-ab` | Push to validation-delta-commit and validation-integration* branches, manual | Same-runner A/B against a fixed main commit: durable kv put latency by cell size and YCSB with delta commits. |
| `sharded-log-ab` | Push to validation-sharded-log and validation-integration* branches, manual | Same-runner A/B against a fixed main commit: durable and non-durable throughput at 1/2/4/8 vats with per-vat log shards. |
| `turn-profile` | Push to validation-turn-throughput and validation-integration* branches, manual | Savina at audit full / none vs a main build, plus a perf profile of where turn time goes. |
| `replay-bench` | Push to validation-wasm-replay and validation-integration* branches, manual | Deterministic-replay wasm cells: turns/s vs snapshot per turn, and recovery time by inputs since the last checkpoint. |
| `scale-ladder` | Manual only | Breaking-point ladder: 100k to 25M cells, single and bulk sleep paths, isolated jobs per scale with artifacts. Added Dec 2026. |
| `limit-hunt` | Manual only (inputs: start/max cells, disk cap GiB, rung timeout, batch cells, max cumulative, overall timeout) | Two jobs run in parallel via `tools/limit_hunt.py`, neither waits on the other. `simultaneous` runs doubling rungs from the start count (store deleted after each rung, stops at first cap/failure). `batch` starts immediately and runs batch-and-clear cycles counting cumulatively toward the target (store deleted after every batch). The disk cap (default 80 GiB, configurable) is an emergency kill mid-run (a live store cannot be deleted safely), RAM soft cap is 90% of MemTotal, per-rung and overall timeouts apply. Added Dec 2026. |

## Consolidation candidates (noted Dec 2026, not yet done)

- Four bench workflows overlap in purpose (bench-vs-linux,
  standard-benches, validation-benches, vat-perf). One bench entry
  point with suites would be easier to trust.
- Branch-only workflows (eventlog-ab, objstore-fencing, vat-perf,
  validation-probes) quietly stop running when their branches are
  deleted. Move or retire them at branch cleanup time.
- heavy-benchmarks probes are dispatch-only by design. Keep, but
  label clearly in the UI that they are probes, not gates.

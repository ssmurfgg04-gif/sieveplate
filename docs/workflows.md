# GitHub workflows index

What each workflow does and when it runs. Triggers checked against the
workflow files on Dec 22 2026 (35 workflows). Branch-specific workflows
only run on their named branches, which is most of the confusion in this
list. Every workflow pins its actions to commit SHAs and declares
`permissions: contents: read` unless a job needs more (noted below);
Dependabot keeps the pins current (`.github/dependabot.yml`).

## Gates (run on every PR)

| Workflow | Runs when | What it does |
|---|---|---|
| `ci` | Push to main, validation-* and security-* branches, and every PR | Format check, clippy with warnings as errors on the default members, cargo-nextest over the default members (`.config/nextest.toml`: 60 s slow-test warning, killed after 5 minutes), doc tests, the sandbox job (jail and adversarial tests) and the eBPF build. This is the main gate. |
| `durability` | Push to main, durability-hardening, validation-*, security-*, PRs, manual | Crash harness across ext4/xfs/btrfs loop volumes, dm-flakey power-loss simulation on ext4 (btrfs is marked experimental), release store and core tests, and the event log on a full 64 KiB tmpfs (no acknowledged record may be lost). |
| `security` | Push to main, security-*, validation-*, PRs, manual, weekly Mondays | cargo-deny and cargo-audit, the unsafe-block inventory against its budget, jail sandbox tests, clippy security lints. |
| `rehearsal` | Push to main, validation-*, security-*, PRs | Seeded fault rehearsal runs (testkit). |
| `validation-benches` | Push to main, durability-hardening, validation-*, security-*, PRs, manual | Crash harness on the runner's default filesystem, million-cells probe (100k and 1M), storage bench, economics bench. Results as artifacts. |
| `peripheral` | PRs and pushes to main that touch validate, the root `Cargo.toml` or `Cargo.lock`, or the nix flake; weekly Mondays; manual | Clippy and tests for the validation harness (outside the default members) and the nix flake check. |
| `platforms` | PRs and pushes to main that touch `platforms/`; pushes to main that touch the root `Cargo.toml` (releases); weekly Mondays; manual | The separate `platforms/` workspace: format, clippy, tests, cargo-deny and unsafe budget for the OS and microVM crates; boots the real OS image in QEMU and asserts the milestone chain (boot, cell created, restored after reboot, network, package install, app run, clean shutdown), once with the published runtime and once with this checkout's; builds and boots the seL4 smoke system. |
| `fuzz-smoke` | PRs that touch a fuzzed parser, weekly Sundays, manual | Seven cargo-fuzz targets (event log segment, snapshot manifest, compressed framing, network handshake, sealed frame, bus batch, Modbus response), each for a fixed time on its seed corpus. A crash fails the job and uploads the input. |
| `kits` | PRs and pushes to main that touch the kits, core, engine or ctl; manual | Builds a static `sieve` for Linux and macOS on x86-64 and ARM, packs the real wheels and npm packages, and on every platform follows both quick starts from a clean install, runs both test suites, and kills the host at random moments ten times over. Publishes nothing. |
| `tls` | PRs that touch the API, the S3 client or the certificates, manual | The storage contract over HTTPS against real MinIO (one, and a quorum of three), a MinIO that is not trusted, and what HTTPS costs. See [tls.md](tls.md). |

## Release and demos

| Workflow | Runs when | What it does |
|---|---|---|
| `release` | GitHub release published, or manual with a tag input | Builds `sieve` (sieveplate-ctl) on ubuntu-latest x86_64 and uploads `sieve-linux-x86_64.tar.gz` + sha256 to the release. Needs `contents: write`. |
| `kits-publish` | Manual, main only, with `publish kits <version>` typed in | Runs `kits`, then uploads its packages to PyPI (trusted publishing) and npm. Without the confirmation it uploads nothing. |
| `three-host-demo` | Push to main on fabric/ctl paths, manual | Three-runner mesh demo over the GitHub issue bus with sealed frames and signed receipts. Needs `issues: write`. |

## Benchmarks and probes (not gates)

| Workflow | Runs when | What it does |
|---|---|---|
| `fix-ab` | Push to bench-ab-* branches, manual (base commit input, default 8a0676b) | Same-runner A/B of a branch against a base commit: durable and fast turns by vats x senders, event log appends, storage bench, vat-perf. Five interleaved runs, medians in the job summary. Added Dec 21 for the review-fix stack. |
| `bench-vs-linux` | Push to main on ctl/engine/fabric/jail paths, manual, weekly Mondays | Sieveplate bench suites vs stock Linux primitives on the same runner. Results in the job summary. |
| `actor-comparison` | Push to bench/actor-* branches that touches the comparison, core, engine, fabric or store, manual (scale, passes and workloads inputs) | Same workloads on Sieveplate, Kameo, Ractor, Actix and Orleans (`comparisons/actors`): three runners each run every framework interleaved; a two-node job runs Sieveplate, Ractor, Kameo and Orleans in two containers. Summary and raw RESULT lines in the job log and artifacts; published numbers in `comparisons/actors/RESULTS.md`. |
| `actor-profile` | Push to prof/** branches, manual (workloads and implementations inputs) | `perf` CPU profiles of the actor-comparison workloads (Sieveplate, Kameo, Ractor) on one GitHub runner: `perf stat`, self and inclusive symbol tables, and caller chains of hot libc/kernel leaves (`tools/perf_callers.py`), printed in the job log. Added Dec 22 for the ring/mixed work. |
| `test-repeat` | Push to flake/** branches, manual (package, test target, run count and baseline commit inputs) | Runs one test binary many times on 6 runners (2 Linux, 2 Intel Mac, 2 Apple-chip Mac), alone and with twice as many copies as cores at once, for the commit under test and a baseline commit; failure counts per test in the job log and summary. Added Dec 22 to prove the quorum store flake fix; Macs added Dec 23 for the quorum contention fix. |
| `standard-benches` | Push to bench-suites and validation-integration* branches, manual (iteration count input) | Savina vs Akka/Erlang, YCSB-style workloads, gap rows, workerd counter, huge-page memory. Results as artifacts (no longer committed back to the repository). |
| `vat-perf` | Push to validation-* branches, manual | Pinned vat performance baseline (idle CPU, sleep rate, turns in flight) against 08e0cb4. |
| `validation-probes` | Push to validation-* and security-* branches, manual (cell count input, default 250k) | Population and wake-storm probes at configurable cell counts, fsync audit. |
| `objstore-fencing` | Push to validation-* branches, manual | Object-storage tier fencing tests (MinIO-backed). |
| `failover` | Push to failover-* branches, manual | Multi-node failover under durable load. |
| `delta-ab` | Push to validation-delta-commit and validation-integration* branches, manual | Same-runner A/B against a fixed main commit: durable kv put latency by cell size and YCSB with delta commits. |
| `sharded-log-ab` | Push to validation-sharded-log and validation-integration* branches, manual | Same-runner A/B against a fixed main commit: durable and non-durable throughput at 1/2/4/8 vats with per-vat log shards. |
| `replay-bench` | Push to validation-wasm-replay and validation-integration* branches, manual | Deterministic-replay wasm cells: turns/s vs snapshot per turn, and recovery time by inputs since the last checkpoint. |
| `heavy-benchmarks` | Manual only | Probe jobs: solar SIGKILL demo, sieve bench build, Savina compile-only attempt, DeathStarBench attempt. |
| `scale-ladder` | Manual only | Breaking-point ladder: 100k to 25M cells, single and bulk sleep paths, isolated jobs per scale with artifacts. |
| `limit-hunt` | Manual only (inputs: start/max cells, disk cap GiB, rung timeout, batch cells, max cumulative, overall timeout) | Two parallel jobs via `tools/limit_hunt.py`: doubling rungs (`simultaneous`) and batch-and-clear cycles (`batch`), with a disk cap, a RAM soft cap and timeouts. |
| `durable-crash-probe` | Manual only | Durable-turn crash probe. |
| `device-fleet-bench`, `device-fleet-compare`, `device-fleet-lifecycle-compare`, `device-fleet-lifecycle-harness`, `device-fleet-recovery`, `device-fleet-throughput` | Manual only | Device-fleet workloads (gateway, lifecycle, recovery, throughput) and their comparisons. |
| `solar-fleet-recovery-scale`, `solar-random-kill-loop` | Manual only | Solar-fleet recovery at scale and a random SIGKILL loop. |

## Retired Dec 21

`commit-ab`, `eventlog-ab`, `savina-ab` and `turn-profile` were one-off
A/B workflows for branches that have been merged; their results are kept
in the benchmark docs that cite them. `fix-ab` is the general replacement:
it takes the base commit as an input.

## Consolidation candidates (still open)

- Four bench workflows overlap in purpose (bench-vs-linux,
  standard-benches, validation-benches, vat-perf). One bench entry
  point with suites would be easier to trust.
- Branch-only workflows (objstore-fencing, vat-perf, validation-probes,
  delta-ab, sharded-log-ab, replay-bench) quietly stop running when their
  branches are deleted. Move or retire them at branch cleanup time.

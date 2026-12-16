# BASE — Baseline, CI inventory & machine specification (Workstream 0)

Repo: `/home/ryioshi/Projects/sieveplate-gpu` · Worktree: `/tmp/opencode/sieve-BASE` @ `4e05ce9`
Raw outputs: `docs/benchmark-sprint-2026-12-15/raw/base/` · No code changes in this workstream.

## 1. HEAD verification

| source | result |
|---|---|
| local `git log --oneline -3` | `4e05ce9 test: fix timer idempotency test's hidden now_ms dependency` / `3dcb1c8` / `1c74ce8` |
| local HEAD | `4e05ce9aaab920062ec69802512f1a00844ce679` |
| `git ls-remote https://github.com/ssmurfgg04-gif/sieveplate.git HEAD` | `4e05ce9aaab920062ec69802512f1a00844ce679 HEAD` |

Remote has **not** moved beyond the starting reference `4e05ce9`. Stayed on `4e05ce9` anyway, per protocol.

## 2. Machine specification

Raw: `raw/base/machine.json` (captured 2026-12-15 ~16:50 local, `captured_unix` inside).

| item | value |
|---|---|
| Hostname | `cachyos-x8664` |
| Kernel | `Linux cachyos-x8664 7.3.8-1-cachyos #1 SMP PREEMPT_DYNAMIC Mon, 07 Dec 2026 10:17:12 +0000 x86_64` |
| Distro | CachyOS Linux (`ID=cachyos`, `ID_LIKE=arch`, rolling) |
| CPU | Intel(R) Core(TM) i5-8350U CPU @ 1.70GHz, 4 cores/socket, 2 threads/core, 8 CPUs online, 6 MiB L3, max 3600 MHz / min 400 MHz |
| RAM | 15 GiB total (laptop 16 GB class); swap 15 GiB. At machine.json capture: 13 GiB used, 7.9 GiB swap used — heavy pressure from concurrent sprint builds |
| Disk | `nvme0n1 SAMSUNG MZVLB256HBHQ-00007` 238.5 GiB (Samsung PM981-family NVMe; exact model string as reported by `lsblk`) |
| Repo filesystem | `/home` on `/dev/nvme0n1p2[/@home]` **btrfs**, `rw,noatime,compress=zstd:1,ssd,discard=async,space_cache=v2,subvol=/@home` (235G, 74% used) |
| /tmp filesystem | **tmpfs** (RAM-backed), `rw,noatime,inode64,huge=advise` (7.8G, 57% used at capture). Bench temp roots live under `std::env::temp_dir()` = /tmp, so bench store/host dirs are tmpfs, NOT btrfs — fsync cost is understated vs repo-disk runs |
| CPU governor (cpu0) | **`powersave`** (available: `performance powersave`) |
| Turbo | `intel_pstate/no_turbo = 0` → turbo **enabled**. `scaling_cur_freq` cpu0 at capture 2,399,994 kHz |
| rustc / cargo | `rustc 1.100.1 (20ddd0171 2026-11-25) (Arch Linux rust 1:1.100.1-1)` / `cargo 1.100.1 (3acc79c0c 2026-11-05)` |
| Background load | Load average 9–12 during the baseline window (8 threads) — other sprint agents building/testing concurrently in sibling worktrees (`sieve-A/BC/DE/G`), plus a queued flock. **Absolute latencies today are pessimistic/contended; treat as same-machine relative readings, not clean-room numbers.** |

> **Governor warning:** `powersave` is active. Numbers from this run are **not comparable** to
> performance-governor runs — notably the prior multivat re-measure recorded in `BENCHMARKS.md`
> ("performance governor; 100k cells, multi-thread runtime"). Any cross-run delta below that
> mixes governor + load + code changes; it cannot be attributed to code alone.

## 3. Existing benchmark & CI inventory (before running anything)

### 3a. `sieve bench` suites (`crates/sieveplate-ctl/src/bench.rs`, CLI in `main.rs`)

Reproduce: `cargo run -p sieveplate-ctl --release -- bench --suite <suite> [--json out.json]`
(`sieve bench --suite all` in release-binary form.) Host temp root: `$TMPDIR/sieve-bench-<pid>`.

| suite arg | rows (n) | what it measures |
|---|---|---|
| `turns` (in `all`) | turn: call round-trip in-proc (2000) | request/reply between two actor cells, same process |
| `wake` (in `all`) | wake: scale-to-zero → wake cycle (200) | evict to CAS stub + restore-on-message, same process |
| `store` (in `all`) | store: put 4 KiB content-addressed (1000); store: get+verify 4 KiB (1000) | SHA-256 + write + rename; read + re-verify. Repeated same payload → exists-hit/dedup path |
| `cells` (in `all`) | cells: create (200); cells: scale-to-zero snapshot→CAS (200); kv: scan 1000 entries prefix (20) | template instantiation + cap wiring; serialize+persist+drop; prefix scan |
| `jail` (in `all`) | jail: process cell spawn fork+exec+seccomp+init (20); jail: first turn round-trip pipe-mediated (20) | real process isolation cost |
| `handshake` (in `all`) | handshake: SIEVE1 full hybrid-PQ + dual sig (50) | X25519+ML-KEM-768, Ed25519+ML-DSA-65 sign+verify, HKDF |
| `linux` (in `all`) | linux: UDS rt 64B (2000); TCP loopback rt 64B (2000); pipe rt 64B 2-pipes (2000); fork+exec /bin/true (50); SIEVE1 sealed rt 64B over UDS (2000) | standard Linux primitives, same process/machine/run — calibration rows |
| `all` | = turns+wake+store+cells+jail+handshake+linux (15 rows) | the headline suite |
| `million` | prints create/wake samples for N=100k then 1M (not a JSON row suite) | million-cell probe; destroys cells after |

`BENCHMARKS.md` honesty rule: in-process rows are not VM boot / network RTT / process exit.
Deferred-CAS diagnostic (separate): `cargo run -p sieveplate-store --release --example flush_batches`.

### 3b. GitHub workflows (`.github/workflows/`, all `ubuntu-latest` unless noted)

| workflow | triggers | what it measures/runs per run |
|---|---|---|
| `bench-vs-linux.yml` | push, schedule, workflow_dispatch | `cargo build --release -p sieveplate-ctl`; `./target/release/sieve bench --suite all --json bench.json`; step-summary + artifact upload. **This is the per-push same-runner re-measure quoted in BENCHMARKS.md.** |
| `heavy-benchmarks.yml` | **workflow_dispatch only** | Jobs in parallel: `sieve-bench` (bench all + linux json); `solar-demo` (1000-asset destructive SIGKILL/recover/resume + jail); `savina-attempt` (compile-only probe, §5); `deathstar-attempt` (hotelReservation compose up + `/hotels` probe). Attempt jobs are explicitly **not gates**. |
| `ci.yml` | push, PR | jobs: fmt check, clippy `-D warnings`, `cargo test --workspace`; jail+adversarial tests; ebpf senses (sudo, `--ignored`); seL4 (ubuntu-24.04); nix flake check |
| `durability.yml` | push, PR, dispatch | SIGKILL crash-harness loop-mounted ext4/xfs/btrfs; dm-flakey power-loss on ext4; `cargo test --release -p sieveplate-store` + `-p sieveplate-core` |
| `validation-benches.yml` | push, PR, dispatch | `storage_bench` (durable writes/flush batches/eventlog), `economics_bench`, `million_cells` (100k/1M), crash_harness on runner fs |
| `three-host-demo.yml` | push, dispatch | 3-host issue-bus demo (setup + hosts + verify jobs) |
| `os.yml` | push, dispatch | OS image build/boot smoke (`CELL-CREATED -> reboot -> CELL-RESTORED` per BENCHMARKS.md) |

CI numbers quoted in `BENCHMARKS.md` come from `bench-vs-linux.yml` / `heavy-benchmarks.yml`
re-measuring on the GitHub runner each run (different CPU, SHA-NI present) — not from this laptop.

## 4. Baseline results — measured today @ 4e05ce9

### 4a. `bench --suite all` — coordinator run, adopted as baseline

The coordinator started `cargo run -p sieveplate-ctl --release -- bench --suite all --json /tmp/opencode/sieve-bench-local-all.json`
in the shared repo before this workstream began. It was still building (cranelift/wasmtime rustc)
when checked; waited for process exit/JSON per protocol instead of re-running. JSON complete
(15 rows, `suite:"all"`, `timestamp_unix:1797341520`), copied raw to
`raw/base/bench-all-coordinator.json` (sha256 `82974ebf27819a45f62a634872a15f467278f26f738a363dd55fd0ed53ca2bad`, identical to source at copy time).
Binary provenance: `~/Projects/sieveplate-gpu/target/release/sieve` built at 16:31 from HEAD `4e05ce9`.
Caveat: this run executed under powersave governor + load 8–12 (sibling builds). Jail-spawn p50 is
anomalously low vs its p95 (128µs / 2760µs) — n=20, first-spawn/backoff skew under contention; reported as measured.

| benchmark | n | p50 (µs) | p95 (µs) | ops/sec |
|---|---|---|---|---|
| turn: call round-trip (in-proc) | 2000 | 43.0 | 53.0 | 22,549 |
| wake: scale-to-zero → wake cycle | 200 | 55.0 | 65.0 | — |
| store: put 4 KiB (content-addressed) | 1000 | 113.0 | 128.0 | 8,789 |
| store: get+verify 4 KiB | 1000 | 47.0 | 55.0 | 20,922 |
| cells: create (template instantiation) | 200 | 32.0 | 39.0 | — |
| cells: scale-to-zero (snapshot→CAS) | 200 | 112.0 | 154.0 | — |
| kv: scan 1000 entries (prefix) | 20 | 381.0 | 542.0 | — |
| jail: process cell spawn (fork+exec+seccomp+init) | 20 | 128.0 | 2,760.0 | — |
| jail: first turn round-trip (pipe-mediated, caps re-checked) | 20 | 116.0 | 153.0 | — |
| handshake: SIEVE1 full (hybrid PQ + dual signatures) | 50 | 9,179.0 | 13,243.0 | — |
| linux: UDS round-trip (64 B) | 2000 | 24.0 | 30.0 | 40,102 |
| linux: TCP loopback round-trip (64 B) | 2000 | 32.0 | 46.0 | 28,284 |
| linux: pipe round-trip (64 B, 2 pipes) | 2000 | 33.0 | 66.0 | — |
| linux: fork+exec /bin/true (wait) | 50 | 923.0 | 1,355.0 | — |
| linux: SIEVE1 sealed round-trip (64 B) | 2000 | 39.0 | 52.0 | 24,093 |

### 4b. `bench --suite linux` ×2 (same-machine repeatability)

Binary: coordinator-built `~/Projects/sieveplate-gpu/target/release/sieve` @ `4e05ce9` (no rebuild —
same HEAD/binary as §4a; worktree `/tmp/opencode/sieve-BASE` created @ `4e05ce9` for source/tests).
Held under `flock -w 3600 /tmp/opencode/sievebench.lock` (queued behind sibling agents' flock runs;
acquired cleanly, loadavg 5.20/3.12/4.08 just after).

Exact commands (recorded in each `.log`):
- Run 1: `/home/ryioshi/Projects/sieveplate-gpu/target/release/sieve bench --suite linux --json …/raw/base/bench-linux-1.json` — EXIT=0, WALL_S=1.142
- Run 2: same with `bench-linux-2.json` — EXIT=0, WALL_S=1.239

| benchmark | n | run1 p50/p95 (µs) | run2 p50/p95 (µs) | Δp50 run2 vs run1 |
|---|---|---|---|---|
| linux: UDS round-trip (64 B) | 2000 | 43 / 60 | 52 / 71 | +20.9% |
| linux: TCP loopback round-trip (64 B) | 2000 | 38 / 69 | 77 / 162 | +102.6% |
| linux: pipe round-trip (64 B, 2 pipes) | 2000 | 149 / 231 | 154 / 232 | +3.4% |
| linux: fork+exec /bin/true (wait) | 50 | 1849 / 2207 | 1732 / 1977 | −6.3% |
| linux: SIEVE1 sealed round-trip (64 B) | 2000 | 107 / 162 | 101 / 158 | −5.6% |

Repeatability verdict: **poor-to-moderate under sprint conditions.** Pipe/fork+exec/sealed repeat
within ±7%, but UDS drifts +21% and TCP loopback p50 **doubles** (+103%, p95 69→162µs) between
back-to-back runs. This is a measurement-environment finding (powersave governor ramping,
sibling builds outside the flock still consuming CPU, swap pressure), not a code claim.

Cross-check vs §4a linux rows inside `--suite all` (earlier, also contended): standalone run1 is
slower across the board — UDS 43 vs 24µs, pipe 149 vs 33µs, fork+exec 1849 vs 923µs, sealed
107 vs 39µs. The linux primitives themselves moved ~2–4× between the two measurement windows,
which bounds how much weight any single absolute number today can carry. Sealed/raw-UDS ratio
within run1 is 107/43 ≈ 2.5× (vs ~12× quoted in BENCHMARKS.md from calmer conditions) — again
an environment artifact: both rows inflate, crypto is CPU-bound and ramps differently.

## 5. CI-equivalent locally — COMPLETED after cutoff (addendum)

> The first final summary (sent at coordinator wrap-up) reported this section as
> "NOT YET MEASURED" because the relaunch was still queued inside `flock` at that moment.
> The queued run then acquired the lock and completed; this addendum supersedes that
> statement with the measured result. Original cutoff state is preserved in the history
> note below for auditability.

**Result: EXIT=0, 59 passed / 0 failed (4 suites), wall 111.7s under flock.**
Scope: `cargo test --release -p sieveplate-store -p sieveplate-core` (the `durability.yml`
store-tests job equivalent) from worktree `/tmp/opencode/sieve-BASE` @ `4e05ce9`,
`CARGO_TARGET_DIR=/tmp/opencode/sieve-target-BASE`, script `/tmp/opencode/run-base-tests.py`.
Raw: `raw/base/cargo-test-store-core.log` (7732 B) + `cargo-test-store-core-summary.json`.

| suite | result |
|---|---|
| (4 suites: 18 tests + 41 tests + 0 + 0) | 18 passed; 41 passed; 0; 0 — **total 59 passed, 0 failed, 0 ignored** |

Honest scope limits: this is **not** full `cargo test --workspace` (the `ci.yml` check job),
not the ctl integration tests, and not fmt/clippy. It covers exactly the store+core release
unit tests (`durability.yml` "store unit tests (release)" job). Sibling workstreams' ctl
test subsets under the same lock are reported in their own notes, not double-counted here.

History: 1st launch (~17:04, `sh_27a185a1…`) queued on flock, exited 1 at 17:25 empty
(cargo never started; G/A siblings starved the queue). Relaunch 18:26 EAT
(`sh_27a4fa2c…`) queued, still pending at coordinator wrap-up, then acquired the lock,
ran 111.7s, EXIT=0 — reported here via background-completion notification.

## 6. Reconciliation vs prior multivat @e283dae

Prior numbers (coordinator brief, from CortexM; cf. `BENCHMARKS.md` "multi-vat re-measure" paragraph
on the writer-thread tree, performance governor): N=100k, 1-vat create 34.5k/s, wake 21k/s
p50 41–43µs, 8-vat wake concurrent 62k/s, RSS 79MB.

| comparison | prior @e283dae | today @4e05ce9 (this run) | reading |
|---|---|---|---|
| create | 34.5k ops/s ≈ 29µs/op throughput (BENCHMARKS wording: sequential create 34.5k/s) | cells:create p50 32µs (n=200, bench suite) | Same order. Different instruments (100k throughput probe vs 200-sample latency bench) and different governor/load — no regression claim either way |
| wake (1-vat) | p50 41–43µs; BENCHMARKS also records scale-to-zero 21k/s | wake cycle p50 55µs p95 65µs (n=200, includes evict+restore) | ~30% higher p50 today, fully confounded by powersave + load 9–12 + durability-before-ack path (below). Not attributable to a single commit |
| 8-vat wake concurrent | 62k ops/s, p50 248µs (BENCHMARKS) | **not measured today** — `bench --suite all` is single-vat (`vats:["core"]`); multivat probe is other workstreams' scope | No comparison made |
| RSS @100k | 79MB (brief) | not measured today (no 100k probe in suite all) | No comparison made |

Commit deltas `e283dae..4e05ce9` (25 commits) that could plausibly move create/wake/store rows:
- **Already before e283dae** (so NOT deltas): writer-thread EventLog `2ad318b`, deferred-CAS group commit `c9e116f` — verified ancestors of `e283dae`.
- `52ea5a8` fire-and-forget EventLog append (bounded queue/provisional records) — removes per-append rendezvous that the e283dae-era note blamed for the ceiling; would tend to *raise* throughput, but today is masked by governor/load.
- `04e54da` durability-before-acknowledgement on every path + `44c64ab` durable CAS/GC boundaries + `4577d12` put-verify-repair + segment dir fsync — adds flush/wait on ack paths; tends to raise wake/turn latency vs e283dae.
- `b252760` content-hash verification on existing objects; serialize flushes — store put/get rows gain a verify hash.
- `b62d2d6` zstd compression framing + chunk dedup — store/snapshot path cost changed (CPU vs bytes tradeoff).
- `a21ca69` read-back verification after fsync — puts pay a re-read+hash on the durable path.
- `7063d16` durable timers, `3e3666f` cell relocation/migrations, `3259520` snapshot replication, `1fc14db` 2PC, `a124848` outbox — new subsystems; should not touch the hot create/wake bench path unless enabled, listed for completeness.
- `e48fed8` eventlog power-loss repair, `3cae68f`/`ab897ae` powerloss harness fixes — correctness, not hot-path latency.

Net: today-vs-e283dae gaps are explained (in sign) by powersave+contention pushing latencies up and
durability-before-ack pushing wake/store up, against fire-and-forget append pushing throughput up.
No clean per-commit attribution is possible from these two runs; a performance-governor, idle-machine
re-run of the multivat probe at both SHAs would be needed for that.

## 7. Established universal suites — Savina & DeathStarBench (follow-up)

These are the external suites the repo's `heavy-benchmarks.yml` *attempts*; they are dispatch-only
probe jobs, explicitly not gates. Neither measures Sieveplate today (no Sieveplate adapter exists
in either suite) — running them locally can only (a) verify the upstream/mirror state and
(b) produce upstream-framework numbers that must not be presented as Sieveplate numbers.
Raw: `raw/base/savina-attempt.log`, `savina_rice_https_head.log`, `savina_scala_central_head.log`,
`deathstar-attempt.log`.

### 7a. Savina (actor benchmark suite)

| item | value |
|---|---|
| Upstream | `github.com/shamsimam/savina` @ `52e546959a57670cdba7a88f0a030b53cfdb16d6` (cloned shallow to `/tmp/opencode/savina-BASE`; `git ls-remote` verified) |
| Origin | Rice Habanero (Shams Imam / Vivek Sarkar), AGERE! 2014. Scala 2.11.0, Java 8, Maven |
| What it measures | 30 workload suites (`apsp, astar, banking, barber, big, bitonicsort, bndbuffer, chameneos, cigsmok, concdict, concsll, count, facloc, fib, filterbank, fjcreate, fjthrput, logmap, nqueenk, philosopher, pingpong, piprecision, quicksort, radixsort, recmatmul, sieve, sor, threadring, trapezoid, uct`), each implemented per actor library: Akka 2.3.2, Scala actors, Scalaz, Lift, Jumi, Jetlang, GPars, FunctionalJava, Habanero (selector/actor variants). Compute-bound actor message-passing patterns. **No Erlang adapter** (0 `erlang` mentions in sources) despite Erlang being the usual reference point for actor throughput claims. |
| CI status in repo | `savina-attempt` job: **compile only** (`mvn -q -DskipTests compile`), not a run. History: originally failed on Maven 3.8+ http-blocker (`efe2d52` mirrors dead-HTTP repos to live HTTPS homes: `scala-tools.org`→Maven Central, Rice habanero `http://`→`https://www.cs.rice.edu/~vs3/hjlib/code/maven-repo`). `docs/durability-hardening-2026-12-15.md` §7 records the mirror fix validated with Maven 3.9.9 `dependency:resolve` on the maintainer's machine — i.e. deps resolve, but no Sieveplate numbers result. |
| Run attempt here | **Cannot run — missing toolchain.** Exact failing commands in `raw/base/savina-attempt.log`: `mvn …` → `mvn: command not found` (EXIT=127); `java -version` → `java: command not found` (EXIT=127). No JDK/Maven/Scala anywhere on this machine (`/usr/lib/jvm`, sdkman, /opt, nix store all empty; `javac/scala/nix/podman` absent). |
| Mirror liveness re-verified today | Rice habanero jar over HTTPS: `curl -fsSI …/habanero-java-lib-0.1.3.jar` → HTTP 200 (`savina_rice_https_head.log`). Scala 2.11.0 on Central: HTTP 200 (`savina_scala_central_head.log`). The `efe2d52` mirror claim holds up today; the blocker here is purely the absent JDK/Maven and the absent Sieveplate adapter. |
| Name-collision warning | Savina's `sieve` workload (`SieveScalazActorBenchmark`, prime-filter producer/filter actors) is a 2014 Scalaz benchmark — **unrelated** to Sieveplate (Rust, 2026). Do not cite Savina "Sieve" numbers as Sieveplate numbers. |

Workload comparability (for any future Akka-vs-Sieveplate claim): Savina workloads are
fan-out/message-pattern patterns (e.g. `pingpong` 2-actor ping-pong, `threadring` token ring,
`sieve` producer→prime-filter pipeline, `banking` accounts/transactions) at researcher-chosen
actor counts in a single JVM process. Sieveplate's `turn: call round-trip` is a single
request/reply between two in-proc cells. The only defensible future comparison would be a new
Savina-style adapter for Sieveplate running e.g. pingpong/threadring at matched actor counts —
that adapter does not exist, and no Akka/Erlang numbers are quoted here because none were
measured (published Savina/Akka figures from the 2014 paper are on 2014 hardware/JVMs and are
not comparable to a 2026 laptop i5-8350U run).

### 7b. DeathStarBench (hotelReservation)

| item | value |
|---|---|
| Upstream | `github.com/delimitrou/DeathStarBench` @ `6ecb09706140f8730b5385c08f1386c654c3c526` (sparse-cloned `hotelReservation/` to `/tmp/opencode/deathstar-BASE`; `git ls-remote` verified) |
| What it is | Microservice benchmark: `hotelReservation/docker-compose.yml` defines **24 services** — 9 Go services sharing `deathstarbench/hotel-reservation:latest` (frontend :5000, profile, search, geo, rate, recommendation, user, reservation + review/attractions single-node builds), Consul, Jaeger, 4× memcached, 8× MongoDB 5.0. CI probes `GET /hotels?inDate=…&outDate=…&lat=…&lon=…` on the frontend. |
| CI status in repo | `deathstar-attempt` job: `docker compose config -q` → `docker compose up -d` (900s timeout) → sleep 30 → curl `/hotels`. Recorded **success** on GitHub runners (`docs/durability-hardening-2026-12-15.md`: heavy-benchmarks #7 deathstar green). It benchmarks the upstream Go/Mongo/memcached graph — Sieveplate is not in the serving path. |
| Run attempt here | **Cannot run — no container runtime.** Exact failing command in `raw/base/deathstar-attempt.log`: `docker compose -f hotelReservation/docker-compose.yml config -q` → `docker: command not found` (EXIT=127). `podman`/`nerdctl` also absent. Even the config-validation step of CI is not reproducible on this machine without installing Docker. There is no runnable subset without the full 24-service graph (frontend depends on consul + all backends; `wrk`-style load generation is a further step not in CI). |
| Sieveplate relevance | None measurable today. DeathStarBench numbers (throughput/latency of the hotelReservation graph under load) would characterize the upstream Go services, not Sieveplate. A Sieveplate comparison would require re-implementing a service (e.g. frontend) on Sieveplate cells — not present in this repo (no DeathStar adapter; cf. `docs/engineering-investigation-2026-12-14.md` row 6: "no Savina, YCSB, or official DeathStarBench adapter/workload is in the repo"). |

### 7c. Bottom line on universal suites

Savina: upstream alive, mirrors fixed (`efe2d52` verified live today), but (1) no JDK/Maven on
this machine, (2) no Sieveplate adapter — a compile+run would measure Akka/Scalaz/etc., not
Sieveplate. DeathStarBench: upstream alive, CI green on runners, but (1) no Docker here,
(2) full 24-service graph required, (3) Sieveplate not in the path. Both brokenness findings are
recorded verbatim in `raw/base/` rather than papered over. Any future "vs Akka/Erlang" claim
needs an adapter + matched workloads; nothing in this run supports such a claim.

## 8. Raw file index

- `raw/base/machine.json`
- `raw/base/bench-all-coordinator.json` (coordinator `bench --suite all`, adopted)
- `raw/base/bench-linux-1.json/.log`, `bench-linux-2.json/.log` (flock-held, EXIT=0 ×2)
- `raw/base/savina-attempt.log`, `savina_rice_https_head.log`, `savina_scala_central_head.log`
- `raw/base/deathstar-attempt.log`
- `raw/base/cargo-test-store-core.log` + `cargo-test-store-core-summary.json` (59 passed / 0 failed; see §5 addendum)

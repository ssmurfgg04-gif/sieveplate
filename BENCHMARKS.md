# Benchmarks — what every number actually measures

> Rule for this document, learned the hard way: **a benchmark may claim
> only what it measures.** In-process message passing is not a VM boot.
> Evicting an actor is not a process exit. Nothing here is compared
> against a different kind of cost.

Environment: release build, Linux x86-64, one containerized cloud core.
Reproduce: `cargo run -p sieveplate-ctl --release -- bench --suite all`.

> **Dec 21 update.** The review fixes (event log write and fsync
> failures, content-store fsync handling, group-commit error routing) were
> measured against main before them on two GitHub runners: nothing got
> slower, durable turns are 2–23% faster and sleep rate about 2x. Tables:
> [docs/benchmarks-review-fixes-2026-12-21.md](docs/benchmarks-review-fixes-2026-12-21.md).

> **Dec 16 update.** Sections below are dated and kept as measured. The
> latest numbers (all validation branches merged on main: Savina vs Akka
> and Erlang with audit on and off, durable vats x senders A/B, delta
> commits, replay cells, and a 100k to 25M cell ladder on GitHub runners)
> are in [docs/benchmarks-standard-2026-12-15.md](docs/benchmarks-standard-2026-12-15.md),
> section "Integration". The "no state replication, no consensus" note
> under "Distributed and security status" is out of date: replication,
> lease fencing over an object store and a quorum (Paxos) mode now exist,
> see [docs/durability-tiers-and-fencing.md](docs/durability-tiers-and-fencing.md).

## Results

| benchmark | n | p50 | p95 | what it measures |
|---|---|---|---|---|
| turn: call round-trip (in-proc) | 2000 | 15 µs | 23 µs | one request/reply between two actor cells in the same host, same process |
| wake: scale-to-zero → wake cycle | 200 | 29 µs | 34 µs | actor eviction to CAS stub + restore-on-message **within the same process** |
| store: put 4 KiB | 1000 | 3 µs | 3 µs | SHA-256 + write + hash-file rename, local disk, warm cache |
| store: get + verify 4 KiB | 1000 | 5 µs | 6 µs | read + SHA-256 re-verify |
| cells: create | 200 | 20 µs | 27 µs | template instantiation + cap table wiring (in-proc) |
| cells: scale-to-zero (snapshot→CAS) | 200 | 23 µs | 35 µs | serialize + persist + drop from memory (in-proc) |
| **jail: process cell spawn** | 20 | **1.14 ms** | 1.36 ms | REAL `fork+exec`, environment wiped, seccomp filter applied, Landlock attempted, worker init handshake |
| **jail: first turn round-trip** | 20 | **71 µs** | 84 µs | envelope through length-prefixed pipe, handled in the jailed process, capability re-check at the parent, reply back |
| **handshake: SIEVE1 full** | 50 | **3.6 ms** | 5.3 ms | complete secure-link handshake: X25519 DH + ML-KEM-768 encapsulation, Ed25519 + ML-DSA-65 dual signature generation AND verification, HKDF key schedule |
| **wasm: turn (WASI cell)** | 2 ticks | **2.1 ms** | 2.1 ms | ONE message into a Wasmtime WASI cell: fresh instance per turn + state re-materialization + JSON stdin/stdout + CAS persist. Instance creation dominates; thread cells are the low-latency path (µs) |


## sieveplate vs standard Linux — same machine, same run (`--suite linux`)

The `linux` suite measures STANDARD Linux primitives in the same process
as the sieveplate rows, on the same core, in the same run. Nothing is
compared across machines, and no row claims to equal another row's cost
category — the point is calibration, not victory:

| benchmark | n | p50 | what it is |
|---|---|---|---|
| linux: UDS round-trip (64 B) | 2000 | ~22 µs | Unix domain socket, echo server task |
| linux: TCP loopback round-trip (64 B) | 2000 | ~29 µs | loopback TCP, same payload |
| linux: pipe round-trip (64 B, 2 pipes) | 2000 | ~13 µs | two OS pipes + a blocking thread — the cheapest kernel-mediated IPC |
| linux: fork+exec /bin/true (wait) | 50 | ~275 µs | the floor for ANY process-based isolation |
| linux: SIEVE1 sealed round-trip (64 B) | 2000 | ~277 µs | the SAME UDS path but each frame sealed: ChaCha20-Poly1305 seal + open, per-direction nonces, sequence replay check |

Reading these honestly:

- The in-proc cell turn (15 µs) is **not** OS-mediated; the pipe row is
  shown only to calibrate what the kernel's cheapest IPC costs.
- A process cell (`jail` rows, ~1.1 ms spawn / ~71 µs turn) sits close to
  the fork+exec floor (~275 µs on the runner) plus seccomp/Landlock setup
  and the mediated-pipe protocol — isolation is paid for where it is used.
- The SIEVE1 sealed round-trip (~277 µs) vs raw UDS (~22 µs) is what
  hybrid post-quantum confidentiality costs per message at 64 B — about
  12× on this machine. When a link does not need it, that is a real
  reason not to have it; sieveplate always has it (no plaintext mode).
- CI re-measures all of this on `ubuntu-latest` on every run of
  `bench-vs-linux.yml` — the numbers above are from a dev container, the
  workflow's step summary is the runner's own fresh measurement.

Reproduce locally: `cargo run -p sieveplate-ctl --release -- bench --suite linux --json out.json`.

Mesh note (measured in tests, not a benchmark suite): a 3-host line
converges in triggered announcements (link-up/down events only — no
periodic timer) and reroutes around a dead relay within a few
announcement rounds; delivery across 2 hops costs two additional
loopback forwards per direction. See `crates/sieveplate-ctl/tests/mesh.rs`.

The `jail` and `handshake` rows exist because the in-process rows say
nothing about them. A process spawn costs ~55× a cell create; a
cross-process turn costs ~5× an in-process turn; a hybrid-PQ handshake
costs ~240× an unencrypted connect. Those are the prices of the
guarantees, measured, not hidden.

## Latest GitHub-runner measurement (bench-vs-linux.yml, ubuntu-latest)

The CI workflow re-measures everything on the actual runner each run —
these are the numbers from the latest green run, quoted verbatim:

| benchmark | n | p50 | p95 |
|---|---|---|---|
| turn: call round-trip (in-proc) | 2000 | 14 µs | 40 µs |
| wake: scale-to-zero → wake | 200 | 48 µs | 62 µs |
| store: put 4 KiB | 1000 | 4 µs | 5 µs |
| store: get + verify 4 KiB | 1000 | 10 µs | 10 µs |
| jail: process cell spawn | 20 | 1.90 ms | 2.02 ms |
| jail: first turn round-trip | 20 | 88 µs | 98 µs |
| handshake: SIEVE1 full (hybrid PQ) | 50 | 4.18 ms | 5.55 ms |
| linux: UDS round-trip (64 B) | 2000 | 31 µs | 41 µs |
| linux: TCP loopback round-trip | 2000 | 50 µs | 63 µs |
| linux: pipe round-trip | 2000 | 27 µs | 44 µs |
| linux: fork+exec /bin/true | 50 | 523 µs | 613 µs |

## What these numbers do NOT measure

- **VM boot.** No Firecracker/Unikraft boot is benchmarked (no KVM in the
  measurement environment). MicroVM cell templates are config-tested, and
  launch refuses to run without KVM rather than faking it.
- **Network RTT.** `handshake` and `turn` rows run over in-memory duplex
  or loopback sockets; add real wire latency for cross-host numbers.
- **seL4/Microkit cells.** The seL4 port target has its own CI job
  (build + QEMU boot smoke); it publishes no latency numbers.
- **Throughput at saturation.** Rows are latency under light load.
- **eBPF sense path.** Loading and packet delivery are functional-tested
  (as root in CI), not benchmarked here.

### Deferred CAS flush batches

Run `cargo run -p sieveplate-store --release --example flush_batches` to
measure complete 4 KiB unique-object batches at 10, 50, 100, 500 and 1,000
objects, followed by 1,000-object batches with 1, 2, 4, 8, 16 and 32
concurrent writers. Each sample includes `put_deferred()` calls and the
following `flush()` (file syncs plus directory syncs); the example reports
p50/p95/p99 over 10 repetitions and aggregate object throughput. Results
depend on the filesystem, device, kernel, cache policy and available CPU.
This is a local diagnostic, not a cross-filesystem comparison or power-loss
test.

## Against the original spec's targets

The spec set millisecond-class cell lifecycle and scale-to-zero < 10 ms.
The in-process rows meet those targets. That statement is now scoped
exactly: **in-process**. Process-isolated cells are ~1 ms to spawn (still
under the millisecond-class target on this hardware) and true VM cells
are gated on hardware we do not claim to have benchmarked.

## Historical note

An earlier revision of this document compared the 15 µs in-process turn
against a 176 ms Firecracker boot and printed "beats the spec by
30–550×". That comparison was invalid — an actor message-passing RTT and
a VM boot are different cost categories — and the claim was removed. The
correct comparison for isolation costs is now in the table above, measured
in this repo instead of imported from a different one.

## External comparisons & scale proofs (2026-12-14)

Added after the first end-to-end OS persistence proof (`os.yml`
`CELL-CREATED -> reboot -> CELL-RESTORED`, green) and the solar-fleet
destructive test. Local = i5-8350U laptop; runner = GitHub
`ubuntu-latest`. Categories matter: in-process rows are not
network/distributed rows (see the honesty rule at the top).

### GitHub runner measurement (`heavy-benchmarks`, ubuntu-latest)

| benchmark | n | p50 | p95 |
|---|---|---|---|
| turn: call round-trip (in-proc) | 2000 | 4 µs | 15 µs |
| wake: scale-to-zero → wake cycle | 200 | 10 µs | 11 µs |
| store: put 4 KiB (exists-hit) | 1000 | 3 µs | 3 µs |
| store: get+verify 4 KiB | 1000 | 4 µs | 4 µs |
| jail: process cell spawn | 20 | 1.02 ms | 1.24 ms |
| jail: first turn round-trip | 20 | 70 µs | 92 µs |
| handshake: SIEVE1 full (hybrid PQ) | 50 | 2.88 ms | 4.63 ms |
| linux: UDS round-trip (64 B) | 2000 | 7 µs | 10 µs |
| linux: fork+exec /bin/true | 50 | 319 µs | 452 µs |
| linux: SIEVE1 sealed round-trip (64 B) | 2000 | 17 µs | 34 µs |

The runner CPU has SHA-NI (store exists-hit path is hash+stat only);
the laptop i5-8350U has AVX2 but no SHA-NI, hence its 18-21 µs there.

### Vs Rivet Actors and Cloudflare Durable Objects (published, 2026-11-05)

Rivet's vendor benchmark (3x Azure L8as_v5, DO in IAD/EWR) measured:
create 4.30 ms (Rivet) / 222 ms named-id (DO); wake-after-sleep 6.26 ms /
49 ms read; warm round trip 0.45 ms / 11 ms; durable write round trip
1.24 ms / 30 ms; scan 1000 rows 1.07 ms / 12 ms. Sieveplate local
in-process equivalents: create 16 µs (bench) / 5.3 µs sequential probe,
wake 25-31 µs, warm turn 9-11 µs external, kv scan 285 µs/1000 entries.
These are locality statements (same process vs distributed/quorum/
network), not like-for-like speedups. The one durability-class local
row is unique-data CAS put on btrfs: p50 ~10 ms single-threaded
(fsync-bound, ~89/s sequential; concurrent and group-commit numbers in
the store crate tests), vs Rivet's 1.24 ms quorum round trip and DO's
30 ms — single-node fsync granularity dominates that row.

### Million-cell probe (measured 100k, destructive cycle at 1M)

Create 5.3 µs/cell (current-thread); awake RSS 341 B/cell (within-
capacity marginal ~96 B/cell); asleep after the single-map
live/stub redesign 352 B/cell (was 766 B with dual maps); disk
468 B/cell for create+evict event records (CAS deduplicates identical
snapshots). Wake-all at 100k: p50 18 µs current-thread / 29 µs
multi-thread, p95 35/47 µs, p99 47/86 µs. One million cells:
create 27.9 µs/cell, scale-to-zero 31.1 µs/cell, SIGKILL, cold restore
of all 1M from manifest in 62.8 µs/cell (~63 s total), 0 mismatches on
sampled verification. Multi-vat (8 vats, 100k): concurrent wake
69k ops/s, concurrent turns 83k ops/s at p50 90-109 µs — the global
event-log writer is the cross-vat serialization ceiling (~70-83k
records/s) even with the writer-thread design.

### Solar fleet workload (1,000 independently governed assets)

Each asset is one kv cell (lifecycle, maintenance history,
transactions) checkpointed to CAS every 5 simulated days with an
atomic manifest. Local destructive run: SIGKILL after the day-10
checkpoint -> 1000/1000 restored, mismatches=0 -> resumed
deterministically to day 30 (501,192 turns, final totals verify
mismatches=0). A kill during checkpointing exposed (and we fixed) a
torn event-log tail bricking restart; log open now truncates a torn
final record and replays to the last good chain record. GC of the
demo root by manifest reachability plus log compaction shrinks it
from 7.57 GB to 20.6 MB (502,192 superseded snapshot objects freed).

### Cost model at fleet scale (modelled, sources in commit history)

Workload: 1,000 assets (~5 MWp fleet), 5-minute SCADA telemetry =
8.64M turns/month. Cloudflare Durable Objects (Paid plan): $5/mo
floor incl. 1M requests + 400k GB-s + 5 GB storage; 8.64M requests
cost ~$1.15 beyond included, duration/storage within included tiers
at this volume -> ~$6.15/mo; ~$18/mo at 30 s telemetry; ~$96/mo at
5 s telemetry (requests + duration scale linearly). Conventional
Lambda + HTTP API + DynamoDB at 5-minute telemetry models to
~$21-43/mo. Sieveplate on one small VM is a flat ~$5-10/mo with
measured in-process capacity ~97k turns/s/core (148k/s on the runner
above), i.e. marginal cost per turn ~0 until CPU saturation. DO and
Lambda numbers buy managed replication/durability this single-node
runtime does not provide; the comparison is unit economics and
latency semantics, not managed-service equivalence.

## Scale & durability proofs (2026-12-14)

This section adds measured scale and durability numbers on top of the
external comparisons above. It does not restate them: the Rivet Actors /
Cloudflare Durable Objects published comparison is in
[External comparisons & scale proofs](#external-comparisons--scale-proofs-2026-12-14)
above and is cross-referenced, not duplicated, here. Honesty rule
(applies to every row below): each number claims only what its row
says it measures. In-process create/wake/schedule rows are not network
or distributed rows; a single-node fsync-bound CAS put is not a quorum
write; categories differ across those rows and they are not ranked
against each other.

### Million-cell scale (100k measured; 1M destructive cycle)

Minimal counter cells on the local i5-8350U, release build. The 100k
probe and the 1M cycle are different runs at different scales — they
are listed separately and must not be averaged together.

| measurement | scale / mode | result | what it measures |
|---|---|---|---|
| create, sequential probe | 100k, current-thread | 5.3 µs/cell | in-process cell creation on one vat, one thread |
| create, bench row | bench suite | 16 µs p50 | the `cells: create` bench row (template instantiation + cap-table wiring) |
| create, 1M cycle | 1M cells | 27.9 µs/cell | creating one million cells in the destructive cycle (includes 1M-scale overheads the 100k probe does not see) |
| scale-to-zero | 1M cycle | 31.1 µs/cell | snapshot → CAS + evict, per cell, at 1M scale (in-process) |
| cold restore | 1M, after SIGABRT of the cycle | 62.8 µs/cell (~63 s total), 0 mismatches | rebuilding all 1M cells from the on-disk manifest/snapshots after process death; sampled cells verified against expected state |
| host start replay | 1M, on cold start | 4.2 s total | event-log/manifest replay cost at host start after the 1M cycle |
| wake-all, sequential | 100k asleep cells, current-thread | p50 18 µs, p95 35 µs, p99 47 µs | waking every sleeping cell in-process on one thread |
| wake-all, multi-thread | 100k asleep cells, multi-thread | p50 29 µs, p95 47 µs, p99 86 µs | same wake-all workload, multi-threaded executor |
| wake, 8-vat concurrent | 8 vats | 69k ops/s, p50 109 µs | concurrent wakes across 8 vats in one process |
| schedule woken turns, 1-vat | 100k woken turns, current-thread | 85k ops/s, p50 11 µs, p99 26 µs | delivering turns to already-woken cells (scheduling, not waking) |
| schedule woken turns, 8-vat | 100k woken turns, 8 vats concurrent | 83k ops/s, p50 90 µs | same scheduled-turn workload spread over 8 vats |

Memory and disk footprints at the same 100k scale (measured, not
extrapolated): awake RSS 341 B/cell exactly (340–342 B/cell over three
runs; within-capacity marginal cost ≈96 B/cell, the rest is hash-table
capacity). Asleep RSS after the single-map refactor is 352 B/cell —
asleep now costs about the same as awake (was 766 B/cell with the old
dual maps). Disk at 100k is 468 B/cell, which is the event-log lines
(~234 B per create/evict record); CAS snapshots of identical state
deduplicate, so they contribute almost nothing at this scale.

Bottleneck, stated plainly: the single global `EventLog` writer caps
cross-vat throughput at ~70–83k records/s, which is why the 8-vat rows
above barely beat the 1-vat rows despite 8× the vats. A dedicated
multi-vat re-measure on the writer-thread tree (100k cells,
multi-thread runtime, performance governor; 1-vat sequential vs 8-vat
concurrent wake/turns) showed the ceiling moved rather than lifted:
8-vat wake 62k ops/s at p50 248µs, concurrent turns 60–62k ops/s at
p50 ~120µs, sequential create 34.5k ops/s and scale-to-zero 21k ops/s.
Fire-and-forget appends (no per-append reply rendezvous; bounded queue
with flush backpressure; real seq/hash visible after a barrier) land
in the same change as this note and remove that rendezvous; the
numbers above predate them, so no post-change multi-vat claim is made
here yet. Multi-vat parallelism beyond the writer ceiling should not
be claimed from the rows above.

### Durable writes: put vs deferred + group flush

Unique-data CAS puts (each put writes distinct content, so the
exists/dedup fast path cannot hide the write). `btrfs` is the local
disk filesystem; `tmpfs` is RAM-backed and is shown only to separate
CPU/serialization cost from fsync cost — it is not a durability claim.

| path | filesystem | 1 thread | 4 threads | 8 threads | what it measures |
|---|---|---|---|---|---|
| unique CAS put, single-thread latency (immediate, fsync per put) | btrfs | p50 ~10 ms | — | — | temp-file → fsync → atomic rename per put, fsync-bound |
| unique CAS puts, concurrent series (immediate) | btrfs | 258 ops/s | 582 ops/s | 1162 ops/s | sustained put throughput at 1/4/8 threads |
| deferred put + group flush (1 flush / 100 puts) | btrfs | 481 ops/s | 1124 ops/s | 1584 ops/s | puts deferred and fsynced in batches of 100; flush p50 170–303 ms per batch of 100 |
| unique CAS puts, concurrent series (immediate) | tmpfs | ~29k ops/s | ~140k ops/s | ~149k ops/s | same put path with fsync cost removed (tmpfs); an upper bound on throughput, not a durability result |

The single-thread p50 latency row and the concurrent-throughput rows
are different measurements of the fsync-bound path (latency of one put
vs sustained ops; the concurrent series is reported as measured, at
1/4/8 threads). Neither is a quorum/network write. For the published
Rivet/DO durable-write comparison, see the cross-reference at the top
of this section — single-node fsync granularity, not network round
trips, dominates the btrfs rows here.

`fdatasync` was measured against `sync_all` on this path and showed
≈no difference (no win), so no `fdatasync` fast path is claimed.

### Distributed and security status (what exists, what does not)

Distributed behaviour is routing and invocation only: the mesh plus
the three-host demo (green in CI) prove that a call can be routed
across hosts to the cell's home host and answered. There is **no
state replication, no consensus, and no live migration** — cells are
single-homed, so if a cell's home host dies that cell is simply
unreachable until the host (or a restore from CAS snapshot) returns.
The available portability primitive is CAS snapshot transfer by hash:
copy the hash-addressed snapshot blobs to another host and
`restore_cell(hash)` there. That is a manual snapshot/restore, not
replication, and it should not be described as either.

Security mechanisms that are real and tested (see
[SECURITY.md](SECURITY.md) for scope): seccomp default-deny (44
syscalls denied with `EPERM`, not a kill), Landlock best-effort on
kernels ≥5.13, `NO_NEW_PRIVS`, environment wipe, CAS verify-on-read,
and the hash-chained event log as tamper evidence. Known gaps, stated
honestly: no external audit and no formal verification of this code;
Landlock is fail-open where unsupported (documented in SECURITY.md);
the event log is plaintext — tamper-evident, with no confidentiality;
the sandbox report is now surfaced to the parent (`Ready{report}` →
`JailProc.sandbox_report`); a single-open `flock` guard makes a second
`EventLog::open()` on the same path fail with `AlreadyOpen`. None of
the above is presented as an external audit result.

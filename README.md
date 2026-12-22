<div align="center">

# sieveplate

**A living cell-grid runtime — signals flow through capability-gated channels between sleeping, transactional cells.**

*A sieve plate is the perforated end-wall between two living plant cells:
only what fits through the perforations passes. Every boundary in this
runtime works the same way.*

[![CI](https://github.com/ssmurfgg04-gif/sieveplate/actions/workflows/ci.yml/badge.svg)](./.github/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](./LICENSE)

</div>

## Try it in 60 seconds

One tiny worker per thing — per solar panel, sensor, user, document. Asleep,
each costs a few KB and no CPU. A message wakes it in microseconds; a failed
turn rolls back whole.

```bash
git clone https://github.com/ssmurfgg04-gif/sieveplate && cd sieveplate

# the vertical slice, live: sleep → wake → transact → persist → restore
cargo run -p sieveplate-ctl --release -- demo

# a million sleepers: create → evict-all → wake-storm → leak check
cargo run -p sieveplate-engine --release --example million_cells -- 100000

# every benchmark row, reproducible (each row states what it measures)
cargo run -p sieveplate-ctl --release -- bench --suite all

# run a command in an ephemeral sandbox (AI agent mode): Landlock file limits,
# no network (--net to allow), nothing left running after it, rlimits.
# Refuses to run if the kernel cannot enforce Landlock. See SECURITY.md §2a.
cargo run -p sieveplate-ctl -- exec --json --timeout 10 --mem-mb 256 -- echo "hello from sandbox"
```

**Interactive fleet simulator + cost model:** live at
<https://sieveplate-demo.vercel.app> (source: the `web/` page in this repo —
deploy it anywhere static). Drag fleet size and change-rate, watch workers
sleep/wake, compare cost against a conventional MQTT+TSDB stack.

### Measured at 1M cells (Dec 2026 validation sprint, commit `4e05ce9`)

Laptop-class CPU (i5-8350U, powersave governor, loaded box — conservative).
Full tables, raw CSV/JSON, and caveats: [FINAL-BENCHMARK-REPORT.md](docs/FINAL-BENCHMARK-REPORT.md),
[LIMITATIONS.md](docs/LIMITATIONS.md), [ECONOMICS.md](docs/ECONOMICS.md).

| Claim | Measured |
|---|---|
| Sleeping footprint, realistic cells (500 B snapshot, 2 caps, timers each) | **2,253 B/cell** (2.11 GiB for 1M), 1,765 B/cell on disk, 0 errors |
| Wake latency | 55 µs p50 wake cycle; sequential wake scale-flat ~124 µs to 1M cells |
| 8 vats vs 1 | awake turns **8.1×** (50,089 vs 6,148/s @100k) |
| Wake storm @1M | **0 dropped**; ~1,720 sustained wakes/s, 0 errors in ~1.28M cycles (sprint used blocking backpressure; now bounded, see below) |
| Kill + restart @100k | ready in **21.3s**, 0 loss/duplication sampled (process-kill, not power-loss; the capabilities-on-restore bug found here is fixed) |
| Safe writes | per-object fsync p50 15–22ms (363/s @8 writers); batch-1000 group commit 442 obj/s |
| Sleep-to-real-disk | **35/s on btrfs** at the sprint — per-cell flush; fixed since (batched eviction, below) |

### Fixed since the sprint (Dec 16, GitHub `ubuntu-latest` runners, ext4)

Before/after on the same runner in the same job. Runner absolutes differ from
the laptop numbers above; compare within a row.

| Sprint finding | Before | After |
|---|---|---|
| Idle CPU, 100k sleeping cells | 1.6% of a core | **0.1%** (counter floor) — deadline index, no per-tick scan |
| Put 100k cells to sleep | 32.9 s | **2.3 s** — batched eviction, one flush per batch |
| Sleep rate (1 KiB state) | 1,028 cells/s | **16,047 cells/s** |
| Durable turns, 2,048 in flight | 2.2k/s | **12.6k/s** (ack p99 167 ms) — group commit |
| Fast turns, 2,048 in flight | 7.0k/s | **116k/s** (ack p99 18 ms) |
| Event log, 1 writer | 181k rec/s | **1.60M rec/s** — single-pass record build |
| Event log, 4 writers, fully written | ~310k rec/s | **~1.6M rec/s** |
| Capabilities after restore | lost | **kept**, also across restart |
| Wake storm | unbounded blocked senders | **bounded** (65,536/vat default), typed `Overloaded`, relay retries |
| Lease takeover (holder killed) | — | **10.8 s** p50 at default 10 s hold; **320 ms** at 250/100 ms leases (two processes, no load) |
| Multi-node failover under durable load (3 nodes, one killed, 5 trials) | not measured | takeover **14.2 s** p50 at default leases, **2.3 s** at 1 s / 1 s, **1.1 s** at 500 / 250 ms; **0** acked writes lost, **0** duplicates; 750–910 bucket-acked writes/s |

Full list, with the limits that are still open:
[LIMITATIONS.md](docs/LIMITATIONS.md) (status update section) and
[docs/round4-recovery-and-validation-2026-12-15.md](docs/round4-recovery-and-validation-2026-12-15.md).

Standard suites, main before vs after merging the validation branches
(ratios to Akka are from the same run; details in
[docs/benchmarks-standard-2026-12-15.md](docs/benchmarks-standard-2026-12-15.md),
section "Integration"):

| Row | Before | Now |
|---|---|---|
| Non-durable turns/s, 8 vats x 16 senders (same-runner A/B) | 361,806 | **628,559** |
| Durable turns/s, 1 / 2 / 4 vats x 4 senders (same-runner A/B) | 1,214 / 1,372 / 1,713 | **1,237 / 1,424 / 1,795** |
| Durable kv put on a 10 MB cell, p50 (delta commits, same-runner A/B) | 118.9 ms | **0.77 ms** |
| YCSB A, one cell, durable (same-runner A/B) | 44 ops/s | **630 ops/s** |
| Savina PingPong vs Akka, same runner | 2.1× slower | **1.0–1.6× slower**; audit off: **0.4× (faster)** |
| Savina Counting vs Akka, same runner | 29× slower | **8–9× slower**; audit off at x0.1: 4–5× |
| Cells on one 16 GB runner (scale ladder, 4 vats, minimal cells: no app state) | 25M; wake-all 80k cells/s | **25M** created, slept, woken, destroyed; 382 B/cell (same as main); wake-all **93k cells/s** |
| Bytes per sleeping cell, THP never / always | — | 544 / 543 (no effect) |

Dec 17, same-job A/B against main `7c385dc` (details: section "Dec 17" of
the benchmarks doc):

| Row | Main | Now |
|---|---|---|
| Durable turns/s, 1 / 2 / 4 / 8 vats x 16 senders (runner A) | 3,868 / 2,741 / 2,762 / 2,842 | **4,048 / 3,753 / 4,152 / 4,833** |
| Durable turns/s, 8 vats x 16 senders, p99 (runner A) | 18.6 ms | **6.2 ms** |
| Savina, audit full, 5 of 6 benches (PingPong unchanged) | — | **+10–22%** msgs/s |
| Savina, audit none, all 6 benches | — | **+11–23%** msgs/s |

Dec 21, review fixes (two critical, 19 smaller; same-job A/B against
`8a0676b`, two runners, details in
[docs/benchmarks-review-fixes-2026-12-21.md](docs/benchmarks-review-fixes-2026-12-21.md)).
The fixes made writes safer without slowing anything; dropping the
content store's read-back after fsync made the durable path faster:

| Row | Before | After |
|---|---|---|
| Durable turns/s, 1 / 8 / 16 senders (1, 8, 1 vats; runner A) | 1,873 / 2,453 / 6,614 | **2,255 / 3,008 / 7,508** (+20% / +23% / +14%) |
| Durable turns/s, 8 vats x 16 senders, runner A / B | 6,562 / 3,332 | **7,043 / 3,502** |
| Sleep rate, 1 KiB state, runner A / B | 4,246 / 8,334 cells/s | **8,273 / 21,009** cells/s |
| Durable turn, 1 in flight, p99, runner A / B | 5.4 / 2.3 ms | **1.3 / 1.4 ms** |
| Event log, 1 writer, rec/s, runner A / B | 3.48M / 2.19M | 3.48M / 2.18M (unchanged) |
| Fast turns/s, 8 vats x 16 senders, runner A / B | 373,667 / 376,239 | 381,452 / 377,200 (unchanged) |

Economics at 1M assets (10 durable changes/day): **$17–$1,173/month total**
($0.00002–$0.00117 per asset) vs ~$40,000/month for a conventional
per-site MQTT+TSDB shape — model-estimated, assumptions in ECONOMICS.md.
GPU: none used, deliberately — a kernel launch (~10µs) costs a whole turn;
GPU only wins on batched sweeps (28× @1M elements in a proxy kernel).

### How it compares

Closest twin: **Agoric SwingSet** (vats, transactional cranks with rollback,
capability pipelining — Sieveplate is that architecture native, CAS-backed
and µs-scale). Closest self-hosted cousin: **WasmKeep** (Wasm actors,
hibernation, bucket replication — more operationally complete, ~0.5–2ms
wake, no rollback/capability/datalog story). Honest matrix, gaps included:
[docs/compared-with.md](docs/compared-with.md).

**Message throughput, measured** (Savina, one runner, same job; details in
[docs/benchmarks-standard-2026-12-15.md](docs/benchmarks-standard-2026-12-15.md)):
on two runners Sieveplate was **1.0–1.6× Akka's time** and about 10× Erlang/OTP's
on PingPong, and 4–35× slower than Akka on ThreadRing, Counting, Fork-Join
and Chameneos. After the Dec 17 audit-path changes (binary records, raw
hashes, fixed counters) it is 0.9× Akka on PingPong and 3.8–38× behind on
the rest with audit on (run 50012217528). Every Sieveplate message is a transactional turn (rollback
snapshot, capability-checked sends, hash-chained audit record); Akka and
Erlang messages are not. Cells that do not need the per-message audit
record can set `audit: none` (or `sampled:N`): PingPong then runs in 0.4× of
Akka's time, and the other benches 1.5–24× behind it (x0.1 sizes). Before
this round's fixes the PingPong gap to Akka was 148×.

**Against Rust and .NET actor frameworks** (Dec 22, three GitHub runners,
every framework on the same machine, plus the previous Sieveplate code
interleaved on the same machines; method and full tables in
[comparisons/actors](comparisons/actors/RESULTS.md)): this round found
that every send scanned the sender's whole capability table (1,000 entries
for the fan-out dispatcher) and that every message wrote to counters,
locks and an id counter shared by all vats. With those fixed, Sieveplate
moves **7.1× more messages in fan-out** than the previous code on the same
machines and 6–18% more on the other single-node workloads. It is **faster
than Kameo on ping-pong** (1.27×) and within 6% of Ractor there. On the
other single-node workloads (ring, fan-out, mailbox pressure, supervision,
mixed spawn/message/stop) it has **not** shown superiority: Kameo was
1.25–3.5× faster on those five (fan-out down from about 8.9× against the
previous code) and Ractor 1.7–5.5× (fan-out down from about 23× to 3.2×);
Actix was 2.0–32× faster with its actors on one arbiter and 0.27–5× with
them spread over cores. Sieveplate was ahead of Orleans on ping-pong,
fan-out, pressure and mixed, lost no queued messages under supervised
failures (Ractor lost about 59%), and kept memory bounded under overload
where Ractor's mailbox grew to about a million messages. Between two nodes
Sieveplate's remote asks/s were level with Ractor's (0.99×) and 2.3×
Kameo's, behind Orleans' client-to-silo asks. The largest remaining gaps
are cross-vat hand-offs (ring, spread over vats) and cell spawn/stop,
which Sieveplate logs so cells survive a restart.

---

## What it is

Sieveplate is a **cell-based operating runtime** built as a Rust workspace.
Its fundamental unit of computation is the **cell**: a self-contained,
transactional, persistent actor. Cells live in **vats** (single-threaded
event loops with atomic rollback), sleep when idle (zero CPU, state in a
content-addressed store), and hold **capability tables** (no ambient
authority — every send is checked, every grant is explicit).

Cells come in three isolation levels, measured and reported honestly:

| level | what runs | kernel enforcement | cost (p50, release) |
|---|---|---|---|
| `thread` (default) | actor in a host process | language capability checks | 15 µs turn |
| `process` | a dedicated OS process per cell | **seccomp default-deny allowlist** (no `open`, no `socket`, no `exec`), Landlock FS (kernel ≥ 5.13), mediated pipe | 1.1 ms spawn, 71 µs turn |
| `microvm` | a Firecracker / cloud-hypervisor VM | hardware virtualization | gated on KVM — refuses to run where it can't |

Host-to-host links are always encrypted and authenticated (SIEVE1:
hybrid post-quantum, see below). There is no plaintext transport to
disable.

```
┌─────────────────────────────────────────────────────────────────┐
│  L7  sysdef    declarative DNA — spec → closure hash → plan      │
│  L6  fabric    nervous system — SIEVE1 secure links, pipelining  │
│  L5  core      tissue — cells, vats, transactional turns         │
│  L4  engine    membrane — thread/process/microvm cell lifecycle  │
│  L3  store     memory — content-addressed + Datalog + event log  │
│  L3b hearth    versioning — snapshots, branches, diff, ddiff     │
│  L2  (core/cap) skeleton — capability tables (seL4 mapping)      │
│  L1  senses    nerves — timer / TCP / inotify / eBPF (root)      │
│  L0  (future)  memory-centric hardware — abstraction is ready    │
└─────────────────────────────────────────────────────────────────┘
```

## Quick start

```bash
# the vertical slice, live: sleep → wake → transact → persist → restore
cargo run -p sieveplate-ctl --release -- demo

# declarative system: validate → closure hash → run until Ctrl-C
cargo run -p sieveplate-ctl -- run -f examples/system.toml --root ./runtime

# benchmarks — each row states what it measures and what it does not;
# `--suite linux` re-measures STANDARD Linux primitives in the same run
cargo run -p sieveplate-ctl --release -- bench --suite all

# boot the REAL OS in QEMU: Arch kernel, Rust PID 1, cell grid, SIEVE1 link,
# install ripgrep from the official Arch repo, run it, clean poweroff
# (what CI does: .github/workflows/os.yml)
cargo build -p sieveplate-os --target x86_64-unknown-linux-musl --release
target/x86_64-unknown-linux-musl/release/sieve-os mkimage --out ./os-image \
  --init target/x86_64-unknown-linux-musl/release/sieve-os
qemu-system-x86_64 -m 1024 -nographic -no-reboot \
  -kernel ./os-image/vmlinuz -initrd ./os-image/initramfs.cpio \
  -append "console=ttyS0 sieve-pkg=ripgrep" \
  -netdev user,id=n0 -device virtio-net-pci,netdev=n0

# three hosts, three machines, no inbound ports: the GitHub-issue bus
# (.github/workflows/three-host-demo.yml runs alpha→beta→gamma multi-hop
# with SIEVE1 sealed frames and signed receipts on real runners)
cargo run -p sieveplate-ctl --release -- bus --name alpha \
  --repo OWNER/REPO --issue <fresh-issue> \
  --peers alpha,beta,gamma --links beta --role alpha
```

### A declarative system

```toml
[system]
name = "demo"

[[sense]]
name = "tick"
kind = "timer"
period_ms = 500

[[cell]]
name = "counter"
vat = "core"
template = "builtin:counter"
sleep_after_ms = 250        # scale to zero after idle
[[cell.caps]]
to = "core/counter"
rights = ["send", "call"]   # no ambient authority

# a jailed cell: its own OS process, seccomp-sandboxed
[[cell]]
name = "untrusted"
vat = "core"
template = "builtin:kv"
isolation = "process"

[[route]]
from = "sense:tick"
to = "core/counter"
name = "add"
```

The system is a **pure function of content-addressed inputs**: the closure
hash covers the spec *and* the content descriptors of every template —
change a cell's semantics and the closure changes. Plans are stored in the
CAS, so `sieve rollback` is applying the previous plan.

## The guarantees (and their exact scope)

| Property | Mechanism | Scope |
|---|---|---|
| Atomic state change | Transactional turns: pre-turn snapshot, rollback on `Err` **or panic** | thread cells in-process |
| Zero idle cost | Sleeping actors: evict → CAS, live references stay valid, wake on message | in-process; process cells kill the whole child and respawn from the CAS |
| No ambient authority | Capability tables checked in the turn context **and re-checked at the process-cell boundary** | language-level; process cells additionally constrained by the OS sandbox |
| Kernel-enforced cell sandbox | seccomp default-deny allowlist (no `open`/`socket`/`exec`), Landlock FS on ≥ 5.13, empty environment, rlimits | `isolation = "process"` cells — enforced, tested |
| Calls never hang | Promise failure on rollback; **peer crash detection fails in-flight calls fast** (link teardown → `peer_disconnected` → promise failure) | thread + process cells, TCP links |
| Authenticated + encrypted links | SIEVE1: hybrid **X25519 ‖ ML-KEM-768** key exchange, hybrid **Ed25519 ∧ ML-DSA-65** signatures, ChaCha20-Poly1305 frames, sequence-bound AEAD (replay rejected) | every TCP link, always on |
| Integrity-checked history | Hash-chained event log (unkeyed: catches damage and partial edits, not a rewrite of the whole chain), verified on open, projected into Datalog | local log |
| Corruption detection | CAS verify-on-read: a flipped byte on disk refuses to load | local store |
| Versioned state | **Hearth**: content-addressed snapshots, branches, logical `diff` (branch level), byte-level `ddiff` (snapshot level, copy/insert delta with hash-verified apply) | hearth layer |
| Multi-hop mesh | Distance-vector routing over sealed links: envelopes relay through hosts with no direct socket; poison-withdrawal on relay death, TTL loop guard, in-flight calls fail fast at ANY depth (`__fault` routed back to the caller) | `crates/sieveplate-ctl/tests/mesh.rs` |
| WASM cells | Any `wasm32-wasip1` program as a cell: Wasmtime + WASI p1, one turn per instance, state in one preopened dir, outgoing messages capability-rechecked; scale-to-zero is structural (ADR-0008) | `crates/sieveplate-ctl/tests/wasm.rs` |
| Identity rotation | Key format frozen at v1; rotation = statement signed by Ed25519+ML-DSA-65 under old AND new keys; peers re-pin on the next handshake; replays/downgrades rejected | `crates/sieveplate-ctl/tests/identity_rotation.rs` |
| Searchable by meaning | Embedded Datalog over the event log | local log |
| Bootable OS | Real Arch kernel + our static Rust **PID 1**; mounts, DHCP, cell grid, SIEVE1 loopback link, clean poweroff — all milestone-asserted in CI | `crates/sieveplate-os`, `os.yml` |
| Arch package installs | **`spore`**: fetches real `.pkg.tar.zst` from the official mirrors, checks each against the repo database's SHA-256 (the database's PGP signature is not verified: demo use only), resolves deps/provides/constraints, extracts with tar metadata, records a local db. Installs and RUNS `ripgrep` inside the QEMU boot demo | `crates/sieveplate-os`, `os.yml` |
| Links with no inbound ports | **Issue-comment bus**: the full SIEVE1 + mesh stack runs over a temporary GitHub issue (sealed frames as addressed comments); 3-runner demo with multi-hop routing and signed receipts | `sieve bus`, `three-host-demo.yml` |
| Reproducible systems | Closure hash = f(spec, template descriptors); content-addressed plans; rollback | declarative layer |
| Restart recovery | Event log carries cell specs + snapshot pointers; `recover_cells` brings back thread, process and wasm cells; 2PC participants journal `tx.prepared` and ask a remote coordinator for the verdict (presumed abort) | `restart_recovery.rs`, `out_of_vat_recovery.rs`, `tx_participant_crash.rs`, `tx_remote_inquiry.rs` |
| Durability classes | Per cell: `fast` (ack after the in-memory turn; can be lost on node death) or `durable` (ack after the group-committed, fsynced turn record) | `docs/durability-classes.md` |
| No duplicate delivery | Relayed sends carry a durable idempotency key; receivers drop repeats, also across restart (window 100k keys/vat) | `duplicate_delivery.rs` |
| Bounded overload | Per-vat limit on blocked senders; beyond it a typed `Overloaded` error, never a silent drop; the relay backs off and retries | `router.rs::storm_is_shed_with_bounded_waiters_and_no_loss`, `relay.rs::relay_retries_overloaded_until_all_arrive` |
| Multi-node durability without consensus | Object-store tier (off / async / durable; S3-compatible or local) + per-cell lease fencing: one owner, stale incarnations rejected, crash tested at every handoff step | `fencing_cluster.rs`, `objstore_contract.rs`, `objstore-fencing.yml` (MinIO) |
| Quorum durability | `QuorumStore`: Paxos over N independent buckets (crash-stop); `QuorumLog`: ballot-fenced leader and replicated log. A minority of buckets down still acks; a majority down fails writes cleanly | `quorum_faults.rs`, `quorum_cluster.rs` |
| Safe log compaction + scrub | Compaction clamps to the last checkpoint, oldest unacked send, oldest open prepare and each replay cell's newest `cell.rckpt`; `sieve store scrub` re-hashes every reachable object and can quarantine | `compaction_scrub.rs` |
| Capability sessions across hosts | Exactly-once promise resolution per session, session loss fails waiting calls, exported caps expire; peers may only claim their own name and only send control kinds they take part in | `capsession.rs`, `docs/capability-sessions.md` |
| Atomic subtree clone + live upgrade | Clone a cell and the cells it owns as one all-or-nothing snapshot set; new template versions are adopted by sleeping cells on wake and live cells at a turn boundary, in-flight calls exactly once | `facets.rs`, `live_upgrade.rs` |
| Seeded fault testing | 1,000 seeded in-process multi-host runs per CI job (drop, duplicate, reorder, partition) over 2PC, dedup, replication, tx inquiry; failures print the seed | `rehearsal.yml` |

Not guaranteed (yet): formal verification of anything beyond what seL4
itself proves on its port target (and seL4's proofs cover the kernel, not
this integration code); post-quantum **at-rest** encryption (transport is
hybrid-PQ, storage is not); Byzantine or rolled-back storage backends,
quorum membership changes and log truncation (quorum mode is crash-stop
Paxos over a static set of buckets);
real hardware power-cut (power loss is simulated with dm-flakey in CI).

## Why sieveplate: the cost curve

Most systems charge you an environment per unit of work — a container per
service, a VM per tenant, a database row plus a process per object. Sieveplate
inverts the economics: **the cost of giving one thing its own governed
environment drops to microseconds and hundreds of bytes**, so "one
environment per thing" stops being aspirational. The claims below are scoped
to what is measured (release build; local i5-8350U at the performance
governor unless stated, and the `ubuntu-latest` CI runner in
[BENCHMARKS.md](BENCHMARKS.md)).

| Unit of isolation | Measured cost (p50) | Comparison |
|---|---|---|
| In-process cell turn | 11 µs external p50 (7–9 µs internal metric) | same-machine pipe IPC 26–48 µs; UDS 12 µs |
| Cell create (in-process) | 16 µs (5.3 µs sequential probe) | bare fork+exec floor 449 µs here (~28× cheaper) |
| Sleeping cell wake | 31 µs (100k-scale external: p50 18 µs current-thread / 29 µs multi-thread, p95 35/47 µs, p99 47/86 µs) | Lambda cold start is industry-typical 100–500 ms |
| Process cell spawn (seccomp jail) | 1.51 ms (`bench --suite jail`) | ~3.4× the bare fork+exec floor on this machine |
| Hybrid-PQ handshake (SIEVE1 full) | 4.9 ms | sealed round-trip 24 µs vs raw UDS 12 µs (×2 here) |

Million-cell probe (minimal cells; see [BENCHMARKS.md](BENCHMARKS.md) for
methodology): awake RSS was 341 B/cell at 100k cells; asleep RSS after the
single-map live/stub redesign was 352 B/cell (about 352 MB per million).
These exclude application state, populated queues, capabilities and other
production workload data. The separate one-million-cell destructive cycle
measured create at 27.9 µs/cell, scale-to-zero at 31.1 µs/cell and cold
restore in about 63 seconds; verification was sampled, not exhaustive.
The event log used 468 B/cell for create/evict records; identical snapshots
deduplicated in the CAS. Wake-all at 100k measured p50 18 µs
current-thread / 29 µs multi-thread (p99 47/86 µs). Eight-vat throughput
was about 2.7× sequential: the dedicated event-log writer is still a
cross-vat serialization ceiling, not a global event-log mutex.
A 2026-12-17 GitHub runner limit hunt (80 GiB disk cap, 90% RAM soft cap)
hit RAM at 50,000,000 simultaneous cells before completion (287.6s, peak RSS
14.07 GiB, peak store 19.15 GiB, exit -15). Batch-and-clear runs are the
larger cumulative path.
Per-object costs scale with each cell's own state size; the floor above is
the governed-environment overhead itself.

What that buys, structurally:

- **Undo at any granularity — "Git for running state".** Every cell's state
  is a content-addressed snapshot (a hash). Roll back one cell's last
  transaction with `restore_cell(hash)` without touching anything else;
  snapshot a whole system as a set of hashes; branch live state, experiment,
  merge or discard. In-process snapshot/restore is proven (demo Phase-1);
  OS-level persistence across reboot via the virtio-blk CAS disk is asserted
  in `os.yml` (`CELL-CREATED` → reboot → `CELL-RESTORED`).
- **Durable vat commits now wait for CAS and event-log flushes.** Persisted
  vat turns use `put_deferred`, `ContentStore::flush`, and `EventLog::flush`
  before reporting a successful turn; persistence failure rolls the turn back.
  `put_deferred` is still explicitly not durable until a subsequent flush,
  and process-kill recovery tests do not yet prove every power-loss window.
  Immediate `put` also syncs the temporary, shard, object and root directories.
  GC is serialized against CAS writes and flushes. See
  [BENCHMARKS.md](BENCHMARKS.md) for the measured scope.
- **Serverless economics without cold starts.** A sleeping cell costs no
  CPU and wakes in tens of microseconds, so one cell per user, device,
  document, or conversation is affordable at idle. The object *is* the
  compute; there is no separate container to keep warm.
- **Web search for agents, opt-in.** A `[web_search]` add-on (SearXNG or
  Brave), off by default, reachable only by cells given a capability for
  it: [docs/web-search-addon.md](docs/web-search-addon.md).
- **An agent runtime that is safe by structure.** Per-agent cells with
  transactional actions (roll a bad action back), capability keys checked
  at the parent boundary on every envelope (a cell can only do what it was
  given a key for), process jail isolation available per agent, and
  persistent memory across restarts. "The agent took a bad action and the
  system cleanly undid it, with no collateral damage" is a primitive here,
  not a framework promise.
- **Moving one object between machines** is copying a hash-addressed blob
  and calling `restore_cell` — no VM/container migration, no state rebuild
  from a database.
- **Audit and replay as structure.** Every snapshot and restore is appended
  to the event log with its hash; capability reachability is a query over
  the cap tables and that log, not a logging afterthought.
- **No serialize/migrate layer.** Memory is storage for cell state: the
  CAS snapshot is the storage object, so the DB and the process cannot
  disagree.
- **Promise pipelining with persistence.** Sending to a sleeping cell
  wakes/creates it and the promise resolves on reply; that wake-on-message
  path is the same one the scale-to-zero benchmarks measure.

Known costs, honestly: process-isolated (jail) cells pay real fork+exec +
seccomp + Landlock (~1 ms to spawn in the latest runner measurement);
CAS hashing on CPUs without SHA-NI can be slower; sleeping cells measured
352 B/cell at 100k minimal cells, excluding application state; and the
event log is disk-dominant (about 234 B/record) with a single writer that
serializes cross-vat appends. Benchmark methodology and further numbers:
[BENCHMARKS.md](BENCHMARKS.md).

Additional operational primitives:

- `sieve store backup --root ./runtime --destination ./runtime-backup`
- `sieve store restore --backup ./runtime-backup --destination ./restored`
- `sieve bench --suite million` for the 100k/1M heterogeneous lifecycle probe
- Durable transaction, timer, migration and replication ledgers are exported
  by the core/engine crates.
- Opt-in at-rest encryption uses XChaCha20-Poly1305 and is exposed as
  `sieveplate_store::AtRestKey`; key storage and rotation remain application
  policy.

## Workspace

| crate | layer | role |
|---|---|---|
| [`sieveplate-store`](crates/sieveplate-store) | L3 | content-addressed store, hash-chained event log, Datalog engine |
| [`sieveplate-hearth`](crates/sieveplate-hearth) | L3b | versioned snapshots, branches, diff/ddiff |
| [`sieveplate-core`](crates/sieveplate-core) | L5 (+L2) | cells, vats, transactional turns, sleeping actors, caps, promises |
| [`sieveplate-cells`](crates/sieveplate-cells) | — | reference cells: counter, greeter, echo, kv, sandbox-probe |
| [`sieveplate-fabric`](crates/sieveplate-fabric) | L6 | fabric router, promise pipelining, SIEVE1 secure multi-host links, crash detection |
| [`sieveplate-jail`](crates/sieveplate-jail) | — | process cells: seccomp + Landlock sandbox, mediated worker protocol |
| [`sieveplate-microvm`](crates/sieveplate-microvm) | — | microVM cell kind: Firecracker/cloud-hypervisor configs, honest capability gating |
| [`sieveplate-engine`](crates/sieveplate-engine) | L4 | host, cell lifecycle (create/snapshot/restore/scale-to-zero) |
| [`sieveplate-senses`](crates/sieveplate-senses) | L1 | timer/TCP/inotify sources, real eBPF socket-filter loader |
| [`sieveplate-sysdef`](crates/sieveplate-sysdef) | L7 | TOML spec, closure hash, plan diff, content-addressed rollback |
| [`sieveplate-os`](crates/sieveplate-os) | L0-ish | bootable OS: static Rust PID 1, `spore` package manager (real Arch `.pkg.tar.zst`), initramfs builder, QEMU-asserted boot |
| [`sieveplate-ctl`](crates/sieveplate-ctl) | — | `sieve` CLI: demo / run / top (Catppuccin Mocha live dashboard) / apply / plan / rollback / bench / store / hearth / identity (show · rotate) / **exec** (sandboxed one-off commands) / **bus** (3-host demo) |
| [`sieveplate-testkit`](crates/sieveplate-testkit) | — | rehearsal: seeded, virtual-time, in-process multi-host fault tests |
| [`sieveplate-validate`](crates/sieveplate-validate) | — | validation harness: durability matrix, SIGKILL recovery, million-cell and wake-storm probes |

14 crates. `cargo build` and main CI cover the runtime (workspace
`default-members`); `sieveplate-os`, `sieveplate-microvm` and
`sieveplate-validate` are peripheral and are built and tested by
`peripheral.yml` when their files change. See ARCHITECTURE.md for how the
crates map onto the 7 spec layers.

Documentation: [ARCHITECTURE.md](ARCHITECTURE.md) ·
[PHASES.md](PHASES.md) · [BENCHMARKS.md](BENCHMARKS.md) ·
[SECURITY.md](SECURITY.md) · [ADRs](docs/adr/) ·
[seL4 port target](platforms/sel4/README.md) · [eBPF bridge](ebpf/README.md)

## Why "sieveplate"

In plant anatomy the **sieve plate** is the perforated shared wall between
two sieve-tube cells — living cells that pass sugars and *signals* to each
other through those holes, and can seal them on demand. It is the whole
architecture in one word: living cells, gated channels, flowing signals.
The name has no prior software collision on GitHub (verified 2026-10).

## Status & roadmap

- **Phases 0–4 implemented** (vertical slice, multi-cell, sense-driven
  wakes, multi-host transport — now with authenticated/encrypted links —
  and declarative management).
- **Phase 5 (hardening) — this revision**: kernel-enforced process cells,
  hybrid post-quantum links, crash-failure detection, hearth versioning,
  adversarial test suite, honest benchmarks/docs.
- **Phase 6 (Dec 2026) — operability**: restart recovery for every cell
  kind, durable 2PC participants, exactly-once relayed sends, reachability
  gc and scrub, safe compaction, durability classes, bounded overload, an
  object-store tier with lease fencing and placement at wake, capability
  sessions across hosts, atomic subtree clone, live template upgrade, a
  seeded fault testkit, a security audit (13 of 17 findings fixed, all
  Critical/High), and standard benchmark suites against Akka and Erlang.
  Open limits: [docs/round4-recovery-and-validation-2026-12-15.md](docs/round4-recovery-and-validation-2026-12-15.md).
- **Port targets**: `platforms/sel4/` maps vats/caps onto seL4 Microkit
  protection domains (CI builds a Microkit system and boots seL4 under
  QEMU as a smoke test); `ebpf/` carries the kernel-event bridge
  (root-gated, CI-verified).

Contributions welcome — see [CONTRIBUTING.md](CONTRIBUTING.md).
Licensed under [Apache-2.0](LICENSE).

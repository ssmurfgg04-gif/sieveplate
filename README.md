<div align="center">

# sieveplate

**A Rust actor runtime where idle actors sleep on disk and every message is a transaction.**

[![CI](https://github.com/ssmurfgg04-gif/sieveplate/actions/workflows/ci.yml/badge.svg)](./.github/workflows/ci.yml)
[![macOS](https://github.com/ssmurfgg04-gif/sieveplate/actions/workflows/macos.yml/badge.svg)](./.github/workflows/macos.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](./LICENSE)

</div>

Each actor (Sieveplate calls them **cells**) owns private state and handles
one message at a time. Every message runs as a **transactional turn**: if
the handler returns an error or panics, all of its changes roll back. A
cell that goes idle is written to a content-addressed store and costs no
CPU and about 2 KB until the next message wakes it (55 µs median on a
laptop). Cells run on **vats** (single-threaded event loops), and a
cell can only send to cells it holds a **capability** for.

It is early: version 0.2, one developer, not yet used in production. The
numbers below and their limits are in [LIMITATIONS.md](docs/LIMITATIONS.md)
and the linked benchmark reports.

## Try it

You need Rust (stable, via [rustup](https://rustup.rs)) on Linux or macOS.
Windows is not supported.

```bash
git clone https://github.com/ssmurfgg04-gif/sieveplate && cd sieveplate
cargo run -p sieveplate-ctl --profile quick --no-default-features -- demo
```

The demo creates a cell, sends it messages, shows a failing message roll
back, puts the cell to sleep, wakes it, destroys and restores its vat, and
queries the audit log. The first build takes about **2 minutes** on a
4-core Linux machine and about 2½ minutes on GitHub's 3-core macOS runner;
later runs start in seconds. That command leaves out WebAssembly cells and
whole-program optimisation. The full build, which the benchmarks use,
takes about 4½ minutes the first time:

```bash
cargo run -p sieveplate-ctl --release -- demo
```

Build times come from a cold start on stock GitHub runners
([first-build.yml](.github/workflows/first-build.yml)).

## Write a cell

This is [`crates/sieveplate-engine/examples/hello_cell.rs`](crates/sieveplate-engine/examples/hello_cell.rs)
(CI checks that this copy matches the file and that it builds). Run it
with `cargo run -p sieveplate-engine --no-default-features --example hello_cell`.

```rust
use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use sieveplate_core::{BoxedCell, Cell, CellError, CellFactory, Envelope, Port, TurnCtx};
use sieveplate_engine::{CellSpec, Host, HostConfig, Isolation};

/// A cell is a plain struct. Its state must round-trip through bytes.
#[derive(Default)]
struct Account {
    balance: u64,
    withdrawals: u64,
}

#[async_trait]
impl Cell for Account {
    // One message = one transactional turn. Returning Err rolls back
    // every change the turn made, as if the message never arrived.
    async fn handle(&mut self, env: &Envelope, ctx: &mut TurnCtx<'_>) -> Result<(), CellError> {
        let amount = || u64::from_le_bytes(env.payload[..8].try_into().unwrap());
        match env.kind.as_str() {
            "deposit" => self.balance += amount(),
            "withdraw" => {
                self.withdrawals += 1; // changed first...
                if amount() > self.balance {
                    // ...so refusing here also undoes the line above
                    return Err(CellError::Other("insufficient funds".into()));
                }
                self.balance -= amount();
            }
            "read" => ctx.set_reply(self.snapshot()?),
            other => return Err(CellError::Other(format!("unknown message {other}"))),
        }
        Ok(())
    }

    fn snapshot(&self) -> Result<Vec<u8>, CellError> {
        Ok([self.balance.to_le_bytes(), self.withdrawals.to_le_bytes()].concat())
    }

    fn restore(&mut self, data: &[u8]) -> Result<(), CellError> {
        self.balance = u64::from_le_bytes(data[..8].try_into().unwrap());
        self.withdrawals = u64::from_le_bytes(data[8..16].try_into().unwrap());
        Ok(())
    }
}

struct AccountFactory;

impl CellFactory for AccountFactory {
    fn build(&self) -> Result<BoxedCell, CellError> {
        Ok(Box::<Account>::default())
    }
    fn descriptor(&self) -> String {
        "account/v1".into()
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = std::env::temp_dir().join(format!("hello-cell-{}", std::process::id()));
    let host = Host::start(HostConfig::named("hello"), &root)?;
    host.registry
        .register("app:account", Arc::new(AccountFactory));

    host.create_cell(&CellSpec {
        name: "alice".into(),
        vat: "core".into(),
        template: "app:account".into(),
        caps: vec![],
        sleep_after_ms: None,
        persist_on_turn: true, // every committed turn is written to disk
        max_restarts: 3,
        isolation: Isolation::Thread,
        sandbox: Default::default(),
        audit: Default::default(),
    })
    .await?;

    let alice = Port::new("hello", "core", "alice");
    let ask = |kind: &'static str, n: u64| {
        let (host, alice) = (&host, alice.clone());
        async move {
            host.fabric
                .call(
                    alice,
                    kind,
                    n.to_le_bytes().to_vec(),
                    Duration::from_secs(5),
                )
                .await
        }
    };
    let show = |r: Vec<u8>| {
        let n = |i: usize| u64::from_le_bytes(r[i..i + 8].try_into().unwrap());
        format!("balance={} withdrawals={}", n(0), n(8))
    };

    ask("deposit", 100).await?;
    let refused = ask("withdraw", 500).await; // overdraw: the turn rolls back
    println!("withdraw 500: {}", refused.unwrap_err());
    println!("{}", show(ask("read", 0).await?)); // balance=100 withdrawals=0

    host.scale_to_zero("core", "alice").await?; // asleep: state on disk only
    println!("{}", show(ask("read", 0).await?)); // woken by the message: same state

    host.shutdown().await;
    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}
```

Output:

```text
withdraw 500: insufficient funds
balance=100 withdrawals=0
balance=100 withdrawals=0
```

## Use it in your project

The crates are on [crates.io](https://crates.io/crates/sieveplate-engine):

```toml
[dependencies]
sieveplate-core = "1"
sieveplate-engine = { version = "1", default-features = false }
async-trait = "0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Add `features = ["wasm"]` to `sieveplate-engine` for WebAssembly cells.
The `sieve` command line tool installs with `cargo install sieveplate-ctl`.

## Write cells in TypeScript or Python

No Rust needed: the kits bring the `sieve` program along. A failed message is
undone, permissions are strict, idle cells sleep.
Quick starts: [Python](kits/python/README.md) ·
[TypeScript](kits/typescript/README.md). What is promised and where it ends:
[docs/kits.md](docs/kits.md).

## Platforms

| | Linux | macOS | Windows |
|---|---|---|---|
| Cells, vats, sleep/wake, durable store, multi-host links, `sieve` CLI and demo | yes | yes (tested in CI) | no |
| `process` cells (seccomp + Landlock sandbox) and `sieve exec` | yes | no (Linux kernel features) | no |
| TypeScript and Python kits (handlers locked down) | yes (kernel 5.13+) | yes | no |
| inotify and eBPF event sources | yes | no | no |
| microVM cells, bootable OS image | yes (KVM / QEMU) | no | no |

## How fast it is, and where it is slower

Measured numbers, with what each one does and does not cover:

- **Sleeping cells:** 2,253 bytes per cell in memory at 1M realistic cells
  (500-byte state, 2 capabilities, timers) on a laptop i5-8350U; 25M
  minimal cells created, slept, woken and destroyed on one 16 GB runner.
- **Wake:** 55 µs median wake cycle on the same laptop.
- **Against Kameo, Ractor, Actix and Orleans** (Dec 22, same GitHub
  runners, [method and full tables](comparisons/actors/RESULTS.md)).
  Throughput of each framework relative to Sieveplate; above 1 means
  faster than Sieveplate:

  | workload | Kameo | Ractor | Actix (spread / one arbiter) | Orleans |
  |---|---|---|---|---|
  | ping-pong | 0.64× | 0.93× | 3.25× / 3.18× | 0.12× |
  | ring | 1.60× | 2.56× | 0.18× / 11.3× | 0.85× |
  | fan-out | 1.07× | 2.60× | 0.52× / 2.10× | 0.65× |
  | mailbox pressure | 1.06× | 1.44× | 1.43× / 2.30× | 0.52× |
  | supervision | 0.95× | 2.28× | 1.32× / 1.30× | 1.01× |
  | mixed (spawn, message, stop) | 1.84× | 2.95× | 3.50× / 1.44× | 0.21× |

  Part of the gap is the price of durability: Sieveplate logs work so
  cells survive a restart, and Kameo, Ractor and Actix keep nothing on
  disk. In the supervision test Sieveplate lost no queued messages, and
  Ractor's restart dropped about 91,000 of 200,000.
- **Against Akka** (Savina suite, per-message audit records on): 0.9×
  Akka's time on ping-pong and 3.8–38× slower on the other benchmarks
  ([details](docs/benchmarks-standard-2026-12-15.md)).

- **Several machines** (Dec 22, 3 to 12 nodes, each in its own network
  namespace with its own IP and netem delay on one 4 vCPU runner: simulated
  multi-host, not separate machines; [full tables and
  limits](docs/multi-node-results.md)). 0 acknowledged asks lost or
  duplicated in every run, including silent partitions, restarts and
  frozen nodes. A silent host is noticed in about 3 s, the others keep
  74-88% of their throughput meanwhile, and links come back 0.25-0.6 s
  after the network heals. A dead node's cells are taken over in 2.3-4 s
  on one S3 bucket (3-8 nodes) and 7-27 s on a 3-bucket quorum (3-5
  nodes). Limit: 8 nodes on the quorum overloaded this rig (takeover
  26-41 s), because every cell renews its own lease.

Older measurements, the before/after tables from each round of fixes and
the cost model are in [docs/benchmark-history.md](docs/benchmark-history.md).
An interactive fleet simulator is at <https://sieveplate-demo.vercel.app>.

### Similar projects

Closest twin: **Agoric SwingSet** (vats, transactional cranks with
rollback, capability pipelining). Closest self-hosted cousin:
**WasmKeep** (Wasm actors, hibernation, bucket replication; more
operationally complete). Honest matrix, gaps included:
[docs/compared-with.md](docs/compared-with.md).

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

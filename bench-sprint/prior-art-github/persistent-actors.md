# Sieveplate prior art — Persistent actors / Durable Objects (workstream 2 of 3)

Date verified: **2026-12-15**. Target model (prompt-supplied, not benchmarked here):
cell = identity + state + code + transaction log + security boundary + actor identity,
single-threaded vats, atomic transactions with rollback, zero-CPU sleep in a
content-addressed store with ~31µs wake, capability-only channels, datalog,
promise pipelining, reboot persistence of live objects.

## Method / ground truth

- `gh auth status` run once: **401** (`token in keyring is invalid`, account
  `ssmurfgg04-gif`). Per instructions, fell back to **unauthenticated**
  `https://api.github.com/repos/OWNER/REPO` (no token printed anywhere).
- Core API bucket (60/hr, shared egress IP `104.28.243.149`) exhausted mid-run;
  the last rows below were filled from the **Search API on the same fields**
  (`stars/forks/language/license/archived/pushed_at/description`) and are marked †.
  Redirects resolved by the API are reported under their canonical `full_name`:
  `akka/akka → akka/akka-core`, `Agoric/agoric → Agoric/agoric-sdk`,
  `sandstorm-io/sandstorm → sandstorm-org/sandstorm`.
- Cloudflare Durable Objects has **no single repo**; facts marked *[docs]* are
  from Cloudflare docs/blog, the runtime rows are `cloudflare/workerd` +
  `cloudflare/workers-sdk`.
- `NOASSERTION` = GitHub API could not map the repo license to an SPDX id
  (custom/BSL/AGPL files) — reported as-is, not interpreted.

## Scoring legend (vs Sieveplate properties)

1. **Fused cell** — identity+state+code+log+boundary in one object
2. **Turn model** — strictly single-threaded, run-to-completion turns
3. **Atomic tx + rollback** — whole-turn/state atomicity with rollback primitive
4. **Sleep** — zero-CPU idle eviction to CAS-like store + fast wake
5. **Capabilities** — capability-only inter-cell channels (unforgeable refs)
6. **Datalog** — datalog as the cell/query language
7. **Pipelining** — promise pipelining on eventual sends
8. **Reboot** — live objects persist across process/host reboot

● yes · ◐ partial/analogous · ○ no · — substrate/not user-visible

## Verified facts (GitHub API, 2026-12-15)

| Repo | Stars | Forks | Lang | License (API) | Archived | Pushed |
|---|---|---|---|---|---|---|
| cloudflare/workerd *(DO runtime)* | 9,793 | 874 | C++ | Apache-2.0 | no | 2026-12-15 |
| cloudflare/workers-sdk *(wrangler/miniflare)* | 4,817 | 1,699 | TypeScript | Apache-2.0 | no | 2026-12-15 |
| cloudflare/actors | 466 | 27 | TypeScript | MIT | no | 2026-04-23 |
| cloudflare/miniflare | 3,918 | 208 | TypeScript | MIT | **yes** | 2025-03-13 |
| dotnet/orleans | 10,940 | 2,158 | C# | MIT | no | 2026-12-14 |
| akka/akka-core *(req: akka/akka)* | 13,297 | 3,526 | Scala | NOASSERTION | no | 2026-12-14 |
| apache/pekko † | 1,683 | 218 | Scala | Apache-2.0 | no | 2026-12-15 |
| erlang/otp | 12,349 | 3,206 | Erlang | Apache-2.0 | no | 2026-12-14 |
| Agoric/agoric-sdk *(req: Agoric/agoric)* | 358 | 257 | TypeScript | Apache-2.0 | no | 2026-12-12 |
| sandstorm-org/sandstorm *(req: sandstorm-io/sandstorm)* | 7,096 | 718 | JavaScript | NOASSERTION | no | 2026-12-14 |
| clockworklabs/SpacetimeDB | 25,595 | 1,134 | Rust | NOASSERTION | no | 2026-12-15 |
| wasmCloud/wasmCloud | 2,515 | 276 | Rust | Apache-2.0 | no | 2026-12-15 |
| restatedev/restate | 4,825 | 263 | Rust | NOASSERTION | no | 2026-12-15 |
| apple/foundationdb | 16,932 | 1,613 | C++ | Apache-2.0 | no | 2026-12-15 |
| dapr/dapr *(discovered)* | 26,249 | 2,196 | Go | Apache-2.0 | no | 2026-12-14 |
| capnproto/capnproto *(substrate)* | 13,273 | 1,094 | C++ | NOASSERTION | no | 2026-12-15 |
| denoland/celld † *(discovered)* | 6,430 | 476 | — | — | **yes** | 2026-12-10 |
| dvse/celld *(fork)* | 1 | 1 | Rust | Apache-2.0 | no | 2026-10-26 |
| candensa/peren † *(discovered)* | 5 | 0 | Rust | Apache-2.0 | no | 2026-10-22 |
| TerseAI/durable-actors † *(discovered)* | 407 | 44 | Rust | MIT | no | 2026-12-13 |
| clavia-labs/tardigrade † *(discovered)* | 563 | 38 | TypeScript | MIT | no | 2026-12-15 |
| organix/uFork *(discovered)* | 111 | 11 | JavaScript | Apache-2.0 | no | 2026-12-14 |
| orbit/orbit *(discovered)* | 1,727 | 171 | Kotlin | BSD-3-Clause | no | **2021-06-15** |
| myriam-actor/myriam † *(discovered)* | 2 | 0 | Rust | Apache-2.0 | no | 2026-06-02 |
| rivet-dev/rivet † *(discovered, Actors product inside)* | 7,078 | 341 | Rust | Apache-2.0 | no | 2026-12-14 |
| newspeaklanguage/newspeak | 177 | 13 | Smalltalk | NOASSERTION | no | 2026-12-15 |
| Agoric/SwingSet *(historical, pre-monorepo)* | 18 | 5 | — | — | **yes** | 2019-12-04 |

## Score matrix

| System | 1 Fused | 2 Turn | 3 Tx/Rollback | 4 Sleep | 5 Caps | 6 Datalog | 7 Pipeline | 8 Reboot |
|---|---|---|---|---|---|---|---|---|
| **Agoric SwingSet** | ● vats+kernel | ◐ crank | ● crank-atomic | ◐ paged vats | ● ocap/E() | ○ | ● | ● |
| **Cloudflare DO** *[docs]* | ◐ id+SQLite, code ext. | ◐ 1-thread, await-interleave | ◐ storage-tx only | ● hibernate/evict | ◐ stubs passable, ambient Worker bindings | ○ (SQL) | ● Workers RPC | ● |
| Restate Virtual Objects | ◐ svc+key+KV+journal | ● per-key exclusive | ◐ state+handler commit | ◐ eviction/wake | ○ named stubs | ○ | ○ | ● journal |
| Sandstorm grains | ◐ grain=sandbox+dir | ○ app-internal | ○ | ◐ grain shutdown | ● Cap'n Proto caps | ○ | ● Cap'n Proto L1 | ● |
| SpacetimeDB | ◐ module+DB, not per-cell | ● 1 module instance | ● reducer tx | ○ resident | ○ | ◐ SQL subs, not datalog | ○ | ● commit log |
| Microsoft Orleans | ◐ grain identity+state provider | ● turn-based | ● transactional grains (opt-in) | ◐ activation GC | ○ refs by id | ○ | ○ | ◐ if persisted |
| Dapr actors | ◐ like Orleans, sidecar | ● turn-based | ◐ state-store tx API | ◐ deactivation | ○ ids | ○ | ○ | ◐ if persisted |
| Akka / Pekko | ◐ persistent actor ≠ fused | ● mailbox sequential | ◐ journal/snapshot, no tx-rollback | ○ | ◐ ActorRef passable | ○ | ○ | ◐ replay events |
| Erlang/OTP | ○ process+modules separate | ● mailbox sequential | ◐ Mnesia tx (data only) | ◐ cheap dormant procs | ◐ pid refs | ○ | ○ | ◐ only if app checkpoints |
| wasmCloud | ○ stateless actors by design | ◐ per-invocation instance | ○ | ◐ scale-to-zero instances | ◐ capability *providers* (host services) | ○ | ○ | ○ via provider only |
| FoundationDB | — KV substrate | — 1-thread fdbserver / Flow actors | ● ACID tx (substrate) | — | ○ | ○ | — internal Futures | ● data replicated |
| celld / Peren *(DO clones)* | ◐ cell+SQLite, code ext. | ◐ like DO | ◐ SQLite | ● inactive≈free | ◐ stubs/RPC | ○ | ◐ RPC | ● S3/LTX snapshot+WAL |
| TerseAI durable-actors / Tardigrade | ◐ class+serialized state | ● serialized execution | ◐ durable state, not turn-tx | ◐ | ○ | ○ | ○ | ● |
| uFork | ◐ actor=VM object | ◐ pure actors | ○ | ○ | ● object-capabilities | ○ | ○ | ○ research VM |
| Orbit | ◐ virtual actors | ● | ◐ | ◐ | ○ | ○ | ○ | ◐ *(dead since 2021)* |
| Myriam | ○ Goblins-like handles | ◐ | ○ | ○ | ● revocable caps | ○ | ○ | ○ |
| Newspeak | ◐ ocap modules | ○ | ○ | ○ | ● language-level ocap | ○ | ○ | ○ language, not runtime |

**No verified system has datalog (6).** Only Agoric, Sandstorm/Cap'n Proto and
Cloudflare Workers RPC genuinely have promise pipelining (7).

## Per-project: closest aspect / key gap

### Cloudflare Durable Objects *[docs-sourced, no single repo]*
- **Closest:** (2◐)(4●)(7●)(8●). Exact model: globally-unique named object =
  identity → class (Worker script) + per-object SQLite storage (legacy KV
  deprecated) *[docs]*; one single-threaded isolate per object; idle objects
  are **evicted** (typically ~70–140s inactivity) and hibernate WebSockets
  with **no duration charges while hibernated**, waking on request/message/
  alarm *[docs]*. Each storage method is implicitly wrapped in a transaction,
  and `storage.transactionSync()`/`transaction()` gives explicit
  commit/**rollback()** *[docs]*.
- **Precise correction to the naive dismissal:** DOs *do* have capability-style
  passage and pipelining inside the Workers fabric — a stub handed to another
  Worker/DO over RPC is an unforgeable handle (with `dup()`/disposal
  lifecycle), and Workers RPC (Cap'n Proto-derived, "E-order") supports
  **promise pipelining**: calling a method on an RPC promise forms a
  speculative call on its eventual result *[docs: Workers RPC]*.
- **Key gaps:** (1◐) code is the deployed Worker script, *not* stored in or
  fused with the cell — a DO id maps to a class, storage is a per-object
  SQLite DB, **not a CAS**; (3◐) rollback covers *storage writes only* —
  in-memory mutations and already-sent RPC effects are not rolled back, so
  there is no whole-turn atomicity; (2◐) `async/await` lets handlers
  interleave at awaits (input gates serialize storage access, not whole
  turns); (5◐) entry is also ambient — Worker handlers reach DOs by binding
  name + string id (`env.NS.get(id)`), and the public internet enters via
  Worker `fetch` handlers, so the system is not capability-only end-to-end;
  (6○) SQL ≠ datalog.

### Agoric SwingSet — `Agoric/agoric-sdk` (req. `Agoric/agoric`)
- **Closest overall conceptually — it *is* a vat system.** A vat is an
  isolated JS compartment (Compartment) with its own heap; the kernel owns
  the message/promise queue and persistent SwingStore. **Cranks are
  transactional**: everything in a crank (delivery + effects queued) is
  all-or-nothing, and a vat that throws has its crank rolled back *[Agoric
  wiki/docs]*. Inter-vat communication is ocap-only via `E()` eventual send
  with first-class **promise pipelining** (`x!foo()!bar()` sends `bar`
  speculatively to the eventual result) *[docs]*. Virtual/durable objects are
  *paged out* of the vat heap to secondary storage and paged back on demand
  *[SwingSet virtual-objects docs]*; vat heap snapshots persist the live
  object graph across reboot/upgrade.
- **Key gaps:** (4◐) vats sleep but wake = JS compartment + kernel crank
  scheduling, orders of magnitude above 31µs, and storage is SwingStore
  (SQLite / Cosmos keeper lineage, snapshot files), **not a CAS**; (1◐) code
  is a vat bundle installed by the kernel, identity is kernel object IDs —
  fused-ish at kernel level, not a self-describing CAS cell; (6○) no
  datalog. (2◐) one crank at a time per vat, but a crank is a run-loop drain,
  looser than a Sieveplate turn.

### Restate — `restatedev/restate`
- **Closest:** (2●)(8●). Virtual Objects: service+key identity, **at most one
  writer handler per key at a time** (shared read-only handlers may run
  concurrently), isolated per-key K/V state, every state update + invocation
  step **journaled** and atomically committed with handler execution *[docs]*;
  on crash the handler suspends/resumes from the journal rather than losing
  state. Idle activations are evicted and woken by the next invocation for
  that key, infinitely fine-grained per-key queues.
- **Key gaps:** (1◐) code lives in the user's service binary (versioned
  deployment), identity is (service,key) strings, log is Restate's segmented
  journal — three separate substrates, not one CAS cell; (3◐) atomicity is
  state+step commit inside Restate storage (docs note single-key-transaction
  limits) — a crashing handler is *resumed/replayed*, not rolled back, and
  external effects go through durable calls, not a turn tx; (5○) calls are by
  named service/key via SDK stubs/ingress — forgeable strings, not ocap;
  (7○) one-way `send` vs two-way `call` is not speculative pipelining;
  (4◐) wake is a network/bidi-stream invocation (ms), no CAS; (6○).

### Sandstorm — `sandstorm-org/sandstorm` (req. `sandstorm-io/sandstorm`)
- **Closest:** (5●)(7●)(8●). Grains are sandboxed app instances (hardened
  Unix apps in a syscall sandbox); *all* inter-grain and host authority flows
  as **unforgeable Cap'n Proto capabilities** (Powerbox/restore/RPC args),
  with Cap'n Proto RPC Level-1 **promise pipelining** and Level-2 persistent
  capabilities (save/restore tokens) *[Cap'n Proto RPC docs]* — the same
  protocol lineage Cloudflare later adopted for Workers RPC. Idle grains
  shut down and restart on demand; grain state lives in its persistent
  sandbox directory.
- **Key gaps:** (1◐) the "cell" is an entire sandboxed OS process tree —
  arbitrary threads/languages inside (2○ no turn model is imposed), (3○) no
  transaction/rollback primitive (your app must do its own), (4◐) wake =
  process+app restart, seconds not µs, no CAS, (6○).

### SpacetimeDB — `clockworklabs/SpacetimeDB`
- **Closest:** (3●)(2●)(8●) for the *data* plane. Every reducer runs in its
  own atomic DB transaction; if a reducer throws or returns error **all
  changes roll back** *[docs]*. Execution is single-threaded by design in one
  module instance; every commit goes to a commit log (WAL) replayed on
  restart *[docs/FAQ]*. Module (wasm, Rust/C#/TS) + its tables are published
  into one named database identity — data and code deploy together.
- **Key gaps:** (1◐) there is *one* module instance per database, not a cell
  per actor — actors don't exist; state is tables, and wasm linear memory is
  explicitly *not* transactional/persistent across restart/republish
  (panics roll back tables but not memory) *[docs/issues]*; (4○) module is
  resident, no sleep; (5○) clients call reducers by name with an
  authenticated connection identity — no capabilities passed between cells;
  (7○) no pipelining; (6◐) SQL subscription queries are the nearest thing to
  a declarative query layer in this whole survey, but they are not datalog
  rules.

### Microsoft Orleans — `dotnet/orleans`; Dapr — `dapr/dapr`
- **Closest:** (2●)(8◐), and (3●) opt-in for Orleans. Grains/virtual actors:
  identity = (type,key), single activation per key cluster-wide, default
  **turn-based** execution (requests processed one at a time, interleaving
  only at awaits; reentrancy is explicit opt-in) *[docs]*. Persistence is
  *separate*: `IPersistentState<T>` storage providers (memory/Azure/custom)
  read at activation, written at the grain's durability point *[docs]* —
  plus genuinely ACID **transactional grains** (`ITransactionalState<T>`,
  `[Transaction]` across grains, Orleans' own transaction manager) *[docs]*.
  Dapr copies this model behind a sidecar (placement service, activation/
  deactivation, state-store transactions via API).
- **Key gaps:** (1◐) code is a .NET assembly deployed independently, state
  is in an external provider, log/event-sourcing only in the separate
  JournaledGrain pattern — nothing fused, nothing in a CAS; (4◐) idle grains
  are garbage-collected and reactivated on next call, but wake = silo
  routing + provider read (ms–100s of ms); (5○) grain references are
  location-transparent handles anyone with the (type,id) can mint/call —
  explicitly *not* ocap (security is perimeter/auth, not the reference);
  (7○) calls are `Task`-returning request/response and streaming, no
  speculative pipelining on unresolved results; (6○); (8◐) only persisted
  grains survive reboot, and they come back as *new activations* rebuilt
  from the provider record.

### Akka — `akka/akka-core`; Apache Pekko (fork) — `apache/pekko`
- **Closest:** (2●)(8◐). Actors process their mailbox strictly sequentially
  (thread-safe without locks). **Persistent actors** are event-sourced: only
  events are journaled (+periodic snapshots), state is rebuilt by replay on
  start/restart/migration *[docs]*; cluster sharding shards entities by id
  across nodes. Pekko is the Apache-2.0 fork of the same codebase after
  Akka's BSL relicense (API license `NOASSERTION` for Akka reflects this).
- **Key gaps:** (1○) actor = JVM/.NET object + external journal store +
  deployed jar — identity (ActorRef/path) is location-bound, not fused with
  code or log; (3◐) `persist()` is at-least-once event append, there is **no
  rollback** of a partially-failed handler (you handle `onPersistFailure`
  yourself), no cross-entity tx; (4○) actors are resident heap objects in a
  running JVM — no eviction-to-store sleep; (5◐) ActorRefs *are* passable and
  unforgeable-ish in-JVM, but cluster refs are just paths anyone can
  construct; (6○)(7○) futures/`ask` are request-reply, no pipelining.

### Erlang/OTP — `erlang/otp`
- **Closest:** (2●) archetypal sequential mailbox processes, and the only
  mainstream system with **hot code loading** (two module versions resident,
  per-module swap — the nearest analogue to "code inside the cell");
  (3◐) Mnesia **transactions** over `disc_copies`/`disc_only_copies` tables
  (replicated, logged) exist as a *data* layer, and `DETS` gives disk-only
  term files *[docs]*.
- **Key gaps:** (1○) process heap, code server, and Mnesia are three separate
  systems; a pid is not fused with its code or log; (8◐) processes **die on
  node reboot** — persistence happens only if the app explicitly checkpoints
  into Mnesia/DETS (supervisors restart *behaviour*, state comes back only
  from those tables); (3◐) a Mnesia transaction does not roll back the
  calling process's heap or messages already sent; (4◐) dormant processes
  cost only heap words and wake in µs, but the VM is resident — they are
  never evicted to a store; (5◐) pids are passable capabilities in practice
  (anyone holding a pid can send), but on a trusted cluster with no
  attenuation/revocation; (6○)(7○).

### wasmCloud — `wasmCloud/wasmCloud`
- **Closest:** (5◐) in a redefined sense only. Actors are wasm components;
  by explicit ADR they are **stateless** (any persistent state *must* go
  through bound **capability providers** via lattice linkdefs) *[ADR 0002]*;
  v2 hosts serve capabilities in-process as host plugins. Scaling to zero
  instances between invocations is natural.
- **Key gaps:** (1○) anti-fused by design — identity is a wasmCloud public
  key, code is an OCI artifact, state/log live in provider land (NATS KV,
  SQL, …); (8○) nothing live persists across host reboot except via a
  provider; (2◐) a component instance is single-threaded but ephemeral per
  invocation, not a turn-taking vat; (3○)(6○) no tx/rollback, datalog n/a;
  (5◐) "capability" here means *host-service contracts* gated by lattice
  trust/links, not unforgeable object references passed actor-to-actor;
  (7○) lattice messaging is request/reply over NATS, no pipelining.

### FoundationDB — `apple/foundationdb`
- **Closest:** (3●) as substrate — serializable ACID transactions with
  rollback over the whole dataset — and internally (2●): each `fdbserver`
  process is a **single thread** running many Flow actors (stackless
  coroutines compiled from an actor language) on a cooperative loop *[docs]*.
- **Key gaps:** everything user-visible: (1—) there are no cells, only keys;
  the actor model is *inside* the server implementation, not an app-facing
  runtime, so (5○)(6○)(7— internal Futures only)(4—) don't apply at the API
  surface; (8●) only the *data* persists (replicated), actor activations are
  ephemeral. Value to Sieveplate: it is the proven existence proof that (2)+(3)
  at single-threaded-actor scale works — and Orleans' transactional grains
  were built to sit on exactly this.

### Discovered obscure systems (GitHub-search-surfaced)

- **`denoland/celld` (6,430★, archived) → `dvse/celld` (1★ fork) → also
  `candensa/peren` (5★), `WebMCP-org/do-runtime` (3★).** Self-hosted
  reimplementations of the DO model where the unit is literally called a
  **cell**: named server + its own SQLite database, long-term state in
  S3/GCS/Azure blob via LTX snapshots + WAL, an inactive cell "costs almost
  nothing", ownership leases/fencing epochs refuse stale writers, PITR
  *[READMEs]*. celld upstream was **archived after Deno's acquisition by
  Cloudflare** ("merging celld efforts into workerd") *[README]* — the dvse
  fork exists specifically to make DO *RPC capabilities/stubs survive
  crossing node boundaries* in workerd-conformant form. Scoring ≈ Cloudflare
  DO row, with the same gaps (no CAS, storage-only tx, no datalog).
- **`TerseAI/durable-actors` (407★) and `clavia-labs/tardigrade` (563★).**
  Explicit "open-source alternative to Durable Objects": actor class +
  durable state + **serialized execution** per actor *[README]*, state
  survives errors/crashes/restarts. Closest aspect (2●)(8●); gaps: SDK
  clients by actor name (5○), no turn-tx rollback (3◐), no sleep-to-CAS
  (4◐), no pipelining/datalog.
- **`organix/uFork` (111★).** A *pure-actor virtual machine with
  object-capabilities and memory safety* — Rust/WASM (and FPGA-in-progress)
  VM where actors are the instruction-level concurrency primitive,
  capability-secure by construction *[README]*. Closest (5●) and a genuine
  "cell = actor object" at VM level; gaps: research VM, (3○)(4○)(6○)(7○)(8○)
  — no persistence, transactions, or sleep store at all.
- **`myriam-actor/myriam` (2★).** Rust capability-secure *distributed*
  actors explicitly inspired by Spritely **Goblins** (the Scheme ocap vat
  system, SwingSet's cousin): local/remote handles, routers expose actors
  as revocable capabilities, Tor/TCP netlayers *[README]*. (5●), everything
  else ○ — no persistence/tx/sleep. Conceptually the most ocap-pure Rust
  find here.
- **`orbit/orbit` (1,727★, pushed 2021-06-15).** EA's Orleans-style virtual
  actor framework (Kotlin/JVM): placement, activation, persistent state.
  Same profile as Orleans row, but **unmaintained for 5+ years** — cite as
  historical prior art only.
- **`cloudflare/actors` (466★) / `cloudflare/templates` (2,192★).**
  First-party DX layers ("An easier way to build with Cloudflare Durable
  Objects") — not separate runtimes; they inherit the DO row exactly.
- **`rivet-dev/rivet` (7,078★).** Now positioned as an agentic-workload
  orchestrator; its "Rivet Actors" lineage (durable actor hosting) is why
  it surfaced under DO-runtime searches. Main-repo evidence for actor-cell
  semantics was not isolated — flagged unverified beyond the repo facts.
- **`newspeaklanguage/newspeak` (177★).** Live object-capability *language*
  (Smalltalk tradition), no persistence runtime — (5●) at language level
  only; included because ocap-language prior art (Newspeak/Self lineage)
  is where "capability-only channels" originates, alongside E/SwingSet and
  Cap'n Proto.

### Cap'n Proto — `capnproto/capnproto` (substrate, for precision)
Factory for both genuine-pipelining systems above: RPC **Level 1** =
object references + promise pipelining, **Level 2** = persistent
capabilities (save/restore) *[RPC docs]*. Sandstorm builds directly on it;
Cloudflare's Workers RPC (workerd) reimplements the same E-order/pipelining
semantics in JS. If Sieveplate claims pipelining as a differentiator, these
two are the real precedents — (7) is *not* unique to Sieveplate.

## Ranked closest to Sieveplate (overall, all 8 properties)

1. **Agoric SwingSet** — the only system with vats that are kernel-persistent,
   crank-atomic/rollback, ocap-only and promise-pipelined; missing CAS sleep
   speed and datalog.
2. **Cloudflare Durable Objects (workerd)** — production-proven fused
   identity+SQLite cell with hibernation, storage-tx rollback, passable stub
   capabilities and RPC promise pipelining; code external, no CAS, no
   whole-turn atomicity, no datalog.
3. **Restate Virtual Objects** — per-key serialized durable handlers with
   journaled state+step atomic commit and idle eviction; named-stub access,
   replay-not-rollback, no caps/pipelining/CAS/datalog.
4. **Sandstorm** — true capability-only grains with Cap'n Proto pipelining and
   persistent capabilities, reboot-persistent sandbox state; whole-app cells,
   no turns/transactions, wake = process restart.
5. **SpacetimeDB** — perfect reducer transactions with rollback, single
   threaded module, commit-log reboot persistence; but one resident module
   per database ≠ actor cells, no caps/pipelining/sleep, SQL ≠ datalog.

Next tier: Orleans/Dapr (virtual actors + activation GC; Orleans adds real
ACID transactional grains), Erlang/OTP (turns + hot code + Mnesia, but reboot
persistence is opt-in checkpointing), Akka/Pekko (event-sourced actors).

## Surprising / obscure finds

- **Deno built a self-hosted Durable Objects runtime (`celld`, 6,430★),
  then Deno was acquired by Cloudflare and celld was archived into workerd**
  — and community forks (`dvse/celld`, `candensa/peren` with its cell/lease/
  fencing vocabulary) now continue the exact Sieveplate-adjacent model
  (cell + SQLite + snapshot/WAL in object storage, inactive cell ≈ free).
- **Cloudflare DOs quietly *do* have promise pipelining and passable
  capability stubs** (Cap'n Proto E-order in Workers RPC) — the common
  "DOs have no capabilities/pipelining" dismissal is outdated; the real
  gaps are CAS-fusion, whole-turn rollback, and ambient Worker entrypoints.
- **`organix/uFork`**: a pure-actor, object-capability *microprocessor*
  design (Rust/WASM + FPGA) — actors at instruction level, zero persistence
  story; and **`myriam`** (2★): revocable-capability distributed actors over
  Tor, modelled on Goblins — the ocap-perfectionist corner of the space.
- **Nobody has datalog.** Across 25+ verified systems the maximum is SQL
  (SpacetimeDB subscriptions, DO/Peren SQLite). Sieveplate's datalog cell
  language and its CAS-cell fusion + 31µs wake claim remain the two
  properties with **no precedent found** in this workstream.

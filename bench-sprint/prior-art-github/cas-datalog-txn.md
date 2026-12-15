# Workstream 3 — Transactional / CAS / Datalog / Event-Sourced vs Sieveplate

Date fetched: 2026-12-15 (GitHub `pushed_at` values below are as returned by the API on that date).
Sieveplate reference properties: (1) fused cell identity = state+code+log, (2) single-threaded turn/vat,
(3) atomic tx + rollback as *runtime* primitive, (4) zero-idle CAS sleep + wake, (5) capability channels,
(6) datalog as policy/query inside runtime, (7) promise pipelining, (8) reboot persistence of live objects.

## Method / API ground truth

- `gh auth status` once: **401** (`Failed to log in … token in keyring is invalid`). Per instructions, all
  facts below are unauthenticated `https://api.github.com` only; no token was printed or used.
- Core unauthenticated quota (60/hr, shared egress IP) exhausted after the first batch, so remaining repos
  were verified via the Search API (`search/repositories`, `repo:OWNER/NAME` / `user:` qualifiers), which
  returns the same repo-object fields (stars, forks, license SPDX, archived, pushed_at, language). Rows
  verified this way are marked †. README claims were checked via `raw.githubusercontent.com` for the
  close candidates and are quoted/paraphrased as such.
- Negative verifications (core API 404, before quota ran out): `datomic/datomic`, `cognitect-labs/datomic-sdk-jdbc`,
  `juxt/xtdb` do not exist. Current homes verified instead: `dotnet/orleans` (ex-`microsoft/orleans`),
  `akka/akka-core` (ex-`akka/akka`), `kurrent-io/KurrentDB` (ex-EventStoreDB; the `EventStore` org now
  surfaces only a terraform-provider mirror in search).

## Verified repo facts

| Repo | ★ | forks | license | archived | pushed_at | lang | Description (API, trimmed) |
|---|---|---|---|---|---|---|---|
| xtdb/xtdb | 3117 | 201 | MPL-2.0 | no | 2026-12-15 | Clojure | Immutable SQL database for application development, time-travel reporting and data compliance (@juxt) |
| apple/foundationdb | 16932 | 1613 | Apache-2.0 | no | 2026-12-15 | C++ | FoundationDB — open-source distributed transactional key-value store |
| FoundationDB/fdb-record-layer | 683 | 133 | Apache-2.0 | no | 2026-12-15 | Java | Relational DB with SQL support built on FoundationDB |
| unisonweb/unison | 6826† | 316† | NOASSERTION† | no† | 2026-12-15 | Haskell | A friendly programming language from the future |
| NixOS/nix | 18176† | 2107† | LGPL-2.1† | no† | 2026-12-15 | C++ | Nix, the purely functional package manager |
| ostreedev/ostree | 1720† | 387† | NOASSERTION† | no† | 2026-12-14 | C | Operating system and container binary deployment and upgrades |
| ipfs/kubo | 17206† | 3173† | NOASSERTION† | no† | 2026-12-01 | Go | IPFS in Go: daemon that stores/serves content-addressed data, CLI, Gateway, RPC API |
| ipld/go-ipld-prime | 155† | 53† | MIT† | no† | 2026-12-01 | Go | Golang interfaces for the IPLD Data Model, core codecs, IPLD Schemas |
| kurrent-io/KurrentDB | 5891† | 679† | NOASSERTION† | no† | 2026-12-15 | C# | Event-native DB for event-driven architectures (formerly EventStoreDB) |
| codenotary/immudb | 9065† | 381† | NOASSERTION† | no† | 2026-12-15 | Go | Immutable, tamperproof SQL/KV/document DB, data-change history |
| perkeep/perkeep | 7293† | 491† | Apache-2.0† | no† | 2026-11-16 | Go | Personal storage system for life (content-addressed blobs, sync/share) |
| pmem/pmdk | 1387† | 504† | NOASSERTION† | **yes†** | 2025-11-12 | C | Persistent Memory Development Kit |
| twizzler-operating-system/twizzler | 121† | 35† | BSD-3-Clause† | no† | 2026-12-11 | Rust | The Twizzler Operating System |
| dzavalishin/phantomuserland | 937† | 62† | LGPL-3.0† | no† | 2024-12-01 | C | Phantom: Persistent Operating System |
| dzavalishin/phantomos | 12† | 4† | none† | no† | 2019-10-10 | C | "Phantom OS temp workplace" — README: inactive, see phantomuserland |
| urbit/urbit | 3633† | 369† | MIT† | no† | 2026-12-15 | hoon | An operating function (identity layer Azimuth, VM Vere, OS Arvo) |
| mit-pdos/sigmaos | 170† | 21† | MIT† | no† | 2026-08-10 | Go | (empty description; README: experimental cloud OS, SOSP'24 paper linked) |
| dotnet/orleans | 10940† | 2158† | MIT† | no† | 2026-12-15 | C# | Cloud Native application framework for .NET (virtual actors) |
| akka/akka-core | 13297† | 3526† | NOASSERTION† | no† | 2026-12-14 | Scala | Platform to build/run elastic, agile, resilient apps |
| cozodb/cozo | 4160† | 170† | MPL-2.0† | no† | 2024-12-04 | Rust | Transactional relational-graph-vector DB using Datalog for query |
| datalevin/datalevin | 1504† | 91† | EPL-2.0† | no† | 2026-12-15 | Clojure | A simple, fast and versatile Datalog database |
| tonsky/datascript | 5801† | 319† | EPL-1.0† | no† | 2026-08-15 | Clojure | Immutable database and Datalog query engine (Clojure/JS) |
| terminusdb/terminusdb | 3504† | 160† | Apache-2.0† | no† | 2026-12-15 | Prolog | Knowledge Graph DB with version control: time-travel, branch, merge, diff |
| wbrown/janus-datalog | 60† | 2† | Apache-2.0† | no† | 2026-11-18 | Go | Embeddable Datalog DB, Datomic-inspired, single binary |
| TerseAI/durable-actors | 407† | 44† | MIT† | no† | 2026-12-13 | Rust | Open-source alternative to (Cloudflare) Durable Objects |
| WasmKeep/wasmkeep | 2† | 0† | Apache-2.0† | no† | 2026-12-15 | Rust | Self-hosted durable actors: Wasm components, SQLite each, replicated to S3. Pre-alpha |
| tellus-rs/tellus | 98† | 4† | Apache-2.0† | no† | 2026-12-15 | Rust | Actor framework for Rust: supervision, event sourcing, clustering |
| alvaroNCubo/puppeteer | 1† | 0† | NOASSERTION† | no† | 2026-12-10 | C# | CQRS + Actor Model + Event Sourcing runtime; DSL programs journaled as unit of persistence |
| cachix/casita | 110† | 7† | Apache-2.0† | no† | 2026-12-15 | Rust | A content-addressed object store, written in Rust |
| Oneiriq/copal | 0† | 0† | Apache-2.0† | no† | 2026-11-09 | Rust | Content-addressable blob store on SurrealDB; metadata+search+ACL in one transactional DB |
| ljswart/agent-collab | 0† | 0† | MIT† | no† | 2026-09-15 | Python | Transactional store + content-addressed provenance for coding agents |
| Datomic/codeq | 556† | 51† | none† | no† | 2026-06-18 | Clojure | Creates Datomic DBs from git repos (representative of the public Datomic org, see §Datomic) |

† = verified via Search API repo object (core quota exhausted on shared IP); all other rows via direct
`GET /repos/OWNER/REPO`. `NOASSERTION`/`none` are the API's license fields, reported as returned.

## Property matrix

● = strong · ◐ = partial (or only at DB/library/store level, not as cell-runtime primitive) · ○ = absent.
Score is a crude unweighted sum (●=2, ◐=1) for orientation only — class matters more than total.

| Project | 1 fused id=state+code+log | 2 turn/vat | 3 atomic tx+rollback runtime | 4 CAS sleep+wake | 5 cap channels | 6 datalog in runtime | 7 promise pipeline | 8 live-obj reboot | Σ/16 |
|---|---|---|---|---|---|---|---|---|---|
| WasmKeep/wasmkeep | ◐ | ● | ◐ | ◐ | ◐ | ○ | ○ | ◐ | 7 |
| TerseAI/durable-actors | ○ | ●* | ◐* | ◐* | ○ | ○ | ○ | ◐ | 6* |
| dotnet/orleans | ○ | ● | ◐ | ◐ | ○ | ○ | ○ | ◐ | 6 |
| akka/akka-core | ◐ | ● | ◐ | ◐ | ○ | ○ | ○ | ◐ | 7 |
| tellus-rs/tellus | ◐ | ● | ◐ | ○ | ○ | ○ | ○ | ◐ | 6 |
| alvaroNCubo/puppeteer | ◐ | ◐ | ◐ | ○ | ○ | ○ | ○ | ◐ | 4 |
| pmem/pmdk | ○ | ○ | ● (library) | ○ | ○ | ○ | ○ | ● (in-pool) | 4 |
| kurrent-io/KurrentDB | ◐ | ◐ | ◐ | ○ | ○ | ○ | ○ | ◐ | 4 |
| unisonweb/unison | ◐ | ○ | ◐ | ◐ | ○ | ○ | ○ | ○ | 3 |
| NixOS/nix | ◐ | ○ | ◐ | ◐ | ○ | ○ | ○ | ○ | 3 |
| ostreedev/ostree | ◐ | ○ | ◐ | ◐ | ○ | ○ | ○ | ○ | 3 |
| cozodb/cozo | ○ | ○ | ◐ | ○ | ○ | ● | ○ | ○ | 3 |
| datalevin/datalevin | ○ | ○ | ◐ | ○ | ○ | ● | ○ | ○ | 3 |
| tonsky/datascript | ○ | ○ | ◐ | ○ | ○ | ● | ○ | ○ | 3 |
| wbrown/janus-datalog | ○ | ○ | ◐ | ○ | ○ | ● | ○ | ○ | 3 |
| xtdb/xtdb | ○ | ○ | ◐ | ○ | ○ | ◐ | ○ | ○ | 2 |
| terminusdb/terminusdb | ○ | ○ | ◐ | ○ | ○ | ◐ | ○ | ○ | 2 |
| apple/foundationdb | ○ | ◐ | ◐ | ○ | ○ | ○ | ○ | ○ | 2 |
| immudb (codenotary) | ◐ | ○ | ◐ | ○ | ○ | ○ | ○ | ○ | 2 |
| Oneiriq/copal | ○ | ○ | ◐ | ◐ | ○ | ○ | ○ | ○ | 2 |
| urbit/urbit | ○ | ◐ | ○ | ○ | ○ | ○ | ○ | ◐ | 2 |
| dzavalishin/phantomuserland | ○ | ○ | ○ | ○ | ○ | ○ | ○ | ● (claimed) | 2 |
| ipfs/kubo · perkeep · cachix/casita · ipld/go-ipld-prime | ○ | ○ | ○ | ◐ | ○ | ○ | ○ | ○ | 1 |
| twizzler / mit-pdos/sigmaos | ○† | ○†/◐† | ○† | ○ | ○† | ○ | ○ | ◐†/○† | ≤2† |

\* TerseAI README (7k, mostly marketing/docs links) verifies only "stateful serverless functions …
abstracts away persistence, coordination" as a Durable Objects alternative; turn/sleep/tx scores are
inferred from that DO-model framing, not README-verbatim. † Twizzler/SigmaOS READMEs are skeletal
(Twizzler: invariant/long-lived pointers for byte-addressable NVM; SigmaOS: 205 bytes + SOSP'24 link) —
scored conservatively on fetched evidence only.

## Per-project: closest aspect / key gap

### Actor-runtime class ("transaction lives at/inside the actor boundary" — the rare class)

- **WasmKeep/wasmkeep** (2★, pre-alpha) — *Closest overall.* README-verified: "actors … handle one event
  at a time", "each actor is a WebAssembly component with its own SQLite database", "Actors that are idle
  leave memory and come back in about a millisecond", "wakes … with its data, its pending alarm and even
  its open WebSockets", WASI capability interfaces. Gap: state is per-actor **SQLite, not CAS**; identity
  is not a fused hash of code+state+log; no datalog, no promise pipelining; no rollback-as-cell-primitive
  beyond SQLite's own transactions.
- **TerseAI/durable-actors** (407★) — Cloudflare-Durable-Objects-style durable single actors in Rust;
  persistence abstracted by the runtime. Gap: README makes no CAS/datalog/capability/tx-rollback claims;
  identity/code/state are separate, storage is conventional.
- **dotnet/orleans** (10,940★) — Virtual actors (grains) are single-threaded activations with on-demand
  activation/deactivation and pluggable persistence + an event-sourcing library; an optional transactions
  feature exists. Gap: grain identity = type+key (code separate, state external), persistence provider is
  not CAS, wake reconstructs the grain rather than resuming a live object, no datalog/caps/promises.
- **akka/akka-core** (13,297★) / **tellus-rs/tellus** (98★) — Classic actors: single-threaded mailbox
  turns, PersistenceId + event journal/snapshot gives identity≈log and replay-based recovery; Akka cluster
  sharding passivation approximates sleep. Gap: journal is an external DB plugin, transactions are the
  store's, no CAS/datalog/caps/promise pipelining, reboot = replay, not live-object persistence.
- **alvaroNCubo/puppeteer** (1★, obscure) — Conceptually the most Sieveplate-like claim found:
  "a DSL whose programs are journaled as the unit of persistence" (program+log fusion) inside a
  CQRS/actor/event-sourcing runtime. Gap: 1★ research artefact with a companion papers repo; no
  CAS-sleep, datalog, caps or pipelining evidenced.

### In-process persistent-object transactions

- **pmem/pmdk** (1,387★, **archived**) — The only find where the transaction primitive operates directly
  on live persistent objects (pmemobj pools on persistent memory: atomic update + crash rollback, objects
  survive reboot in-pool). Gap: single-node C library — no actors/vat, identity, CAS, caps, datalog,
  distribution; already archived on GitHub.

### Database class ("database with transactions" — many, none is an object runtime)

- **xtdb/xtdb** — Bitemporal immutable facts, ACID tx, time-travel; current API description is SQL-first
  (Datalog is the v1 surface). Gap: no code identity, actors, CAS sleep, or live objects.
- **cozodb/cozo / datalevin/datalevin / wbrown/janus-datalog** — Datalog-as-query ● with real transactions
  (Cozo README: MVCC + multi-statement transactions; Datalevin README: ACID on an LMDB fork with WAL).
  Closest on property 6 only. Gap: datalog is a DB query language, not policy *inside* an actor runtime.
- **tonsky/datascript** — Immutable Datalog DB where a transaction yields a new immutable DB value
  (rollback = keep the old value, in memory). Gap: no durable store of its own in the core repo
  (persistence is via external adapters), no actors/CAS.
- **terminusdb/terminusdb** — Versioned knowledge-graph DB (branch/merge/time-travel, Prolog engine);
  commits give rollback at data level. Gap: no runtime objects, CAS, caps.
- **apple/foundationdb** (+ Record Layer) — The canonical transactional ordered KV: ACID tx with
  versionstamps, simulation-tested; internally written as single-threaded async "actors" (implementation
  technique, not a user object model). Gap: everything above KV is the application's problem.
- **kurrent-io/KurrentDB** (ex-EventStoreDB) — Append-only event log fused with per-stream identity,
  optimistic concurrency by expected revision, projections/subscriptions; replay rebuilds aggregates.
  Gap: the *application* owns aggregate code and cross-stream transactions; no rollback (compensating
  events), no CAS/caps/datalog. (`commanded/eventstore`, 1,166★ Elixir/PostgreSQL, is the same class.)
- **codenotary/immudb** — Hash-chained append-only SQL/KV log with tamper evidence. DB class only.
- **Datomic** — see §Datomic below (closed server; conceptually datalog + immutable fact log).

### Content-addressed store class

- **unisonweb/unison** — Strongest identity claim outside actors: a definition's identity *is* the hash
  of its code, codebase stored as immutable CAS-like content; namespace updates are transactional.
  Gap: pure functional code values, no mutable cells, no turn/vat, no event log per object, nothing to
  "wake" — persistence of code, not of live objects.
- **NixOS/nix / ostreedev/ostree** — CAS lineage: Nix store paths hash the full input closure
  (code+inputs≈identity); OSTree commits are Merkle trees with atomic deploy and bootloader-level
  rollback. Gap: artefacts/images sleep forever but never wake as live objects; no actors/datalog/caps.
- **ipfs/kubo, ipld/go-ipld-prime, perkeep/perkeep, cachix/casita** (110★ Rust CAS for Nix caches) —
  Pure CAS/addressing layers. Gap: no transactions, actors, or runtime semantics at all.
- **Oneiriq/copal** (0★) — Files as CAS blobs + all metadata/ACL/search in *one* SurrealDB transaction
  store (README-verified). Gap: tx does not span the blob CAS atomically (disk/object-store blobs are
  separate), and there are no actors.
- **ljswart/agent-collab** (0★) — Claimed transactional store + content-addressed provenance for agents.
  Claim only; no maturity evidence.

### OS-research class

- **urbit/urbit** — Deterministic ship: Arvo event-driven OS on the Vere VM, ship identity is a PKI name
  (Azimuth), state persisted as snapshots and reloaded on reboot. Gap: identity ≠ state+code+log (code
  and state are separate, versioned by urbnum releases); no tx-rollback primitive, datalog, CAS or
  promise pipelining; agents are apps on one ship, not capability cells.
- **mit-pdos/sigmaos** (MIT PDOS; note: not Rice) — SOSP'24 cloud OS built on per-entity "server"
  abstractions over Linux mechanisms. README fetched is 205 bytes; on verified evidence it scores low —
  persistence is via underlying storage services, no fused identity/tx-log/CAS claims in the repo README.
- **twizzler-operating-system/twizzler** — Research OS explicitly designed around invariant/long-lived
  pointers and byte-addressable non-volatile memory (persistent objects as the programming model).
  Gap: README makes no transaction/actor/datalog claims; scored only for persistent-object intent.
- **dzavalishin/phantomuserland** (937★) — README-verified claim closest to property 8 at OS level:
  "Phantom OS is a persistent operating system… environment for programs that survive OS reboot… do not
  need a filesystem", persistent-memory GC. Gap: pushed 2024-12, C research OS; no vat/datalog/caps/
  promise-pipelining/tx-runtime evidence in fetched README. The `dzavalishin/phantomos` repo (12★,
  2019) is explicitly an inactive "temp workplace" pointing here — other same-name GitHub results
  (distros, scanners, phone sims) are unrelated.

## §Datomic — what actually exists on GitHub

- `datomic/datomic` → **404** (core API). No public Datomic server/engine source found.
- The `Datomic` org has exactly 8 repos (search `user:datomic`): `codeq` (556★, builds Datomic DBs from
  git repos), `day-of-datomic` (520★), `mbrainz-sample` (210★), `mbrainz-importer`, `datomic-java-examples`,
  `client-examples`, `datomic-groovy-examples`, `datomic-tutorials` — examples/samples only.
- "Datomic clients" on GitHub are third-party/community: `ComputeSoftware/datomic-client-memdb` (60★,
  2023 — client protocols for in-memory peer DBs), `Datomic/client-examples` (40★), `csm/datomic-client-js`
  (29★), `cldwalker/datomic-client` (40★, 2016). All are clients/examples against the closed server.
- Verdict for Datomic-as-prior-art: conceptually it is the archetype (immutable fact log + Datalog +
  atomic tx-as-value, database value as identity), but *nothing verifiable is published on GitHub* —
  it cannot be counted as an open implementation of any Sieveplate property.

## Search-discovered obscures (GitHub Search API, terms as instructed)

`"content addressed" transactional store` → only `Oneiriq/copal`, `ljswart/agent-collab` (both 0★, above).
`"durable actor" sqlite` → `TerseAI/durable-actors`, `WasmKeep/wasmkeep` (the two closest finds).
`event-sourced actors` → `tellus-rs/tellus`, `aevatarAI/aevatar-framework` (49★ Orleans-based),
`Neftedollar/orleans-fsharp` (30★ — Orleans grains as typed records of functions with immutable state
transitions; Orleans row above), `alvaroNCubo/puppeteer`. `"content-addressed" store` → `cachix/casita`
plus legacy JS/Go blob stores. `"persistent memory operating system"` → almost entirely unrelated
AI-agent "memory OS" repos; the genuine systems are Twizzler/PhantomOS above. `"durable objects" sqlite`
surfaced mostly Cloudflare-DO ecosystem projects (e.g. `aspen-cloud/triplit`, sync DBs on DO/SQLite) —
database class, not cell runtimes.

## Verdict

**Closest 3:** (1) `WasmKeep/wasmkeep` — one-event-at-a-time actors with their own SQLite, explicit
hibernation/wake including alarms and open WebSockets, Wasm capability sandbox (pre-alpha, 2★);
(2) `TerseAI/durable-actors` — durable-objects-style single actors with runtime-abstracted persistence
(407★ Rust; README sparse, no CAS/datalog claims); (3) `dotnet/orleans` — turn-based virtual actors with
on-demand activation/passivation and pluggable event-sourced persistence (10,940★). Special mentions:
`pmem/pmdk` (only live-object tx+rollback, in-process library, archived) and `alvaroNCubo/puppeteer`
(only program-journal-as-persistence claim, 1★).

**Does ANY GitHub project fuse transaction + persistence + identity the Sieveplate way? No — none found.**
No verified repo combines fused identity (state+code+log) with a single-threaded vat, rollback-as-runtime-
primitive, CAS sleep/wake, capability channels, datalog-in-runtime, and promise pipelining. The field
splits cleanly into three disjoint classes: database-class systems with transactions/datalog/CAS/event
logs but no object runtime (XTDB, Cozo, Datalevin, FoundationDB, KurrentDB, Kubo, Nix, OSTree…),
actor-class systems with turns and sleep/wake/replay but conventional external storage and unfused
identity (Orleans, Akka, Tellus, TerseAI, WasmKeep), and OS-class persistent-object research
(Twizzler, PhantomOS, Urbit, SigmaOS) with neither vat/datalog nor tx-as-runtime. The nearest
second-class hits — where a transaction genuinely lives at the object boundary — are WasmKeep/TerseAI/
Orleans (storage transactions inside an actor) and pmemobj (transactions on persistent objects in one
process); neither fuses code+state+log into identity or adds CAS sleep, capabilities, datalog, or
promise pipelining. On the searched GitHub surface (unauthenticated API, `gh` at 401), Sieveplate's
claimed fusion remains unoccupied.

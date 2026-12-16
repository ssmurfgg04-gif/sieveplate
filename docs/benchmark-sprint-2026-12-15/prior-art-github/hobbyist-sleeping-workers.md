# Hobbyist / indie dormant persistent per-entity actor runtimes on GitHub

Date: 2026-12-15. Scope pivot: **ignore big companies**; only individual / small-team
builds that implement (or claim) Sieveplate's core: one tiny persistent worker per
thing (device/user/session/order), ~zero idle cost, durable state, wakes on
message/event, single runtime, ideally one cheap box.

## Method / ground truth

- `gh auth status` once: **401 invalid token** (account in keyring). No token printed.
  Used unauthenticated `api.github.com` search API (limit 10/min; paced 6–7 s between
  calls; core API limit had reset during the run, 57/60 when spot-checked).
- **Code-search API unauthenticated returns "Requires authentication"** (tested on
  `repo:sandstorm-org/sandstorm grain suspend`). Code search was therefore replaced
  by repo search + raw README fetch + shallow clones in `/tmp/opencode/hobby1/`
  (`rans_golang` 464 files, `troupe-go` 69, `goverse` 510, `wasmkeep` 1997;
  keyword greps quoted below are from those clones).
- Owner type: search-result `owner.type` (User/Organization) + profile/org API
  spot-checks (WasmKeep org: created 2026-11-09, 3 public repos, 0 followers,
  public members list empty → single-purpose, consistent with solo/small, headcount
  not publicly provable; TerseAI org: 22 repos, blog `useterse.ai` → startup, excluded).

## Negative searches (honest)

Phrase searches that returned **zero or only stubs** (repo search, name/description):

| Query | Result |
|---|---|
| `"hibernating actors"`, `"dormant actors"`, `"sleeping actors"` | 0 / 0 / 0 |
| `vat persistent actors`, `"per-device" actors`, `"per-entity"` style | 0 |
| `hibernate actors language:erlang`, `mnesia persistent actors`, `"passivate" actors` | 0 each |
| `"persistent actor" language:go`, `language:elixir` (phrase) | 0 (vocabulary mismatch — see below) |
| `game server "persistent actors"`, `home automation actors persistent`, `grain runtime persistent actors` | 0 each |
| `"scale to zero" actors` | 1 hit: `amansinghoriginal/drasi-mcp-agent` ★0, an app using Dapr, not a runtime |
| `"dormant" persistent` | 4 hits, all unrelated (Godot NPC SDK, dashboard, etc.) |

**Main finding on vocabulary:** indie authors do not say "sleeping/dormant actors".
They say **hibernation** (WasmKeep, celld), **passivation / 闲置钝化** (Rans),
**cells** (celld), **grains** (Sandstorm), **eviction** (GoVerse). Searching the
obvious phrases finds nothing; searching implementation words does.

## Confirmed category (a): actually implements dormant + persistent per-entity workers

### 1. WasmKeep/wasmkeep — closest hobbyist analogue found
`WasmKeep/wasmkeep` | ★2 | pushed 2026-12-15 | Rust | Organization (see above) | Apache-2.0 | archived=false | "Self-hosted durable actors: WebAssembly components with a SQLite database each, replicated to S3-compatible storage. Pre-alpha."

Clone: 1997 files, ~426k LOC Rust — a large real implementation, not a stub.
README proof, verbatim: *"small programs that each own a piece of state (a chat
room, a user's session, a game lobby, a rate limit, a device) and handle one event
at a time. Each actor is a WebAssembly component with its own SQLite database.
Actors that are idle leave memory and come back in about a millisecond…"* and
*"Cheap when idle. An idle actor's Wasm instance is released: it costs disk… It
wakes in about a millisecond, with its data, its pending alarm and even its open
WebSockets."* Status line claims working today: per-actor SQLite, one-event-at-a-time,
hibernation, alarms, inter-actor calls, hot reload, clusters over one S3 bucket;
explicitly *"Not yet carrying real users' traffic: not production-ready"* / pre-alpha.
Single-box: `docs/deploy/single-node.md` = "One server (VPS)", one Linux binary under
systemd; README also targets *"Edge and IoT deployments: a single small binary per site."*
Gaps vs Sieveplate: README grep finds **zero** "transaction"/"rollback" (per-actor
SQLite gives the actor transactional storage, but no runtime tx/rollback primitive is
documented); capability/pipelining: actors call each other through `wasmkeep:actor`
WASI interfaces (sandbox), README warns the sandbox *"is not yet a promise against a
determined, hostile tenant"* — i.e. not capability-gated channels, no promise pipelining.

### 2. dvse/celld — solo fork of a Durable-Objects clone; strongest on capabilities + pipelining
`dvse/celld` | ★1 | pushed 2026-10-26 | Rust | User `dvse` (Dimitri Semenovich) | Apache-2.0 | archived=false.
Caveat upfront: base is upstream **denoland/celld** (Deno org, ★6430, archived=true,
excluded as org/company work); dvse's fork adds a 16-patch series on branch
`rebase-v0.6.3` to reproduce workerd cross-node/stub behaviour, each patch tested
(`cargo test --workspace --locked` per README). What is hobbyist here is the fork work.
README proof: *"Each object is a cell: a named server with its own SQLite database…
An inactive cell costs almost nothing"*; table lists *"Durable Objects: SQLite storage,
alarms, hibernating WebSockets"*; idle eviction hibernates cells
(`CELLD_IDLE_EVICT_S`); patch table explicitly includes *"JS RPC capability graphs…
pipelined RPC promises and properties; disposable promises… persistent RPC clients and
restore channels"* — the only indie find with real **capability stubs + promise
pipelining**. Durability: cell state lives in an S3/GCS/Azure bucket (external object
store required; wake-format/guarantees docs in repo) — single-box only with a local
S3-compatible store, not verified/tested here.

### 3. Cyinx/rans_golang — solo Go virtual-actor runtime with real passivation, interface-only persistence
`Cyinx/rans_golang` | ★0 | pushed 2026-12-05 | Go | User `Cyinx` | Apache-2.0 | archived=false.
Clone: 464 files, extensive testkit (fault-injection tests named e.g.
`TestAcceptance_ConcurrentActivationLoserForwardsZeroLoss`). README (Chinese):
virtual actors *"实体按需激活、闲置钝化"* (activate on demand, passivate when idle),
single-writer serial loop per entity ("pawnite" kernel), Redis directory arbitration
optional — *"单节点 Standalone 形态零外部依赖"* (single-node mode has zero external deps),
checkpoint snapshots, kind-level `IdlePolicy{After, Migrate}`. Code proof:
`internal/lifecycle/passivator.go`, `internal/activation/idle.go`,
`node/config.go:209 IdlePolicy`. **Persistence caveat (load-bearing):**
`checkpoint/store.go` comment — durable backends (MySQL etc.) are the consumer's job;
*"本仓库只定接口；InMemory 为测试/单机形态"* ("this repo only defines the interface;
InMemory is for tests/single-node"). So passivation+wake works in-RAM; durable-across-
reboot is pluggable, not shipped built-in. Security is HMAC/TLS transport auth between
nodes (fail-closed), not per-channel capabilities. No tx/rollback primitive; fencing
via incarnation epochs instead.

### 4. (dead, historical) CrowdHailer/pachyderm — ephemeral workers over an event log
`CrowdHailer/pachyderm` | ★103 | pushed 2019-09-10 | Elixir | User | license: none | archived=false.
README: *"A virtual/immortal/durable/resilient/global actor 'always exists' and 'never
fails'."* Design notes: entities are event-sourced (append-only log, OCC required);
workers are registered in `:global` *"only to save starting processes, all the guarantees
are handled at the storage layer"* — i.e. no resident per-entity process is needed;
a worker starts to handle a call and replays the log. That is wake-on-call by
construction, not idle-passivation. Effects are at-most-once after commit; the
same-transaction task queue is listed as *"a future feature"* (never landed; repo dead
since 2019). Category: (a) historically, (c) dead now.

## Category (b): persistence and actor/wake claims, but not dormant+persistent combined

| Repo | Meta | Precisely what exists / what's missing |
|---|---|---|
| `xiaonanln/goverse` | ★8, 2026-06-22, Go, User, Apache-2.0, 510 files in clone | Virtual objects activated on demand; built-in PostgreSQL JSONB persistence; `EvictObject` saves state before eviction (`node/node.go:877-918`, "persistence preserved"). Docs claim *"Deactivated automatically when idle"* (`docs/GET_STARTED.md:141`), but grep of all Go code finds **no idle timer/deactivation loop** (only DB-pool idle conns) — deactivation in code is eviction/rebalance-driven. Cluster design (etcd sharding, K8s docs) — not single-cheap-box. |
| `ShiningRay/troupe-go` (+ `troupe-cr/-js/-rb/-elixir`, same solo author) | ★0, 2026-11-17, Go, User, Apache-2.0, 69 files | Real code: `sqlite_store.go`, `troupepg/store.go`, reminders/outbox, CAS+schemaVersion+epoch fencing, golden-vector tests across languages. Docs claim milestones M0–M6 delivered (single-node Stage + SQLite → Postgres cross-node takeover). **No passivation/idle-deactivation anywhere**: grep of `DESIGN.md`/`docs/orleans-gap.md` for passivat/deactiv/idle-actor is empty (`Stage.Idle()` is drain-on-shutdown). Persistent virtual actors, always resident. |
| `cwahn/persistent-kameo` | ★0, 2025-07-10, Rust, User, MIT | 437 LOC total. A `PersistentActor` trait for Kameo actors: manual `save_snapshot`/`respawn_persistent` via user-defined `try_read`/`try_write` keyed by `Url`. No idle detection, no sleep/wake, no built-in store. Persistence add-on only. |
| `jspenger/durable-actor` | ★0, 2025-08-24, Scala, User, Apache-2.0 | ~1590 LOC Scala (cross-platform JVM/JS/Native). `DActorRuntimeImpl` checkpoints state to a file (`DFile.checkpoint`) and restores on spawn (`--force-restart` clears it). README is literally "WIP." Actors stay spawned; no passivation found. Between (b) and (c). |
| `newdee/keepane` | ★14, 2026-12-15, Rust, User, MIT | Terminal multiplexer: persistent panes, per-pane inbox, message delivered *"when the pane is ready"*, layout restored after reboot (`keepane resume`). But pane programs **keep running** while detached — the opposite of dormant. Adjacent (per-thing inbox + reboot restore), not a sleeping-worker runtime. |
| `sandstorm-org/sandstorm` | ★7096, 2026-12-14, JS, Organization, GitHub license NOASSERTION | Per-object **grains**: every document/board/repo is its own container with a private persisted filesystem; platform-enforced capability ACLs ("The platform manages access control… grains are split on natural access control boundaries", sandstorm.org/how-it-works). Single-box self-hosted. **Dormancy unverified**: current docs (overview, security-practices, troubleshooting, how-it-works and the Sphinx search index) contain zero hits for suspend/idle/hibernate/wake — so do not claim sleeping grains for the current version from docs. Granularity is a whole app container per object, not a tiny actor. |
| `theseus-os/Theseus` | ★3236, 2024-09-22, Rust, Organization (academic project), MIT | Rust OS experimenting with "better state management", fault recovery, "live evolution" (README). No per-entity worker/passivation/wake-on-message model in README (keyword grep for persist/sleep/dormant/passivat: no hits); state-saving claims live in papers, not an actor runtime API. Repo stale ~2 years. Adjacent academic, not comparable. |
| `astrid-runtime/astrid` | ★10298, 2026-12-15, Rust, Organization, Apache-2.0 | Capability-secure WASM-component OS/runtime (capsules, sessions, "persistent daemon"). README grep for actor/persist/sleep/hibernate/passivat finds component/session plumbing, **no dormant per-entity actor model**. Not counted. |

## Category (c): stubs / dead / search-only

- `davidleacock/rust_durable_actor` ★0, 2026-10-25, Rust, User — 15 files / 740 LOC
  workspace skeleton ("finish domain model, add tests"), no runtime. Stub.
- `jspenger/durable` ★2, 2025-08-24 — predecessor note "(Moved to jspenger/durable-actor)"; README WIP.
- `HippoBaro/ultramarine` ★29, 2019-05-30, C++, User, MIT, **archived=true** —
  "High-performance virtual actor system framework on Seastar" (search result only;
  not cloned). Dead.
- `pengwin/actix-raft-cluster` ★2, 2022-11-08, Rust, User — only hit for the phrase
  "actor passivation" besides noise lists; unverified, stale. Not counted.
- `orbit/orbit` ★1727, 2021-06-15, Kotlin, Organization, BSD-3-Clause — **excluded**:
  README states "developed by Electronic Arts"; also stale. Listed only to show the
  search surface was checked.
- `TerseAI/durable-actors` ★407, 2026-12-13, Rust, Organization, MIT — **excluded as a
  startup, not hobbyist**: org has 22 repos + hosted `useterse.ai` cloud; runtime loads
  actors on demand and persists `@Persisted` fields, self-host docs target GCP. Real
  product, wrong scope. README contains no idle/sleep/eviction mechanism.
- `denoland/celld` ★6430, archived=true — upstream of dvse's fork; org/company work, excluded (see §2).
- Searches for `durable-objects in:name` mostly surface **apps built on Cloudflare
  Durable Objects** (templates, chats, dashboards) — using a managed dormant runtime is
  not implementing one; none counted. Same for `deco-cx/actors` (library *on* CF DO).

## Score matrix vs Sieveplate properties

✓ yes · ~ partial/implied/pluggable · ✗ no / not found · ? unverified

| Project | Per-thing worker | Sleeps free + wakes on msg | Durable across reboot built-in | Atomic tx/rollback primitive | Capability-gated channels only | Promise pipelining | Single-box self-host | Score /10 |
|---|---|---|---|---|---|---|---|---|
| **WasmKeep/wasmkeep** | ✓ chat room/session/device… | ✓ idle Wasm released, wakes ~1 ms w/ data+alarms+sockets | ✓ SQLite per actor on disk | ~ SQLite-implied; no tx API in README (grep: 0) | ~ Wasm sandbox + actor interfaces; "not yet a promise" vs hostile tenant | ✗ | ✓ one VPS/systemd doc | **8.5** |
| **dvse/celld** (fork) | ✓ cell = named DO | ✓ inactive ≈ free; idle-evict hibernates; hibernating websockets | ~ state in S3/GCS/Azure bucket (external store required) | ~ DO-SQLite (upstream semantics) | ✓✓ RPC capability graphs, stub lifetimes | ✓✓ pipelined RPC promises/properties explicit | ~ needs object-store bucket | **8.0** (base = Deno org code) |
| **Cyinx/rans_golang** | ✓ entity kind+id | ✓ passivator + IdlePolicy code | ~ Store interface only; ships InMemory (consumer implements durable store) | ✗ serial loop + epoch fencing instead | ~ node HMAC/TLS auth, not channel capabilities | ✗ (Call/Tell; Defer/ReenterAfter yield) | ✓ Standalone, zero deps | **7.0** |
| CrowdHailer/pachyderm (dead 2019) | ✓ entity {type, UUID} | ~ ephemeral workers replay event log on call | ✓ event-sourced log (Postgres) | ~ OCC; tx-task-queue future-only | ✗ | ✗ | ~ unclustered OK, needs DB | 5.5 |
| xiaonanln/goverse | ✓ object id+type | ~ activation on demand + save-on-evict; no idle timer in Go code | ✓ PostgreSQL JSONB | ✗ exactly-once call claim | ✗ | ✗ | ✗ etcd/Postgres cluster | 5.0 |
| sandstorm-org/sandstorm | ✓ grain per document/board | ? no suspend/idle terms in current docs | ✓ private FS per grain | ✗ | ✓✓ platform grain ACLs/powerbox | ~ Cap'n Proto internally, app-level n/a | ✓ | 4.5 |
| ShiningRay/troupe-go | ✓ ActorID app/kind/id | ✗ no passivation found | ✓ SQLite + PG stores in code | ~ CAS/epoch/outbox, no rollback primitive | ✗ | ✗ | ✓ Stage+SQLite | 4.5 |
| newdee/keepane | ~ pane per agent | ✗ panes keep running (inbox wakes delivery, not worker) | ~ layout/inbox restored after reboot | ✗ | ✗ | ✗ | ✓ one machine | 3.0 |
| cwahn/persistent-kameo | ✓ actor ref+key | ✗ manual respawn only | ~ user read/write impl | ✗ | ✗ | ✗ | ✓ library | 3.0 |
| jspenger/durable-actor | ~ DActorRef | ✗ | ~ checkpoint file | ✗ | ✗ | ✗ | ✓ JVM/JS/Native lib | 3.0 |
| theseus-os/Theseus | ✗ OS tasks | ✗ | ~ papers claim state saving; README: no persist hits | ✗ | ✗ | ✗ | ✓ single OS image | 2.0 |

## Honest count

- **Real hobbyist/indie implementations of dormant + persistent per-entity workers: 3**
  (WasmKeep, Rans, dvse/celld-fork), **+1 dead historical** (Pachyderm, 2019).
  Of the 3, only WasmKeep ships built-in durable-across-reboot storage *and*
  single-box deployment *and* explicit hibernation — and it is pre-alpha, ★2,
  org created 2026-11-09. Rans's durability is an interface; celld's is an external bucket.
- **Near misses (actors+persistence, no dormancy):** GoVerse, Troupe (5-language solo
  family), persistent-kameo, jspenger/durable-actor — all real code, none passivate.
- **Stubs/vapor:** davidleacock skeleton, jspenger README-WIP (code exists), plus
  zero-result phrase searches above. The "sleeping/hibernating/dormant actors"
  vocabulary on GitHub is effectively empty for hobby projects; the working
  vocabulary is **hibernation, passivation, cells, grains, eviction**.
- Nobody indie-built combines all of: dormancy + built-in durability + atomic
  tx/rollback + capability-only channels + promise pipelining + single-box.
  dvse/celld comes closest on capabilities/pipelining (inherited from the DO spec);
  WasmKeep comes closest overall on the dormant-per-thing core. Sieveplate's
  tx-rollback + capability-channel + pipelining combination has **no hobbyist
  precedent found** in this search.

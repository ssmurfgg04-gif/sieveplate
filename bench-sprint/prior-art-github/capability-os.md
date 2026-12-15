# Prior art — capability / microkernel / persistent OS vs Sieveplate (Workstream 1/3)

Verified 2026-12-15 via GitHub. Sieveplate baseline (local `ARCHITECTURE.md`, ADR-0005/0008):
cell = private state + code + mailbox + snapshot, single-threaded vat turns with rollback,
sleep ≡ snapshot-to-CAS + wake-on-message, CapTable-only `send/call` (attenuate/revoke),
hash-chain event log → Datalog, promise pipelining (Goblins/CapTP pattern), CAS persistence
across vat exit/reboot, spec-as-pure-function closure hash.

## Method / honesty box

- `gh auth status`: **401** (keyring token invalid, account `ssmurfgg04-gif`) → per brief, unauthenticated route.
- Unauthenticated `api.github.com` from this host returns
  `API rate limit exceeded for 104.28.243.149` (shared NAT IP, verbatim API body — no token involved/printed).
  Fallback ground truth (same GitHub, different endpoints): `github.com/<owner>/<repo>` pages
  (stars/forks/archived/mirror + embedded JSON) and `<repo>/commits/HEAD.atom` (latest default-branch
  commit ≡ activity proxy for `pushed_at`), licenses cross-checked in `LICENSE`/`COPYING` files via
  `raw.githubusercontent.com`. "GitHub NOASSERTION" = SPDX expression/multi-license detection.
- Logged-out repo pages lazy-load the Languages breakdown, so *Language* = README-stated/source-layout
  language, marked where not breakdown-extracted.
- Property scores: ● present as runtime primitive · ◐ partial/analogue · ○ absent.

## Verified facts (GitHub, 2026-12-15)

| Repo | ★ / forks | License (GitHub → file) | Lang | Archived? | Latest commit (atom) | Description (short) |
|---|---|---|---|---|---|---|
| seL4/seL4 | 5,979 / 847 | NOASSERTION → GPL-2.0-only (README SPDX) | C (proofs Haskell) | no | 2026-12-10 | The seL4 microkernel |
| genodelabs/genode | 1,251 / 272 | NOASSERTION → AGPLv3 + linking exception | C++ | **yes — migrated to Codeberg** | 2026-05-20 | Genode OS Framework (migrated to codeberg.org/genodelabs/genode) |
| capros-os/capros | 80 / 7 | none detected at root | C/asm (IA-32, ARM9 ports) | no (dormant) | 2022-07-25 | Experimental object-capability OS derived from EROS, KeyKOS, Gnosis |
| vsrinivas/coyotos | 8 / 5 | none detected at root | C | **yes (owner, 2018-12-06)** | 2018-12-06 | Archive of dev.eros-os.com/hg/coyotos |
| fuchsia-mirror/zircon | — HTTP 404 — | — | — | mirror gone | — | Canonical: fuchsia.googlesource.com/zircon (see Zircon note) |
| xinyu391/zircon (fork) | 37 / 303 | NOASSERTION | C/C++/Rust/asm | no | 2017-09-15 | Zircon Kernel, Core Drivers, and Services (stale fork) |
| redox-os/redox | 16,813 / 1,040 | MIT | Rust (README-stated) | no (GitLab mirror) | 2026-12-15 | Mirror of gitlab.redox-os.org/redox-os/redox; microkernel OS in Rust |
| theseus-os/Theseus | 3,236 / 190 | MIT | Rust (README-stated) | no | **2024-09-22** | Intralingual Rust OS; compiler/hardware semantic gap |
| mirage/mirage | 3,052 / 280 | ISC | OCaml (README-stated) | no | 2026-12-02 | MirageOS library OS constructs unikernels |
| Solo5/solo5 | 1,022 / 163 | ISC | C | no | 2026-12-10 | Sandboxed execution environment for unikernels |
| Phantom-OS/phantomuserland | 1 / 1 | ? | C/Java-VM | no | 2024-06-20 | NOT canonical — 1★ org copy; canonical below |
| dzavalishin/phantomuserland | 937 / 62 | LGPL-3.0 (LICENSE: LGPLv3) | C + Java-like VM | no | **2024-12-01** | Phantom: Persistent Operating System |
| unikraft/unikraft | 3,967 / 1,556 | NOASSERTION → BSD-3-Clause main (per-lib exceptions) | C | no | 2026-12-15 | Cloud-native unikernel/library kernel |
| capnproto/capnproto | 13,273 / 1,094 | NOASSERTION → MIT (LICENSE text) | C++ | no | 2026-12-14 | Cap'n Proto serialization/RPC system (ancillary, not an OS) |
| sandstorm-io/sandstorm | 7,096 / 718 | NOASSERTION → Apache-2.0 | C++/JS web stack | no | 2026-12-14 | Self-hostable web productivity suite; security-hardened app packaging (ancillary platform) |

EROS original: no canonical GitHub repo found (Mercurial at eros-os.com; lineage preserved in
capros-os/capros + the Coyotos archive above). `theseus-rs/TheseusOS` and `fuchsia-mirror/fuchsia`
both 404 — real names are `theseus-os/Theseus` and (formerly) `fuchsia-mirror/zircon`.

## Property matrix vs Sieveplate

P1 cell fused (state+code+log+boundary+identity) · P2 single-threaded turn/vat · P3 atomic txn+rollback ·
P4 zero-idle CAS sleep+wake · P5 capability-only channels · P6 datalog/policy · P7 promise pipelining · P8 reboot persistence of live objects

| Project | P1 | P2 | P3 | P4 | P5 | P6 | P7 | P8 | Σ |
|---|---|---|---|---|---|---|---|---|---|
| EROS → CapROS lineage | ◐ | ◐ | ◐ | ◐ | ● | ○ | ○ | ● | 2● 4◐ |
| Phantom OS | ◐ | ○ | ◐ | ◐ | ○ | ○ | ○ | ● | 1● 3◐ |
| Theseus | ◐ | ◐ | ○ | ◐ | ○ | ○ | ○ | ◐ | 0● 4◐ |
| Genode | ◐ | ◐ | ○ | ○ | ● | ○ | ○ | ○ | 1● 2◐ |
| Coyotos (archived) | ◐ | ◐ | ○ | ○ | ● | ○ | ○ | ○ | 1● 2◐ |
| seL4 | ◐ | ○ | ○ | ○ | ● | ○ | ○ | ○ | 1● 1◐ |
| MirageOS + Solo5 | ◐ | ● | ○ | ○ | ○ | ○ | ○ | ○ | 1● 1◐ |
| Sandstorm (ancillary) | ◐ | ○ | ○ | ◐ | ◐ | ○ | ◐ | ◐ | 0● 4◐ |
| Cap'n Proto (ancillary) | ○ | ○ | ○ | ○ | ◐ | ○ | ● | ○ | 1● 1◐ |
| Zircon/Fuchsia | ◐ | ○ | ○ | ○ | ◐ | ○ | ○ | ○ | 0● 2◐ |
| Unikraft (ancillary) | ◐ | ◐ | ○ | ○ | ○ | ○ | ○ | ○ | 0● 2◐ |
| Redox | ○ | ○ | ○ | ○ | ◐ | ○ | ○ | ○ | 0● 1◐ |

No verified project has P6 (datalog policy) — that property appears unique to Sieveplate in this set,
and none combines P3+P4+P7 (per-turn txn, CAS sleep, promise pipelining) — the *combination*, not any
single property, is the differentiator.

## Per-project: closest aspect / key gap

**seL4 (seL4/seL4)** — ●P5: capabilities are the only way to invoke kernel objects (CNode mint/copy/revoke);
verified kernel boundary Sieveplate's ADR-0005 port explicitly targets. ◐P1 at kernel-object level only.
Gap: no actors, turns, transactions, CAS, persistence, promises — everything interesting sits above the kernel.

**Genode (genodelabs/genode, GitHub ARCHIVED → Codeberg)** — ●P5: components communicate only via
parent-granted capability sessions (RPC); ◐P1 component = binary+RAM+session caps+parent identity;
◐P2 single-threaded event-loop components by design. Gap: RAM state lost on reboot (config persists,
live objects don't), no CAS/turns/transactions/promises. Note: README now says migrated to Codeberg.

**EROS/KeyKOS → CapROS (capros-os/capros, dormant 2022; EROS itself pre-GitHub)** — ●P5 entry/key
invocation is the only communication; ●P8 single-level store = transparent persistence of all objects
across reboot (the original "sleep = save" OS); ◐P1 domain+keys+nodes, ◐P2 single-threaded domains with
synchronous calls, ◐P3 checkpoint/commit atomicity at store level, ◐P4 disk-resident objects faulted in
on demand (page/object swap, *not* content-addressed, not wake-on-message stubs).
Gap: no datalog, no promise pipelining, no per-turn rollback semantics; blocking invocation ≠ vat turns.

**Coyotos (vsrinivas/coyotos — ARCHIVED 2018-12-06, 8★)** — EROS successor kept ●P5 caps, ◐P1/P2,
but persistence was reconsidered/deferred in Coyotos (no single-level store in the shipped design) → P8 ○.
Gap: dead archive; useful only as lineage evidence EROS→Coyotos→(CapROS fork in the family tree).

**Zircon/Fuchsia (fuchsia-mirror/zircon 404; canonical googlesource standalone repo deprecated
2020-08-19 "Deprecate obsolete repository", absorbed into Fuchsia monorepo; stale forks latest 2017)**
— ◐P5 handles are unforgeable capability-like rights and Fuchsia components get capability namespaces,
but ambient syscalls/storage remain; ◐P1 process/job/handle + component moniker identity, no log.
Gap: multi-threaded, restart-from-image lifecycle, no CAS/persistence-as-runtime, no pipelining (FIDL async ≠ promised chains).

**Redox (redox-os/redox, GitLab mirror, MIT, very active)** — Rust microkernel with scheme namespace;
only ◐P5 (fd/scheme passing is capability-*like*, authority is normally ambient via syscalls).
Gap: conventional processes/threads; none of Sieveplate's cell/txn/CAS/promise/persistence properties.
Closest only on "Rust microkernel" surface resemblance.

**Theseus (theseus-os/Theseus, MIT, HEAD dormant since 2024-09-22)** — ◐P1 task = code+state+identity
schedulable/migratable unit; ◐P4/P8 its headline analogue: tasks preserve full state across core migration,
fault recovery, and *live code replacement without reboot* (README: "better state management… fault recovery
… live evolution") — but in RAM, intralingual trust, no disk/CAS. ◐P2 task/event units.
Gap: ○P5 direct function calls (no capability channels), ○P3 no rollback, ○P8 no power-loss persistence.

**MirageOS + Solo5 (mirage/mirage ISC active; Solo5/solo5 ISC active)** — ●P2 MirageOS unikernels are
single-threaded cooperative event loops; ◐P1 fused code+state image (no per-cell boundary/identity/log);
Solo5 monitor is the only "channel" (hypercalls). Gap: immutable stateless images by design — persistence
is pushed out to libraries (Irmin, a git-like CAS at app level, ◐-analogue only); reboot = rebuild/relaunch.

**Phantom OS (dzavalishin/phantomuserland, LGPL-3.0, 937★, HEAD dormant since 2024-12-01)** — NEW FIND,
see below. ●P8 orthogonal persistence is the headline: programs/threads survive reboot and power failure,
resumed in exact state; ◐P3/P4 whole-VM snapshot engine keeps rolling on-disk snapshots (wiki: snapshots
N/N+1…, "current complete will be loaded if kernel restarts", N kept if current broken);
◐P1 live VM objects as units. Gap: preemptive threads not vat turns ○P2, no capability-only channels ○P5,
no per-cell txn/CAS/promise/datalog — persistence at whole-memory granularity, not per-message cells.

**Unikraft (unikraft/unikraft, BSD-3 main, active)** — library-OS unikernel configurator; ◐P1/P2 only
(specialized single-purpose images, optional single-threaded configs). Gap: same stateless-image model as
Mirage; no cells/caps/persistence runtime. Included to bound the unikernel claim.

**Cap'n Proto (capnproto/capnproto, MIT, ancillary RPC library — not an OS)** — ●P7: *invented*
promise pipelining (capability RPC promises resolve level-by-level); ◐P5 cap references as first-class
RPC refs. Gap: no OS, cells, persistence, or transactions — but it is the P7 origin Sieveplate's fabric
pattern derives from (via CapTP/Goblins).

**Sandstorm (sandstorm-io/sandstorm, Apache-2.0, active; ancillary platform)** — ◐P1 grain = packaged
app instance (code + persistent data dir + owner identity, seccomp-sandboxed); ◐P4/P8 grains stop and
resume with on-disk data across restarts; ◐P5/P7 inherited Cap'n Proto capability RPC under the hood.
Gap: coarse web-app containers, no turn transactions/rollback, no CAS-by-hash, no datalog.

## Dead / archived / moved — honest flags

- **genodelabs/genode on GitHub: archived**, migrated to Codeberg (last GitHub push 2026-05-20). Live project, dead GitHub repo.
- **vsrinivas/coyotos: archived by owner 2018-12-06** (8★). Dead.
- **capros-os/capros: not archived but dormant** — last commit 2022-07-25 (80★). Effectively dead.
- **fuchsia-mirror/zircon + fuchsia-mirror/fuchsia: 404**; standalone Zircon repo deprecated 2020 on
  googlesource, folded into the Fuchsia monorepo; GitHub forks (e.g. xinyu391/zircon) stale since 2017.
- **theseus-os/Theseus: no commits since 2024-09-22** on HEAD. Dormant research OS.
- **dzavalishin/phantomuserland: no commits since 2024-12-01.** Dormant; `Phantom-OS/phantomuserland`
  (1★, 2024-06) is a copy, not the canonical repo.
- Active 2025–26 (verified): seL4, Redox (GitLab mirror), Mirage, Solo5, Unikraft, Cap'n Proto, Sandstorm.

## Leads found but NOT API-verified (excluded from table)

`rumenmitov/snapper` (Phantom snapshot subproject — covered by the Phantom entry), and
`mighty-gerbils/gerbil-persist` (hobby Scheme persistent-OS experiment surfaced by search).
Neither was GitHub-API/page-verified in this sweep; treat as unverified leads only.

## Bottom line

- **Top 3 closest to Sieveplate overall:** (1) **EROS→CapROS lineage** — only system besides Sieveplate
  combining capability-only invocation with transparent reboot persistence of live objects (P5● P8● P3/P4◐),
  missing datalog/promises/turn semantics; (2) **Phantom OS** — closest living implementation of the
  persistence axis (P8●, snapshot P3/P4◐) but whole-VM granularity, no caps/actors; (3) **Theseus** —
  closest on live state preservation without reboot (P4/P8◐) but intralingual, no caps, no disk persistence.
  Axis winners if ranked differently: caps/modern components → Genode; verified kernel → seL4;
  promise pipelining → Cap'n Proto.
- **May be new to Sieveplate authors:** **Phantom OS** (`dzavalishin/phantomuserland`, 937★, LGPL-3.0) —
  a complete orthogonal-persistence OS (VM + snapshot engine, survive-reboot threads) that is the nearest
  *implementation* analogue to Sieveplate's sleep≡save + reboot-resume, discovered only via the
  "persistent operating system" search term; dormant since Dec 2024. Secondary: Sandstorm "grains" as
  persistent capability-RPC app cells, and the 2026 Genode GitHub→Codeberg migration (relevant if ADR
  port-target docs cite the GitHub repo).

# Security model — guarantees and their exact scope

This document is deliberately specific. Each claim names the mechanism
that enforces it and the scope in which it holds.

## 1. Capability model (language level)

- Cells hold `CapTable`s: unforgeable-authority tokens (target port +
  rights mask). No ambient authority: `send`/`call` without a grant fail.
- Authorities flow only by explicit mint/attenuate/copy; `revoke` is
  immediate.
- **Scope**: this is in-process enforcement. It routes authority and
  keeps cells from addressing each other, but a buggy cell shares the
  process it lives in. For kernel-enforced isolation see §2.

## 2. Process cells (kernel-enforced, `isolation = "process"`)

A cell can run in its own OS process whose sandbox is applied before any
cell code runs:

| mechanism | blocks | availability |
|---|---|---|
| seccomp default-deny allowlist | `open`/`openat`, entire socket family, `clone`/`fork`/`execve`, `prctl` (further filter changes), everything not explicitly allowed → `EPERM` | unprivileged, Linux ≥ 3.17 — **enforced everywhere, adversarially tested** |
| Landlock FS (read-only on granted paths) | filesystem view | kernel ≥ 5.13; reported `Unsupported` below that, never silently assumed |
| empty environment + rlimits | ambient paths, address space | any Linux |
| mediated stdio pipe | the worker's only channel out; every envelope re-checked against the parent CapTable | always |

Verification: `cargo test -p sieveplate-ctl --test jail` spawns real
workers and asserts that `socket()` and `open()` are denied inside them;
`--test adversarial` checks capability denial at the parent boundary.

## 2a. `sieve exec` (one-off commands, AI agent tool mode)

`sieve exec -- <cmd>` runs one command in an ephemeral sandbox. Enforced:

- **Filesystem (Landlock):** read-only `/usr`, `/lib`, `/lib64`, `/bin`,
  `/etc` plus `--ro` paths; read-write only under `--rw` paths. If the kernel
  does not enforce Landlock, `sieve exec` refuses to run unless
  `--allow-unsandboxed` is passed.
- **Network:** off by default. A seccomp filter fails `socket()` with EPERM
  (`socketpair()` still works) and denies the io_uring syscalls; on Landlock
  ABI 4+ kernels TCP bind/connect are also denied by Landlock. `--net`
  turns both off.
- **Processes:** own process group, `sieve` is the child subreaper, and
  `PR_SET_PDEATHSIG` ties the command to `sieve`. On timeout and on exit the
  group and every remaining descendant (including ones that called
  `setsid`) are killed and reaped. `--max-procs` sets `RLIMIT_NPROC`
  (per user, kernel-counted).
- **Other:** `no_new_privs`, `ptrace` and `process_vm_*` denied, stdin is
  `/dev/null`, optional `RLIMIT_AS` (`--mem-mb`), stdout/stderr read
  concurrently and capped (`--max-output`, default 16 MiB, `truncated` is
  reported).

Not claimed: this is not a VM or container boundary. Kernel bugs, file
descriptors other than stdio passed in by the caller, CPU/disk-space
exhaustion and reading files under the read-only paths are out of scope.
Regression tests: `crates/sieveplate-ctl/tests/exec_sandbox.rs`.

## 2b. Web search add-on (opt-in)

Off by default. When a spec turns it on, one cell (`addons/web_search`)
makes outbound HTTPS/HTTP requests to the configured provider, and only
cells holding a CALL capability for it can ask it to (a capability for it
is rejected while it is off). Queries leave the host; results are
untrusted input, trimmed but not filtered. The API key comes from an
environment variable at boot and is never stored. Details:
docs/web-search-addon.md.

## 3. Secure host links (SIEVE1)

See [ADR-0004](docs/adr/0004-sieve1-hybrid-pq-links.md). Every TCP link:

- **Hybrid post-quantum key exchange**: X25519 ‖ ML-KEM-768 → HKDF-SHA256.
  Defends recorded traffic against future quantum attackers (harvest-now-
  decrypt-later).
- **Hybrid identity signatures**: Ed25519 **and** ML-DSA-65 over the
  handshake transcript; both must verify. No downgrade path.
- **Frame protection**: ChaCha20-Poly1305, sequence-bound AEAD → replay,
  reorder, and cross-session frame reuse are rejected (the link is torn
  down when a frame fails authentication).
- **Trust model**: TOFU pinning with fingerprints; strict `deny_unknown`
  mode available; pinned-key change is a loud failure.
- **Identity rotation (ADR-0007)**: the on-disk key format is FROZEN at
  v1 (`format`/`version`/`generation`, golden test). Rotation produces a
  statement signed by BOTH algorithms under BOTH key generations — a
  partial quantum or classical break alone cannot forge or steer it.
  Peers re-pin during the next handshake; replays and downgrades are
  rejected by the generation counter; impostors without statements fail
  loudly. `sieve identity rotate`.
- **No plaintext transport exists.**

Not yet provided: post-quantum **at-rest** encryption (see ADR-0004 §
"Post-quantum storage note"), a general TLS replacement (SIEVE1 targets
pinned fabric peers).

## 3a. HTTPS for the API and the storage

Off until configured ([docs/tls.md](docs/tls.md)); then:

- The API of `sieve run` / `sieve kit run` answers on HTTPS only; cluster
  nodes bring each other messages over it.
- The S3 client sends nothing to an `https://` endpoint before its
  certificate has been checked (trusted, valid now, right name). No switch
  turns the check off and nothing falls back to plain HTTP.
- TLS 1.2 / 1.3 through rustls; hybrid post-quantum key exchange
  (X25519MLKEM768) where the peer supports it, P-384 before the 256-bit
  curves where it does not.
- Clients are identified by the bearer token, not by certificates.

Saves sent to a second machine are always encrypted (ChaCha20-Poly1305),
under a key that travels through the bucket: they are as private as the
connection to the bucket is.

## 4. Integrity checks (not tamper-proofing)

- **Event log**: hash-chained; opening verifies every record and the
  chain; a damaged, edited or replayed record fails verification
  (tested). The chain is **unkeyed**: anyone who can write the log files
  can rewrite a record and recompute every later hash, and verification
  passes. It catches accidents and partial edits, not an attacker with
  write access to the data directory. Signing each segment's head with the
  host identity key would close that and is not implemented.
- **CAS**: verify-on-read; a flipped byte on disk is refused (tested).
- **Hearth deltas**: applying a delta verifies the reconstructed content
  hash; a wrong base or tampered delta cannot materialize silently.

## 5. Failure containment

- Transactional turns: `Err`/panic → rollback (thread cells).
- Peer crash: link teardown fails all in-flight calls to that peer fast —
  callers get an error, not a silent hang (tested).
- Worker crash: pipe EOF is observed; in-flight calls fail; scale-to-zero
  respawn rebuilds from the CAS.

## 6. What is NOT claimed

- **No formal verification of this repository's code.** seL4's proofs
  cover the seL4 kernel on specified hardware (multicore is the weak
  spot) — not our integration, runtime, or bridge code. The port target
  documents the exact scope (`platforms/sel4/README.md`).
- **The eBPF verifier is not a proof.** It is a kernel-side checker with
  a real bug history; our loader treats a verifier rejection as an error
  and surfaces the kernel's log.
- **Side channels** (timing, allocation, IPC shaping) are out of scope.
- **Denial of service** between hosts (flow control, rate limits) is not
  yet implemented.

## 7. Reporting

See CONTRIBUTING.md for the disclosure process. Security-relevant files:
`fabric/src/secure.rs` (protocol), `fabric/src/identity.rs` (trust),
`jail/src/sandbox.rs` (seccomp/Landlock), `jail/src/worker.rs` (mediated
worker), `engine/src/proc_cell.rs` (parent-side mediation).

## 8. Audit status (2026-12-14)

**No external or third-party security audit has been performed on this
project.** Do not present sieveplate as audited, certified, or
formally verified. What exists today is internal testing, detailed
below and scoped exactly as §6 states.

Internal evidence as of 2026-12-14:

- The adversarial, jail, and sandbox CI jobs are green. These exercise
  the §2 mechanisms with real workers: seccomp default-deny returns
  `EPERM` for denied syscalls (44 syscalls checked, denied rather than
  killing the worker), Landlock is attempted best-effort on kernels
  ≥5.13, `NO_NEW_PRIVS` and the empty environment are applied before
  cell code runs, CAS reads verify by re-hashing (§4), and opening the
  event log verifies its hash chain.
- A capability-bypass found by the adversarial suite was fixed. It is
  recorded here as exactly that — a bypass found internally and fixed,
  covered by the suite that caught it — not as an audit finding.

Remaining gaps (still open, not closed by the above):

- **No external audit, no formal verification** of this repository's
  code (see §6; seL4's proofs do not extend to this integration).
- **Landlock is fail-open where unsupported:** below kernel 5.13 (or
  where Landlock is unavailable) a process cell runs without the
  Landlock filesystem restriction. This is documented behaviour, not a
  silent assumption, but it is a weaker sandbox on such kernels.
- **The event log is plaintext.** The unkeyed hash chain detects damage
  and partial edits only (§4); it provides no confidentiality for logged
  records and no proof against someone who can rewrite the files.
- **Sandbox report surfacing is landing:** reporting the applied
  sandbox back to the parent (`Ready{report}`) is part of a concurrent
  change, not yet the shipped behaviour described in §2.
- **Single-open store guard is landing:** a flock-based guard so a
  store is opened by one process at a time is likewise in a concurrent
  change, not yet shipped.
- Side channels and denial of service between hosts remain out of
  scope (§6).

## 9. Newly implemented local primitives

- Opt-in at-rest XChaCha20-Poly1305 envelopes are available through
  `sieveplate_store::AtRestKey`. AAD binds plaintext to a caller-defined
  identity such as a cell port. Key storage, backup and rotation policy
  remain operator responsibilities.
- Durable multi-cell prepare/commit/abort coordination is available through
  `sieveplate_core::TransactionCoordinator`, with idempotency keys and a
  recoverable JSON ledger.
- Durable timers, state migrations and replication ownership/quorum ledgers
  are available from `sieveplate-core` and `sieveplate-engine`.
- Runtime backup/restore commands copy a stopped runtime root into a new
  runtime root and verify a backup-v1 manifest.

Distributed scope, for the avoidance of doubt: the mesh and three-host
demo prove routing and invocation across hosts. There is no state
replication, consensus, or live migration — cells are single-homed
and an unreachable home host makes the cell unreachable. CAS snapshot
transfer by hash is the available portability primitive.

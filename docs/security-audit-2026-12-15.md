# Sieveplate security audit — 2026-12-15

Branch `security-audit`. Scope: fabric ingress, capability enforcement,
jail/sandbox, wasm cells, store/CLI backup paths, every `unsafe` block.
Method: manual reading of the code, plus the new `security` workflow
(`.github/workflows/security.yml`: cargo-audit, cargo-deny with `deny.toml`,
unsafe inventory with a budget, clippy security lints).

**Threat model used.** (1) A *cell* is untrusted code: in-vat Rust cells
are trusted-ish, but wasm and jailed process cells are fully hostile.
(2) An *unauthenticated network client* can reach the fabric TCP port.
(3) An *authenticated peer* has passed the SIEVE1 handshake (pinned or
TOFU key). (4) A *local unprivileged user* on the same machine.

## Summary

| Severity | Found | Fixed | Open |
|---|---|---|---|
| Critical | 2 | 2 | 0 |
| High | 4 | 4 | 0 |
| Medium | 6 | 6 | 0 |
| Low | 5 | 5 | 0 |
| **Total** | **17** | **17** | **0** |

Update 2026-12-16 (branch `validation-security-close`): SA-12, SA-15,
SA-16, SA-17 fixed; plus a deterministic fuzz pass over frame/envelope
decoding and identity parsing (`net::sa_tests::fuzz_frame_and_envelope_decoding`,
`identity::tests::fuzz_identity_parsing`; no crashes found).

Update 2026-12-15 (branch `validation-capsession-facets`): SA-07, SA-09,
SA-10 and SA-11 fixed under the peer trust model below; residuals are
listed per finding. Capability-session checklist and its tests:
`docs/capability-sessions.md`.

## Peer trust model (after SA-07/09/10/11)

An authenticated peer is **not** trusted with the whole fabric. It is
trusted only to speak for itself and for the cells/transactions it
legitimately participates in:

1. **Name binding (SA-07).** A peer may announce (`__hello`) only the
   fabric name equal to its authenticated identity, or a name the
   operator bound to that identity (`LinkConfig::with_fabric_alias`). A
   mismatch closes the link. Route announcements must come from the
   link's own name and may not claim a path to the receiving host.
2. **Sender binding (SA-09).** `from.host` must be the link's peer, or a
   host the mesh currently routes via that peer (legitimate forwarding).
   Nobody may claim to be the receiving host. Idempotency keys are
   namespaced: `dedup` must start with `"{from.host}/"`.
3. **Control kinds per participation (SA-09).** `__tx_inquire` is
   answered only to hosts recorded as participants of that transaction in
   the coordinator ledger; `__tx_commit`/`__tx_abort` are accepted only
   from the peer that sent the `__tx_prepare` for that transaction
   (recorded durably in `peer_gate.json`); `__replica_put` only from
   configured replication sources (`Host::allow_replication_from`, empty
   by default = deny) and only for bundles naming the sender as leader;
   any other reserved kind from a peer is denied. Denied calls get a
   typed fault on the caller's host, never a hang.
4. **Exactly-once resolution (SA-11).** A peer's `__reply`/`__fault` is
   admitted only for a promise this host actually sent toward a peer and
   that is still in flight; cells (wasm/process) may reply only to
   promises of envelopes delivered to them, once.
5. **Imported authority is re-validated (SA-10).** Capability tables of
   imported cells pass the importing host's `CapImportPolicy`.

Still trusted: an authenticated peer can send ordinary (non-reserved)
messages to any cell port it can name — cell-level authorization of
*inbound* peer traffic is the cell's job (no per-peer CapTable yet), and
distance-vector route announcements for third-party hosts are believed
(a peer can attract traffic for hosts it claims to reach; payloads stay
end-to-end attributable via rule 2 but are not end-to-end encrypted).


## Findings

### SA-01 — Critical — `TurnCtx::pipe` had no capability check (FIXED)
`crates/sieveplate-core/src/cell.rs:160` (`pipe`). `send` and `call` checked
the CapTable; `pipe` did not. A cell holding a single promise (even one to
itself) could pipe a continuation to **any** port on any host, so the cap
model could be bypassed entirely.
**Exploit:** `let p = ctx.call("self", "x", ..)?; ctx.pipe(p, "h/vault/secret", "drain")`.
**Fix:** `pipe` now needs CALL on the target (like `call`). Process cells
were already checked by `continuation_authorized` in the parent.
**Test:** reserved/cap tests in `proc_cell.rs`; in-vat path covered by the
same check as `call`.

### SA-02 — Critical — cells could emit runtime control kinds (FIXED)
`crates/sieveplate-core/src/vat.rs:371-395` (`turn`) dispatches
`__replica_put`, `__tx_prepare/commit/abort/inquire`, `__ping`, `__reply`,
`__fault` to kernel paths **before** any handler or sender check. Any cell
with a plain SEND cap on a port (in-vat via `TurnCtx::send`, wasm via a
guest `send` line, jailed worker via a stamped envelope) could:
- send `__tx_abort` / `__tx_commit` with a guessed tx id to roll back or
  force-commit another cell's held state;
- send `__replica_put` to make the target host store arbitrary bytes in its
  CAS and log a forged `replica.receive` audit record;
- send `__reply`/`__fault` with a chosen id to resolve or fail any pending
  promise on the host.
**Fix:** `Envelope::is_reserved_kind` (any `__` prefix) is rejected in
`TurnCtx::send/call/pipe` (`cell.rs:104`), in the wasm guest `send` path
(`wasm_cell.rs`), and in `envelope_authorized` / `continuation_authorized`
for jailed workers (`proc_cell.rs:42`). Worker replies (`__reply`, from=None)
stay allowed — see SA-11.
**Test:** `proc_cell::tests::reserved_control_kinds_denied_even_with_caps`.

### SA-03 — High — no pre-auth handshake timeout (FIXED)
`crates/sieveplate-fabric/src/net.rs:236` (`inbound`). The responder waited
forever for a handshake frame. An unauthenticated client could open
thousands of idle sockets, each pinning a task and an fd (classic
slowloris; reaches fd exhaustion and kills new links, including legit
peers).
**Fix:** TCP inbound handshakes are bounded by `HANDSHAKE_TIMEOUT` = 10 s
(`net.rs:35`). The GitHub-issue bus transport (minutes of latency by
design) passes `None`.
**Test:** `net::sa_tests::silent_client_hits_handshake_timeout`.

### SA-04 — High — path traversal via vat/cell names (FIXED)
`crates/sieveplate-engine/src/wasm_cell.rs` (`create`):
`root.join("wasm-state").join(&vat).join(&name)` then `create_dir_all` +
writes of the guest's state file, which is then preopened **read-write** as
`/state` for the guest. Names came unchecked from specs, `restore_cell`,
and `import_cell` (migration/replication from a peer). A name like
`../../../home/u/.ssh` makes the wasm guest's `/state` an arbitrary
host directory.
**Fix:** `sieveplate_core::validate_name` (`port.rs:50`) rejects empty,
`.`, `..`, `/`, `\`, control chars and names > 128 bytes. Applied in
`Host::start` (vat names), `create_cell`, `restore_cell`, `import_cell`, and
`WasmCellManager::create`.
**Tests:** `port::name_tests::traversal_names_rejected`,
`wasm_cell::tests::traversal_cell_name_rejected`.

### SA-05 — High — wasm cells had no CPU or memory limits (FIXED)
`crates/sieveplate-engine/src/wasm_cell.rs` (`compile`, `run_turn`).
`Engine::default()`, no fuel, no epoch, no `StoreLimits`. A guest with
`loop br 0` pinned a blocking-pool thread forever (and with it the cell,
since turns are serial); `memory.grow` could take up to 4 GiB per instance.
**Fix:** fuel metering on; every turn gets `WASM_TURN_FUEL` = 10^10
instructions (`wasm_cell.rs:67`); `StoreLimits` caps linear memory at
512 MiB (same as the process jail rlimit) and 1 instance.
**Tests:** `infinite_loop_guest_exhausts_fuel`, `memory_grow_past_cap_denied`.

### SA-06 — High — host private keys written world-readable (FIXED)
`crates/sieveplate-fabric/src/identity.rs:94` (`load_or_create`) and the
rotation path wrote `identity.json` (Ed25519 seed + ML-DSA secret key) with
`fs::write`, i.e. 0644 under the usual umask. Any local user could copy the
host identity and impersonate the host to every peer that pins it.
**Fix:** `write_private` (`identity.rs:532`) creates the file `O_EXCL`,
mode 0600, fsynced. Existing 0644 files are tightened to 0600 on load.
**Test:** `identity::tests::identity_file_is_owner_only`.

### SA-07 — Medium — `__hello` lets an authenticated peer claim any fabric name (FIXED)
`net.rs:189`. After the handshake, the first `__hello` names the peer's
fabric host and the link is re-keyed to that name without checking it
against the authenticated identity (`channel.peer.host`). A pinned peer
`mallory` can announce `__hello: alpha` and receive traffic meant for
`alpha`. Route announcements (`mesh.rs` `learn`) have the same property:
any peer can announce a short path to any host.
**Originally open because:** fabric names and identity names legitimately differ in the
current deployments (aliases, bus transport). Fix direction: bind fabric
name to identity in `known_peers.json` and reject mismatching hello /
announcements.
**Fix:** `net.rs` `pump` checks every `__hello` name against the link's
authenticated identity (or an explicit `LinkConfig::with_fabric_alias`
binding) and closes the link on mismatch. Route announcements whose
`from` differs from the link's name are dropped, and entries for the
receiving host are stripped. Tests that dialled under throw-away identity
names (`mesh.rs`) now use the host's own identity.
**Residual:** paths to *third-party* hosts in announcements are believed
(distance-vector); see trust model.
**Test:** `capsession::capsession_hello_name_bound_to_identity`.


### SA-08 — Medium — predictable temp files in microVM launch (FIXED)
`crates/sieveplate-microvm/src/lib.rs` wrote
`/tmp/sieveplate-fc-<pid>.json` with `fs::write`, which follows a symlink a
local user planted (pid is guessable), overwriting any file the (often
root) launcher can write.
**Fix:** `write_exclusive` (`lib.rs:90`): remove stale entry, then
`O_CREAT|O_EXCL`, 0600 — a raced symlink makes the create fail.
**Test:** `write_exclusive_does_not_follow_symlinks`.

### SA-09 — Medium — authenticated peers are fully trusted (FIXED, trust model above)
`crates/sieveplate-fabric/src/router.rs:586` (`deliver`). Envelopes from a
peer are delivered with whatever `from`, `kind`, `dedup` and `reply_to`
the peer chose. A peer can therefore send `__tx_inquire` (harmless: reads a
verdict), `__tx_abort`/`__replica_put` to any vat, spoof `from` ports, and
pre-seed `Envelope.dedup` keys so a later legit send with that key is
dropped as a duplicate (`vat.rs:396`). Cells do not have a per-peer
CapTable. This matches the documented trust model (pinned peer = same
administrative domain), but it means one compromised host compromises
the fabric.
**Fix direction:** per-peer allowlist of control kinds; check `from.host`
equals the link's peer name for non-forwarded traffic; namespace dedup keys
by origin host and verify on receipt.
**Fix:** `sieveplate-fabric/src/peer_gate.rs` (`base_admit`: sender-host
binding, dedup-key namespace, reply admission) and
`sieveplate-engine/src/peer_gate.rs` (`HostPeerGate`: per-kind,
per-transaction, per-source rules), applied in `net.rs` before
`Fabric::deliver`.
**Tests:** `capsession::capsession_spoofed_sender_host_rejected`,
`capsession::capsession_tx_inquire_answered_only_to_participants`,
`capsession::capsession_replica_put_only_from_configured_sources`,
plus the existing `tx_remote_inquiry` and `replication_remote` suites
under the gate.


### SA-10 — Medium — migrated/replicated capability tables are trusted (FIXED)
`crates/sieveplate-engine/src/host.rs:1098` (`import_cell`). The caps of an
imported cell are bincode-decoded from the export and installed as is. A
malicious source host (or a forged `__replica_put` bundle — now blocked for
cells by SA-02, still possible for peers per SA-09) can mint any capability
on the destination. The snapshot hash check is integrity, not authority.
**Fix direction:** intersect imported caps with a destination-side policy,
or require the destination operator to re-grant.
**Fix:** `Host::import_cell` runs the imported CapTable through
`Host::cap_import_policy` (`CapImportPolicy`): the default drops caps to
runtime-reserved endpoints; `AllowList` keeps only caps under configured
path prefixes with intersected rights. Slot indices are preserved; every
narrowing is logged (`cap.import_narrowed`).
**Residual:** the default is permissive for ordinary targets (backward
compatible); operators who import from less-trusted hosts should set an
`AllowList`.
**Test:** `peer_gate::tests::sa10_import_policy_preserves_slots_and_intersects`.


### SA-11 — Medium — wasm/process cells can resolve any promise id (FIXED)
`wasm_cell.rs` (`GuestMessage::Reply`) and `proc_cell.rs:43`: a guest
`reply` with an arbitrary `id` becomes a `__reply` that resolves that
promise host-wide. Ids come from a counter, so they are guessable. A hostile
guest can answer calls that other cells made to third parties.
**Fix direction:** only allow a reply id that equals the `reply_to` of an
envelope delivered to that cell and not yet answered.
**Fix:** process cells keep an owed-reply set (the `reply_to` of every
envelope forwarded to the worker); a worker `__reply` for an id not owed,
or a second reply, is dropped. Wasm cells may reply only to the envelope
being handled, once. Across hosts, `base_admit` rejects replies for ids
not in flight; `Promises::try_resolve` and `CapSession` give the typed
`UnknownPromise` / `AlreadyResolved` errors.
**Tests:** `proc_cell::cap_gate_tests::sa11_proc_reply_only_for_owed_promise_once`,
`wasm_cell::tests::sa11_wasm_reply_only_for_handled_promise_once`,
`capsession::capsession_forged_reply_for_unknown_promise_rejected`,
`promise::tests::try_resolve_rejects_unknown_and_resolved`.


### SA-12 — Medium — 64 MiB sealed frame allocation per authenticated frame (FIXED)
`net.rs` (`read_sealed`, `pump`). Default sealed-frame limit is now
`DEFAULT_MAX_FRAME` = 4 MiB (`LinkConfig::with_max_frame`, capped at 64 MiB).
The length is checked against the limit AND a per-identity in-flight byte
budget (`PeerBudget`, default 16 MiB, shared across all links of that
identity) BEFORE allocating. An over-limit frame is streamed to a sink
(never allocated), its AEAD sequence slot skipped, and counted; the link is
closed after `DEFAULT_MAX_FRAME_VIOLATIONS` violations (3 at the time of this audit; 1 since 2026-12-21, review N4: the first discarded frame closes the link so no message is dropped silently). The writer refuses to send
frames over its own limit.
**Tests:** `net::sa_tests::sa12_64mib_frame_rejected_without_allocation`,
`sa12_peer_budget_bounds_in_flight_bytes`, `sa12_link_closed_after_repeated_violations`.

### SA-13 — Low — backup copy briefly world-readable, setuid bits kept (FIXED)
`crates/sieveplate-store/src/backup.rs:122` (`copy_hashed`) created the copy
with default mode and only then copied the source mode, so `identity.json`
was 0644 for the copy duration; setuid/setgid bits were preserved.
**Fix:** create 0600, then apply `mode & 0o777`.
Backup restore itself is safe: it walks the real backup tree, refuses
symlinks (`walk`), never uses manifest names as paths, refuses an existing
destination and stages into `<dest>.partial`.

### SA-14 — Low — `unsafe` without justification (FIXED)
18 `unsafe` sites remain (was 21): eventlog `flock` (2), jail
setrlimit/prctl/socket/close (4), senses eBPF syscall/socket/recvfrom/close
+ geteuid helper (5), OS init waitpid/mount/sethostname/reboot (7). Each now
has a `// SAFETY:` comment; three were removed (`__errno_location` derefs
replaced with `io::Error::last_os_error()`, duplicate `geteuid` folded into
one helper). The `security` workflow denies
`clippy::undocumented_unsafe_blocks` and fails if the count grows past 18.
Budget since raised deliberately: 19 for the SA-15 test-only raw-syscall
probe, 20 (Dec 16) for the glibc `malloc_trim` call in
`Host::trim_allocator` (returns freed heap pages after bulk eviction).

### SA-15 — Low — seccomp has no argument filtering; no namespaces (FIXED)
`crates/sieveplate-jail/src/sandbox.rs`, `parent.rs`. Argument rules:
`mmap`/`mprotect` with `PROT_EXEC` denied; `fcntl` only
F_GETFD/F_SETFD/F_GETFL/F_SETFL. `clone`/`clone3`/`ioctl`/`unshare`/`setns`
/`execve` remain off the allowlist entirely. Workers are spawned through
util-linux `unshare --user --mount --pid --net --ipc --fork --kill-child`
(fixed path, no new `unsafe`) when a one-time probe shows unprivileged
userns works; otherwise they run with shared namespaces and the
`SandboxReport.namespace_note` carries the fallback reason (e.g. Ubuntu
AppArmor `apparmor_restrict_unprivileged_userns`). The worker verifies
namespaces itself by comparing `/proc/self/ns/*` with the parent's ids and
reports `namespaces` + `seccomp_arg_filters`. Policy `namespaces = false`
opts out (reported).
**Tests:** `crates/sieveplate-jail/tests/sandbox_enforced.rs` (harness-less,
re-execs itself): `sa15_denied_{mmap_exec,mprotect_exec,fcntl_dupfd,ioctl,
clone_newuser,unshare,socket}`, `sa15_report_lists_namespaces` /
`sa15_fallback_reason_reported`, `sa15_worker_spawn_path_reports_namespaces`.
The `security` workflow job `jail-sandbox` runs it on the stock runner and
with the AppArmor restriction lifted (`SIEVE_REQUIRE_USERNS=1`).
Unsafe budget 18 → 19: one test-only raw-syscall probe (`// SAFETY` documented).

### SA-16 — Low — `wasm:<path>` templates read any host file (FIXED)
`wasm_cell.rs` (`resolve_module_path`, `module_bytes`). `wasm:<path>` loads
only from allowlisted module dirs (default `<root>/modules`, plus
`SIEVE_WASM_MODULE_DIRS`, or `WasmCellManager::set_module_dirs`); `..` is
refused, the target is canonicalized and must stay inside the canonical
dir (symlink escapes refused). `wasm:sha256:<hash>` (and `cas:<hash>`)
load integrity-checked bytes from the CAS. Tests/examples moved off
absolute paths.
**Test:** `wasm_cell::tests::sa16_wasm_module_paths_confined`.

### SA-17 — Low — panics on malformed identity file (FIXED)
`identity.rs`: `load_or_create` validates JSON, host name, and both seeds
(hex, 32 bytes) and returns `FabricError::CorruptIdentity { path, reason }`;
`LinkConfig::open` (host start) fails cleanly.
**Tests:** `identity::tests::sa17_corrupt_identity_is_typed_error`,
`identity::tests::fuzz_identity_parsing`.

## Supply chain
`deny.toml` allows only permissive/weak-copyleft licenses, crates.io as the
only source, no git deps, bans `openssl-sys`, and fails on RustSec
vulnerabilities, unsound and yanked crates. `cargo audit --deny warnings`
runs in the same workflow (weekly schedule too). Runner results for the
final commit are listed in the PR / branch report.

## Addendum 2026-12-21: `sieve exec` sandbox (review C2)

`sieve exec` was rebuilt after a review showed it left the network open,
let `setsid` children outlive the timeout and reported large output as a
timeout. What it now enforces is listed in SECURITY.md §2a. Four new
`unsafe` sites, all in `crates/sieveplate-ctl/src/exec_cmd.rs`, all plain
syscalls with integer arguments or on our own child processes:

1. `landlock_create_ruleset(NULL, 0, VERSION)` to read the kernel's ABI.
2. `prctl(PR_SET_CHILD_SUBREAPER)` so orphaned descendants come back to us.
3. `kill(-pgid, SIGKILL)` on the command's own process group.
4. `kill` + `waitpid` of re-parented leftover children.

The existing `pre_exec` site now runs in a single-threaded process
(`exec` dispatches before the Tokio runtime starts), so the allocations in
the Landlock setup after `fork` are safe. Regression tests:
`crates/sieveplate-ctl/tests/exec_sandbox.rs`.

## Addendum 2026-12-22: allocation regression test

Three new `unsafe` sites (budget 26 → 29), all test-only, in
`crates/sieveplate-engine/tests/alloc_per_hop.rs`: a counting global
allocator (`unsafe impl GlobalAlloc` with `alloc` and `dealloc`) that
forwards each call to `std::alloc::System` with the caller's layout and
only increments a counter. It is compiled into that test binary alone, and
gates the turn-path allocation count per message hop.

## Update, Dec 24, 2026: language kits

Two new `unsafe` sites (budget 22 → 24, after the
OS crate and its 7 sites moved to `platforms/`), both in
`crates/sieveplate-ctl/src/kit/worker.rs`: the `pre_exec` hook that hands a
worker its socket on descriptor 3 (`prctl`, `fcntl` and `dup2`, all
async-signal-safe and integer-only), and `kill` of the worker's own process
group. The lock-down itself (`sieve __kit-jail`) reuses the Landlock and
seccomp code of `sieve exec`, adds a rule against signalling other processes,
and runs in a fresh single-threaded process that then execs the worker.

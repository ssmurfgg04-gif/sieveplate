# Sieveplate Workstream G — Recovery & Reliability audit (HEAD 4e05ce9)

Repo: `/home/ryioshi/Projects/sieveplate-gpu`, HEAD verified `4e05ce9 test: fix timer idempotency test's hidden now_ms dependency`.
`git ls-remote origin HEAD` = same `4e05ce9aaab920062ec69802512f1a00844ce679` at audit start (remote had not moved; stayed on 4e05ce9 regardless).
Machine: i5-8350U 4C/8T, Arch Linux, NVMe; `/home` is btrfs on NVMe, `/tmp` is tmpfs (matters below).
Worktree used for runs: `/tmp/opencode/sieve-G` at 4e05ce9, `CARGO_TARGET_DIR=/tmp/opencode/sieve-target-G`.
Raw logs: `docs/benchmark-sprint-2026-12-15/raw/G/`.

**Terminology discipline (used throughout):** SIGKILL/process-kill tests are *never* described as power-loss tests. Categories are kept separate: (1) process kill = page cache survives; (2) dm-flakey `drop_writes` = device-layer simulation, closest VM proxy, still not hardware power loss; (3) file-mutilation unit simulations (zero/truncate/corrupt a file, then reopen) = software-level torn-write models; (4) graceful `Host::shutdown()` + new `Host` on same root = in-process restart simulation, weaker than (1) because shutdown drains/flushes cleanly.

## 1. Inventory of existing recovery/reliability tests

### 1A. SIGKILL / process-kill

| Test / harness | File | Failure injected | Asserts | CI job |
|---|---|---|---|---|
| `crash_harness` (example binary, parent/child) | `crates/sieveplate-store/examples/crash_harness.rs` (415 lines) | Parent spawns same binary as child writing objects/event appends continuously; parent journals every *acknowledged* op (fsynced journal), sleeps random 0.3–2.0 s, **SIGKILLs** child, reopens store+log in parent | Every acked `put`, every flushed deferred batch (10), every flushed event-log append (flush every 200) is present and hash-verifies; `EventLog::verify()` passes after open-time torn-tail truncation; CAS `tmp/` leftovers from kill window are reported, not failed | `durability.yml` `crash-harness-fs-matrix` (ubuntu-latest, loop-mounted ext4/xfs/btrfs, 8 iterations, `grep -q "0 failed"`); `validation-benches.yml` `crash-harness-default` (runner default fs, 10 iterations) |
| Solar destructive demo | `crates/sieveplate-ctl/examples/solar.rs` (504 lines) run via `heavy-benchmarks.yml` | `solar run` (1000 assets, 30 days) in background; after `CHECKPOINT day=10` appears +2 s, **`kill -9`** the process | `solar recover` prints `SOLAR-RECOVERED` + `mismatches=0` (per-asset totals regenerate deterministically and match checkpoint reference totals); resume run reaches `SOLAR-COMPLETE` + `mismatches=0`; `solar jail` prints `JAIL-DEMO-OK` | `heavy-benchmarks.yml` `solar-demo` — **workflow_dispatch only**, ubuntu-latest |
| `peer_death_mid_call_fails_not_hangs` | `crates/sieveplate-ctl/tests/adversarial.rs:45` | Peer host dies (in-process host dropped/shut down) mid-call | Caller's promise FAILS fast rather than hanging | `ci.yml` `check` (`cargo test --workspace`) |

Notes: `crash_harness` header (lines 1–44) explicitly states SIGKILL ≠ power loss. Solar kill point is *after* a checkpoint completes (+2 s), not a random mid-checkpoint kill — see gaps.

### 1B. dm-flakey fault injection / power-loss simulation (device layer)

| Test / harness | File | Failure injected | Asserts | CI job |
|---|---|---|---|---|
| `powerloss_ci` (example binary, `write`/`verify` modes) | `crates/sieveplate-store/examples/powerloss_ci.rs` (246 lines) | Designed for dm-flakey volume: writes pass 10 s, then 3 s `drop_writes` windows where device silently drops writes while fsync returns success; writer then SIGKILLed, volume unmounted, `fsck.ext4 -y -f` on loop device, remounted | (1) store OPENS and VERIFIES after loss (never silently corrupt; verify-on-read + event-log chain); (2) entries acked (journal-fsynced) *before* drop window present after recovery — entries acked *during* window MAY vanish; (3) never-flushed deferred objects may vanish, store still opens cleanly. Integrity-failed survivors classified as lost, not violations (commit `ab897ae`). Exit 0 iff `POWERLOSS_OK` | `durability.yml` `power-loss-ext4` (ubuntu-latest, ext4 only, 2 GiB loop image, `dmsetup create pl0 --table "0 N flakey /dev/loop8 0 10 3 1 drop_writes"`, write 28 s / ≤1.5 GiB, fsck, verify) |

### 1C. File-mutilation "power-loss" unit simulations (no device, no OS crash)

| Test | File | Failure injected | Asserts | CI job |
|---|---|---|---|---|
| `power_loss_zeroed_sealed_segment_recovers_to_consistent_prefix` | `crates/sieveplate-store/src/eventlog.rs:1288` | After 80 appends + flush + rotations, zero out a whole sealed (non-active) segment file (64 KiB zeros) | Reopen succeeds (repair, not fail); `verify()` passes; surviving records are a contiguous prefix from seq 1; repair stops at damaged segment (`len < total_before`, non-empty) | `durability.yml` `store-tests` (`cargo test --release -p sieveplate-store`) + `ci.yml` workspace |
| `power_loss_torn_sealed_tail_recovers_to_consistent_prefix` | `eventlog.rs:1337` | Truncate sealed segment mid-record (−64 bytes) | Same prefix-repair asserts | same |
| `tampered_complete_record_in_sealed_segment_stays_fatal` | `eventlog.rs:1378` | Rewrite hash hex of first record in sealed segment (well-formed JSON, wrong hash) | Reopen **fails** — power-loss repair never papers over a complete hash-mismatched record | same |
| `open_truncates_torn_tail` | `eventlog.rs` | Torn final record in active segment | Open truncates torn tail, log usable | same |
| `rotation_durability_dir_synced_before_ack_and_reopen_clean`, `compaction_unlinks_dir_fsynced_and_fresh_reopen_clean`, `fsync_dir_helper_effect_and_counting` | `eventlog.rs` | Rotation/compaction + reopen; dir-sync counting wrapper | Dir fsyncs happen before acks; fresh reopen clean; `fsync_dir` counter increments exactly as specified; missing dir errors (no panic) | same |

### 1D. fsync-lie detection — read-back verification (commit `a21ca69`)

> Removed on 2026-12-21 (review I2): the read-back went through the page cache, so it could not detect a write the device dropped. Kept here as the record of what was measured.

Implementation: `sync_verify_and_repair` in `crates/sieveplate-store/src/cas.rs:167` — `sync_all`, read content back through same handle, SHA-256 compare; on mismatch rewrite original bytes once (`flush_verify_repairs`), re-verify; on second mismatch inc `flush_verify_failures` and return error *"device is not honoring syncs; refusing to claim durability"*. Wired into: (a) deferred group-commit flush via `PendingFile::sync_and_verify` (`cas.rs:155`), (b) synchronous `put` path (`cas.rs:394`). **Scope: CAS objects only.** EventLog flush is fdatasync (`sync_data`) with no read-back — its lying-device defence is open-time chain verify + prefix repair (§1C).

| Test | File | Failure injected | Asserts | CI |
|---|---|---|---|---|
| `flush_readback_verify_repairs_a_dropped_write` | `cas.rs:1377` | `put_deferred`, then overwrite object on disk with same-length garbage (exact bytes the read-back would see if device dropped the write) before `flush()` | `flush()` returns 1, on-disk bytes restored to original, `get` returns original, `stats.flush_verify_repairs == 1` | `durability.yml` store-tests + `ci.yml` |
| `verify_fails_loudly_when_content_never_matches` | `cas.rs:1409` | Deliberately wrong expected hash (`"f"×64`) passed to `sync_verify_and_repair` | Error contains `not honoring syncs`; repairs=1, failures=1 (fail-stop, durability never claimed) | same |

Documented boundary (`cas.rs:159-166`, docs §6): a device that lies about *reads* too (serving stale bytes that hash correctly) is undetectable at this layer. Tests simulate the dropped-write symptom at file level; no test runs read-back against a real lying device (dm-flakey `drop_writes` job §1B does not assert read-back repair counters — its writer can lose acked-during-window writes by design).

### 1E. Bitrot / corruption detection & repair (software level)

| Test | File | Injected | Asserts |
|---|---|---|---|
| `put_get_roundtrip_and_verify`, `put_repairs_same_length_corruption`, `put_repairs_truncated_and_zero_length_objects`, `put_deferred_repairs_corrupt_existing`, `put_deferred_requeues_existing_survivor`, `put_on_unflushed_deferred_takes_verified_sync_path` | `cas.rs` (14 tests total in file) | Byte-flip / truncate / zero object on disk; corrupt existing object before re-put | Verify-on-read hash check; `put` repairs by rewrite; zero-length treated as corrupt |
| `corrupted_blob_is_refused` | `crates/sieveplate-ctl/tests/adversarial.rs:150` | Flip one byte in CAS object file | `get` returns `StoreError::Integrity`, never corrupted bytes |
| `forged_event_is_rejected_on_open` | `adversarial.rs:182` | Append forged record with deadbeef hash/prev; rewrite existing record attrs in place | `EventLog::open` fails (chain/hash verification) |
| `chain_append_verify_and_tamper_detection` | `eventlog.rs` | Tamper record | Verify/chain detects |
| `tampered_chunk_detected`, `materialize_round_trips_byte_identical` | `crates/sieveplate-store/src/chunkdedup.rs` | Tamper a chunk | Materialize hash-verifies every chunk; tamper detected |
| `encrypted_round_trip_and_tamper_detection` | `encrypted.rs` | Tamper ciphertext | Detection on read |
| `corrupt_magic_rejected`, `truncated_frame_rejected`, `doctored_length_header_rejected` | `compress.rs` | Corrupt zstd framing | Decompress rejects |

No scrub/periodic-verification code exists (`scrub` search: zero hits in `*.rs`). Bitrot is detected only on read or on re-put; latent corruption in never-read objects (cold replicas, old snapshots) stays latent until touched.

### 1F. Snapshot replication / promotion

| Test | File | What it does | Asserts | CI |
|---|---|---|---|---|
| `ownership_generation_and_quorum_are_durable` | `crates/sieveplate-engine/src/replication.rs:259` (unit) | Open `ReplicationLedger`, set owner+quorum | Ledger durable across reopen; generation/quorum semantics | `ci.yml` workspace |
| `replication_ships_acks_and_promotes` | `crates/sieveplate-ctl/tests/replication.rs:43` (e2e) | Three `Host`s in one process; leader counter +=13; `replicate_cell` (export snapshot fsynced → bincode bundle → `store.put` on each replica CAS as cold copy → durable ack per replica on leader ledger → quorum eval + audit); `promote_replica` locates bundle via replica's last `replica.receive` audit event, `import_cell` re-verifies snapshot hash | generation=1, both replicas acked, quorum(3) met, cold replica refuses traffic pre-promotion (`get` errors), acks survive ledger reopen, re-replicate bumps generation=2, promoted replica serves state `13` | `ci.yml` workspace only (no dedicated job) |

Boundaries (stated in code/docs): same-process hosts only — no network transport, no replica crash during ship, no concurrent/stale-generation promotion test. Cross-process callers ship `CellExport` themselves.

### 1G. Durable timers — firing after restart

| Test | File | Scenario | Asserts | CI |
|---|---|---|---|---|
| `timer_queue_persists_due_and_rejects_reused_idempotency_key` | `crates/sieveplate-core/src/timer.rs:152` (unit) | Schedule timer deadline=100ms; probe `due(99)`/`due(100)`; reschedule same idempotency key with different payload; reopen queue from disk | due boundary exact; conflicting reuse rejected; reopened len=1; `remove_fired` empties | `durability.yml` store-tests runs `-p sieveplate-core`; `ci.yml` |
| `durable_timer_fires_and_is_removed` | `crates/sieveplate-ctl/tests/timers.rs:66` | Schedule via host (deadline now+2000ms, shared deadline), duplicate schedule same key/payload different generated id | Fires through fabric into counter (=7), removed from durable queue only after acceptance (`pending()==0`), duplicate is no-op (`pending()==1` after both schedules), `timer.fired` audit with key, fresh `due_timers(0)` empty | `ci.yml` workspace |
| `timer_survives_restart_and_refires` | `timers.rs:119` | Schedule 1500 ms timer, **graceful** `host.shutdown()`, new `Host` same root, recreate counter cell | Boot re-arm: `pending()==1` immediately after restart; fires exactly once (counter==7, not 14); queue drains | `ci.yml` workspace |

HEAD itself (`4e05ce9`, `3dcb1c8`) is timer-test deflaking (shared deadline, 2 s+ polling waits) — evidence these tests were timing-sensitive. Clock source: `now_ms()` = `SystemTime::now()` wall clock (`timer.rs:140`); `due()` is `deadline <= now_ms`. No clock-jump (forward/backward) test exists anywhere.

### 1H. Resurrection / manifest restore

The word "resurrect" does not appear in Rust sources; resurrection is explicit, caller-driven restore, **not** automatic on `Host::start`. Boot recovery in `Host::start` (`host.rs:162-276`) reopens store/log, rebuilds relay outbox (`relay.recover()`), reopens timer queue + re-arms `TimerService`, reopens transaction ledger + spawns in-doubt abort, reopens replication ledger — but never recreates cells from the event log. Cells come back only via explicit `restore_cell` or an external manifest driver.

| Mechanism/test | File | What it does | Asserts |
|---|---|---|---|
| `phase1_vertical_slice_success_criteria` step 5 | `crates/sieveplate-ctl/tests/vertical_slice.rs:110` | `snapshot_cell` → `destroy_cell` → `restore_cell(hash)` | Restored counter == 13 (state resurrects from content hash after destruction; same host/process, no restart) |
| Solar checkpoint manifest + `restore_all` | `crates/sieveplate-ctl/examples/solar.rs:130-161,253,421` | Atomic manifest: single `checkpoint.json` (entries+totals+day) written temp→fsync→rename→dir fsync, LAST after referenced snapshots durable; legacy `root.manifest` fallback read | After SIGKILL, `recover` restores every asset cell from manifest hashes and verifies totals `mismatches=0` (1000 assets in CI demo) |
| `million_cells` example (evict/wake cycles) | `crates/sieveplate-engine/examples/million_cells.rs` | Create N cells in one Host, evict all (snapshot to CAS = scale-to-zero), wake all (wake storm), destroy all | RSS/leak accounting; resurrection-from-snapshot correctness at scale *within one process lifetime*. No host restart, no manifest reload. CI: `validation-benches.yml` `million-cells` job (100k + 1M, dispatch/PR/push) — timing/RSS owned by workstreams D/E; correctness semantics here: no restart-resurrection asserted at 1M |
| `ReplicaManifest` / `ChunkManifest` | `replication.rs`, `chunkdedup.rs` (`manifest_json_round_trip`) | Replication manifest = leader ledger JSON (owner/generation/quorum/replica acks); chunk manifest = CAS object | Round-trip + durable ledger reopen (§1F) |

### 1I. Recovery-adjacent restart tests (graceful shutdown + new Host; NOT SIGKILL)

| Test | File | Restart semantics asserted |
|---|---|---|
| `relay_recovers_committed_sends_across_host_restart` (+ `relay_retries_until_the_peer_returns`) | `crates/sieveplate-ctl/tests/relay.rs:171` | Committed-but-undelivered outbox send survives restart via boot scan of `turn.ok` records; delivered once peer reachable; at-least-once (consumer idempotency required) |
| `coordinator_recovery_aborts_in_doubt_transactions` | `crates/sieveplate-ctl/tests/transaction.rs:197` | Crash simulated as prepare-then-graceful-shutdown; on restart boot recovery aborts in-doubt tx, participants restored, no tx stays in-doubt |
| `transact_commits/aborts...` + core `transaction_prepare_commit_and_idempotency`, `abort_is_recoverable_and_commit_of_abort_fails` | `transaction.rs` (ctl + core) | 2PC commit/abort audit + idempotency |
| `relocation_moves_state_caps_and_audit_between_hosts` | `crates/sieveplate-ctl/tests/migration.rs:60` | Export (fsynced) → import with hash verification → destroy source; state+caps+audit preserved. Docs: relocation is non-atomic — crash between import and destroy leaves both copies; no crash test at that window |
| `persist_failure_rolls_back_and_suppresses_delivery`, `reply_delivery_implies_flushed_verified_snapshot`, `committed_outbox_is_durable_and_failed_delivery_goes_to_relay`, `evict_hash_is_flushed_and_verified_or_err` etc. (7 vat tests) | `crates/sieveplate-core/src/vat.rs` | Pre-delivery commit boundary: reply delivered only after snapshot fsynced+verified; persist failure rolls back in-memory state and suppresses reply/outbox; evict hash flushed-or-error and cell stays live on error |
| `gc_with_concurrent_writer_never_loses_a_returned_put`, `flush_serialized_under_concurrent_puts`, `gc_does_not_race_a_put` | `cas.rs` | Concurrency-vs-GC durability under load (no crash injected) |

### 1J. Reboot simulation

No reboot/power-cycle test of the store exists in-repo. `os.yml` boots the sieveplate OS in QEMU and asserts milestones including `CELL-RESTORED` and `SHUTDOWN-CLEAN`, ending in a *clean* poweroff (boot smoke with a restore assertion, not crash/power-loss recovery of the store). The dm-flakey job (§1B) + file-mutilation units (§1C) are the only power-loss-shaped evidence, and both are explicitly labelled proxies in their headers.

## 2. CI map (`.github/workflows/`, all at 4e05ce9)

| Workflow | Jobs relevant to G | Runner | Triggers | dm-flakey / privileges |
|---|---|---|---|---|
| `ci.yml` | `check`: fmt + clippy `-D warnings` + `cargo test --workspace` (all §1A peer-death, §1F, §1G ctl, §1H vertical-slice, §1I tests run here); `sandbox`: jail+adversarial ctl tests | `ubuntu-latest` | push `main`, PRs | dm-flakey not in this workflow |
| `durability.yml` | `crash-harness-fs-matrix` (SIGKILL, ext4/xfs/btrfs loop vols, 8 iter); `power-loss-ext4` (dm-flakey, ext4 only); `store-tests` (`cargo test --release -p sieveplate-store` + `-p sieveplate-core`) | `ubuntu-latest` (sudo loop/dmsetup — GitHub runners permit) | push `main`+`durability-hardening`, PRs, dispatch | **dm-flakey runs in CI** (not skipped): `sudo modprobe dm_flakey`, `sudo losetup /dev/loop8`, `sudo dmsetup create pl0 … drop_writes`, `sudo mount`. It is a gate (verify step `grep POWERLOSS_OK \|\| exit 1`) |
| `validation-benches.yml` | `crash-harness-default` (SIGKILL ×10, runner default fs); `million-cells` (100k/1M probe); `corrected-storage-bench`, `economics-bench` | `ubuntu-latest` | push `main`+`durability-hardening`, PRs, dispatch | — |
| `heavy-benchmarks.yml` | `solar-demo` (SIGKILL destructive test, §1A); `sieve-bench`; `savina-attempt` (compile-only probe, **not a gate**); `deathstar-attempt` (probe, not a gate) | `ubuntu-latest` | **workflow_dispatch only** | — |
| `bench-vs-linux.yml`, `os.yml`, `three-host-demo.yml` | No recovery assertions (bench / QEMU boot smoke / 3-runner mesh demo) | `ubuntu-latest` | various | — |

Docs claim (unverified by G locally): durability+ci+validation green at `ab897ae` and re-verified at `719f1ab`; heavy bench/solar/deathstar green, savina failing on external Maven HTTP-blocker (since addressed in `efe2d52`, compile-only attempt).

## 3. Local run results (this sprint, i5-8350U)

All runs in worktree `/tmp/opencode/sieve-G` @4e05ce9, `CARGO_TARGET_DIR=/tmp/opencode/sieve-target-G`, holding `/tmp/opencode/sievebench.lock` (`flock -w 3600`), after baseline bench pid 53169 exited. Raw logs in `docs/benchmark-sprint-2026-12-15/raw/G/`; machine load was ~9–11 at run start (other sprint agents building), falling to ~1.7 later — wall times below include that contention and first-time release builds in this target dir.

| Suite | Command | Result | Wall |
|---|---|---|---|
| store unit (release) | `cargo test --release -p sieveplate-store` | **41 passed, 0 failed** (`store-release.log`) — incl. `flush_readback_verify_repairs_a_dropped_write`, `verify_fails_loudly_when_content_never_matches`, `power_loss_zeroed/torn_sealed_*`, `tampered_complete_record_*_stays_fatal`, put-repair/bitrot/GC-concurrency tests | 101 s |
| core unit (release) | `cargo test --release -p sieveplate-core` | **18 passed, 0 failed** (`core-release.log`) — incl. timer queue persistence/idempotency, transaction prepare/commit/abort, vat commit-boundary tests | 57 s |
| ctl targeted (release) | `cargo test --release -p sieveplate-ctl --test timers --test replication --test relay --test transaction --test adversarial --test vertical_slice --test migration` | **15 passed, 0 failed** (4+1+2+1+2+3+2 per binary; `ctl-targeted.log`). Test execution itself ≤5 s per binary; 1218 s wall was first release build of ctl deps under load | 1218 s |
| crash_harness SIGKILL ×8 | `crash_harness 8 <btrfs scratch>` | **8/8 PASS, 0 failed** (`crash_harness-btrfs.log`): every iter journaled acked puts/deferred batches present + hash-verified, `EventLog::verify ok` on reopen; 1 tmp leftover in iter 2 correctly reported as kill-window artifact, not a failure. **SIGKILL model only — page cache survived; not power loss.** | 9 s |
| solar SIGKILL demo, attempt 1 | CI-mirrored script (poll stdout for `CHECKPOINT day=10`, ≤600 s) | **VACUOUS — not counted as a pass.** Under load ~10 the phase-1 process reached no checkpoint within the 600 s poll ( `checkpoint.json` absent); it was SIGKILLed pre-checkpoint, `recover` printed `restored=0 checkpoint_day=0 mismatches=0` (empty-manifest trivial pass), and resume restarted from scratch. Runner was stopped and attempt 1 discarded (`solar-*.log` retained for honesty). | — |
| solar SIGKILL demo, attempt 2 | Rerun waiting on `checkpoint.json` `"day":>=10` (file ground truth, ≤1800 s poll), then SIGKILL → recover → resume → jail | **NOT COMPLETED at sprint cutoff — abandoned mid-flight.** State at cutoff: phase 1 had reached `CHECKPOINT day=5` (`checkpoint.json` day=5 present, turns=125292, checkpoint_wall=25.04s; `solar2-phase1.log`, `summary-solar2.txt`), still polling for day≥10; no SIGKILL/recover/resume/jail occurred. Process terminated (SIGTERM) at wrap-up. Solar recovery therefore remains **unproven locally this sprint** (CI claim stands unverified-by-G; attempt 1 above shows the CI-shaped script can go vacuous under load, though CI itself runs unloaded) | — |
| dm-flakey power-loss (local) | Adapted `durability.yml` job prepared (`/tmp/opencode/sieve-G-powerloss.sh`: free loop device, mapper `sieveGpl0`, ext4, 10 s/3 s drop windows, fsck `-f`, remount, `powerloss_ci verify`) | **NOT RUN at cutoff.** No `powerloss-local.log` exists. Pre-flight only: `sudo dmsetup version` works on this host (driver 4.50.0, free loop device) — privilege path is viable, but no local dm-flakey result was obtained | — |
| workspace `cargo test` | `cargo test --workspace` (debug, as in `ci.yml`) | **NOT RUN at cutoff.** Reliability-relevant crates were run instead (store 41 + core 18 + ctl targeted 15, above); full-workspace count (~140 test fns by source count) not executed locally by G this sprint | — |

Note on test-home filesystems: unit suites above run via `std::env::temp_dir()` = `/tmp` = **tmpfs** on this machine, so they prove software logic (hash/repair/chain semantics) but not disk-fsync behaviour. `crash_harness` attempt above deliberately used a btrfs scratch root on the NVMe volume for real-fs semantics (still SIGKILL, §6).

## 4. Gap analysis (proven / partial / unproven)

| Property | Verdict | Evidence / boundary |
|---|---|---|
| Acked store ops survive process SIGKILL at arbitrary point (ext4/xfs/btrfs) | **Proven** (SIGKILL model only) | `crash_harness` journaled-acks method; CI matrix | 
| Store opens + verifies after dm-flakey drop windows; pre-window acks survive; never silently corrupt | **Partially proven** | CI ext4-only dm-flakey; contract explicitly allows losing acked-during-window writes; integrity-failed survivors reclassified as lost (`ab897ae`) — weaker than "no acked loss" |
| True power loss mid-fsync on target fs (hardware) | **Unproven** | No hardware power-cut rig in CI or locally; dm-flakey is a VM proxy (stated in workflow header). Local Arch/btrfs deployment fs has no dm-flakey record yet |
| dm-flakey on the actual deployment fs | **Unproven** (CI: ext4 only; deployment here: btrfs/Arch) | xfs/btrfs get SIGKILL only in CI |
| Fsync-lie (dropped write, honest reads) caught at ack time | **Proven for CAS** (simulated) | Read-back repair + fail-loud unit tests; **partial** for EventLog (fdatasync only, no read-back; defence is open-time verify/prefix-repair) |
| Device lying about reads | **Unproven / impossible at this layer** | Documented physics boundary |
| EventLog torn/zeroed sealed segments repair to consistent prefix; tampered complete records stay fatal | **Proven** (file-mutilation model) | §1C units |
| Bitrot detection | **Partially proven** | Verify-on-read + repair-on-put + chunk/encrypted tamper units proven; no scrub/periodic scan — cold-object latent corruption undetected until read (this sprint did not add one; no new features per protocol) |
| Single-cell turn atomicity under crash (reply ⇒ durable snapshot; persist-failure rollback) | **Proven** (unit + in-process) | vat commit-boundary tests; SIGKILL coverage is at store level, not per-turn random-kill |
| Multi-cell atomicity under crash | **Partially proven** | 2PC coordinator boot-abort tested with graceful-shutdown crash simulation; participant undo stashes are in-memory (participant crash between prepare/abort loses undo — documented known limit); solar manifest atomicity tested only with kill *after* checkpoint (+2 s), not random mid-checkpoint kills |
| Timer fires after host restart, exactly-once-per-epoch in tested scenario | **Proven** (graceful restart) | §1G; no SIGKILL-of-host timer test |
| Timer behaviour under wall-clock jumps (NTP step, suspend/resume, VM snapshot restore) | **Unproven** | `SystemTime` wall clock; forward jump ⇒ early fire, backward ⇒ late; no jump/monotonic test. HEAD timer deflakes show even normal timing is sensitive |
| Snapshot replication + promotion (same-process) with durable acks/quorum | **Proven** (same-process) | §1F |
| Replication across processes/network; replica crash mid-ship; stale-generation promotion; quorum loss | **Unproven** | Cross-process transport is caller's responsibility by design; no test |
| Outbox relay recovery across restart (at-least-once) | **Proven** (graceful restart) | §1I; duplicate delivery after crash between deliver-and-mark relies on consumer idempotency — not asserted end-to-end under SIGKILL |
| Cell resurrection from snapshot/manifest | **Proven at 1 cell (manual restore) and 1000 assets (solar manifest, SIGKILL)** | §1H |
| Cell resurrection at 1M cells (host restart semantics) | **Unproven** | `million_cells` evict/wake is single-process; no 1M restart+manifest-restore correctness run (scale timing owned by D/E; semantics gap is G's finding). Also `Host::start` never auto-resurrects cells — a 1M restart needs an external driver manifest, untested at that scale |
| Migration relocation crash-window atomicity | **Unproven** | Happy-path tested; import/destroy crash window explicitly non-atomic (docs), no crash-in-window test |

## 5. Repro commands

```bash
git -C ~/Projects/sieveplate-gpu worktree add /tmp/opencode/sieve-G 4e05ce9
cd /tmp/opencode/sieve-G
export CARGO_TARGET_DIR=/tmp/opencode/sieve-target-G
cargo test --release -p sieveplate-store
cargo test --release -p sieveplate-store flush_readback_verify_repairs_a_dropped_write
cargo test --release -p sieveplate-store verify_fails_loudly_when_content_never_matches
cargo test --release -p sieveplate-store power_loss_
cargo test --release -p sieveplate-core timer_queue_persists
cargo test --release -p sieveplate-ctl --test timers --test replication --test relay \
  --test transaction --test adversarial --test vertical_slice --test migration
cargo run --release -p sieveplate-store --example crash_harness -- 8   # SIGKILL model, NOT power loss
# dm-flakey: see .github/workflows/durability.yml job power-loss-ext4 (sudo loop+dmsetup+ext4 required)
# solar:     see .github/workflows/heavy-benchmarks.yml job solar-demo (kill -9 after day-10 checkpoint)
```

## 6. Sandbox / privilege notes (local machine)

- `sudo dmsetup version` works on this host (driver 4.50.0); `/dev/loop0` free at audit time. Non-sudo `dmsetup` correctly fails (`/dev/mapper/control` permission denied). So dm-flakey was *not* blocked by sandbox privileges locally — but the local dm-flakey run itself was **NOT RUN at cutoff** (§3); only the privilege pre-flight was verified.
- `/tmp` is tmpfs: `cargo test` unit tests using `std::env::temp_dir()` exercise tmpfs semantics (fsync ≈ no-op), so §1C/§1D units prove software logic, not disk-fsync behaviour. `crash_harness`/solar local runs use a btrfs scratch dir under `docs/benchmark-sprint-2026-12-15/raw/G/scratch` for real-fs semantics (still SIGKILL, page cache survives).

## Latest validation run (2026-12-20, main)

Source: GitHub Actions validation-benches run 50680861373 (commit ef67732, success), job crash-harness-default.
- crash_harness: 10 iterations, 10 passed, 0 failed (SIGKILL model, runner default fs). Every iteration: acked puts/deferred batches/event flushes present and hash-verified, EventLog verify ok on reopen, torn journal tail 0.

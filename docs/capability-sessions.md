# Capability-RPC sessions across hosts — hardening checklist

Borrowed from dvse/celld (CapTP-style session semantics) and applied to
Sieveplate's fabric. Every item names the code that enforces it and the
test that proves it. Trust model: `docs/security-audit-2026-12-15.md`.

Two layers carry the semantics:

- **The fabric** (`sieveplate-fabric`): real cross-host calls, pipelined
  continuations, link-death handling, per-peer admission
  (`peer_gate::base_admit`, engine `HostPeerGate`).
- **`CapSession`** (`sieveplate-core/src/session.rs`): the per-peer
  session state machine — export table with dispose/dup and expiry,
  question/answer tables with exactly-once resolution, per-session
  sequence numbers, typed loss. It is transport-agnostic and clock-
  injectable; the Rehearsal testkit drives it over a faulty simulated
  link.

| # | Item | Enforced by | Tests |
|---|---|---|---|
| 1 | **Pipelined promises across hosts**: a call is chained onto a promise before the first message leaves; the continuation fires on the remote reply | `Fabric::call_pipelined`, `CapSession::on_pipelined_call` / `answer` | `capsession::capsession_pipelined_promise_across_hosts` (real TCP, two hosts); `session::tests::capsession_pipelined_answer_releases_queued_calls`; Rehearsal `cap_session` scenario (pipes that arrive before their target call, dup/reorder) |
| 2 | **Disposable capabilities + `dup()`**: a disposed export is unusable (`Disposed`), a dup is an independent handle that never outlives the original's deadline | `CapSession::{export, dup, dispose, resolve_export}` | `session::tests::capsession_dispose_and_dup`, `session::tests::capsession_wall_clock_limit_breaks_exports_and_promises` |
| 3 | **Exactly-once resolution per session**: per-session sequence numbers; a frame seen before is `Duplicate`; a return for an unknown promise is `UnknownPromise`, for an already-resolved one `AlreadyResolved` (fixes SA-11) | `CapSession::{accept_seq, on_return, answer}`; `Promises::try_resolve`; fabric `base_admit` (replies only for in-flight ids); proc/wasm owed-reply tables | `session::tests::capsession_seq_exactly_once`, `session::tests::capsession_return_unknown_or_resolved_rejected`, `promise::tests::try_resolve_rejects_unknown_and_resolved`, `capsession::capsession_forged_reply_for_unknown_promise_rejected`, `proc_cell::cap_gate_tests::sa11_proc_reply_only_for_owed_promise_once`, `wasm_cell::tests::sa11_wasm_reply_only_for_handled_promise_once`; Rehearsal `cap_session` (asserts each answer executes once and each question gets one outcome) |
| 4 | **Session loss fails all waiting calls promptly** with a typed error — no hang | `CapSession::lose` (`SessionError::Lost`); fabric `handle_disconnect` fails every call whose next hop was the dead link | `session::tests::capsession_loss_fails_all_waiters_promptly`, `capsession::capsession_session_loss_fails_waiting_calls_promptly` (real link killed under a 30 s handler; the call fails with `peer ... disconnected` well before its 60 s timeout) |
| 5 | **Wall-clock limit on exported capabilities and promises** — configurable, default 15 min; past it they are broken | `SessionConfig::export_ttl` (`DEFAULT_EXPORT_TTL`), `CapSession::expire`; fabric promises: `Promises::expire_older_than` run by the engine reaper (`SIEVE_PROMISE_TTL_SECS`, default 900) | `session::tests::capsession_wall_clock_limit_breaks_exports_and_promises`, `session::tests::capsession_custom_ttl`, `promise::tests::expire_older_than_fails_pending` |
| 6 | **Peers may only claim their own host name** (SA-07) | `net.rs` hello check, `LinkConfig::with_fabric_alias` | `capsession::capsession_hello_name_bound_to_identity` |
| 7 | **Sender binding + dedup namespace** (SA-09) | `peer_gate::base_admit` | `capsession::capsession_spoofed_sender_host_rejected` |
| 8 | **Control kinds only for what the peer participates in** (SA-09): `__tx_inquire` to recorded participants, `__tx_commit/abort` from the preparing coordinator, `__replica_put` from configured sources | `sieveplate-engine/src/peer_gate.rs` `HostPeerGate` | `capsession::capsession_tx_inquire_answered_only_to_participants`, `capsession::capsession_replica_put_only_from_configured_sources`, `tx_remote_inquiry::*`, `replication_remote::*` |
| 9 | **Imported cap tables re-validated** (SA-10) | `CapImportPolicy` in `Host::import_cell` | `peer_gate::tests::sa10_import_policy_preserves_slots_and_intersects` |

## What is not covered

- The fabric's wire protocol does not yet carry `CapSession` frames
  end-to-end: fabric calls use host-scoped promise ids with in-flight
  tracking (items 3/4 enforced as above), while `CapSession` is the
  reference session state machine verified in-process and under
  Rehearsal. Moving the wire format onto `CapSession` export/question
  ids is the next step.
- Exports are not yet handed out over the wire as session-scoped ids;
  cross-host authority is still "can name the port" + the peer gate.
- Rehearsal is a logic-bug finder under message faults, not a power-loss
  test (see `crates/sieveplate-testkit` docs).

# Deterministic-replay durability for wasm cells (ADR-0001 option B)

Code: `crates/sieveplate-engine/src/wasm_replay.rs`. Enable per cell with the
template suffix `#deterministic` (e.g. `wasm:cells/kv.wasm#deterministic`).

## Model
State = f(module, checkpoint, logged inputs). The log is the source of truth;
CAS snapshots are only checkpoints.

- **Determinism**: wasmtime with NaN canonicalization, threads off,
  relaxed-SIMD off (deterministic lowering), fuel as the only clock. WASI
  `clock_time_get` returns the turn's *logged* timestamp; `random_get` is a
  splitmix PRNG seeded from (cell id, turn seq); args/env empty; `/state` is
  recreated each turn containing only `state.bin` with mtime/atime pinned to
  the logged timestamp. Imports outside an allowlist (`poll_oneoff`, `sock_*`,
  `proc_raise`, any non-`wasi_snapshot_preview1` module) are rejected at
  create.
- **Durable turn**: run guest → append `cell.rinput {vat,cell,seq,ts,in,[digest]}`
  → group-committed `flush` → only then deliver replies/sends. No per-turn
  snapshot. Errored/trapped turns change no state and log nothing.
- **Checkpoints**: every K turns (default 256) or 4 MiB of input: state to the
  CAS (fsynced) then `cell.rckpt {seq,snap,digest}`. A failed checkpoint is not
  a failed turn.
- **Recovery / wake**: latest checkpoint whose object exists and digest
  verifies, then replay of inputs with seq > checkpoint, in order.
- **Verification**: every M turns (default 16) the post-turn digest rides on
  the input record. On replay, a digest mismatch or a seq gap **quarantines**
  the cell (`cell.rquarantine` record; every later turn refused). Never silent
  divergence.

## Exactly-once outputs rule
Outputs of a turn escape only after its input record is durable. Replay
(recovery, wake, followers) executes the guest and **discards all stdout**
(counted in `suppressed_outputs`); those effects were already delivered (or
sit in the relay outbox). A turn that crashed before its input was logged was
never acked and produced no outputs, so it simply does not exist.

## Replication by replay
`ReplayFollower` reads the leader's log read-only (shipped segments / object
tier), replays and stays warm with digests checked. On failover
`ReplayCell::promote` takes the follower's state, writes a checkpoint into the
new host's CAS/log and continues at seq+1. Tested: digests equal after each of
5 rounds of 8 turns; leader killed after 3 more acked turns → follower has all.

## Tests (`cargo test -p sieveplate-engine --lib wasm_`)
restart recovery == live digest (clock+random reads included); live host
leaking the real clock → quarantined at seq 2; non-allowlisted import rejected;
crash before append / between checkpoint object and record → last acked state;
tampered input detected; follower lock-step + failover; replay through the
fabric re-sends nothing. Mutation-checked: disabling the digest check fails 2
tests; replacing the logged PRNG seed with real entropy fails 3.

## Limits
- Host-log compaction does not yet know about replay checkpoints: compacting
  past the latest `cell.rckpt` loses inputs (needs per-vat shards + a
  checkpoint-aware compact watermark).
- Recovery scans the whole host log (`records()`); O(log) until per-vat shards.
- A guest that `stat`s a file it wrote in the same turn sees the real mtime
  (not logged). Directory listing order is the host FS's.
- Followers poll the log; no push shipping yet; the cluster/relay layer does
  not yet drive `promote`.
- Snapshot-mode `scale_to_zero`/`snapshot` on a replay cell take a checkpoint.

## Measurements
See the `replay-bench` workflow job summary (same runner, same job); numbers
copied below.

Runner `replay-bench` job, commit b5bec99 (ubuntu-latest, one job, sequential
durable calls through the fabric, fsync per turn):

| workload | mode | turns/s | p50 us | p99 us |
|---|---|---|---|---|
| counter | snapshot-per-turn (today) | 632 | 1398 | 7596 |
| counter | replay | 1035 | 810 | 3675 |
| kv 1 MiB state | snapshot-per-turn (today) | 76 | 10311 | 19991 |
| kv 1 MiB state | replay | 250 | 2082 | 8192 |

Recovery (open = latest checkpoint + replay), ms:

| turns since checkpoint | counter | kv 1 MiB |
|---|---|---|
| 0 | 49.8 | 51.5 |
| 100 | 109.0 | 420.4 |
| 1000 | 613.5 | 3815.2 |

Replay costs about 0.56 ms per turn for the counter and 3.8 ms per turn for the 1 MiB kv
(each replayed turn re-materializes the 1 MiB state file). Choose K from
this: the default K=256 caps kv wake at about 1 s.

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
- ~~Host-log compaction does not know about replay checkpoints~~ CLOSED
  (integration, Dec 16): the compaction plan clamps to the newest
  `cell.rckpt` of every replay cell (or its first `cell.rinput` when it has
  no checkpoint yet). Tests: `compaction::plan_clamps_to_replay_checkpoints`,
  `wasm_replay::compaction_keeps_replay_checkpoint_and_inputs` (compacts a
  log past two segment rotations, restarts, state matches the live cell);
  both fail with the clamp removed.
- Recovery reads the whole merged host log (`records()`), so it is O(log).
  The log now has per-vat shards, but replay recovery does not yet read only
  its own shard.
- A guest that `stat`s a file it wrote in the same turn sees the real mtime
  (not logged). Directory listing order is the host FS's.
- Followers poll the log; no push shipping yet; the cluster/relay layer does
  not yet drive `promote`.
- Snapshot-mode `scale_to_zero`/`snapshot` on a replay cell take a checkpoint.

## Measurements
See the `replay-bench` workflow job summary (same runner, same job); numbers
copied below.

Runner `replay-bench` job, run 49877861882 on the integration branch
(`fee547a`, ubuntu-latest, one job, sequential durable calls through the
fabric, fsync per turn). This runner was slower than the one that measured
the branch alone (`b5bec99`: counter replay 1,035 turns/s, kv 250), so
compare rows within one table:

| workload | mode | turns/s | p50 us | p99 us |
|---|---|---|---|---|
| counter | snapshot-per-turn | 457 | 2088 | 6004 |
| counter | replay | 777 | 1221 | 3407 |
| kv 1 MiB state | snapshot-per-turn | 60 | 16296 | 18433 |
| kv 1 MiB state | replay | 165 | 6003 | 8176 |

Recovery (open = latest checkpoint + replay), ms:

| turns since checkpoint | counter | kv 1 MiB |
|---|---|---|
| 0 | 83.6 | 85.5 |
| 100 | 163.5 | 540.8 |
| 1000 | 884.6 | 4141.1 |

Replay costs about 0.8 ms per turn for the counter and 4.1 ms per turn for the 1 MiB kv
(each replayed turn re-materializes the 1 MiB state file). Choose K from
this: the default K=256 caps kv wake at about 1 s on this runner.

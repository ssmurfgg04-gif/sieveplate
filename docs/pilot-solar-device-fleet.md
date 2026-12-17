# Pilot: Solar / Device Fleet

This is the current real pilot. It shows one managed cell per asset with telemetry, state, crash recovery, and verification.

## What it proves

- One cell per device/asset (`asset-0001` style)
- Per-asset state and maintenance history
- Deterministic telemetry ingest
- Checkpointed durable state
- Hard kill during active telemetry, then recover and verify totals
- Pipelined telemetry path (see throughput matrix in `docs/benchmark-sprint-2026-12-15/H-device-fleet-2026-12-17.md`)

## Run

Build:

```bash
cargo build --release -p sieveplate-ctl --example solar
```

Run a normal simulation:

```bash
./target/release/examples/solar run /tmp/solar 1000 30 5
```

Recover from existing root:

```bash
./target/release/examples/solar recover /tmp/solar 1000
```

Crash test (manual):

```bash
./target/release/examples/solar run /tmp/solar 1000 30 5 &
PID=$!
# wait for checkpoint, then:
kill -9 $PID
./target/release/examples/solar recover /tmp/solar 1000
```

Pass signal: `SOLAR-RECOVERED ... mismatches=0`.

## Operating notes

- Durable telemetry path: `persist_on_turn=true`. Use concurrency/pipelining; conc 128 gave about 8,026 msg/s with p99 66ms in the measured run.
- Fast path: `persist_on_turn=false` with checkpoints and deterministic replay. Contract: checkpointed state is durable; uncheckpointed turns may be lost/replayed from the source.
- Raw SQL baselines are not a fairness match. Sieveplate is for many small stateful actors, not plain row CRUD.

## Known gaps

- Eviction cost is still high at large counts (about 1.06s per 100k in fleet bench).
- btrfs power-loss CI is experimental; ext4/xfs are the required green durability signals.
- Multi-machine sharding needs a real production proof.

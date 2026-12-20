# Pilot kit (device/agent fleet)

Goal: many small durable actors/devices, crash-safe, can sleep/wake, isolated, one host can hold a lot.

## What to run

1. Device fleet end-to-end proof (create, durable pipelined telemetry, checkpoint, restart, verify, crash-mid-telemetry probe):

```bash
bash scripts/pilot_e2e_crash_proof.sh /tmp/sp-e2e-proof 1000 10000 128 5
```

2. Solar pilot (real device-like workload, crash + recover):

```bash
bash scripts/pilot_solar_demo.sh /tmp/sp-solar-pilot 200 20 5
```

## Proven numbers (measured)

- 1M devices, 4 vats (GitHub runner): create 43,020/s, msg 1,337/s at conc 1 (p99 1.1ms), evict 7.12s, wake 159,236/s, asleep RSS 717.5 B/cell.
- 250k devices, durable pipelined telemetry (4 vats): conc 128 = 6,657 msg/s, p99 31.3ms; conc 256 = 7,247 msg/s, p99 56.2ms.
- Fast mode (persist off): up to 327,869 msg/s.
- Max active at once (runner, limit hunt): 50,000,000 cells hit RAM cap (14.07 GiB). RAM scales linearly with active cells.
- Crash safety: durable crash probe 10/10 `bad=0`; solar recovery 200/1000/2000 `mismatches=0`.

## Operating point

- Use durable pipelined telemetry (concurrency ~64-128) for throughput.
- Synchronous 1-in-flight gives ~1k msg/s (safe but slow).
- Do not claim DB/CRUD replacement or 8B devices on one host.

## Proof artifacts

- `docs/benchmark-sprint-2026-12-15/H-device-fleet-2026-12-17.md`
- `docs/pilot/slo-device-fleet.md`
- `docs/pilot/solar-device-fleet.md`

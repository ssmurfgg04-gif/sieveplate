# Device Fleet SLO (current measured)

This is the honest operating target based on runs on 2026-12-17.

## Target workload

- 100k to 250k devices per host proven in fleet harness
- 1M devices per host plausible for create/sleep footprint, not fully proven as full telemetry workload
- telemetry every 5 to 30 minutes
- crash/restart with verified state

## Measured operating point (single host)

Durable path (`persist_on_turn=true`, pipelined):
- 8,026 msg/s at concurrency 128 (10k devices, 4 vats)
- p50 14.1ms, p99 66.5ms, pmax 69.0ms
- concurrency 256 was worse (6,618 msg/s, p99 197ms)

Recommended durable starting point:
- concurrency 32 to 128
- expect about 4.5k to 8k msg/s depending on p99 budget

Fast path (`persist_on_turn=false`):
- 345k to 435k msg/s in same harness
- low p99 (under 2ms in measured run)
- contract: checkpointed state durable; uncheckpointed turns may be lost/replayed from deterministic source

Sleep/wake (250k, 8 vats):
- create 26,093/s
- evict 2.55s total for 250k
- wake 114,025/s (100k sample)
- asleep RSS 169.7 MB (695 B/cell)
- store after evict 279.8 MB

Crash recovery:
- solar 2000 assets, hard kill during active telemetry, recover mismatches=0
- random kill loop 10/10 mismatches=0

## SLO proposal (one shard)

- Devices per host: 250k proven, 1M stretch target (needs fresh proof run)
- Ingest default (durable): concurrency 64-128, expect 4.5k-8k msg/s, p99 budget 50-100ms. Do not use conc 256 by default (worse throughput and tail in measured run).
- Ingest fast mode: only for telemetry where checkpoint/replay loss is acceptable. Contract must say: checkpointed state durable; uncheckpointed turns may be lost/replayed from deterministic source.
- Wake: >= 100k/s
- Recovery: no mismatched totals after crash/recover in deterministic checkpointed pilot; durable mode must also show no torn/invalid state after random kill.
- Durability: ext4/xfs required green; btrfs experimental

## Not claimed

- 8 billion devices on one host
- DB replacement for plain CRUD
- Full multi-machine rebalance/failover product

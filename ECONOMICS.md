# Sieveplate solar fleet economics (final, reconciled)

Full model: `bench-sprint/F-economics.md` (348 lines, sections §0-§9). This file is the corrected headline after D+E measured inputs landed. Labels: [M] measured · [C] calculated · [E] estimated.

## Workload grounding [E, from real GitHub datasets]
- Stanford SKIPP'D PV (`00dafc79d605`): 1-min readings = 1,440/day/site.
- SOLETE (`0c9f684b60cf`): 1-s raw, official 1/5/60-min resamples; 5-min = 288/day validates base assumption; 9 signals ≈80 B/row binary.
- BDG2: hourly, 3,053 meters/1,636 buildings = 24/day.
- Durable fraction via stated 1%-of-nameplate deadband [E]: 1%/10%/100% of 5-min readings → 2.9 / 28.8 / 288 durable changes/day/asset. Base model below: 10 changes/day, 30-day retention, 1 cell/asset.

## Monthly cost [E model on M/C inputs]
| Fleet | LOW/mo | HIGH/mo | $/asset/mo LOW | $/asset/mo HIGH |
|---|---|---|---|---|
| 1k | $10.01 | $26.15 | 0.01001 | 0.02615 |
| 10k | $10.07 | $36.48 | 0.00101 | 0.00365 |
| 100k | $10.71 | $139.84 | 0.00011 | 0.00140 |
| 1M | $17.07 | $1,173.37 | 0.00002 | 0.00117 |

Per-1,000-assets normalized: LOW $10.01@1k-fleet → $0.017@1M-fleet per 1k/mo; HIGH $26.15 → $1.17 per 1k/mo [C]. Sensitivity: 1M × 100 changes/day HIGH = $11,683/mo ($0.01168/asset) [C]; 1M @28.8/day HIGH $3,382/mo [C].

## Reconciliation with fresh D+E measured inputs [M]
- Sleeping RSS: F extrapolated 341-790 B/cell; **measured 2,253 B/cell** → 1M sleeping = 2.11 GiB (not 341-790 MB). RAM cost impact small vs storage driver; storm peak RSS 5.54 GiB @1M burst must be budgeted.
- Disk: measured 1,765 B/cell stored → 1M ≈1.77 GB logical before history/retention growth.
- Idle CPU is NOT zero at scale: 30.9% core @1M sleeping [M] — provision ~0.3-1 core just for dormancy at 1M until sweep is indexed (see FINAL-BENCHMARK-REPORT improvements P0-1).
- Sleep-to-disk on btrfs 35.1/s [M]: mass sleep/restore events (fleet-wide checkpoint) take hours at 1M [C] — recovery-time rows in F that assume tmpfs-class rates are optimistic for real disks.
- Dominant driver unchanged: retained durable bytes = snapshot size × changes/day × retention (LOW→HIGH ~100×). Fsync deferred-flush ceiling 481-1,584/s [M from prior data] binds only at 1M × ≥100 changes/day.

## Hardware per fleet size [C]
1k-10k: any 2-core/4GB box. 100k: 4-8 cores, 8-16GB (measured RSS 226MB sleeping, storm headroom needed). 1M: 8+ cores, 16GB+ RAM (2.11GiB sleeping + up to ~5.5GiB storm peak), NVMe sized by retention window × daily durable bytes (see F §5 per-scenario GB).

## Honest comparison
Incumbent site-gateway + MQTT + TSDB ≈$0.04/asset/mo buys site autonomy, protocol termination, and replication. Single-node Sieveplate provides none of those [M: no replication in measured path] — cost advantage is real only where a single-operator, single-box deployment is acceptable. Missing measurements that most change the answer: (1) real durable bytes per solar-asset change (~100× swing), (2) post-fire-and-forget EventLog/multi-vat throughput @4e05ce9 (A matrix [NM]), (3) deferred-flush throughput on cloud NVMe vs laptop btrfs, (4) GC retained-bytes steady state.

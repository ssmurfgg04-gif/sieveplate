# Review fixes, Dec 21: what the 21 fixes cost (same-runner A/B)

The Dec 21 code review found two critical durability and sandbox bugs and
19 smaller issues (PRs #41, #42, #44). Several fixes touch the hot path:

- the event log now tracks written and synced bytes per shard, takes an
  I/O lock around writes and poisons a shard on the first failed write or
  fsync (C1, I1);
- the content store no longer reads every object back after fsync, and
  rewrites an object into a fresh file when fsync fails instead of
  retrying the same handle (I1, I2);
- the group committer answers each vat by its own shards when a shared
  flush fails (I3), and releases its log handle before answering.

This page measures whether that made anything slower. Workflow:
`.github/workflows/fix-ab.yml`. Each job builds main before the fixes
(`8a0676b`) and the fix stack on one runner and interleaves five runs of
each, so runner noise hits both sides alike. Medians of five; the vat-perf
job is one run of each side.

| | Run A | Run B |
|---|---|---|
| GitHub run | 50862875235 | 50867858202 |
| Stack commit | `813588c` (#41 merged, #42, #44, #45) | `4bf52d8` (same, plus the committer handle fix) |
| Runner | ubuntu-latest, 4 vCPU, Intel Xeon 6975P-C, ext4 | ubuntu-latest, 4 vCPU, AMD EPYC 7763, ext4 |

## Result

Nothing got slower beyond run-to-run noise (±3% on rows that should not
move). The durable path got faster, because the content store stopped
reading every object back after fsync: durable turns +2% to +23%, CAS
flush batches up to +20% objects/s, sleep (eviction) rate about 2x.

## Durable and fast turns, vats x senders

`sieveplate-validate gaps` matrix, 4,000 turns per row, one counter cell
per vat, turns/s.

| durable | vats x senders | A before | A after | A change | B before | B after | B change |
|---|---|---|---|---|---|---|---|
| on | 1 x 1 | 1,873 | 2,255 | +20% | 943 | 1,081 | +15% |
| on | 8 x 1 | 2,453 | 3,008 | +23% | 1,217 | 1,435 | +18% |
| on | 1 x 4 | 2,280 | 2,586 | +13% | 1,098 | 1,225 | +12% |
| on | 2 x 4 | 2,397 | 2,559 | +7% | 1,264 | 1,294 | +2% |
| on | 4 x 4 | 3,703 | 3,943 | +6% | 1,963 | 2,024 | +3% |
| on | 8 x 4 | 3,789 | 4,133 | +9% | 2,065 | 2,170 | +5% |
| on | 1 x 16 | 6,614 | 7,508 | +14% | 3,041 | 3,279 | +8% |
| on | 2 x 16 | 5,435 | 5,966 | +10% | 2,663 | 2,771 | +4% |
| on | 4 x 16 | 5,956 | 6,302 | +6% | 3,055 | 3,142 | +3% |
| on | 8 x 16 | 6,562 | 7,043 | +7% | 3,332 | 3,502 | +5% |
| off | 8 x 16 | 373,667 | 381,452 | +2% | 376,239 | 377,200 | +0% |

p99 at 8 x 16 durable: A 3.95 → 3.68 ms, B 8.37 → 7.84 ms.

## Event log appends

`sieveplate-validate evlog-bench`: records/s, one shared log.

| flush each | writers | A before | A after | A change | B before | B after | B change |
|---|---|---|---|---|---|---|---|
| no | 1 | 3,367,110 | 3,806,695 | +13% | 2,085,949 | 2,013,441 | −3% |
| no | 4 | 4,757,164 | 4,758,127 | 0% | 3,009,611 | 3,092,616 | +3% |
| no | 8 | 1,511,917 | 1,420,904 | −6% | 2,681,786 | 2,765,090 | +3% |
| no | 32 | 329,759 | 346,181 | +5% | 231,095 | 235,109 | +2% |
| yes | 1 | 4,618 | 4,597 | 0% | 4,168 | 4,241 | +2% |
| yes | 4 | 10,239 | 10,160 | −1% | 8,679 | 9,362 | +8% |
| yes | 32 | 56,600 | 57,145 | +1% | 44,064 | 45,388 | +3% |

The written/synced marks and the I/O lock cost nothing measurable; the
±6% swings go both ways between runs.

## Storage bench

`storage_bench` (fresh store per config), medians of five.

| row | A before | A after | A change | B before | B after | B change |
|---|---|---|---|---|---|---|
| event log, 1 writer, rec/s | 3,476,497 | 3,484,985 | 0% | 2,189,966 | 2,180,521 | 0% |
| event log, 4 writers, rec/s | 3,922,628 | 3,930,271 | 0% | 2,556,666 | 2,475,606 | −3% |
| event log, flush every 200, rec/s | 286,713 | 292,541 | +2% | 416,123 | 425,807 | +2% |
| durable put (fsync per object), 1 writer, ops/s | 2,486 | 2,535 | +2% | 1,832 | 1,920 | +5% |
| durable put, 4 writers, ops/s | 3,583 | 3,818 | +7% | 2,727 | 2,888 | +6% |
| flush batch of 100, objects/s | 24,361 | 27,166 | +12% | 15,935 | 18,743 | +18% |
| flush batch of 500, objects/s | 26,699 | 31,789 | +19% | 24,217 | 29,166 | +20% |
| flush batch of 1,000, objects/s | 24,800 | 28,228 | +14% | 19,825 | 20,370 | +3% |
| deferred put, 4 writers, tx/s | 757 | 861 | +14% | 568 | 613 | +8% |

## vat-perf (one run each side)

| row | A before | A after | B before | B after |
|---|---|---|---|---|
| idle CPU, 100k sleeping cells | 0.1% of a core | 0.1% | 0.1% | 0.0% |
| sleep rate, 5,000 cells with 1 KiB state | 4,246 cells/s | **8,273** | 8,334 | **21,009** |
| durable turns, 1 in flight | 994/s (p99 5.4 ms) | **1,641/s** (p99 1.3 ms) | 1,109/s (p99 2.3 ms) | **1,328/s** (p99 1.4 ms) |
| durable turns, 2,048 in flight, 64 cells | 6,355/s | 6,666/s | 6,706/s | 7,181/s |
| fast turns, 2,048 in flight, 64 cells | 310,509/s | 310,007/s | 231,318/s | 228,375/s |

Sleep rate and single-in-flight durable turns gain most: both wait on a
content-store flush per step, and that flush no longer reads its objects
back. The read-back never protected anything: a page-cache read after
fsync returns what was written whether or not it reached the disk
(review finding I2).

## Reproduce

Push a branch named `bench-ab-<anything>`, or run the `fix-ab` workflow by
hand with a base commit. Results are in the job summaries.

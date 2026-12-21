# F — Solar fleet economics (DRAFT for coordinator → ECONOMICS.md)

Workstream F, Sieveplate Final Benchmark & Commercial Validation Sprint.
Repo HEAD verified: `4e05ce9` ("test: fix timer idempotency test's hidden now_ms dependency").
No code changes. No CPU benchmarks run (shared box under lock; only trivial
`/proc`, `df`, `ls`, `sqlite3 -readonly` reads). `docs/benchmark-sprint-2026-12-15/raw/` was
checked at start and again before finishing: at finish only zero-byte
placeholders in `G/` (`runner-outer.log`, `summary-runs.txt`) had appeared;
no B/C/D/E data files existed. All B/C/D/E measured inputs below are therefore
the already-published numbers in `BENCHMARKS.md` @4e05ce9 plus CortexM prior
data @e283dae. When B/C/D/E land, replace the "pending" rows in §9.

Labels, strict: **[M]** measured (source+commit given) · **[C]** calculated
(formula shown) · **[E]** estimated (assumption stated) · **[D]** derived
from external dataset (estimated, external data).

## 0. Headline result (read this first)

Base scenario: 1 cell/asset, 10 durable changes/day/asset, 30-day retention,
peak = 3× average. Full scenario table in §5–§6.

| Fleet | LOW total/mo [C] | HIGH total/mo [C] | LOW $/1k assets/mo | HIGH $/1k assets/mo | LOW $/1M assets/mo (normalized) | HIGH $/1M assets/mo (normalized) |
|---|---|---|---|---|---|---|
| 1,000 assets | $10.01 | $26.15 | $10.01 | $26.15 | $10,007 | $26,148 |
| 10,000 assets | $10.07 | $36.48 | $1.01 | $3.65 | $1,007 | $3,648 |
| 100,000 assets | $10.71 | $139.84 | $0.11 | $1.40 | $107 | $1,398 |
| 1,000,000 assets | $17.07 | $1,173.37 | $0.02 | $1.17 | $17.07 | $1,173.37 |

- "Normalized $/1M" = per-asset cost × 10⁶ at that row's scenario **[C]**.
  It is *not* a linear scale-up of a small fleet: a 1k fleet pays a whole-VM
  floor (~$10–25/mo) that a 1M fleet amortizes. The honest per-1M figure is
  the 1M row itself: **$17/mo LOW – $1,173/mo HIGH** at 10 changes/day.
- At 100 changes/day/asset and 1M assets the HIGH case explodes to
  **$11,683/mo** ($0.0117/asset/mo) — storage-retention-bound, see §4/§6.
- **Dominant cost driver: retained durable-change bytes** (snapshot size ×
  changes/day × retention days), not RAM and not in-process turn CPU. RAM
  for 1M minimal cells is only 341–790 MB [C from M]; one small VM holds it.
  The fsync/CAS durable-write ceiling (≤1,584/s measured) is the second
  driver and only binds at 1M × ≥100 changes/day.
- These are single-node economics. Sieveplate today has **no state
  replication/consensus/live migration** [M, BENCHMARKS.md:303-306], so they
  are *not* like-for-like with a managed or site-autonomous incumbent (§7).

## 1. Raw inputs consumed (provenance)

| # | Value | Label | Source |
|---|---|---|---|
| 1 | Awake RSS 341 B/cell (340–342 over 3 runs @100k); within-capacity marginal ≈96 B/cell | [M] | BENCHMARKS.md:250-252 @4e05ce9, local i5-8350U, 100k minimal counter cells |
| 2 | Asleep RSS 352 B/cell (single-map; was 766 B dual-map) | [M] | BENCHMARKS.md:253-255 @4e05ce9 |
| 3 | RSS peak 79 MB @100k, multivat, 2 runs | [M] | CortexM fact `user:sieveplate-multivat-bench`, HEAD `e283dae` (sqlite3 -readonly) |
| 4 | Disk 468 B/cell @100k = event-log lines (~234 B per create/evict record); identical CAS snapshots dedup to ~0 | [M] | BENCHMARKS.md:255-257 @4e05ce9 |
| 5 | Disk 46.57 MB / 100k cells after scale0+flush (4 files) → 466 B/cell | [M] | CortexM @e283dae; cross-checks #4 |
| 6 | 1-vat sequential: create 34.5k/s, scale0 21.1k/s, wake 21k/s p50 41–43 µs, turn_get 34k/s | [M] | CortexM @e283dae; also BENCHMARKS.md:265-266 |
| 7 | 8-vat concurrent: wake 62k/s p50 248 µs; turns 60–62k/s p50 ~120 µs | [M] | CortexM @e283dae; BENCHMARKS.md:265-266 |
| 8 | Wake-all 100k: sequential p50 18 µs; multi-thread p50 29 µs; 8-vat concurrent wake 69k ops/s p50 109 µs (older tree) | [M] | BENCHMARKS.md:244-246 @4e05ce9 |
| 9 | Cold restore 1M cells: 62.8 µs/cell (~63 s total), 0 mismatches (sampled); host-start replay 4.2 s @1M | [M] | BENCHMARKS.md:242-243 @4e05ce9 |
| 10 | Create @1M cycle 27.9 µs/cell; scale-to-zero @1M 31.1 µs/cell | [M] | BENCHMARKS.md:240-241 @4e05ce9 |
| 11 | EventLog single global writer ceiling ~60–83k records/s (tree-dependent); fire-and-forget append landed but **no post-change multi-vat claim published yet** | [M]/gap | BENCHMARKS.md:259-272 @4e05ce9 |
| 12 | Unique CAS put (fsync/put) btrfs: 258/582/1162 ops/s @1/4/8 thr, p50 ~10 ms single | [M] | BENCHMARKS.md:283-284 @4e05ce9 |
| 13 | Deferred put + group flush (1 flush/100 puts) btrfs: 481/1124/1584 ops/s @1/4/8 thr, flush p50 170–303 ms/100 | [M] | BENCHMARKS.md:285 @4e05ce9 |
| 14 | Unique CAS put tmpfs (fsync cost removed, upper bound only): ~29k/140k/149k ops/s | [M] non-durability | BENCHMARKS.md:286 |
| 15 | Solar demo @1k assets: 7.57 GB → 20.6 MB after GC freed 502,192 superseded snapshot objects; avg superseded object ≈15.1 KB; retained ≈20.6 KB/asset | [M] sizes, [C] averages | BENCHMARKS.md:188-199 |
| 16 | Solar demo shape: 1 kv cell/asset, checkpointed to CAS every 5 simulated days; 501,192 turns/30 sim-days/1k assets | [M] | BENCHMARKS.md:190-194 |
| 17 | Prior modelled comparison @1k assets, 5-min telemetry: Cloudflare DO ~$6.15/mo; Lambda+API+DynamoDB ~$21–43/mo; Sieveplate 1 small VM ~$5–10/mo flat. Not re-derived here. | modelled (prior) | BENCHMARKS.md:201-215 |
| 18 | Environment note: "release build, Linux x86-64, one containerized cloud core" for the main suite; scale rows on local i5-8350U; runner rows on GitHub ubuntu-latest | [M] scope | BENCHMARKS.md:8,132-156 |
| 19 | Local box (trivial reads 2026-12-15): i5-8350U, MemTotal 16,232,968 kB (~15 GiB), NVMe 238.5 GB (61 GB free on /home at read time), 8 logical CPUs | [M] trivial | `/proc/cpuinfo`, `/proc/meminfo`, `df`, `lsblk` |
| 20 | B/C/D/E raw files | pending | `docs/benchmark-sprint-2026-12-15/raw/` checked at start & finish; at finish only zero-byte `G/` placeholders, no B/C/D/E data |

**Known discrepancy, kept visible:** RSS/cell is 341 B awake / 352 B asleep
in BENCHMARKS @4e05ce9 [M] but the CortexM @e283dae multivat peak is
79 MB/100k ≈ 790 B/cell [C from M]. Different commit/config (peak vs
steady, writer-thread tree). This model therefore carries **341 B/cell LOW
to 790 B/cell HIGH** and never averages them. Disk/cell, by contrast,
agrees across both sources (466–468 B/cell).

## 2. Model assumptions (all [E] unless marked)

| Assumption | LOW | MID | HIGH | Basis |
|---|---|---|---|---|
| Cells per asset `C` | 1 | 1 | 1 (sensitivity ×4 in §8) | [M] solar demo is 1 kv cell/asset (#16) |
| Durable changes/day/asset `d` | 1 | 10 | 100 (grounded case §3: 2.9 / 28.8 / 288) | [E]/[D], §3 |
| Fleet sizes `N` | 1k, 10k, 100k, 1M assets | — | — | task |
| Snapshot bytes per durable change | 0 B (identical-state dedup) | 1 KiB | ~15.1 KB | LOW [M basis #4/#15]; HIGH [C from M #15]; MID [E] |
| Event-log bytes per durable change | 234 B | 234 B | 234 B | [M] per create/evict record (#4); applying it per state-change turn is [E] |
| Amplification per durable change | 1 CAS object + 1 event-log record = 2 durable objects | same | same | [E]; no measured per-turn CAS+EventLog amplification exists |
| Retention before GC/compaction | 30 days | 30 days | 30 days (indefinite shown in §4 note) | [E] policy choice, stated |
| Diurnal peak factor | 3× average | 3× | 3× | [E] solar generation is daytime-only |
| Per-instance durable ceiling (deferred flush) | 1,584/s | 1,124/s | 481/s (conservative) | [M] #13 @8/4/1 threads, laptop btrfs; cloud transfer is [E] |
| VM price (2 vCPU / 4 GB class) | $10/mo | $17.50/mo | $25/mo | [E] typical public list-price class, 2026-12-15; not live-quoted |
| Block/object storage price | $0.10/GB-mo | $0.175/GB-mo | $0.25/GB-mo | [E] typical NVMe block/object class, 2026-12-15 |
| Process base RSS (excl. cells) | ~20 MB | ~50 MB | ~80 MB | [E] bounded by CortexM 79 MB peak @100k (#3); unmeasured directly |

Prices are **never** labelled measured. No live quote was fetched.

## 3. Workload grounding — established GitHub-hosted datasets [D]

`gh search` was attempted first: `gh auth status` reports the keyring token
**invalid (HTTP 401)** — so discovery used the unauthenticated GitHub API
(no token read or printed). Each candidate below was verified to exist via
the API and its README/data-dictionary inspected before citing.

| Dataset repo | HEAD accessed | Stars | Shape verified in README/docs | Readings/asset/day [C] |
|---|---|---|---|---|
| `yuhao-nie/Stanford-solar-forecasting-dataset` (SKIPP'D) | `00dafc79d605` | 267 | Single site (Stanford PV arrays ~125 m from sky camera); PV generation logged at **1-min** interval, 2017–2019; data files hosted at Stanford PURL, not in-repo | 1,440 (24 h) [D] |
| `DVPombo/SOLETE` | `0c9f684b60cf` | 31 | Single site, Denmark; 15-month co-located PV (10 kW) + wind + meteorology; raw **1-s** (39.48M rows in the raw file) with official resampled **1-min / 5-min / 60-min** files; **9 measured columns** (temp, humidity, wind speed/dir, GHI, POA irradiance, pressure, wind power, `P_Solar`) | 86,400 raw; 1,440 / 288 / 24 resampled [D] |
| `buds-lab/building-data-genome-project-2` (BDG2) | `9b97ccbe9009` | 338 | **3,053 meters / 1,636 buildings**, 19 sites, hourly, 2016–2017 (~53.6M measurements); meters include solar-energy meters among building energy types | 24/meter/day [D] |

Findings from the real data, and how they bound the model:

1. **Sampling interval is a published choice, not an invention.** SOLETE
   ships 1 s raw *and* 1/5/60-min resamples; SKIPP'D logs 1-min; BDG2 is
   hourly. The pre-existing BENCHMARKS solar cost model used 5-minute
   telemetry (= 288 readings/day) [#17]; SOLETE's official 5-min file
   validates that as a realistic SCADA/downsampled choice [D]. Raw 1-min
   (1,440/day) is the forecasting-research choice; 1-s is a lab recording,
   never a fleet-durable-write rate.
2. **Readings ≠ durable state changes.** No dataset justifies writing a
   durable snapshot per reading. This model defines the durable fraction
   by a **deadband [E]**: a reading becomes a durable change only if the
   primary signal (PV power) has moved ≥1% of nameplate since the last
   durable write, or status changed. The fraction `f` is scenario-stated,
   not measured (see honesty note below): `f ∈ {1%, 10%, 100%}` of
   288 readings/day ⇒ `d ∈ {2.9, 28.8, 288}` durable changes/day/asset.
   The §4–§6 tables keep the simpler `d ∈ {1, 10, 100}` grid, which lies
   inside this grounded range (10/day ≈ 3.5% of 5-min readings; 100/day ≈
   35%). A clear-sky-only bound [C from E assumptions]: a 10 kW array
   ramping 0→10 kW over ~6 h crosses a 1%-of-nameplate (0.1 kW) deadband
   ~100× up + ~100× down ≈ 200 crossings/day at 1-min sampling before
   cloud transients — consistent with `f` in the 1–35% band, not 100%.
3. **Record payload [D/C]:** SOLETE's 9 measured signals × float64 + int64
   timestamp = 80 B/row binary [C]; as CSV text ≈10² B/row [E]. BDG2 is
   one signal/meter, ≈25–35 B/CSV row [E]. So a raw telemetry reading is
   order **10¹–10² bytes** — but Sieveplate durable cost per change is
   *whole-cell snapshot + event record*, not the raw delta. That gap is
   exactly why snapshot size (0 / 1 KiB / 15.1 KB, §2) dominates §6.
4. **Multi-asset scale exists in public data** (BDG2: 1,636 buildings /
   3,053 meters [D]) but at hourly cadence; no public repo found contains
   a 100k–1M-asset solar fleet. Fleet extrapolation beyond ~10³ assets is
   therefore scenario modelling [E], grounded only in per-asset rates.

Honesty notes: the bundled SOLETE sample `examples/SOLETE_sample.h5`
(214,600 B, verified in-tree) could **not** be read locally (no `h5py`
installed; none installed for this sprint), so no empirical deadband
fraction was computed from real values, and **no Sieveplate ingest of
dataset rows was run**. Dataset-derived numbers above are [D]=estimated
external data. `personal-sh/NREL-Solar-Power-Generation-Dataset` (1★, no
README) and low-star Kaggle mirrors were inspected and **rejected** as
unestablished; they are not cited as sources.

Grounded-case cost check [C] (same formulas as §6, `d`=28.8 ⇒ 10% of
5-min readings; `d`=288 ⇒ every 5-min reading durable):

| `d` | Fleet | LOW/mo | MID/mo | HIGH/mo |
|---|---|---|---|---|
| 28.8/day | 1k | $10.02 | $17.69 | $28.31 |
| 28.8/day | 100k | $12.03 | $36.53 | $355.71 |
| 28.8/day | 1M | $30.26 | $207.79 | $3,382.08 ($0.00338/asset) |
| 288/day | 1M | $272.22 (7 inst) | $2,059.68 | $33,594.72 ($0.0336/asset, 21 inst) |

Even the extreme "every 5-min reading is a durable 15 KB snapshot, 30-day
retention" case at 1M assets ($33.6k/mo) is storage-retention-bound, not
CPU-bound — the fix is retention/GC policy or delta/checkpoint cadence,
not more instances.

## 4. Idle memory and storage per fleet size

Formulas [C]: `RAM_cells = N × C × B/cell`; `Disk_static = N × C × 468 B`;
`Disk_30d/asset = 468 + d × 30 × (snapshot + 234)` bytes; `C=1` below
(multiply by `C` for more cells/asset).

Idle/resident memory (cell portion only; add base RSS §2 row 11):

| Fleet | @341 B/cell LOW [M→C] | @352 B/cell asleep [M→C] | @790 B/cell HIGH peak [C from M #3] | Marginal @96 B/cell [M→C] |
|---|---|---|---|---|
| 1,000 | 0.34 MB | 0.35 MB | 0.79 MB | 0.10 MB |
| 10,000 | 3.41 MB | 3.52 MB | 7.90 MB | 0.96 MB |
| 100,000 | 34.1 MB | 35.2 MB | 79.0 MB | 9.6 MB |
| 1,000,000 | 341 MB | 352 MB | 790 MB | 96 MB |

Static disk at 468 B/cell [M→C]: 0.47 MB / 4.68 MB / 46.8 MB / 468 MB for
1k/10k/100k/1M. This is the *minimal-counter, deduped-snapshot* floor [M],
not a realistic asset-state size.

Storage with changes retained 30 days, per asset [C] (snapshot scenarios §2):

| Scenario (bytes/change) | d=1/day | d=10/day | d=100/day | 1M-fleet total @d=10 |
|---|---|---|---|---|
| LOW dedup: 0+234=234 B | 7.5 KB | 70.7 KB | 702.5 KB | 70.7 GB |
| MID: 1 KiB+234=1,258 B | 38.2 KB | 377.9 KB | 3,774.5 KB | 377.9 GB |
| HIGH: 15.1 KB+234=15,310 B | 459.8 KB | 4,593.5 KB | 45,930.5 KB | 4,593.5 GB |

Warning [C]: with **indefinite** retention the HIGH/d=100 case is
100×365×15,310 ≈ 559 MB/asset/year ⇒ ~559 PB at 1M assets. Indefinite
retention of per-change whole-cell snapshots is untenable at any fleet
size; GC/compaction (as in the solar demo, #15) or a capped history is a
hard requirement, and its cost/size is unmeasured (§9).

## 5. Durable writes/sec required vs measured ceilings

Formula [C]: `avg writes/s = N × C × d / 86,400`; peak = 3× avg [E].
Amplification: ×2 durable objects per change (1 CAS + 1 EventLog) [E, §2] —
compared below against CAS-put ceilings, which already include file+fsync.

| Fleet | d=1 avg/s | d=10 avg/s | d=100 avg/s | d=100 peak (3×) | Instances needed @peak (481 / 1,124 / 1,584 per s) [C from M #13] |
|---|---|---|---|---|---|
| 1,000 | 0.012 | 0.116 | 1.16 | 3.5 | 1 / 1 / 1 |
| 10,000 | 0.116 | 1.16 | 11.6 | 34.7 | 1 / 1 / 1 |
| 100,000 | 1.16 | 11.6 | 116 | 347 | 1 / 1 / 1 |
| 1,000,000 | 11.6 | 116 | 1,157 | 3,472 | 8 / 4 / 3 |

Reading: the measured deferred-flush ceiling (481–1,584/s/instance [M #13],
laptop btrfs) is **not** binding until 1M assets × 100 changes/day. The
in-process ceilings are far higher and non-binding for telemetry-shaped
loads: EventLog writer ~60–83k records/s [M #11], turns 83–97k/s/core
[M #8/#17]. Telemetry turn rate alone [C]: 5-min readings ⇒ N/300 turns/s
(3.3/s @1k … 3,333/s @1M); 1-min ⇒ N/60 (16,667/s @1M) — still under one
core's measured in-process capacity. **CPU instances are never the driver
in these scenarios; durable fsync throughput and retained bytes are.**

Caveat [M scope]: all ceilings are single-node, local-disk, in-process
rows. BENCHMARKS explicitly does not measure network saturation, VM boot,
or cross-host throughput (#18; BENCHMARKS.md:90-101). Cloud NVMe transfer
of the 481–1,584/s figures is [E].

## 6. Monthly infrastructure cost (LOW/MID/HIGH)

Formula [C]: `cost = instances × VM_price + storage_GB × price_GB`, with
instances from §5 (min 1), storage from §4, prices §2 [E].
Base grid `d=10`, 30-day retention:

| Fleet | LOW total/mo | MID total/mo | HIGH total/mo | LOW $/asset/mo | HIGH $/asset/mo |
|---|---|---|---|---|---|
| 1,000 | $10.01 (1 inst, 0.07 GB) | $17.57 | $26.15 | $0.01001 | $0.02615 |
| 10,000 | $10.07 (1 inst, 0.71 GB) | $18.16 | $36.48 | $0.00101 | $0.00365 |
| 100,000 | $10.71 (1 inst, 7.07 GB) | $24.11 | $139.84 | $0.00011 | $0.00140 |
| 1,000,000 | $17.07 (1 inst, 70.7 GB) | $83.63 | $1,173.37 (1 inst, 4,593 GB) | $0.00002 | $0.00117 |

Sensitivity at 1M assets [C]: `d=1` ⇒ $10.75 / $24.19 / $139.94 (LOW/MID/
HIGH); `d=100` ⇒ $100.25 / $730.53 / $11,682.62. The LOW→HIGH spread is
~70–115× and is driven almost entirely by the snapshot-size assumption
(0 B deduped vs 15.1 KB), i.e. by an **unmeasured** quantity (§9 #1) —
not by VM price (only 2.5× spread) or instance count (1× until 1M×100).

Not included [E exclusions, stated]: egress/network, backup-copy storage
(×2 if replicated — currently manual snapshot transfer only [M #scope]),
observability, support, operator labour, and any managed-service premium.
A standby replica would roughly double instance cost; it is **not** in
the numbers above because the runtime provides no replication [M].

## 7. Honest comparison vs incumbent shape

Incumbent shape assumed [E]: one Linux host/container per site + MQTT
broker + TSDB (Timescale/Influx/QuestDB class), 500 assets/site, site
host amortized ≈$20/site/mo (small appliance/VM + power/network over
~3 y), central broker+TSDB ≈$50–200/mo shared. ⇒ ≈$0.04/asset/mo flat
[C from E]: $40/mo @1k (2 sites) … $40,000/mo @1M (2,000 sites), + central.

Prior modelled managed comparisons @1k assets/5-min telemetry, from
BENCHMARKS.md:201-215 (not re-derived): Cloudflare DO ≈$6.15/mo,
Lambda+HTTP API+DynamoDB ≈$21–43/mo, Sieveplate-on-small-VM ≈$5–10/mo flat.

| Dimension | Sieveplate (this model) | Incumbent site+MQTT+TSDB |
|---|---|---|
| Cost @1M, d=10 | $17–$1,173/mo [C] | ~$40k/mo sites + central [C from E] |
| Cost @1M, d=100 HIGH | $11,683/mo [C] | ~same $40k/mo (TSDB stores deltas, ~10² B/reading [D]) |
| Site autonomy / offline buffering | none — cells single-homed on one host [M] | native — site host buffers, broker store-and-forward |
| Replication / HA | none; manual CAS snapshot transfer only [M] | TSDB/broker replication options are product-standard |
| Protocol termination (Modbus/SunSpec/IEC 61850) | not in measured rows | incumbent's main job; Sieveplate rows are in-process turns [M scope] |
| Where Sieveplate wins | per-asset marginal cost → ~0 until fsync/retention binds; µs in-process wake/turn [M] | buys operational equivalence Sieveplate does not provide |

Verdict [E]: order-of-magnitude cheaper *compute* at fleet scale, but
**not like-for-like**: the incumbent price includes site autonomy,
protocol termination, and managed durability that this single-node
runtime does not offer. Any honest sales comparison must either add
replica/site-edge costs to Sieveplate or subtract those functions from
the incumbent. The $/asset gap narrows to ~3× (not 100×+) in the
HIGH-retention case.

## 8. Recovery time and minimum hardware per fleet size

Formulas [C from M]: `T_wake = N×C / rate` (21k/s 1-vat, 62k/s 8-vat
concurrent [M #6/#7]); `T_cold = N×C × 62.8 µs` [M #9] (+ replay 4.2 s/1M
[M #9], possibly overlapping — unknown). `C=1`:

| Fleet | Wake all (1-vat) | Wake all (8-vat) | Cold restore after host death | Min box spec [E from C] |
|---|---|---|---|---|
| 1,000 | 0.05 s | 0.02 s | 0.06 s | 1–2 vCPU, 1–2 GB RAM, ≥1 GB disk |
| 10,000 | 0.48 s | 0.16 s | 0.63 s | 1–2 vCPU, 2 GB RAM, ≥1 GB disk (static) |
| 100,000 | 4.76 s | 1.61 s | 6.28 s | 2 vCPU, 2–4 GB RAM, disk per §4 scenario |
| 1,000,000 | 47.6 s | 16.1 s | 62.8 s (+4.2 s replay) | 2–4 vCPU, 4–8 GB RAM, disk per §4 (HIGH/d=10 alone needs ~4.6 TB) |

RAM specs are deliberately overprovisioned vs the 341–790 MB cell RSS
at 1M [C]: OS page cache for CAS reads, hash-table growth headroom, and
the unmeasured base RSS (§2) all sit on top. Disk, not RAM/CPU, is the
binding hardware dimension as `d` and retention grow. Fleet creation
from scratch is also cheap [C from M]: 34.5k creates/s 1-vat [M #6] ⇒
29 s to create 1M cells, but cold *restore* (62.8 µs/cell [M #9]) is the
outage-relevant number and assumes deduped minimal snapshots — diverse
real snapshots may restore disk-bound and slower [E gap, §9].
Sensitivity: `C=4` cells/asset multiplies every RAM/disk/time figure
above by 4 [C]; instance counts unchanged except at 1M×100/day.

## 9. Raw-inputs table (measured values consumed) & missing measurements

Consumed measured values: rows #1–#19 in §1 (verbatim provenance there).
Pending at finish: B/C/D/E raw files — `docs/benchmark-sprint-2026-12-15/raw/` contained no
B/C/D/E data [M, checked twice; only zero-byte `G/` placeholders];
when they appear, re-run §5–§6 ceilings/costs with them
and strike the corresponding [E] transfers.

Missing measurements ranked by impact on the answer:

1. **Real per-change durable bytes for a solar-asset cell** (snapshot size
   as it grows with history; EventLog record per turn; CAS objects per
   checkpoint at a stated cadence). Swings cost ~100× (§6). Highest leverage.
2. **Post-fire-and-forget EventLog / multi-vat throughput @4e05ce9.**
   BENCHMARKS states current numbers predate the append change and makes
   no post-change claim [#11]. Affects CPU ceilings (not storage).
3. **Deferred-flush throughput + latency on cloud NVMe** at checkpoint-
   realistic batch sizes, incl. power-loss semantics. Laptop btrfs
   481–1,584/s [M] may not transfer; binds instance count at high `d`.
4. **RSS extrapolation beyond 100k** (base RSS at 1k; hash capacity at
   1M; realistic vs minimal cells) and the 341 vs 790 B/cell discrepancy.
5. **Cold-restore rate with diverse (non-deduped) snapshots** at 1M —
   62.8 µs/cell [M] is a minimal-counter best case; outage RTO depends on it.
6. **GC/compaction cost and retained-history size** — the solar demo
   shows GC works [M #15] but not its CPU/time cost at fleet scale, nor
   the steady-state retained bytes per asset-year.
7. **External (network) ingress throughput/latency per turn** — all rows
   are in-process/loopback [M scope]; fleet telemetry arrives over a network.
8. **Empirical durable-fraction `f`** from a real PV series (§3 deadband
   is [E]; SOLETE sample unreadable without `h5py`, no ingest run).

## 10. Bottom line for the coordinator

- Per-asset monthly cost is dominated by a fixed ~$10–25 VM floor at
  ≤10k assets, then by retained snapshot bytes; at 1M assets:
  **$0.00002–$0.00117/asset/mo @10 changes/day**, **$0.00010–$0.01168
  @100/day** [C]. Headline per-1,000/per-1M table: §0.
- Dominant driver: **snapshot-size × changes/day × retention**, then the
  fsync durable-write ceiling. RAM and in-process CPU never bind in any
  scenario modelled.
- Most decision-changing missing measurement: **actual durable bytes per
  state change for a realistic solar-asset cell** (§9.1), followed by
  post-change EventLog throughput (§9.2) and cloud-NVMe flush rates (§9.3).
- Do not publish the LOW column without a retention/GC policy attached:
  LOW assumes identical-snapshot dedup that real growing asset state
  will not fully exhibit [M basis #4, E transfer].

## Latest validation run (2026-12-20, main)

Source: GitHub Actions validation-benches run 50680861373 (commit ef67732, success), artifact economics_bench.json (5000 iterations, 4096 B state, zstd level 3, 1024 B chunks).
- Workload A random unique: raw 20,480,000 B, compressed 20,585,000 B, ratio 0.995 (not compressible), 4793 ms.
- Workload B structured: raw 20,480,000 B, compressed 834,981 B, ratio 24.53x, avg 167.0 B/state, 4666 ms.
- Workload C incremental: full 4096 B/revision, chunked 1100.2 B/revision, dedup hit rate 73.15%, bytes saved 73.15%, final state verified true, 4964 ms.

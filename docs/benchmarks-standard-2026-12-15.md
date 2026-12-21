# Standard benchmark suites (Savina, YCSB, gap rows, workerd, THP)

Workflow: `.github/workflows/standard-benches.yml`. Every number below comes
from a GitHub `ubuntu-latest` runner. Results for each commit are committed to
`bench-results/<sha>.csv` and `.md`, with a preflight stamp: CPU model, cores,
governor, transparent-huge-pages mode, free disk, load and commit.

**Reading rule:** cells show `median [min–max]` over 5 measured runs after
warmup. Shared cloud runners are noisy, so a ratio between two rows does not
by itself establish a regression. Compare runs inside one job.

## What each suite measures

| Suite | Sieveplate side | Comparison side | Same machine? |
|---|---|---|---|
| Savina (PingPong, ThreadRing, Counting, Fork-Join throughput, Chameneos, Big) | Every actor is a real cell (thread isolation, `persist_on_turn = false`). Actors talk only through `ctx.send` with SEND capabilities, so each message is a full transactional turn: rollback snapshot, handler, capability-checked sends, `turn.ok` audit record. | Akka 2.6.21 (JVM defaults, `bench/savina-akka`) and Erlang/OTP 27 (BEAM defaults, `bench/savina-erlang`, PingPong/ThreadRing/Counting only) | Yes, one job |
| Parameters | shamsimam/savina defaults (PingPong N=40,000; ThreadRing N=100, R=100,000; Counting N=1,000,000; ...). Big and the one-vat-per-core runs use `--scale 0.1` (message counts x0.1, actor counts unchanged), and Akka is also run at x0.1 so each scaled row has a same-parameter Akka row. | | |
| Timing boundary | First kick-off message to last completion signal. Cell creation is timed separately and excluded on every side. | Same boundary in the Akka and Erlang ports | |
| YCSB-style A/B/C/F | Native Rust driver against `builtin:kv`: 1,000 records x 10 fields x 100 B, zipfian 0.99. `single` = one KV cell, 1 client; `shard64` = 64 KV cells, 16 clients. Durability is a named knob (`persist_on_turn` off/on). Workload mix matches YCSB A/B/C/F; this is not the Java YCSB binary. | — | — |
| Gap rows | The rows the Dec 2026 sprint could not measure: durable vs non-durable turn, event-log vats x senders matrix (1/2/4/8 x 1/4/16), wake of an empty vs a 500 B-state cell, `sieve bench` with p99. | — | — |
| workerd counter | — | Cloudflare `workerd` 1.20241106.1 Durable Object counter, memory and disk storage: HTTP with 1 and 16 clients, and an in-isolate RPC loop | Yes, the YCSB job |
| THP | Bytes per sleeping cell at 100k cells, `transparent_hugepage` = never vs always, on its own runner | — | — |

### Comparability caveats

- **workerd is not an apples-to-apples row.** Its HTTP rows include an HTTP
  server and client per request. Its `rpc_loop` row is an in-isolate call with
  no actor boundary, no rollback snapshot and no audit record. Sieveplate rows
  are in-process transactional turns with none of the HTTP cost. Put the rows
  side by side for orientation only.
- **WasmKeep, celld and the other systems in the comparison list** publish no
  build that could run on a runner here, so they are not measured. Nothing in
  this repo claims a measured comparison with them.
- **Savina on Sieveplate pays for features the others do not have**: rollback
  on error or panic, capability checks on every send, and a hash-chained audit
  record per message. The numbers say what that costs; they do not say the
  features are worth it.

## Dec 17: multi-node failover, durable scaling at 16 senders, cheap audit wins

Code: branch `validation-failover-durable-savina` (branches
`failover-rig`, `perf-group-committer` and `savina-wins` on main
`7c385dc`). All runs on GitHub `ubuntu-latest` runners (4 vCPU); every
before/after pair ran in the same job.

### Multi-node failover under durable write load

Workflow `failover` (`.github/workflows/failover.yml`), run 49978657127,
branch `failover-rig` at `a402e19`, one `ubuntu-latest` runner. Three node
processes share one bucket; each owns 16 counter cells (160 in the scale
row). One client task per cell sends durable increments; a write is
acknowledged only after the bucket confirmed the cell's checkpoint. After
10 s of load one node is SIGKILLed (or SIGSTOPped, then resumed, for
"pause"); the survivors adopt its cells automatically (lease lapse,
confirmed-loss hold, claim, fence, import from the bucket). Five trials per
row.

- **Takeover** = kill to the first acknowledged write on the new owner, per
  victim cell, p50/p95 over all victim cells of all trials.
- **Loss / duplicates**: every counter is read back at the end. With
  `acked` writes acknowledged and `uncertain` writes whose outcome the client
  could not know (sent to the node that died), the value must lie in
  `[acked, acked + uncertain]`. Below is acknowledged-write loss, above is a
  write applied twice. The client never retries an unknown write.
- **Writes/s** = acknowledged durable writes per second over all nodes
  before the kill, median of the trials.

| bucket | lease ttl / hold | cells | event | durable writes/s | takeover p50 | p95 | max | acked | lost | dup |
|---|---|---|---|---|---|---|---|---|---|---|
| MinIO (1 node) | 5000 / 10000 ms (default) | 48 | kill | 911 | 14.2 s | 14.4 s | 14.5 s | 117,415 | 0 | 0 |
| MinIO (1 node) | 1000 / 1000 ms | 48 | kill | 756 | 2.35 s | 2.49 s | 2.57 s | 55,523 | 0 | 0 |
| MinIO (1 node) | 500 / 250 ms | 48 | kill | 765 | 1.15 s | 1.65 s | 1.67 s | 48,902 | 0 | 0 |
| MinIO (1 node) | 1000 / 1000 ms | 48 | pause | 769 | 3.23 s | 3.39 s | 3.42 s | 67,469 | 0 | 0 |
| MinIO (1 node) | 1000 / 1000 ms | 480 | kill | 516 | 5.0 s | 6.9 s | 11.9 s | 57,757 | 0 | 0 |
| local fs dir | 1000 / 1000 ms | 48 | kill | 593 | 1.98 s | 2.39 s | 2.44 s | 42,911 | 0 | 0 |
| 3x MinIO quorum, one-round reads | 5000 / 10000 ms | 48 | kill | 158 | 16.6 s | 17.5 s | 18.3 s | 20,579 | 0 | 0 |
| 3x MinIO quorum, one-round reads | 2000 / 2000 ms | 48 | kill | 134 | 5.9 s | 6.7 s | 6.7 s | 11,502 | 0 | 0 |
| 3x MinIO quorum, one-round reads | 1000 / 1000 ms | 48 | kill | 94 | 4.5 s | 5.5 s | 5.6 s | 7,891 | 0 | 0 |
| 3x MinIO quorum, one-round reads | 1000 / 1000 ms | 48 | pause | 99 | 3.5 s | 4.2 s | 5.6 s | 9,733 | 0 | 0 |
| 3x MinIO quorum, consensus reads | 1000 / 1000 ms | 48 | kill | 49 | 15.2 s | 17.0 s | 17.2 s | 8,353 | 0 | 0 |

Zero acknowledged-write loss and zero duplicates in every trial of every
row (55 trials, 448,035 acknowledged writes). In the pause rows the
frozen node wakes up with requests in flight and expired leases; none of
its stale checkpoints landed and none of its answers was counted.

Reading:

- **Takeover is the lease, by design.** It is about the remaining lease TTL
  plus the confirmed-loss hold plus one scan: ~14 s at the default
  5 s / 10 s, ~2.3 s at 1 s / 1 s, ~1.1 s at 500 / 250 ms. The hold is
  what keeps a slow but alive owner from being replaced; shorter leases cost
  renew traffic (one conditional write per cell every ttl/3).
- **Pause is slower than kill** (3.2 vs 2.3 s at 1 s / 1 s): a stopped
  process keeps its TCP connections open, so the client only learns after
  its 1 s reply timeout.
- **Quorum mode is slow on this rig.** Three MinIO servers in Docker on one
  4-vCPU runner, every write a Paxos round of conditional writes on each:
  acknowledgement p50 ~290–390 ms, ~95–160 writes/s. Leases shorter than
  ~1 s expire while cells are still being created, and at 160 cells per
  node (2 s / 2 s) a cell stayed unreachable for 30 s during read-back,
  so that row did not complete (no loss was detected; the trial stopped).
  One-round reads (`quorum-fast:` spec, valid on S3/MinIO where a GET
  after a successful PUT is consistent) cut takeover from 15.2 s to 4.5 s
  and doubled throughput versus reads through a consensus round.
- **Single runner.** All processes, MinIO and the client share one
  4-vCPU runner and one disk, so this measures the protocol, not network
  latency between machines.

What changed to get here (same rig, before → after):

| row (run 49967329616 at `fce84aa` → run 49978657127 at `a402e19`) | before | after |
|---|---|---|
| MinIO 5 s / 10 s, durable writes/s | 528 | 911 |
| MinIO 1 s / 1 s, durable writes/s | 460 | 756 |
| MinIO 500 / 250 ms, durable writes/s | 428 | 765 |
| MinIO 1 s / 1 s, 480 cells, takeover p50 / p95 | 19.6 s / 22.5 s | 5.0 s / 6.9 s |
| quorum 5 s / 10 s, writes/s and takeover p50 | 37, 31.6 s, one cell never came back in one trial | 158, 16.6 s, every cell back (one-round reads) |

- A durable write used to be four bucket operations: read the checkpoint
  pointer, write the data, compare-and-swap the pointer, delete the old
  data. Checkpoint data now goes to a write-once key (`put_blob`; in quorum
  mode a plain write to a majority, no consensus round, since only the
  pointer written after it makes it reachable), the pointer is cached by
  its owner (re-read once on a conflict), and old data is deleted on a
  background thread. Two operations per write remain: data, then pointer.
- The orphan scan read every foreign lease one by one. Live owners keep
  extending their leases, so nearly every lease was re-read on every scan;
  at 480 cells a scan took seconds on a loaded bucket, all of it added to
  takeover. Up to 32 reads now run at once.
- `quorum-fast:<buckets>` opens a QuorumStore whose reads take one GET round
  when a majority agree (falling back to a consensus round otherwise).

### Durable turns at 16 senders (host-wide group committer)

Problem: on main, durable turns stopped scaling with vats at 16 senders
(1 vat 4,027 turns/s; 2, 4, 8 vats 2,766 / 2,746 / 2,583). Each vat
committed its own batches, so with several busy vats the host ran several
small fsync rounds instead of one large one, and two busy vats took turns
waiting on each other.

What changed (branch `perf-group-committer`, merged here):

- **One committer per content store.** Durable batches from every vat on
  the host go to one "sieve-commit" thread, which syncs them as one round:
  one CAS flush, one `turn.ok` append, one log flush across the touched
  shards. A short gather window (half the last commit time, 100 µs to 2 ms,
  `SIEVE_COMMIT_GATHER_US` to override) lets a second vat's batch join a
  round instead of starting the next one.
- **Inline commit when uncontended.** A lone busy vat commits on its own
  thread (no hop) once two rounds in a row held one batch with nothing
  queued; any contention sends it back through the committer.
- **Sync strategy follows the disk.** The content store keeps a running
  average of serial file-sync time. Below 250 µs (fast disks) it keeps
  main's rule (serial under 16 files); on slower disks each file and
  directory syncs on its own thread, re-measuring serially every 16th flush.
  A round that holds batches from more than one vat always spreads its syncs
  over threads. Without this, the first committer build lost 11–32% on
  1-sender rows on a fast runner: strace showed about seven thread spawns per
  durable turn.

Same-runner A/B, `commit-ab.yml` (retired Dec 21; `fix-ab.yml` runs the same matrix): 4,000 durable turns per row, one counter
cell per vat, 5 interleaved runs, median turns/s. "before" is main
(7c385dc) with the same harness; "after" is 4be143d.

| vats × senders | runner A before | runner A after | change | runner B before | runner B after | change | runner C before | runner C after | change |
|---|---|---|---|---|---|---|---|---|---|
| 1 × 1 | 1,051 | 1,066 | +1% | 970 | 953 | −2% | 666 | 759 | +14% |
| 2 × 1 | 1,228 | 1,235 | +1% | 1,120 | 1,093 | −2% | 641 | 732 | +14% |
| 8 × 1 | 1,368 | 1,404 | +3% | 1,263 | 1,242 | −2% | 860 | 933 | +8% |
| 1 × 4 | 1,264 | 1,250 | −1% | 1,123 | 1,123 | 0% | 681 | 806 | +18% |
| 2 × 4 | 1,455 | 1,397 | −4% | 1,377 | 1,275 | −7% | 866 | 987 | +14% |
| 4 × 4 | 1,928 | 2,368 | +23% | 1,700 | 1,977 | +16% | 1,318 | 1,047 | −21% |
| 8 × 4 | 2,293 | 2,643 | +15% | 1,997 | 2,057 | +3% | 1,453 | 1,389 | −4% |
| 1 × 16 | 3,868 | 4,048 | +5% | 3,146 | 3,096 | −2% | 2,258 | 2,512 | +11% |
| 2 × 16 | 2,741 | 3,753 | +37% | 2,271 | 2,637 | +16% | 1,642 | 2,192 | +33% |
| 4 × 16 | 2,762 | 4,152 | +50% | 2,432 | 2,981 | +23% | 1,360 | 2,207 | +62% |
| 8 × 16 | 2,842 | 4,833 | +70% | 2,335 | 3,322 | +42% | 1,521 | 2,714 | +78% |
| 8 × 16, durable off | 600,562 | 612,090 | +2% | 320,849 | 315,634 | −2% | 440,593 | 460,992 | +5% |

Runs: A = 50006901174, B = 50006904029, C = 50006858970. Runner C had a
slow, noisy disk (per-run spread ±40%); its 4 × 4 and 8 × 4 drops are inside
that spread. p99 at 8 × 16 fell from 18.6 ms to 6.2 ms on runner A and from
20.9 ms to 7.9 ms on runner B.

Reading:

- At 16 senders throughput now rises from 2 to 8 vats, and 8 vats beats
  1 vat (runner A 4,833 vs 4,048; runner B 3,322 vs 3,096). On main it fell.
- 2 vats at 16 senders is still 7–15% below 1 vat: a single vat gets all 16
  senders' turns into one batch of up to 64, which is the best case for one
  fsync. That is the gap left open.
- 1-sender rows are within −2% to +14% of main. 2 × 4 is 4–7% lower on the
  two quiet runners.
- On a very fast local disk (about 66 µs per fdatasync, 4 cores) 1-sender
  rows match main and 8 × 16 is about equal to main: there is little sync
  time to share, so the gain comes from slower disks like the runners'.

### Savina x0.1 after the cheap wins (binary audit records, raw hashes, fixed counters)

What changed (branch `savina-wins`, merged here):

- **Binary audit records.** Event log records are written as format 2:
  `0xB1`, length, sequence, timestamp, payload, previous hash and hash as
  raw 32-byte values, then a newline. The SHA-256 chain covers the same
  fields as before. Old JSON records stay readable, a log can hold both
  kinds (old segments JSON, new ones binary), and `sieve` verify and
  inspect read both. Downgrading to a build that only reads JSON is not
  supported. Format and migration: `docs/event-log-format.md`.
- **Raw hash bytes** instead of hex strings in records and in the chain.
- **Fixed metric counters** instead of `String`-keyed maps hashed with
  SipHash on every turn.

Same-runner run, `savina-ab.yml` (run 50012217528): Savina x0.1, Akka
measured in the same job, median msgs/s. "before" is main (7c385dc),
"after" is this branch. The last two columns are Akka's msgs/s divided by
ours (lower is better; below 1× means faster than Akka).

| bench | Akka | before, audit full | after, audit full | change | before, audit none | after, audit none | change | Akka ÷ ours, full | Akka ÷ ours, none |
|---|---|---|---|---|---|---|---|---|---|
| PingPong | 373,651 | 430,188 | 408,952 | −5% | 1,007,697 | 1,226,005 | +22% | 0.9× → 0.9× | 0.4× → 0.3× |
| ThreadRing | 1,668,138 | 361,086 | 442,257 | +22% | 954,273 | 1,144,160 | +20% | 4.6× → 3.8× | 1.7× → 1.5× |
| Counting | 5,959,634 | 591,801 | 720,672 | +22% | 1,167,325 | 1,435,374 | +23% | 10.1× → 8.3× | 5.1× → 4.2× |
| ForkJoin throughput | 9,399,016 | 457,739 | 522,179 | +14% | 611,201 | 680,703 | +11% | 20.5× → 18.0× | 15.4× → 13.8× |
| Chameneos | 5,611,510 | 360,852 | 411,714 | +14% | 725,099 | 861,401 | +19% | 15.6× → 13.6× | 7.7× → 6.5× |
| Big | 12,653,302 | 300,756 | 330,554 | +10% | 563,907 | 634,389 | +12% | 42.1× → 38.3× | 22.4× → 19.9× |

Two earlier same-runner runs on this branch (49976424939, 50003675053) gave
+8–25% and +3–18% with audit full, +7–23% and +9–22% with audit none.
PingPong with audit full moved between −5% and +8% across the three runs:
its samples are bimodal on shared runners in both builds, so treat that
row as unchanged. Every other bench gained in every run.

Durable matrix in the same job (no regression check; 5 interleaved runs,
median turns/s, main vs this branch, which includes the committer):

| vats × senders | before | after | change |
|---|---|---|---|
| 1 × 4 | 1,119 | 1,127 | +1% |
| 2 × 4 | 1,350 | 1,282 | −5% |
| 4 × 4 | 1,669 | 1,987 | +19% |
| 8 × 4 | 1,961 | 2,069 | +6% |
| 1 × 16 | 3,142 | 3,153 | 0% |
| 2 × 16 | 2,320 | 2,667 | +15% |
| 4 × 16 | 2,378 | 3,059 | +29% |
| 8 × 16 | 2,160 | 3,383 | +57% |
| 8 × 16, durable off | 326,818 | 341,646 | +5% |

Re-check against the newer main `d5a97d5` (which already batches audit-only
records into `turn_batch` entries), same job, run 50021632599, branch tip
with main merged in:

| bench | Akka | main, full | branch, full | change | main, none | branch, none | change |
|---|---|---|---|---|---|---|---|
| PingPong | 549,870 | 737,741 | 828,538 | +12% | 1,476,329 | 1,557,581 | +6% |
| ThreadRing | 2,048,073 | 701,258 | 764,032 | +9% | 1,287,785 | 1,593,626 | +24% |
| Counting | 5,191,969 | 986,613 | 1,110,498 | +13% | 1,441,663 | 1,644,653 | +14% |
| ForkJoin throughput | 9,491,846 | 793,462 | 845,955 | +7% | 627,167 | 648,230 | +3% |
| Chameneos | 3,756,703 | 673,974 | 772,516 | +15% | 1,237,171 | 1,454,095 | +18% |
| Big | 11,152,212 | 559,883 | 619,644 | +11% | 976,772 | 1,108,813 | +14% |

| durable vats × senders | main | branch | change |
|---|---|---|---|
| 1 × 4 | 789 | 786 | 0% |
| 2 × 4 | 909 | 1,004 | +10% |
| 4 × 4 | 1,158 | 1,619 | +40% |
| 8 × 4 | 1,296 | 1,876 | +45% |
| 1 × 16 | 2,923 | 2,799 | −4% |
| 2 × 16 | 1,634 | 2,846 | +74% |
| 4 × 16 | 2,007 | 3,044 | +52% |
| 8 × 16 | 1,631 | 3,366 | +106% |
| 8 × 16, durable off | 301,922 | 324,234 | +7% |

On this runner 2 vats at 16 senders matched 1 vat and 8 vats beat it by 20%.
With audit on, Akka now does 0.7× our msgs/s on PingPong (we are faster) and
2.7–18× on the other five benches.

Still open: with audit on, every message is a transactional turn with a
chained SHA-256 record, so Savina remains 4–38× behind Akka on every bench
but PingPong.

## Integration (Dec 16, evening): all validation branches merged on main

Code: branch `validation-integration-1216` (security-close, delta commits,
consensus, wasm replay, turn throughput + audit levels, sharded log, on top
of main `bb56163` with the bulk eviction fix). Two standard-benches runs:
`fee547a` (AMD EPYC 7763, results in `bench-results/fee547a…md`) and
`97343cc` (Intel Xeon 8370C, run 49875349382); the runtime code is the same
in both. Each ratio is Sieveplate ÷ Akka **in the same run** (lower is
better; below 1 means faster than Akka).

### Savina, default sizes, 1 vat

| bench | ÷ Akka, main (`b9fcbb9`) | ÷ Akka, integration (`fee547a` / `97343cc`) | ÷ Erlang, integration |
|---|---|---|---|
| pingpong | 2.1× | **1.0× / 1.6×** | 9.9× / 10× |
| threadring | 11× | **4.3× / 4.1×** | 8.5× / 8.2× |
| counting | 29× | **9.2× / 8.0×** | 17× / 18× |
| fork-join throughput | 54× | **27× / 35×** | — |
| chameneos | 20× | **11× / 7.9×** | — |

Akka's own PingPong time is noisy (84–224 ms across iterations in the
`fee547a` run), so read PingPong as "about Akka's speed to 1.6× slower".

### Savina x0.1: audit=full vs audit=none vs main, ÷ Akka x0.1 in the same run

| bench | main (`b9fcbb9`) | integration, audit=full | integration, audit=none | integration, 4 vats |
|---|---|---|---|---|
| pingpong | 2.4× | 1.2× / 1.5× | **0.39× / 0.38×** | 1.7× / 2.0× |
| threadring | 13× | 5.0× / 5.4× | **2.1× / 1.5×** | 8.8× / 7.2× |
| counting | 28× | 9.9× / 8.7× | **5.2× / 3.7×** | 13× / 10× |
| fork-join | 34× | 19× / 18× | **15× / 14×** | 15× / 16× |
| chameneos | 24× | 13× / 10× | **6.8× / 3.9×** | 15× / 11× |
| big | 89× | 45× / 32× | **24× / 14×** | 34× / 29× |

`audit=none` (per cell, `CellSpec.audit` / sysdef `audit: none`) drops the
hash-chained `turn.ok` record for non-durable turns; durable turns always
keep it. `sampled:N` keeps every Nth record plus a rolling digest. With
audit off, PingPong is faster than Akka on both runners; the bursty
benches stay 4–24× behind Akka (each message is still a transactional turn
with a rollback snapshot and capability-checked sends).

Same-runner A/B, main `3d49057` vs integration (workflow `turn-profile`,
run 49875349263, msgs/s, Savina x0.1, 1 vat):

| bench | main | integration | integration, audit=none |
|---|---|---|---|
| counting | 176,748 | 558,440 (3.2×) | 937,217 (5.3×) |
| threadring | 139,206 | 319,447 (2.3×) | 941,749 (6.8×) |
| chameneos | 144,698 | 360,786 (2.5×) | 713,399 (4.9×) |
| fork-join | 181,350 | 439,745 (2.4×) | 609,645 (3.4×) |
| pingpong | 153,449 | 419,981 (2.7×) | 963,042 (6.3×) |

Where the time goes, from `perf record` on the integration code (run
49880179134, Savina x0.1, 1 vat, self time):

- **audit=full**: the event-log writer thread takes 37–50% of all CPU
  samples and the tokio vat workers 42–55%. The top symbols are spread
  thin, each 2–4.5%: SHA-256 for the audit hash chain, `EventLog::append`
  and `run_writer`, JSON serialize and parse of records
  (`serialize_str`, `parse_str`), hex encoding of hashes, malloc/free, the
  kernel's queued spinlock (writer hand-off) and `Metrics::bump`.
- **audit=none**: the writer drops out; the turn itself dominates:
  `Vat::run_turn` 7.3%, `Metrics::bump` 7.6%, SipHash on `String` keys
  (HashMap lookups) about 5.6%, `publish_and_deliver` 2.8%,
  `TurnCtx::send` 2.0%.
- About 20% of samples land on unresolved addresses (libc without symbols)
  in both cases.

So the next gains are in the record path (one JSON round trip and hex
string per record, SHA-256 per record) and in per-turn bookkeeping
(metrics keyed by `String`, SipHash). Main's profile under `perf` is not
usable: main ran about 20x slower with perf attached (21k msgs/s) and 80%
of its samples sit on one unresolved address, so it is left out.

### Durable and non-durable turns, vats x senders (sharded log + delta commits)

Workflow `sharded-log-ab`, run 49877861885, main `3d49057` ("before") vs
integration `fee547a` ("after"), same runner, 5 interleaved runs, median
[min–max]:

| durable | vats | senders | main turns/s | integration turns/s | main p99 µs | integration p99 µs |
|---|---|---|---|---|---|---|
| on | 1 | 4 | 1,214 [1,141–1,289] | 1,237 [1,177–1,250] | 4,845 | 4,694 |
| on | 2 | 4 | 1,372 [1,232–1,410] | 1,424 [1,348–1,460] | 7,210 | 6,332 |
| on | 4 | 4 | 1,713 [1,622–1,722] | 1,795 [1,775–1,873] | 4,942 | 5,088 |
| on | 1 | 16 | 4,079 [3,843–4,097] | 4,027 [3,428–4,125] | 7,589 | 7,440 |
| on | 2 | 16 | 2,816 [2,468–2,891] | 2,766 [2,662–2,882] | 11,685 | 11,790 |
| on | 4 | 16 | 2,744 [2,493–2,986] | 2,746 [2,652–3,028] | 11,134 | 10,891 |
| on | 8 | 16 | 2,024 [1,984–2,228] | 2,583 [2,085–2,912] | 26,007 | 19,088 |
| off | 1 | 1 | 150,186 | 187,150 | 12 | 12 |
| off | 1 | 16 | 280,779 | 439,285 | 104 | 75 |
| off | 4 | 16 | 370,919 | 583,850 | 384 | 124 |
| off | 8 | 16 | 361,806 | 628,559 | 499 | 163 |

Merge bar met: no row worse than main beyond run-to-run noise, and durable
throughput rises 1 → 2 → 4 vats at 4 senders (1,237 → 1,424 → 1,795). Still
open: at 16 senders, 2+ vats are below 1 vat (each vat batches fewer turns
per commit). Non-durable rows gain 25–74%.

### Delta commits

Workflow `delta-ab`, run 49877861999, main `3d49057` vs integration
`fee547a`, same runner:

| row | main | integration |
|---|---|---|
| durable kv put p50, 1 KB / 100 KB / 1 MB / 10 MB cell | 0.87 / 3.2 / 13.8 / 118.9 ms | **0.75 / 0.74 / 0.75 / 0.77 ms** |
| YCSB single cell, durable, A / B / C / F ops/s | 44 / 45 / 44 / 29 | **630 / 1,101 / 1,101 / 660** |
| YCSB shard64, durable, A ops/s | 1,359 | **2,677** |
| YCSB shard64, durability off, A ops/s | 52,056 | 52,025 (unchanged) |
| durable turn, tiny counter cell (no delta support), p50 | 1,031 µs | 1,026 µs (unchanged) |

A durable put now costs the same whatever the cell's size (deltas chained
to a base snapshot; full checkpoint every 64 links or when deltas pass half
the base). Only `builtin:kv` has deltas so far.

### Deterministic-replay wasm cells

`replay-bench`, run 49877861882 (`fee547a`): counter 457 → 777 turns/s
(snapshot per turn → replay), 1 MiB kv 60 → 165 turns/s; recovery with 1,000
turns since the last checkpoint 0.9 s (counter) and 4.1 s (1 MiB kv). Table
in `docs/deterministic-replay.md`.

### Cell count ladder (workflow `scale-ladder` v3: main `82f56f2` vs integration)

Main `82f56f2` (Jack's bulk sleep/wake, allocator trim and log-diet fixes),
run 49886231287, against the integration at `7139253`, run 49896779651. One free
runner per scale (4 vCPU, 16 GB); bulk rows spread cells over 4 vats.
Nothing broke up to 25 million cells on either.

| cells | sleep path | B/cell awake, main → integ | evict µs/cell, main → integ | wake-all cells/s, main → integ | RSS after delete, % of awake peak (integ) | disk B/cell (integ) |
|---|---|---|---|---|---|---|
| 100k | one by one | 394 → 397 | 244 → 133 | 67,111 → 124,966 | 89% | 1,507 |
| 1M | one by one | 542 → 541 | 142 → 233 | 19,606 → 54,708 | 83% | 1,519 |
| 1M | bulk, 4 vats | 544 → 542 | 10.5 → 10.5 | 90,672 → 97,879 | 82% | 1,026 |
| 5M | bulk, 4 vats | 453 → 453 | 5.8 → 11.5 | 20,962 → 97,443 | 78% | 1,033 |
| 10M | bulk, 4 vats | 452 → 453 | 13.4 → 12.4 | 72,838 → 99,172 | 78% | 1,035 |
| 25M | bulk, 4 vats | 382 → 382 | 11.7 → 12.9 | 80,106 → 92,597 | 74% | 1,040 |

Memory per cell is the same as main. It was not at first: the merged
branches grew each map slot from 184 to 264 bytes (an inline delta-chain
position and the audit level), which showed as 100–170 more bytes per cell
(1M: 710 vs 544). The integration now boxes the chain position, keeps only
`max_restarts` of the restart policy, and keeps a chain position only for
cells that support deltas (waking 1M counter cells had cost ~240 B each
more than main). A unit test holds the slot at 184 bytes.

Bulk wake is faster on every row (wake-all no longer drops to ~19k cells/s
at 5M+ as it did before `wake_many`; ~93k cells/s at 25M). One-by-one eviction is one fsync per
cell and varies a lot between runners (133–457 µs/cell across runs), so the
1M one-by-one row is noise, not a regression. Freed memory is only partly
returned: after every cell is destroyed RSS is still 74–89% of the awake
peak. After compaction up to one 16 MiB active segment per log shard stays
on disk (37 MB at 10M cells over 4 vats, vs 7.6 MB on main's single log).

The earlier ladder on main `bb56163` (before the v3 fixes, run
49872005962) reached the same 25M cells with bulk eviction at 7.5 µs/cell
but wake-all at 18,751 cells/s and 37.9 GB on disk before compaction.

## Savina results (main before integration)

Run `49709359905` on commit `b9fcbb9` (same runtime code as `main` at
`4806be2`): AMD EPYC 9V45, 4 vCPU, THP `madvise`. Sieveplate, Akka and Erlang
in **one job on one runner**. Median of 5 measured iterations after 1 warmup,
wall ms, lower is better.

| bench (Savina defaults) | Erlang/OTP 27 | Akka 2.6.21 | Sieveplate, 1 vat | Sieveplate ÷ Akka | Sieveplate ÷ Erlang |
|---|---|---|---|---|---|
| pingpong (80,000 msgs) | 20.2 | 143.2 | 306.0 [276.9–308.0] | 2.1× | 15× |
| threadring (100,001 msgs) | 25.9 | 33.2 | 376.9 [370.9–401.5] | 11× | 15× |
| counting (1,000,001 msgs) | 74.7 | 118.8 | 3,473 [3,308–3,534] | 29× | 47× |
| fork-join throughput (600,000 msgs) | — | 32.6 | 1,754 [1,723–1,771] | 54× | — |
| chameneos (800,300 msgs) | — | 152.0 | 3,064 [2,992–3,161] | 20× | — |

At `--scale 0.1` (message counts x0.1), one vat vs one vat per core (4):

| bench x0.1 | Akka | Sieveplate 1 vat | Sieveplate 4 vats |
|---|---|---|---|
| pingpong | 12.2 | 29.6 | 36.3 |
| threadring | 2.7 | 35.2 | 47.9 |
| counting | 11.0 | 305.7 | 328.5 |
| fork-join | 4.3 | 148.2 | 125.5 |
| chameneos | 11.5 | 281.2 | 231.9 |
| big | 22.8 | 2,037.7 | 1,330.2 |

More vats help only where work is independent (big, fork-join, chameneos);
pingpong and threadring are one causal chain, so a second vat adds a hop.

### How much this round changed it

The three runs below landed on three different CPUs (Intel Xeon 8573C, AMD
EPYC 7763, AMD EPYC 9V45), so raw milliseconds across runs mix code and
hardware. Each row is therefore normalised by Akka **in the same run**.

| bench | Sieveplate ÷ Akka, before (`08e0cb4`) | after group commit (`5490376`) | after lazy audit flush (`b9fcbb9`) |
|---|---|---|---|
| pingpong | 148× | 94× | **2.1×** |
| threadring | 446× | 439× | **11×** |
| counting | 1,117× | 62× | **29×** |
| fork-join | 5,628× | 141× | **54×** |
| chameneos | 760× | 51× | **20×** |

Two causes, two fixes:

1. **Per-turn log flush** (sprint P0 #3). Group commit (one fsync per batch
   of queued turns) closed most of the gap for the bursty benchmarks
   (counting, fork-join, chameneos), and almost none for the single-chain
   ones (threadring 446× → 439×), which never queue more than one message.
2. **A disk sync per message on non-durable turns.** With one message in
   flight (pingpong, threadring) every batch was one turn, so every message
   still paid an `fdatasync`, only to make its audit record durable — a turn
   that by policy made no durability claim. Audit-only records are now
   flushed at most 5 ms later, or sooner by any durable commit, eviction,
   settle or shutdown. Test: `vat::tests::non_durable_turns_do_not_fsync_per_message`
   (fails with the old code: 50 fsyncs for 50 turns).

What remains is the real cost of the model: every message is a transactional
turn with a rollback snapshot, capability-checked sends and a hash-chained
`turn.ok` record. A crash can lose up to ~5 ms of audit records for
non-durable turns (their state was never durable either); durable turns are
unchanged.

## Key-value, gap rows, workerd (main before integration)

Same run (`b9fcbb9`), YCSB/gap/workerd job on an Intel Xeon Platinum 8573C,
4 vCPU — the same CPU model as the earlier `08e0cb4` run of this job, so the
before/after column below compares like with like (different VM instances).

### YCSB-style A/B/C/F on builtin:kv (1000 records x 10 x 100 B, zipfian 0.99)

| workload | layout | durability (persist_on_turn) | clients | runs | ops/s | p50 µs | p95 µs | p99 µs |
|---|---|---|---|---|---|---|---|---|
| A | single | off | 1.0 | 5.0 | 3,458 [3,362–3,478] | 266.6 [261.7–270.3] | 315.1 [304.1–365.1] | 735.9 [721.4–837.1] |
| B | single | off | 1.0 | 5.0 | 3,387 [3,359–3,406] | 274.6 [273.9–276.7] | 330.2 [318.5–330.6] | 746.1 [738.4–793.6] |
| C | single | off | 1.0 | 5.0 | 3,310 [3,155–3,382] | 277.9 [275.9–279.4] | 328.1 [323.4–483.7] | 763.4 [729.1–819.2] |
| F | single | off | 1.0 | 5.0 | 2,266 [2,224–2,270] | 515.9 [513.5–534.2] | 730.8 [726.7–757.2] | 1,039 [1,029–1,069] |
| A | single | on | 1.0 | 5.0 | 60.0 [60.0–61.0] | 16,503 [16,406–16,556] | 17,380 [17,273–17,459] | 18,114 [17,957–18,246] |
| B | single | on | 1.0 | 5.0 | 61.0 [60.0–61.0] | 16,431 [16,399–16,549] | 17,357 [17,251–17,462] | 17,812 [17,696–17,908] |
| C | single | on | 1.0 | 5.0 | 61.0 [60.0–61.0] | 16,422 [16,356–16,521] | 17,326 [17,204–17,431] | 17,984 [17,674–18,102] |
| F | single | on | 1.0 | 5.0 | 40.0 [40.0–40.0] | 31,638 [31,507–31,726] | 34,141 [33,805–34,170] | 34,916 [34,541–34,995] |
| A | shard64 | off | 16.0 | 5.0 | 47,606 [45,521–50,468] | 302.5 [270.9–304.7] | 383.8 [377.6–384.5] | 415.8 [406.5–436.6] |
| B | shard64 | off | 16.0 | 5.0 | 34,273 [28,168–36,255] | 409.9 [398.2–521.4] | 590.6 [439.6–615.6] | 623.4 [453.7–811.8] |
| C | shard64 | off | 16.0 | 5.0 | 29,167 [28,523–36,972] | 525.9 [380.2–530.1] | 607.6 [597.0–615.5] | 652.6 [636.1–738.0] |
| F | shard64 | off | 16.0 | 5.0 | 25,395 [23,467–28,333] | 524.6 [432.0–600.8] | 820.8 [746.0–1,039] | 1,107 [792.1–1,392] |
| A | shard64 | on | 16.0 | 5.0 | 1,702 [1,594–1,724] | 8,398 [7,942–8,574] | 16,262 [15,779–16,367] | 17,598 [17,284–50,500] |
| B | shard64 | on | 16.0 | 5.0 | 2,038 [2,018–2,070] | 7,045 [6,807–7,129] | 13,571 [13,039–13,738] | 14,237 [14,064–14,648] |
| C | shard64 | on | 16.0 | 5.0 | 2,041 [1,972–2,046] | 7,015 [6,967–7,251] | 13,653 [13,402–13,706] | 14,371 [14,187–34,093] |
| F | shard64 | on | 16.0 | 5.0 | 1,312 [1,262–1,329] | 12,135 [11,935–12,753] | 20,896 [20,649–21,595] | 22,239 [21,914–23,344] |

### Gap rows

| test | vats | senders | durability | runs | ops/s | log rec/s | p50 µs | p99 µs |
|---|---|---|---|---|---|---|---|---|
| turn_nondurable | 1.0 | 1.0 | off | 5.0 | 34,153 [31,223–36,135] | — | 25.5 [25.1–25.5] | 63.8 [59.3–222.2] |
| turn_durable | 1.0 | 1.0 | on | 5.0 | 800.0 [735.0–821.0] | — | 1,220 [1,189–1,225] | 1,574 [1,530–1,607] |
| vats_x_senders | 1.0 | 1.0 | off | 5.0 | 59,934 [55,142–62,878] | 59,934 [55,142–62,878] | 14.2 [12.2–15.2] | 35.1 [33.7–36.7] |
| vats_x_senders | 1.0 | 4.0 | off | 5.0 | 89,955 [74,642–91,919] | 89,955 [74,642–91,919] | 41.9 [40.8–46.3] | 103.1 [98.6–191.8] |
| vats_x_senders | 1.0 | 16.0 | off | 5.0 | 102,472 [99,449–105,347] | 102,472 [99,449–105,347] | 157.4 [138.0–162.1] | 219.7 [214.1–235.4] |
| vats_x_senders | 2.0 | 1.0 | off | 5.0 | 64,917 [62,903–66,218] | 64,917 [62,903–66,218] | 13.3 [12.2–13.8] | 34.4 [33.1–36.6] |
| vats_x_senders | 2.0 | 4.0 | off | 5.0 | 81,725 [79,755–86,138] | 81,725 [79,755–86,138] | 35.4 [33.2–36.2] | 369.0 [341.0–431.8] |
| vats_x_senders | 2.0 | 16.0 | off | 5.0 | 117,079 [115,999–117,335] | 117,079 [115,999–117,335] | 97.4 [95.3–99.8] | 650.1 [548.5–690.5] |
| vats_x_senders | 4.0 | 1.0 | off | 5.0 | 61,897 [59,384–67,515] | 61,897 [59,384–67,515] | 12.1 [11.5–13.2] | 37.0 [33.2–39.6] |
| vats_x_senders | 4.0 | 4.0 | off | 5.0 | 82,748 [76,938–85,893] | 82,748 [76,938–85,893] | 28.1 [27.4–28.8] | 418.4 [414.2–442.5] |
| vats_x_senders | 4.0 | 16.0 | off | 5.0 | 113,887 [113,238–114,818] | 113,887 [113,238–114,818] | 76.9 [74.6–78.8] | 735.1 [681.2–813.1] |
| vats_x_senders | 8.0 | 1.0 | off | 5.0 | 57,392 [56,242–57,804] | 57,392 [56,242–57,806] | 12.2 [12.0–12.5] | 39.9 [38.0–40.1] |
| vats_x_senders | 8.0 | 4.0 | off | 5.0 | 75,658 [72,611–77,225] | 75,658 [72,611–77,225] | 23.3 [22.8–23.8] | 613.2 [567.8–622.4] |
| vats_x_senders | 8.0 | 16.0 | off | 5.0 | 115,271 [113,040–117,808] | 115,271 [113,040–117,808] | 56.4 [53.9–57.2] | 901.5 [820.5–933.5] |
| vats_x_senders | 1.0 | 16.0 | on | 5.0 | 3,093 [3,063–3,107] | 6,186 [6,126–6,214] | 4,759 [4,705–4,773] | 9,998 [9,736–10,082] |
| vats_x_senders | 8.0 | 16.0 | on | 5.0 | 1,543 [1,509–1,685] | 3,085 [3,018–3,370] | 7,403 [7,303–7,842] | 33,696 [31,079–35,228] |
| wake_empty_direct | — | — |  | 5.0 | — | — | 53.1 [48.2–60.8] | 86.3 [76.0–108.5] |
| wake_empty_first_message | — | — |  | 5.0 | — | — | 52.7 [47.9–59.9] | 84.2 [78.2–100.1] |
| wake_500b_direct | — | — |  | 5.0 | — | — | 51.5 [49.1–55.0] | 85.8 [76.1–89.7] |
| wake_500b_first_message | — | — |  | 5.0 | — | — | 50.3 [48.2–56.7] | 84.3 [75.8–96.8] |

### workerd Durable Object counter (same runner)

| test | mode | runs | ops/s | calls/s | µs/call | p50 µs | p99 µs |
|---|---|---|---|---|---|---|---|
| http_c1 | mem | 5.0 | 2,608 [2,372–2,805] | — | — | 314.8 [264.3–404.3] | 1,015 [943.2–1,625] |
| http_c16 | mem | 5.0 | 7,822 [4,921–8,090] | — | — | 1,484 [1,450–3,212] | 8,042 [7,532–9,472] |
| rpc_loop | mem | 5.0 | — | 23,451,718 [18,108,135–24,215,127] | 0.0 [0.0–0.1] | — | — |
| http_c1 | disk | 5.0 | 1,239 [1,134–1,278] | — | — | 813.3 [756.2–930.8] | 1,256 [1,148–1,353] |
| http_c16 | disk | 5.0 | 2,505 [2,304–2,664] | — | — | 6,066 [5,818–7,048] | 13,362 [12,301–15,468] |
| rpc_loop | disk | 5.0 | — | 2,352,014 [1,752,520–2,436,588] | 0.4 [0.4–0.6] | — | — |

### Before/after on the same CPU model (Xeon 8573C)

| row | `08e0cb4` | now | |
|---|---|---|---|
| non-durable turn, p50 | 230 µs | 25.5 µs | 9× |
| event log, 1 vat x 1 sender (non-durable turns/s) | 3,915 | 59,934 | 15× |
| event log, 8 vats x 16 senders (non-durable) | 8,398 | 115,271 | 14× |
| YCSB A, shard64, durability off | 3,559 ops/s | 47,606 ops/s | 13× |
| YCSB A, shard64, durability on | 616 ops/s | 1,702 ops/s | 2.8× |
| YCSB A, one cell, durability on | 45 ops/s | 60 ops/s | 1.3× |
| durable turn, 1 in flight | 922/s | 800/s | unchanged (fsync-bound; within run-to-run noise) |

### What these rows show

- **Update (delta commits, workflow `delta-ab`, same-runner A/B vs
  3d49057):** YCSB single-cell durable A 78->1,229, B 79->2,253, C
  79->2,260, F 53->1,334 ops/s; shard64 durable A 2,805->4,614; durable kv
  put p50 on a 1 MB cell 7.2 ms->0.39 ms, 10 MB 61.9 ms->0.36 ms; tiny-cell
  durable turn (counter, no delta support) unchanged within noise
  (513 vs 552 µs p50). The paragraph below describes the pre-delta state.
- **Durable cost grows with cell state.** A durable turn on a tiny cell is
  1.2 ms p50; on one KV cell holding all 1,000 YCSB records (~1 MB) it is
  16.5 ms, because every durable turn snapshots the whole cell (chunk dedup
  cuts bytes written, not serialization and hashing). Split hot state across
  cells (shard64: 1,702 ops/s durable) or use `fast` for it.
- **More vats lower durable throughput** (1 vat x 16 senders: 3,093/s;
  8 vats x 16: 1,543/s, p99 34 ms). Group commit batches within a vat; vats
  sharing one host log each fsync it separately. A sharded log with
  cross-vat group commit is built; with it, 8x16 durable went 3,291 ->
  3,929 turns/s on the A/B runner. At 16 senders, 2+ vats are still
  below 1 vat. See round4 known limits for the table.
- **Non-durable throughput tops out near 115k turns/s** on 4 vCPU; past
  2 vats, more vats add tail latency, not throughput.
- **Wake cost does not depend on a 500 B state** (51.5 vs 53.1 µs p50); the
  sprint's 210–305 µs "realistic wake" is not reproduced on current code.
- **workerd**: 2,608 ops/s over HTTP with one client (in-memory storage) vs
  Sieveplate's 3,458 ops/s YCSB A on one cell in-process — different
  operations (HTTP round trip vs in-process turn); orientation only.

## Memory per sleeping cell vs transparent huge pages (100k cells, 5 runs each)

| THP | B/cell, median [min–max] |
|---|---|
| never | 544 [540–560] |
| always | 543 [525–569] |

No measurable effect: unlike Wasm-isolate actors, a sleeping Sieveplate cell
is a small stub, so huge pages have nothing to bloat. (This harness's cells
carry ~0.9 KB of state and no caps or timers, so 544 B/cell is not comparable
to the sprint's 2,253 B/cell, which included 500 B snapshots, 2 caps and
pending timers.)



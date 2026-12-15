# Durability tiers and lease fencing

Status: implemented on branch `validation-objstore-fencing`. Designs borrowed
from WasmKeep (object-store tier), dvse/celld (lease + incarnation fencing
without consensus) and rans (`fence_test.go`-style contract suite, handoff
window crash tests).

**Rule: behavior that cannot be represented safely is refused, not
approximated.** Concretely:

* `S3Bucket::open` probes the endpoint: a second `If-None-Match: *` PUT must
  fail. If the endpoint ignores conditional writes, `open` returns
  `ObjError::Unsupported` — fencing on such a store would be silently unsafe,
  so we do not run on it.
* `https://` endpoints are refused (no TLS client is built in) rather than
  downgraded.
* Keys outside `[A-Za-z0-9._~/-]` or with `..`/empty segments are refused,
  not escaped.
* A checkpoint write with an incarnation below the high-water mark is refused
  with the typed `FenceError::StaleIncarnation`; a fenced delete leaves a
  tombstone so a stale writer cannot resurrect the id.
* A node whose own monotonic lease deadline passed stops serving (redirects)
  even if nobody has taken over yet.

## Components

| Piece | Where |
|---|---|
| Bucket trait + backends (mem CAS, fs, S3/MinIO with SigV4) | `crates/sieveplate-store/src/objstore.rs` |
| Leases, incarnations, checkpoint store (HWM, fence, fenced delete) | `crates/sieveplate-store/src/fencing.rs` |
| Failpoints (`SIEVE_FAILPOINTS=` or `failpoint::arm`) | `crates/sieveplate-store/src/failpoint.rs` |
| Durability tier (off / async / durable), log-segment shipping, restore-from-bucket | `crates/sieveplate-engine/src/objtier.rs` |
| Cluster node: lease-gated routing, adopt, handoff, placement at wake | `crates/sieveplate-engine/src/cluster.rs` |
| Contract suite (every backend) | `crates/sieveplate-store/tests/objstore_contract.rs` |
| Restore / zombie fencing / placement / handoff crash tests | `crates/sieveplate-engine/tests/fencing_cluster.rs` |
| Takeover + tier measurements | `sieveplate-validate takeover`, `tier-bench`; workflow `objstore-fencing.yml` (MinIO in docker) |

## Durability tiers

| Tier | Ack point | Lost on host crash | Errors |
|---|---|---|---|
| `off` | immediately; nothing leaves the host | everything not in the local store | n/a |
| `async` | after enqueue (ack **before** upload) | queued, not-yet-uploaded checkpoints | deferred: `ObjectTier::take_errors` (incl. `StaleIncarnation`) |
| `durable` | after the bucket answered 200 (ack **after** upload) | nothing acknowledged | returned to the caller |

Restore: `restore_host_from_bucket(host, bucket, root)` imports every live
checkpoint into a host started on an empty root; event-log segments
(`segments/<host>/events.jsonl*`) are copied to `<root>/bucket-restore/` for
audit, **not replayed** (the new host's log starts fresh — replaying another
host's hash chain into a live log is not represented safely, so it is not
done).

### Backend durability boundaries

| Backend | A returned `put` is durable when… | Conditional-write scope |
|---|---|---|
| `mem` | never (process memory; tests only) | one process |
| `fs` | file fsync → rename → dir fsync done on the local fs | processes on one machine sharing the dir (`flock`); NOT NFS/multi-machine |
| `s3` | endpoint answered 200 — MinIO single node: its disk; AWS S3: multi-AZ | every client of the bucket (server-side `If-Match`/`If-None-Match`) |

## Leases and incarnations

* Lease object `lease/<vat>/<cell>`: `{holder, incarnation, expires_wall_ms, released}`,
  every transition a conditional write (`IfAbsent` / `IfMatch(etag)`).
* Expiry: others judge by the wall clock in the record; the holder judges
  itself by a monotonic deadline taken *before* its write, minus a safety
  margin — it always gives up first.
* Confirmed-loss hold (default **10 s**): an expired lease is only taken over
  after the claimer saw the *same* lease version stay expired for the hold.
  A voluntarily released lease skips the hold (handoff path).
* Claim-time guard: a new holder raises the checkpoint HWM to its incarnation
  (`CheckpointStore::fence`) before reading state, so a zombie write cannot
  land between the read and the new owner's first checkpoint.

## Handoff (migrate / relocate / takeover)

`export → upload → release → claim → import → destroy`, each with failpoint
`handoff.<step>`. Tested both as an injected error and as a crash of the node
executing the step (`handoff_failure_at_every_step_rolls_back_with_zero_loss`,
`handoff_crash_at_every_step_survivor_recovers_with_zero_loss`): at every
step at most one node serves, and the last acknowledged value survives.

## Placement at wake

`wake_placed(nodes, caller, vat, cell, policy)` with `Home` (default),
`Caller`, `LeastLoaded`. Load = live (active) cells, published by each node
to `load/<node>` in the bucket. Mailbox depth is not included: the vat does
not export it yet (left out rather than estimated). The move uses the
handoff path, so the lease guarantees one owner; the old host answers
`redirect:<new host>`.

## Measured (GitHub runner, `objstore-fencing` workflow)

Run 49613508355 (commit 2166398), ubuntu-latest, MinIO single node in docker
(`pgsty/minio`, the community rebuild — official images were withdrawn), fs
bucket on the runner's ext4 disk. Raw `RESULT` lines are in the workflow
artifact `objstore-fencing`.

### Checkpoint ack latency and throughput per tier

One kv cell with 4 KiB state, 300 iterations of (write a key, checkpoint).
"Ack" = time for `ObjectTier::checkpoint_cell` to return (export + encode +
ack point of the tier). `ack/s` counts the whole loop (write turn + ack);
`durable/s` additionally waits for every upload to finish.

| Backend | Tier | ack p50 | ack p95 | ack/s | durable/s |
|---|---|---|---|---|---|
| fs | off | 0.08 µs | 0.20 µs | 679 | n/a (nothing shipped) |
| fs | async | 300 µs | 724 µs | 603 | 602 |
| fs | durable | 1.44 ms | 1.74 ms | 441 | 441 |
| MinIO | off | 0.06 µs | 0.15 µs | 837 | n/a (nothing shipped) |
| MinIO | async | 401 µs | 883 µs | 573 | 200 |
| MinIO | durable | 4.86 ms | 5.50 ms | 165 | 165 |

Reading: `async` hides bucket latency from the ack (MinIO ack p50 401 µs vs
4.86 ms durable) but the upload thread still caps sustained durable
throughput at ~200/s on MinIO; everything acked above that rate is exposed to
host loss until drained. `durable` on fs is fsync-bound (~1.4 ms).

### Takeover time (holder SIGKILLed → standby serving the cell)

Two processes on localhost, 20 trials per row, kill at a pseudo-random point
in the holder's renew cycle (renew every ttl/4). Stop-watch ends when the
standby has claimed the lease, fenced, imported from the bucket and answered a
read with the acknowledged value (all 100 trials: zero loss).

| Backend | lease TTL | loss hold | p50 | p95 | min | max |
|---|---|---|---|---|---|---|
| fs | 1000 ms | 10000 ms (default) | 10.84 s | 10.98 s | 10.76 s | 10.98 s |
| fs | 1000 ms | 1000 ms | 1.84 s | 1.98 s | 1.76 s | 1.98 s |
| fs | 500 ms | 250 ms | 698 ms | 740 ms | 630 ms | 740 ms |
| fs | 250 ms | 100 ms | 319 ms | 367 ms | 293 ms | 367 ms |
| MinIO | 1000 ms | 1000 ms | 1.84 s | 1.98 s | 1.76 s | 1.98 s |

Takeover ≈ (remaining TTL at kill, 0.75–1.0 × TTL) + loss hold + ~50 ms of
claim/fence/import. The hold dominates at the default; it is the price of not
taking over from a holder that is merely slow. Lowering TTL below a few
hundred ms makes renew traffic and GC/pause sensitivity the risk instead.
With 20 trials, p95 is the 19th sample — treat it as indicative.

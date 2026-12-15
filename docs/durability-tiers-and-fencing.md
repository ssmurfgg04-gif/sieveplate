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

MEASUREMENTS_PLACEHOLDER

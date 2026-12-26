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
* An `https://` endpoint whose certificate is not trusted, valid and its own
  gets no request; there is no falling back to `http://` ([tls.md](tls.md)).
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
| Node sessions: one claim per node, takeover, draining a dead node's saves | `crates/sieveplate-store/src/session.rs` |
| Save log (batches of cells in one or two bucket writes) and the replica's disk journal | `crates/sieveplate-store/src/savelog.rs`, `replica_journal.rs` |
| Group saving and the wire to a second machine | `crates/sieveplate-engine/src/saver.rs`, `replica_net.rs` |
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

## Node sessions and cell leases

A node keeps **one** claim alive, its session `session/<node>/<sid>`. The
lease of every cell it owns (`lease/<vat>/<cell>`) names that session and has
no expiry of its own. Keeping 10 cells or 10,000 costs the same: one
conditional write every third of a TTL.

* **Expiry.** The holder judges itself by a monotonic deadline taken *before*
  its write, minus a safety margin. The record says how long that is (its
  TTL). Another node that has seen the same version of the record for a whole
  TTL, on its own monotonic clock, knows that the holder has given up: it
  first saw the version after the holder started counting. Clocks that differ
  do not matter for this.
* **Confirmed-loss hold** (default **10 s** in the library; `[cluster]` has
  none by default). With a hold, the version has to stay the same for that
  much longer. It adds no safety; it lets a node that was merely slow renew
  and carry on.
* **By the wall clock.** A node that has not watched the record may also go
  by the expiry written in it, but then waits for the hold after it (or a TTL
  if there is no hold), to make up for clocks that differ. This is also how
  records of older builds, which do not state their TTL, are judged.
* **Watching.** Nodes scan the sessions, and read a silent one every sixth of
  a TTL, so that they start counting soon after its last renewal.
* **Ending.** After that one survivor marks the session over with a
  conditional write. The old node's next renewal is made against the previous
  version and fails, so it can never come back to its cells: it starts over
  with a new session. Session ids are never reused.
* **Draining.** If the session still holds saves (next section), they are
  moved to the ordinary checkpoints before any of its cells can be claimed.
  This also raises each cell's high-water mark, which shuts out writes the
  old node may still have under way.
* **Claiming.** The survivors share the cells out by rendezvous hashing: each
  cell has one preferred next owner, the others step in only if that one does
  not. A new owner gets the next incarnation and raises the checkpoint's
  high-water mark to it before it reads the state.
* A node that restarts under its own name ends its earlier session at once.
  Node names must therefore be unique.

Timed leases as 1.0.0 wrote them are still honored, and `LeaseManager` still
makes them (`QuorumLog` uses one).

## Saving: batches in the session record

A durable call is acknowledged once the new state of its cell is saved. Saves
of all cells on a node go out together, one batch at a time; the next batch
collects while one is on its way.

The batch travels **with the renewal of the session**: up to 64 KiB inside
the session record itself (one bucket write), more than that as an immutable
pack that the record then names (two writes). Since it is the same
conditional write that proves the node still owns its cells, a node that has
been taken for dead cannot commit anything.

Record plus packs always hold the newest save of every cell that is not yet
in its ordinary checkpoint. A cell that goes quiet is written to its ordinary
checkpoint in the background and leaves the log; an idle cluster has nothing
in it. `restore_host_from_bucket` reads both.

If the bucket fails, a batch is retried until the session's own deadline. If
its fate is still unknown then, the node gives the whole session up and every
cell starts again from its last acknowledged save. A call that reported an
error is therefore not kept by accident in the node's memory.

## Where a save is acknowledged

| `SIEVE_SAVE_ACK` | Acknowledged when | Survives | What can be lost |
|---|---|---|---|
| `bucket` (default) | the bucket confirmed it | the loss of every node | nothing acknowledged |
| `second-machine` | another node has it on disk (fsync); the bucket gets it within `SIEVE_UPLOAD_EVERY_MS` (200 ms) | the loss of either machine; a power cut of both, if the second one's disk comes back | see below |

In second-machine mode the owner's session record names its **replica**: the
node, and the random id of the journal on that node's disk.

* **Owner dies.** The replica seals its journal, adds what the bucket does not
  have, and only then can the cells be claimed.
* **Replica dies, or answers slower than `SIEVE_REPLICA_TIMEOUT_MS`.** The
  waiting saves go to the bucket together with everything else it does not
  have, in the same write that stops naming the replica. The callers see one
  slower save. The next node in line becomes the replica.
* **Both die before the last upload.** The newest acknowledged saves exist
  only on the replica's disk: normally those of the last 200 ms, and never
  more than one lease TTL's worth (a node that cannot upload for that long
  has stopped serving). The cells are then
  **not served** from the older state in the bucket. They wait until the
  replica is back with its disk. If that disk is gone for good, somebody has
  to decide to go on without it: `SIEVE_REPLICA_LOST_AFTER_MS` lets the
  survivors do so after that long. They then log an error, and **those last
  saves are lost**. Without the setting the cells stay unavailable.
* A replica that comes back with an empty disk is recognized by its journal
  id. It cannot pass "I have nothing" off as "there was nothing".

Use `second-machine` where fast saves matter more than surviving the loss of
two machines at once, and give the nodes disks that survive a restart. The
frames between nodes are encrypted with a key that only readers of the bucket
know, so reach the bucket over `https://` ([tls.md](tls.md)) unless its network
is private.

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

### Takeover under load, three nodes (Dec 17)

Workflow `failover`: three node processes share one bucket, each owns 16
counter cells with a client sending durable increments, and one node is
SIGKILLed (or SIGSTOPped) after 10 s; survivors adopt its cells through the
orphan scan (`cluster.rs`). Five trials per row, all on one runner:

| bucket | lease TTL / hold | takeover p50 | p95 | durable writes/s | acked lost / dup |
|---|---|---|---|---|---|
| MinIO | 5000 / 10000 ms (default) | 14.2 s | 14.4 s | 911 | 0 / 0 |
| MinIO | 1000 / 1000 ms | 2.35 s | 2.49 s | 756 | 0 / 0 |
| MinIO | 500 / 250 ms | 1.15 s | 1.65 s | 765 | 0 / 0 |
| fs | 1000 / 1000 ms | 1.98 s | 2.39 s | 593 | 0 / 0 |
| quorum over 3 MinIO, one-round reads | 1000 / 1000 ms | 4.5 s | 5.5 s | 94 | 0 / 0 |

Under load, takeover adds one orphan scan (in this rig the survivors look
for lapsed leases every min(TTL, hold)/5, at most 500 ms) to the formula
above. Full table, pause rows and the 480-cell row:
`docs/benchmarks-standard-2026-12-15.md`, section "Dec 17".

## Quorum mode (consensus over shared storage)

`QuorumStore` (`crates/sieveplate-store/src/quorum.rs`) is an `ObjectStore`
over N independent buckets (odd N >= 3: fs dirs, MinIO/S3 buckets; even
counts are refused). Every key is a linearizable compare-and-swap register
decided by single-decree Paxos run over storage (Disk Paxos / CASPaxos
style): the acceptors are records on the backends, and each acceptor step is
one conditional write on its backend.

* **Write** = prepare (CAS `promised := b` on each backend, wait for a
  majority, take the highest accepted value as current state) → evaluate
  `IfAbsent` / `IfMatch` → accept (CAS `(promised, accepted, value) := (b, b,
  new)`, wait for a majority). Ack = majority accepted.
* **Read** = prepare round; if the majority already holds one ballot the
  value is decided (1 round), otherwise it is re-accepted on every reachable
  backend first (read repair). Because promises are conditional writes, a
  backend serving stale GETs cannot make a read return an old value.
* ETags are per-write ids (no ABA), stable across re-proposals.
* `ClusterNode`, `LeaseManager`, `CheckpointStore`, `ObjectTier` take any
  `ObjectStore`, so they run unchanged on `QuorumStore`. Bucket spec in
  `sieveplate-validate`: `quorum:<m>,<m>,<m>` with members `fs:<dir>`,
  `s3:<prefix>`, `s3@<host:port>/<prefix>` (S3 members down at open are
  opened lazily).

`QuorumLog` (`crates/sieveplate-store/src/replog.rs`) adds leader election
and a replicated log: ballot = lease incarnation (decided by the quorum, so
unique per leader); entry i is a register written `IfAbsent`, so each index
is decided once, by one leader — no two leaders commit the same index and no
divergent entry exists. A new leader scans to the first absent index
(linearizable reads from a majority) and commits a barrier entry with its
ballot; a leader writes strictly sequentially, so after the barrier any
lower-ballot leader's next append fails (`Deposed`). Ballots along the log
are non-decreasing. A write with unknown outcome poisons the handle until
`reestablish` re-scans.

### Model (precise)

* **Faults: crash-stop / omission, not Byzantine.** Backends may be down,
  slow, partitioned from some clients, drop requests, apply a write and lose
  the reply, or serve stale reads. A backend must not lose an acknowledged
  write or roll back to an old snapshot, and must not lie. A backend restored
  from an old snapshot is NOT tolerated — remove it from the set.
* **Safety under any timing**: no clock, lease or timeout is used for
  safety. A paused leader that still believes its lease is fenced by the
  log (tested with lease checks disabled).
* **Liveness needs a majority** of backends reachable from the client. With a
  majority down every write returns `ObjError::Io` and is never acked (and,
  if prepare never reached a majority, never decided either). Dueling
  proposers back off randomly, over a window measured in rounds (the last
  round's duration, doubling per attempt, at most 1 s), so a slow backend
  (fsync under a lock) does not turn a race into a livelock. Losing a conditional write to another
  proposer on a backend that answers is contention, retried in a new round;
  only a backend that errors, or keeps serving the record that just failed
  (stale reads), counts as failed for that round. No decision within
  `op_timeout` (10 s) = Io, reported as "outcome unknown" if a partial accept
  happened — never as success.
* **Blobs** (write-once checkpoint data) are put to a majority and deleted
  from every reachable backend. A put still finishing on a slow backend when
  the same client deletes the blob deletes it again when it lands, so a
  delete is not undone. Blob listings ask every backend (not the first
  majority to answer), so a stale-read backend's frozen listing plus a put
  still in flight cannot hide a blob a majority holds. (A slow put from another process, e.g. a crashed
  old owner, can still leave one stray blob, as a crash between the meta
  write and the delete always could.)
* Cost: a write is 2 conditional-write rounds to all backends in parallel
  (each backend's own fsync/HTTP latency), a read 1 round.

### Tests

* Contract suite (`objstore_contract.rs`) also runs on QuorumStore(3 fs, one
  down), (3 mem, one stale-read), (5 mem, one down + one stale), and
  (3 MinIO) in the workflow.
* `quorum_faults.rs`: minority down (writes, reads, takeover), majority down
  (clean failure, nothing decided), partitioned old leader cannot commit
  after a new ballot, crash between majority accept and ack, stale backend
  never serves an old value + read repair, backend rotation under
  checkpoints/renewals, and a seeded rehearsal (1,000 seeds in CI: 3 leaders
  with leases ignored, random per-client partitions incl. majority, dropped
  requests and lost replies, 2–5 ms leases): no index acked twice, every ack
  in the final log, ballots non-decreasing, no payload twice. The harness is
  mutation-checked: `QuorumOfOne` and `IgnoreAccepted` are caught on seed 1.
* `quorum_contention.rs`: 8 proposers racing `IfAbsent` on slow backends
  (one down, or one down + one stale, or serialized 15 ms writes) get exactly
  one winner every round, in time;
  a blob delete is not undone by a slow background put, and a re-put after
  a delete stays; a blob held by a majority is listed past a stale backend.
* `quorum_rollback.rs`: characterization (not tolerance) for a backend rolled
  back to an old snapshot — an out-of-contract fault. Rollback alone is masked
  by the intact majority + read repair; rollback plus loss of the other witness
  that held the acked write silently resurrects the pre-write value (no error,
  no fencing). Confirms the contract: remove a restored-from-snapshot backend
  from the set.
* `sieveplate-engine/tests/quorum_cluster.rs`: ClusterNode durable acks and
  takeover with one of 3 fs buckets down; majority down → durable tier
  errors, restore sees only the acked value.

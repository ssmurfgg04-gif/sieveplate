# Multi-node results: 3 to 12 nodes

**What this is:** every node runs in its own Linux network namespace with its
own IP address, joined by a bridge, with `netem` adding delay and loss on
each node's link. Partitions are silent `iptables DROP` rules, so a cut-off
host looks exactly like a pulled cable: no resets, no errors, just silence.

**What this is not:** separate machines. All nodes, and the MinIO buckets in
the failover runs, share one 4 vCPU GitHub runner. Throughput numbers are
what one shared CPU budget gives; they say how the system behaves as nodes
are added, not what N real machines would do. Real multi-machine runs cost
money and were not done.

Workflow: [`.github/workflows/multi-node.yml`](../.github/workflows/multi-node.yml)
(rig: `scripts/netns-cluster.sh`, harness: `sieveplate-validate mesh-scale`
and `failover`, tables: `scripts/multi-node-summary.py`). Run [51101582927](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51101582927), Dec 22 2026.

`liveness` is this change; `legacy` is the same build with link liveness and
redial turned off, i.e. how main behaved.

## Summary

- **Sync is correct at every size tried.** 0 acknowledged asks lost and 0
  duplicated across all mesh and failover runs of the new build, including
  silent partitions, a healed partition, a node restart, a frozen (SIGSTOP)
  node and a node cut off from the bucket only. 0 stale reads served by a
  node that lost its cells.
- **A silent host is noticed in ~3 s and the rest keep working.** With one
  host cut off, the others keep 74-83% of their throughput; links come back
  0.3-0.6 s after the network heals or the host restarts. Before this change
  the silent host was never noticed, the others dropped to 0-6%, and a
  restarted host never reconnected.
- **Throughput per node falls as nodes share one CPU**, as expected: 23.5k
  asks/s per node at 3 nodes, 6.1k at 12 (total 70k-73k). On the WAN
  profile, latency is set by the 10 ms links (p50 ~21 ms per ask round trip).
- **Failover takes over a dead node's cells in 2.4-3.3 s** on a single S3
  bucket (1 s leases + 1 s hold) and **7-13 s** on a 3-bucket quorum (3 s
  leases + 3 s hold) at 3-5 nodes.

## Known limits found

- **8 nodes on the 3-bucket quorum overloads this rig.** 8 nodes x 16 cells
  each renewing leases through Paxos on 3 MinIO processes that share the
  runner's 4 vCPUs: acks take ~0.8 s, takeover 25-60 s, and in some trials
  a few cells were not back inside the 60 s window (still 0 lost, 0 dup,
  0 stale). Main's engine did the same or worse (2.4-10 durable writes/s,
  up to 11 cells not back). The cost is per-cell lease renewal: every cell
  renews its own lease. Batching renewals per node is the next step to scale
  a quorum-backed cluster past ~100 cells per bucket set.
- **A node back from a silent partition needs ~10 s before it can take over
  cells again.** Its pooled bucket connections sit in TCP retransmit
  back-off until the S3 client's 10 s socket timeout (`SIEVE_S3_IO_TIMEOUT_MS`)
  ends them. It serves no stale data meanwhile; it is just slow to rejoin
  the adoption pool.
- **The S3 client speaks plain `http://` only.** Use a private network or a
  local TLS-terminating gateway in front of the bucket.

### mesh: steady state (median of 2 passes)

| net | nodes | links | asks/s total | asks/s per node | p50 µs | p99 µs (max node) | CPU µs/ask | converge ms | lost | dup |
|---|---|---|---|---|---|---|---|---|---|---|
| lan | 3 | liveness | 70,451 | 23,484 | 652 | 1,083 | 37.2 | 68 | 0 | 0 |
| lan | 3 | legacy | 70,932 | 23,644 | 653 | 1,006 | 37.7 | 12 | 0 | 0 |
| lan | 5 | liveness | 55,694 | 11,139 | 1,325 | 3,251 | 64.8 | 122 | 0 | 0 |
| lan | 5 | legacy | 57,333 | 11,467 | 1,286 | 3,104 | 64.2 | 222 | 0 | 0 |
| lan | 8 | liveness | 52,680 | 6,585 | 2,227 | 6,355 | 67.6 | 144 | 0 | 0 |
| lan | 8 | legacy | 55,210 | 6,901 | 2,138 | 5,785 | 66.9 | 252 | 0 | 0 |
| lan | 12 | liveness | 73,275 | 6,106 | 2,426 | 6,802 | 51.2 | 620 | 0 | 0 |
| lan | 12 | legacy | 73,399 | 6,117 | 2,419 | 6,845 | 51.3 | 374 | 0 | 0 |
| wan | 3 | liveness | 2,132 | 711 | 22,066 | 43,842 | 66.1 | 88 | 0 | 0 |
| wan | 3 | legacy | 2,128 | 709 | 22,104 | 46,072 | 71.6 | 75 | 0 | 0 |
| wan | 8 | liveness | 6,053 | 757 | 20,903 | 39,036 | 78.3 | 100 | 0 | 0 |
| wan | 8 | legacy | 6,040 | 755 | 20,894 | 39,062 | 75.5 | 214 | 0 | 0 |

### mesh: one host cut off (silent), healed, then restarted

| net | nodes | links | dead link detected | survivors' asks/s during / before | back after heal | back after restart | lost | dup |
|---|---|---|---|---|---|---|---|---|
| lan | 3 | liveness | 3,006 ms | 78% | 276 ms | 351 ms | 0 | 0 |
| lan | 3 | legacy | never | 0% | 0 ms | never | 0 | 0 |
| lan | 5 | liveness | 3,012 ms | 83% | 361 ms | 378 ms | 0 | 0 |
| lan | 5 | legacy | never | 0% | 1 ms | never | 0 | 0 |
| lan | 8 | liveness | 3,022 ms | 82% | 381 ms | 377 ms | 0 | 0 |
| lan | 8 | legacy | never | 1% | 1 ms | never | 0 | 0 |
| lan | 12 | liveness | 3,063 ms | 76% | 548 ms | 428 ms | 0 | 0 |
| lan | 12 | legacy | never | 1% | 1 ms | never | 0 | 0 |
| wan | 3 | liveness | 3,007 ms | 74% | 326 ms | 301 ms | 0 | 0 |
| wan | 3 | legacy | never | 1% | 0 ms | never | 0 | 0 |
| wan | 8 | liveness | 3,006 ms | 78% | 428 ms | 477 ms | 0 | 0 |
| wan | 8 | legacy | never | 6% | 1 ms | never | 0 | 0 |

### failover (3 trials each)

| nodes | backend | build | mode | ttl/hold | durable writes/s | takeover p50 | p95 | idle bucket ops/s per node | bucket ops per write | stale serves | rejoined node adopted (min) | acked | lost | dup |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 3 | quorum-fast-reads | new | bucket-partition | 3000/3000 | 165 | 6,948 ms | 7,777 ms | 22 | 2.4 | 0 | 0 | 22246 | 0 | 0 |
| 3 | quorum-fast-reads | base | kill | 3000/3000 | 178 | 7,570 ms | 9,164 ms | 30 | 2.5 | 0 | never | 10089 | 0 | 0 |
| 3 | quorum-fast-reads | new | kill | 3000/3000 | 172 | 8,129 ms | 9,013 ms | 25 | 2.4 | 0 | never | 10018 | 0 | 0 |
| 3 | quorum-fast-reads | new | kill | 5000/10000 | 167 | 16,017 ms | 17,310 ms | 18 | 2.3 | 0 | never | 13020 | 0 | 0 |
| 3 | quorum-fast-reads | new | partition | 3000/3000 | 175 | 7,245 ms | 7,572 ms | 24 | 2.4 | 0 | 0 | 14389 | 0 | 0 |
| 3 | s3 | new | bucket-partition | 1000/1000 | 701 | 3,265 ms | 3,346 ms | 61 | 2.4 | 0 | 0 | 79082 | 0 | 0 |
| 3 | s3 | base | kill | 1000/1000 | 876 | 2,412 ms | 2,583 ms | 87 | 2.4 | 0 | never | 38569 | 0 | 0 |
| 3 | s3 | new | kill | 1000/1000 | 863 | 2,519 ms | 2,645 ms | 60 | 2.3 | 0 | never | 38511 | 0 | 0 |
| 3 | s3 | new | partition | 1000/1000 | 689 | 2,869 ms | 3,034 ms | 57 | 2.4 | 0 | 0 | 41439 | 0 | 0 |
| 5 | quorum-fast-reads | new | bucket-partition | 3000/3000 | 69 | 10,997 ms | 13,027 ms | 26 | 6.3 | 0 | 0 | 12983 | 0 | 0 |
| 5 | quorum-fast-reads | base | kill | 3000/3000 | 91 | 13,414 ms | 24,516 ms | 40 | 6.0 | 0 | never | 7043 | 0 | 0 |
| 5 | quorum-fast-reads | new | kill | 3000/3000 | 80 | 10,317 ms | 11,466 ms | 28 | 5.1 | 0 | never | 5547 | 0 | 0 |
| 5 | quorum-fast-reads | new | kill | 5000/10000 | 80 | 18,330 ms | 22,495 ms | 24 | 4.4 | 0 | never | 6358 | 0 | 0 |
| 5 | quorum-fast-reads | new | partition | 3000/3000 | 59 | 13,035 ms | 16,655 ms | 28 | 8.3 | 0 | 1 | 9447 | 0 | 0 |
| 5 | s3 | new | bucket-partition | 1000/1000 | 534 | 2,444 ms | 3,523 ms | 66 | 2.5 | 0 | 0 | 60551 | 0 | 0 |
| 5 | s3 | base | kill | 1000/1000 | 606 | 2,749 ms | 3,057 ms | 117 | 3.0 | 0 | never | 26368 | 0 | 0 |
| 5 | s3 | new | kill | 1000/1000 | 639 | 2,607 ms | 3,035 ms | 67 | 2.5 | 0 | never | 27672 | 0 | 0 |
| 5 | s3 | new | partition | 1000/1000 | 537 | 2,897 ms | 3,075 ms | 67 | 2.5 | 0 | 0 | 33307 | 0 | 0 |

How to read the failover table: `build=base` is main's engine with the same
harness; `kill` is SIGKILL of one node; `partition` cuts one node off from
everything, `bucket-partition` only from the bucket (clients still reach it,
so it is probed for stale reads). "Rejoined node adopted" is how many of the
next dead node's 16 cells the healed node took over: each cell goes to
whichever survivor claims it first, so a single 0 is normal; CI fails if a
healed node adopts nothing in any trial.

Idle bucket traffic, main vs this change: 87 -> 60 and 117 -> 67 ops/s per
node on S3 at 3 and 5 nodes, 30 -> 25 and 40 -> 28 on the quorum (table
above); locally at 3/6/9 nodes 171/281/397 -> 105/132/146. Takeover times
are unchanged.

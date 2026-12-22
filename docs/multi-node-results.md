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
and `failover`, tables: `scripts/multi-node-summary.py`). Run [51111356839](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51111356839), Dec 22 2026.

`liveness` is this change; `legacy` is the same build with link liveness and
redial turned off, i.e. how main behaved.

## Summary

- **Sync is correct at every size tried.** 0 acknowledged asks lost and 0
  duplicated in every mesh and failover run of the new build (3, 5, 8 and
  12 nodes), through silent partitions, healed partitions, restarts, frozen
  (SIGSTOP) nodes and nodes cut off from the bucket only. 0 stale reads
  served by a node that had lost its cells.
- **A silent host is noticed in ~3 s and the rest keep working.** With one
  host cut off, the others keep 74-88% of their throughput; links come back
  0.25-0.6 s after the network heals and 0.3-1.0 s after the host restarts.
  Before this change (`legacy`) the silent host was never noticed, the
  others fell to 0-6%, and a restarted host never reconnected.
- **Steady-state throughput is shared-CPU throughput.** 72k asks/s at 3
  nodes, 88k at 5, 55k at 8, 48k at 12, all on the same 4 vCPUs, so per node
  it falls from 24k to 4k. On the WAN profile (10 ms links) a round trip is
  ~21-22 ms at p50 and throughput is latency-bound.
- **Failover on one S3 bucket** (1 s leases + 1 s hold): a dead node's cells
  are back in 2.3-4.0 s at 3, 5 and 8 nodes. Idle bucket traffic per node is
  30-60% lower than main (61 vs 87, 68 vs 119, 66 vs 176 ops/s at 3/5/8
  nodes); at 8 nodes takeover is also faster than main (2.7 s vs 4.8 s).
- **Failover on a 3-bucket quorum** (3 s leases + 3 s hold): 7-8 s at 3
  nodes, 13-27 s at 5.

The rig is noisy: three MinIO processes share the runner with the nodes, and
the same 5-node quorum case gave 69-91 durable writes/s in one run and
10-18 in the next. Compare rows within one run, not across runs.

## Known limits and open items

- **8 nodes on the 3-bucket quorum overload this rig.** 128 cells each
  renewing their own lease through Paxos on 3 MinIO processes: 1-4 durable
  writes/s, takeover 26-41 s at p50, and in some trials 4-8 cells were not
  back inside the 60 s window (still 0 lost, 0 duplicated, 0 stale). Main's
  engine was the same or worse (14 cells not back). The cost is per-cell
  lease renewal; renewing per node instead of per cell is the next step for
  quorum-backed clusters past ~100 cells.
- **A node cut off from the bucket only often does not take part in the
  next adoption after it heals** (single S3 bucket: 0 of 16 cells in every
  trial at 3, 5 and 8 nodes; after a full network partition it does, e.g.
  16/0/16). Its peers take the cells over in the usual 2-4 s, so nothing is
  lost or slowed for clients; it is reported in CI as a warning and is not
  yet explained.
- **A request caught by a silent partition can stay stuck for up to the S3
  client's socket timeout** (10 s, `SIEVE_S3_IO_TIMEOUT_MS`) after the
  network heals; the rejoin check waits that long before testing.
- **The S3 client speaks plain `http://` only.** Use a private network or a
  local TLS-terminating gateway in front of the bucket.

### mesh: steady state (median of 2 passes)

| net | nodes | links | asks/s total | asks/s per node | p50 µs | p99 µs (max node) | CPU µs/ask | converge ms | lost | dup |
|---|---|---|---|---|---|---|---|---|---|---|
| lan | 3 | liveness | 72,041 | 24,014 | 642 | 1,013 | 35.7 | 12 | 0 | 0 |
| lan | 3 | legacy | 72,498 | 24,166 | 640 | 960 | 36.3 | 210 | 0 | 0 |
| lan | 5 | liveness | 88,214 | 17,643 | 851 | 1,740 | 39.2 | 114 | 0 | 0 |
| lan | 5 | legacy | 91,076 | 18,215 | 829 | 1,625 | 39.1 | 217 | 0 | 0 |
| lan | 8 | liveness | 55,214 | 6,902 | 2,135 | 5,823 | 67.0 | 237 | 0 | 0 |
| lan | 8 | legacy | 55,882 | 6,985 | 2,097 | 5,807 | 66.7 | 252 | 0 | 0 |
| lan | 12 | liveness | 47,977 | 3,998 | 3,674 | 11,265 | 76.8 | 325 | 0 | 0 |
| lan | 12 | legacy | 50,830 | 4,236 | 3,546 | 10,126 | 72.6 | 497 | 0 | 0 |
| wan | 3 | liveness | 2,118 | 706 | 22,090 | 46,076 | 108.9 | 89 | 0 | 0 |
| wan | 3 | legacy | 2,115 | 705 | 22,151 | 46,755 | 110.0 | 78 | 0 | 0 |
| wan | 8 | liveness | 6,033 | 754 | 20,891 | 40,477 | 96.1 | 320 | 0 | 0 |
| wan | 8 | legacy | 6,043 | 755 | 20,920 | 39,710 | 95.6 | 144 | 0 | 0 |

### mesh: one host cut off (silent), healed, then restarted

| net | nodes | links | dead link detected | survivors' asks/s during / before | back after heal | back after restart | lost | dup |
|---|---|---|---|---|---|---|---|---|
| lan | 3 | liveness | 3,005 ms | 77% | 251 ms | 301 ms | 0 | 0 |
| lan | 3 | legacy | never | 0% | 0 ms | never | 0 | 0 |
| lan | 5 | liveness | 3,016 ms | 80% | 354 ms | 429 ms | 0 | 0 |
| lan | 5 | legacy | never | 0% | 0 ms | never | 0 | 0 |
| lan | 8 | liveness | 3,023 ms | 82% | 427 ms | 377 ms | 0 | 0 |
| lan | 8 | legacy | never | 1% | 1 ms | never | 0 | 0 |
| lan | 12 | liveness | 3,068 ms | 88% | 610 ms | 429 ms | 0 | 0 |
| lan | 12 | legacy | never | 2% | 1 ms | never | 0 | 0 |
| wan | 3 | liveness | 3,008 ms | 74% | 301 ms | 1,030 ms | 0 | 0 |
| wan | 3 | legacy | never | 1% | 0 ms | never | 0 | 0 |
| wan | 8 | liveness | 3,107 ms | 78% | 377 ms | 555 ms | 0 | 0 |
| wan | 8 | legacy | never | 6% | 1 ms | never | 0 | 0 |

### failover (3 trials each, medians across trials)

| nodes | backend | build | mode | ttl/hold ms | durable writes/s | takeover p50 | takeover p95 | idle bucket ops/s per node | bucket ops per write | cells not back in 60 s | stale serves | healed node adopted (per trial) | acked | lost | dup |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 3 | quorum-fast-reads | new | bucket-partition | 3000/3000 | 119 | 7,865 ms | 8,371 ms | 22 | 2.5 | 0 | 0 | 0/0/7 | 19976 | 0 | 0 |
| 3 | quorum-fast-reads | base | kill | 3000/3000 | 128 | 8,655 ms | 9,081 ms | 27 | 2.6 | 0 | 0 | - | 7354 | 0 | 0 |
| 3 | quorum-fast-reads | new | kill | 3000/3000 | 127 | 7,155 ms | 7,457 ms | 22 | 2.5 | 0 | 0 | - | 7124 | 0 | 0 |
| 3 | quorum-fast-reads | new | kill | 5000/10000 | 124 | 17,255 ms | 17,587 ms | 15 | 2.4 | 0 | 0 | - | 9581 | 0 | 0 |
| 3 | quorum-fast-reads | new | partition | 3000/3000 | 128 | 7,789 ms | 8,184 ms | 25 | 2.5 | 0 | 0 | 16/13/10 | 14180 | 0 | 0 |
| 3 | s3 | new | bucket-partition | 1000/1000 | 585 | 2,250 ms | 2,345 ms | 51 | 2.4 | 0 | 0 | 0/0/0 | 78969 | 0 | 0 |
| 3 | s3 | base | kill | 1000/1000 | 698 | 2,035 ms | 2,120 ms | 87 | 2.5 | 0 | 0 | - | 28837 | 0 | 0 |
| 3 | s3 | new | kill | 1000/1000 | 688 | 2,333 ms | 2,471 ms | 61 | 2.4 | 0 | 0 | - | 29298 | 0 | 0 |
| 3 | s3 | new | partition | 1000/1000 | 576 | 2,982 ms | 3,065 ms | 54 | 2.4 | 0 | 0 | 16/0/16 | 50157 | 0 | 0 |
| 5 | quorum-fast-reads | new | bucket-partition | 3000/3000 | 12 | 15,053 ms | 20,062 ms | 25 | 31.0 | 0 | 0 | 0/7/4 | 4962 | 0 | 0 |
| 5 | quorum-fast-reads | base | kill | 3000/3000 | 16 | 25,308 ms | 51,598 ms | 36 | 24.5 | 0 | 0 | - | 4118 | 0 | 0 |
| 5 | quorum-fast-reads | new | kill | 3000/3000 | 18 | 16,181 ms | 31,377 ms | 26 | 21.4 | 0 | 0 | - | 3264 | 0 | 0 |
| 5 | quorum-fast-reads | new | kill | 5000/10000 | 10 | 27,526 ms | 44,478 ms | 21 | 32.6 | 0 | 0 | - | 2246 | 0 | 0 |
| 5 | quorum-fast-reads | new | partition | 3000/3000 | 11 | 13,277 ms | 27,368 ms | 25 | 34.2 | 0 | 0 | 0/0/1 | 5199 | 0 | 0 |
| 5 | s3 | new | bucket-partition | 1000/1000 | 378 | 3,711 ms | 3,883 ms | 68 | 2.7 | 0 | 0 | 0/0/0 | 53152 | 0 | 0 |
| 5 | s3 | base | kill | 1000/1000 | 366 | 3,701 ms | 3,947 ms | 119 | 3.3 | 0 | 0 | - | 18009 | 0 | 0 |
| 5 | s3 | new | kill | 1000/1000 | 385 | 3,254 ms | 3,354 ms | 68 | 2.7 | 0 | 0 | - | 17988 | 0 | 0 |
| 5 | s3 | new | partition | 1000/1000 | 388 | 4,044 ms | 4,243 ms | 69 | 2.7 | 0 | 0 | 7/0/0 | 35798 | 0 | 0 |
| 8 | quorum-fast-reads | new | bucket-partition | 3000/3000 | 4 | 26,146 ms | 55,801 ms | 33 | 159.7 | 0 | 0 | 6/0/1 | 3670 | 0 | 0 |
| 8 | quorum-fast-reads | base | kill | 3000/3000 | 3 | 64,986 ms | 64,986 ms | 33 | 147.3 | 14 | 0 | - | 193 | 0 | 0 |
| 8 | quorum-fast-reads | new | kill | 3000/3000 | 2 | 40,922 ms | 67,087 ms | 30 | 428.2 | 6 | 0 | - | 184 | 0 | 0 |
| 8 | quorum-fast-reads | new | kill | 5000/10000 | 1 | 33,880 ms | 75,252 ms | 30 | 698.2 | 4 | 0 | - | 254 | 0 | 0 |
| 8 | quorum-fast-reads | new | partition | 3000/3000 | 2 | 38,559 ms | 74,594 ms | 32 | 231.1 | 8 | 0 | 1 | 676 | 0 | 0 |
| 8 | s3 | new | bucket-partition | 1000/1000 | 296 | 3,146 ms | 3,477 ms | 62 | 4.9 | 0 | 0 | 0/0/0 | 48211 | 0 | 0 |
| 8 | s3 | base | kill | 1000/1000 | 185 | 4,799 ms | 5,995 ms | 176 | 9.4 | 0 | 0 | - | 11462 | 0 | 0 |
| 8 | s3 | new | kill | 1000/1000 | 207 | 2,650 ms | 2,952 ms | 66 | 7.4 | 0 | 0 | - | 11225 | 0 | 0 |
| 8 | s3 | new | partition | 1000/1000 | 368 | 3,368 ms | 4,501 ms | 70 | 4.2 | 0 | 0 | 0/0/0 | 28321 | 0 | 0 |

How to read the failover table: `build=base` is main's engine with the same
harness; `kill` is SIGKILL of one node; `partition` cuts one node off from
everything, `bucket-partition` only from the bucket (clients still reach it,
so it is probed for stale reads). "Healed node adopted" is how many of the
next dead node's 16 cells the healed node took over in each trial: each cell
goes to whichever survivor claims it first, so a single 0 is normal.

Bugs found and fixed while building this: a transit host could settle its
own pending call with a reply it was only forwarding (message ids restarted
at 1 in every process); the mesh kept routes through a vanished host; links
to a silent host stayed "up" forever; replies from Wasm cells (addressed to
no host) were dropped once replies were checked against their destination.

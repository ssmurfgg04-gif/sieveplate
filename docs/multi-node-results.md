# Multi-node results: 3 to 12 nodes

Measurements on the same kind of rig:

* [Dec 25: a machine joins](#dec-25-a-machine-joins), and
  [language kits in a cluster](#language-kits-in-a-cluster).
* [Dec 24: one claim per node, batched saves](#dec-24-one-claim-per-node-batched-saves)
  (failover and durable writes, against 1.0.0). This is how cluster mode
  behaves now.
* [Dec 22: links and failover](#dec-22-links-and-failover) (mesh throughput,
  silent hosts, and failover as it was up to 1.0.0).

**The rig:** every node runs in its own Linux network namespace with its
own IP address, joined by a bridge, with `netem` adding delay and loss on
each node's link. Partitions are silent `iptables DROP` rules, so a cut-off
host looks exactly like a pulled cable: no resets, no errors, just silence.

**What this is not:** separate machines. All nodes, the clients and the MinIO
buckets share one 4 vCPU GitHub runner. Throughput numbers are what one
shared CPU budget gives; they say how the system behaves as nodes are added,
not what N real machines would do. Real multi-machine runs cost money and
were not done.

## Dec 25: a machine joins

Workflow: [`.github/workflows/cluster-join.yml`](../.github/workflows/cluster-join.yml)
(`scripts/cluster-scale.sh ... join`, table and gate:
`scripts/cluster-join-check.py`). Run
[51754114632](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51754114632)
at commit 41f0780, medians of 3 trials, each on an empty bucket. A cluster with
one node less than the number given is under full write load (16 clients per
node) when another node starts. "Even" is when every node has its share, give
or take one cell.

What it says:

- **Nothing lost, nothing applied twice, no cell served by two nodes.** 144
  trials, 19.6 million acknowledged writes; in half of the trials a machine
  was killed (SIGKILL) while cells were moving.
- **A new machine is at work at once.** On one bucket it serves its first cell
  after 0.5 to 0.6 s and has its share after 0.6 to 2.5 s (at worst 3.4 s), up
  to 518 cells and 8 nodes. On three buckets, which are slower to answer, it
  takes 1.4 to 3.3 s and 2.2 to 11.7 s (at worst 16 s).
- **A cell that moves pauses for 0.1 to 0.5 s** on one bucket and 0.2 to 1.4 s
  (at worst 2.6 s) on three. That is its longest pause from the start of the
  new node until the end of the trial. With 4 and 8 nodes on one bucket, cells
  that stay paused as long. A second run of those (below) shows that this comes
  with a full runner: there cells that stay paused for 9 to 176 ms, and all
  cells had paused for 15 to 413 ms before the new node even started.
- **Writes go on meanwhile**, on one bucket with 70 to 101% of the rate before,
  on three with 50 to 114%.
- **If a machine dies in the middle of it**, all cells are back after 2.4 to
  3.0 s on one bucket (2 s of that is waiting out its claim) and 7.6 to 12.0 s
  on three (6 s).
- **Not shown:** more speed. A node more is one process more on the same four
  processors. Only "second machine" gets faster from 1 to 2 nodes, because
  that is when there is a second one.

The second run,
[51759998115](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51759998115)
(4 and 8 nodes on one bucket, 48 trials, 8.5 million writes, 0 lost, 0 applied
twice): first cell after 0.5 to 0.8 s, even after 0.9 to 3.6 s (at worst 5.2 s),
moved cells paused for 53 to 308 ms, all cells back after a kill in 2.4 to 3.2 s.

On December 26, with the speedups of #102 and #106 in, the same cases again
([51913915141](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51913915141)):
144 trials, 19.0 million writes, 0 lost, 0 applied twice, no cell served by two
nodes. Those runners were slow (a first cell took 1 to 2 s), so the times were
compared on four others, each running both builds
([51966008303](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51966008303),
5 nodes, one bucket, 64 cells a node, 48 trials): first cell after 0.6 to 0.7 s
as before, even after 1.5 to 3.0 s (before 1.8 to 2.9 s), moved cells paused for
183 to 337 ms (before 172 to 373 ms).

| nodes | store | saves confirmed by | cells | first cell s | even s (median / worst) | cells moved | longest pause of a cell that moved, p50 / p99 ms | of one that stayed | writes/s before / during / after |
|---|---|---|---|---|---|---|---|---|---|
| 2 | 1 bucket | bucket | 32 | 0.6 | 0.6 / 0.6 | 16 | 186 / 190 | 43 / 44 | 4,351 / 3,317 / 4,267 |
| 2 | 1 bucket | second machine | 32 | 0.6 | 0.6 / 0.6 | 16 | 180 / 189 | 37 / 38 | 4,447 / 3,661 / 12,343 |
| 2 | 1 bucket | bucket | 128 | 0.6 | 1.2 / 1.3 | 64 | 222 / 350 | 161 / 214 | 4,031 / 2,843 / 4,197 |
| 2 | 1 bucket | second machine | 128 | 0.6 | 1.2 / 1.2 | 64 | 187 / 237 | 137 / 178 | 3,998 / 3,513 / 13,122 |
| 4 | 1 bucket | bucket | 66 | 0.5 | 0.9 / 1.1 | 17 | 442 / 452 | 441 / 449 | 7,012 / 6,994 / 6,415 |
| 4 | 1 bucket | second machine | 66 | 0.5 | 1.3 / 1.3 | 17 | 384 / 387 | 384 / 388 | 22,889 / 21,896 / 22,684 |
| 4 | 1 bucket | bucket | 258 | 0.6 | 1.9 / 2.4 | 66 | 448 / 469 | 447 / 470 | 7,237 / 6,747 / 7,242 |
| 4 | 1 bucket | second machine | 258 | 0.6 | 1.6 / 1.6 | 70 | 407 / 411 | 407 / 410 | 26,873 / 21,528 / 24,312 |
| 8 | 1 bucket | bucket | 133 | 0.5 | 1.3 / 1.5 | 18 | 393 / 409 | 391 / 415 | 9,726 / 7,920 / 7,919 |
| 8 | 1 bucket | second machine | 133 | 0.5 | 1.4 / 1.6 | 17 | 341 / 343 | 342 / 348 | 42,138 / 42,564 / 44,623 |
| 8 | 1 bucket | bucket | 518 | 0.6 | 2.5 / 3.4 | 68 | 427 / 450 | 423 / 463 | 11,581 / 8,978 / 11,151 |
| 8 | 1 bucket | second machine | 518 | 0.5 | 2.1 / 2.2 | 66 | 96 / 144 | 31 / 108 | 46,502 / 39,775 / 44,880 |
| 2 | 3 buckets | bucket | 32 | 2.9 | 3.0 / 3.9 | 16 | 585 / 610 | 196 / 215 | 1,929 / 1,460 / 1,477 |
| 2 | 3 buckets | second machine | 32 | 2.1 | 2.2 / 2.2 | 16 | 608 / 615 | 209 / 210 | 1,910 / 1,464 / 12,260 |
| 2 | 3 buckets | bucket | 128 | 1.8 | 3.8 / 3.8 | 64 | 831 / 1,244 | 547 / 848 | 1,793 / 896 / 1,594 |
| 2 | 3 buckets | second machine | 128 | 1.8 | 3.6 / 4.1 | 64 | 578 / 861 | 420 / 576 | 1,818 / 2,009 / 12,360 |
| 4 | 3 buckets | bucket | 66 | 2.2 | 3.2 / 16.1 | 19 | 392 / 416 | 262 / 290 | 2,131 / 1,972 / 2,000 |
| 4 | 3 buckets | second machine | 66 | 1.4 | 2.8 / 2.9 | 18 | 155 / 225 | 68 / 75 | 18,101 / 19,087 / 20,330 |
| 4 | 3 buckets | bucket | 258 | 3.1 | 6.9 / 11.0 | 70 | 840 / 1,580 | 423 / 1,040 | 2,188 / 1,582 / 2,196 |
| 4 | 3 buckets | second machine | 258 | 1.8 | 4.2 / 4.5 | 68 | 516 / 960 | 241 / 584 | 20,934 / 15,040 / 22,357 |
| 8 | 3 buckets | bucket | 133 | 2.9 | 6.2 / 8.2 | 21 | 413 / 741 | 390 / 434 | 1,329 / 1,429 / 1,559 |
| 8 | 3 buckets | second machine | 133 | 1.7 | 4.0 / 5.1 | 21 | 320 / 626 | 151 / 160 | 15,885 / 10,827 / 21,436 |
| 8 | 3 buckets | bucket | 518 | 3.3 | 11.7 / 13.4 | 73 | 1,420 / 2,634 | 1,004 / 1,391 | 1,235 / 1,280 / 998 |
| 8 | 3 buckets | second machine | 518 | 1.7 | 5.3 / 6.5 | 68 | 425 / 600 | 196 / 498 | 13,758 / 15,348 / 17,325 |

A machine is killed in the middle of it (the one that gives cells away, or the
one that has just joined):

| nodes | store | saves confirmed by | cells | killed | all cells back s |
|---|---|---|---|---|---|
| 2 | 1 bucket | bucket | 128 | giver | 2.8 |
| 2 | 1 bucket | bucket | 128 | joiner | 2.4 |
| 2 | 1 bucket | second machine | 128 | giver | 3.0 |
| 2 | 1 bucket | second machine | 128 | joiner | 2.5 |
| 4 | 1 bucket | bucket | 258 | giver | 2.8 |
| 4 | 1 bucket | bucket | 258 | joiner | 2.6 |
| 4 | 1 bucket | second machine | 258 | giver | 2.7 |
| 4 | 1 bucket | second machine | 258 | joiner | 2.4 |
| 8 | 1 bucket | bucket | 518 | giver | 3.0 |
| 8 | 1 bucket | bucket | 518 | joiner | 2.6 |
| 8 | 1 bucket | second machine | 518 | giver | 2.8 |
| 8 | 1 bucket | second machine | 518 | joiner | 2.6 |
| 2 | 3 buckets | bucket | 128 | giver | 10.5 |
| 2 | 3 buckets | bucket | 128 | joiner | 7.6 |
| 2 | 3 buckets | second machine | 128 | giver | 10.7 |
| 2 | 3 buckets | second machine | 128 | joiner | 7.6 |
| 4 | 3 buckets | bucket | 258 | giver | 11.1 |
| 4 | 3 buckets | bucket | 258 | joiner | 9.9 |
| 4 | 3 buckets | second machine | 258 | giver | 10.2 |
| 4 | 3 buckets | second machine | 258 | joiner | 7.7 |
| 8 | 3 buckets | bucket | 518 | giver | 11.9 |
| 8 | 3 buckets | bucket | 518 | joiner | 12.0 |
| 8 | 3 buckets | second machine | 518 | giver | 10.9 |
| 8 | 3 buckets | second machine | 518 | joiner | 8.4 |

### Language kits in a cluster

Workflow: [`.github/workflows/kit-cluster.yml`](../.github/workflows/kit-cluster.yml),
run [51758954798](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51758954798).
`sieve kit run` with a Python app and one MinIO bucket, everything on one 4 vCPU
runner, so more machines cannot be faster here
(`scripts/kit-cluster-bench.py`).

| host | one client, answer after p50 / p99 ms | 48 clients, messages/s | one cell to one other, messages/s |
|---|---|---|---|
| on its own | 0.8 / 1.7 | 2,864 | 704 |
| cluster of 1 | 2.5 / 3.0 | 1,884 | 192 |
| cluster of 2 | 2.9 / 3.6 | 1,812 | 200 |
| cluster of 4 | 3.1 / 3.8 | 1,640 | 195 |

The same run killed one of three machines after another under load, 11 times
over with another seed each time (`kits/python/tests/test_cluster.py`): every
message arrived once and in order.

## Dec 24: one claim per node, batched saves

Workflow: [`.github/workflows/cluster-scale.yml`](../.github/workflows/cluster-scale.yml)
(`scripts/cluster-scale.sh`, table and gate: `scripts/cluster-scale-check.py`).
Run [51603723238](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51603723238)
at commit c19f818. Runners differ from run to run, so compare within a row,
not between rows; two more complete runs of nearly the same code:
[51597620538](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51597620538),
[51570103809](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51570103809).

Three builds in the same job on the same runner, one after the other, each on
an empty bucket:

* **1.0.0**: every cell renews its own lease, every durable write is its own
  checkpoint in the bucket. Built from the release commit with its own
  harness.
* **One claim, batches**: this version as it comes. A write is confirmed once
  it is in the bucket.
* **Second machine**: this version with `SIEVE_SAVE_ACK=second-machine`. A
  write is confirmed once it is on a second node's disk, and is in the bucket
  0.2 s later. This promises less than the other two when both machines are
  lost: [what exactly](durability-tiers-and-fencing.md#where-a-save-is-acknowledged).

"1 bucket" is one MinIO with 1 s claims and 1 s hold, so 2 s is the least a
takeover can take. "3 buckets" is a quorum over three MinIO processes with
3 s + 3 s, so at least 6 s. The numbers are medians of 3 trials, each of which
kills another node (SIGKILL) under full write load.

### 16 cells per node

Columns with slashes: 1.0.0 / one claim, batches / second machine.

| nodes | store | saves/s: 1.0.0 | one claim, batches | second machine | save p50 ms | all cells back s | idle store ops/s per node |
|---|---|---|---|---|---|---|---|
| 3 | 1 bucket | 519 | 6,110 | 17,605 | 90.4 / 7.6 / 2.6 | 2.7 / 2.5 / 2.2 | 63.0 / 15.0 / 15.0 |
| 5 | 1 bucket | 229 | 4,078 | 11,917 | 226.4 / 10.7 / 2.9 | 4.5 / 3.0 / 2.6 | 62.4 / 23.8 / 24.0 |
| 8 | 1 bucket | 549 | 9,802 | 36,383 | 219.0 / 11.7 / 3.1 | 3.9 / 3.0 / 2.2 | 90.8 / 36.1 / 36.6 |
| 3 | 3 buckets | 193 | 2,782 | 26,835 | 235.9 / 16.7 / 1.7 | 8.7 / 7.3 / 6.8 | 26.2 / 12.2 / 12.2 |
| 5 | 3 buckets | 78 | 1,858 | 27,998 | 728.9 / 38.8 / 2.4 | 12.9 / 9.6 / 6.8 | 30.8 / 21.0 / 21.0 |
| 8 | 3 buckets | 0 | 1,347 | 18,320 | 945.2 / 84.8 / 5.4 | 59.3 (11 never) / 10.3 / 7.7 | 32.3 / 34.2 / 34.2 |

### 64 cells per node

| nodes | store | saves/s: 1.0.0 | one claim, batches | second machine | save p50 ms | all cells back s | idle store ops/s per node |
|---|---|---|---|---|---|---|---|
| 3 | 1 bucket | 399 | 6,233 | 17,921 | 105.4 / 7.5 / 2.6 | 3.7 / 2.8 / 2.5 | 175.0 / 34.2 / 34.8 |
| 5 | 1 bucket | 145 | 7,023 | 19,050 | 290.5 / 8.7 / 3.0 | 13.2 / 2.9 / 2.7 | 176.0 / 62.0 / 61.7 |
| 8 | 1 bucket | 368 | 9,149 | 32,322 | 202.1 / 10.7 / 3.7 | 7.7 / 3.3 / 2.7 | 242.2 / 103.0 / 103.2 |
| 3 | 3 buckets | 133 | 2,106 | 24,000 | 302.5 / 21.9 / 1.9 | 17.0 / 8.6 / 8.1 | 76.2 / 31.4 / 31.4 |
| 5 | 3 buckets | 26 | 1,225 | 25,229 | 800.9 / 45.5 / 2.8 | 63.3 (9 never) / 12.0 / 8.7 | 72.8 / 59.4 / 59.4 |
| 8 | 3 buckets | no result | 63 | 10,563 | no result / 722.5 / 6.9 | no result / 10.8 / 11.3 | no result / 98.2 / 97.7 |

### What it says

- **Nothing lost, nothing applied twice.** 204 trials of the new build,
  65 million acknowledged writes, through kills, freezes, partitions, bucket
  loss and both machines of a pair dying at once: 0 lost, 0 duplicated,
  0 stale answers, and every cell back every time. The two other runs above
  add 408 trials and 145 million writes with the same result.
- **Saves.** 12 to 18 times 1.0.0's rate on one bucket at 16 cells per node,
  and still growing at 8 nodes, where 1.0.0 stood still. On three buckets
  1.0.0 broke down with more nodes (0 writes/s at 8 nodes in this run, 25 in
  the two others); batches keep 1,200 to 2,800, but for the slow row
  below. Second machine first adds another factor of 3 to 21, most on the
  slow store, because a write no longer waits for it.
- **The slow row.** At 8 nodes with 64 cells on three buckets
  the median is 63 writes/s: only the first trial of a case waits 5 s before
  it writes (1,681/s), the other two write into the start of 512 cells, which
  swamps this one runner (63 and 13 a second; 1,711 to 1,805 once that is
  over). 1.0.0 gave no result there at all.
- **Takeover.** On one bucket 2.5 to 3.3 s at every size, close to the 2 s
  that claim and hold add up to; 1.0.0 took 2.7 to 13.2 s. On three buckets
  every cell comes back, in 7 to 12 s; 1.0.0 left cells unowned past the 60 s
  limit in two of the setups.
- **Upgrading.** With every second node still on 1.0.0, a dead node's cells
  come back as fast as without: 2.1 to 2.6 s on one bucket, 6 to 8 s on three.
- **Not better:** at 3 nodes with 16 cells takeover gains little (2.7 s to
  2.5 s, 8.7 s to 7.3 s; no difference in an earlier run), because waiting out
  the claim and the hold is nearly all of it. At 8 nodes with 64 cells on
  three buckets the idle traffic is 98 store operations a second per node,
  more than the 23 of 1.0.0 in an earlier run: 1.0.0 was too overloaded to
  renew its leases there, and these five seconds include the first read of
  every lease, which happens once.
- **A lone writer gains little.** The rates come from many writers sharing
  one bucket write (16 clients per node here). One client writing alone still
  waits for one bucket round trip per write.

### Limits

- Mixed 1.0.0 and new nodes are safe but slow (the 1.0.0 nodes set the pace),
  and a 1.0.0 node never takes over a new node's cells. Finish an upgrade.
- When a node and its second machine are both gone, their cells wait for the
  second machine's disk (`SIEVE_REPLICA_LOST_AFTER_MS` gives up on it, and on
  the writes only it had).
- A request caught by a silent partition can stay stuck for up to the S3
  client's socket timeout (10 s, `SIEVE_S3_IO_TIMEOUT_MS`).
- Measured over plain `http://`. The S3 client also speaks `https://`:
  [tls.md](tls.md) has what that costs.

### Every case

`kill`: SIGKILL. `pause`: SIGSTOP past the takeover, then SIGCONT, so the node
wakes up believing it still owns its cells. `partition`: cut off from
everything. `bucket-partition`: cut off from the bucket only; clients still
reach it and it is probed for answers it may no longer give. `kill-pair`: a
node and its second machine are killed together, and the second machine comes
back with its disk after 5 s (the time to get the cells back includes those
5 s). `upgrading`: every second node still runs 1.0.0. "Healed node adopted":
how many of the next dead node's cells the healed node took, per trial.

| nodes | store | build | cells/node | mode | saves/s | save p50 ms | save p99 ms | all cells back ms | takeover p50 ms | idle store ops/s per node | store ops per save | cells not back in 60 s | healed node adopted | acked | lost | dup | stale |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 3 | 1 bucket | 1.0.0 | 16 | kill | 519 | 90.4 | 175.4 | 2,708 | 2,606 | 63.0 | 2.44 | 0 | - | 22,011 | 0 | 0 | 0 |
| 3 | 1 bucket | bucket ack | 16 | kill | 6,110 | 7.6 | 12.5 | 2,481 | 2,306 | 15.0 | 0.13 | 0 | - | 254,657 | 0 | 0 | 0 |
| 3 | 1 bucket | second machine | 16 | kill | 17,605 | 2.6 | 5.1 | 2,212 | 2,149 | 15.0 | 0.00 | 0 | - | 663,203 | 0 | 0 | 0 |
| 3 | 1 bucket | 1.0.0 | 64 | kill | 399 | 105.4 | 232.8 | 3,722 | 3,167 | 175.0 | 3.40 | 0 | - | 18,525 | 0 | 0 | 0 |
| 3 | 1 bucket | bucket ack | 64 | kill | 6,233 | 7.5 | 21.2 | 2,804 | 2,729 | 34.2 | 0.11 | 0 | - | 264,756 | 0 | 0 | 0 |
| 3 | 1 bucket | second machine | 64 | kill | 17,921 | 2.6 | 5.0 | 2,500 | 2,455 | 34.8 | 0.00 | 0 | - | 685,427 | 0 | 0 | 0 |
| 3 | 1 bucket | bucket ack | 16 | pause | 5,926 | 7.8 | 13.1 | 3,246 | 3,235 | 15.3 | 0.13 | 0 | - | 319,975 | 0 | 0 | 0 |
| 3 | 1 bucket | second machine | 16 | pause | 17,182 | 2.7 | 5.3 | 3,238 | 2,182 | 15.0 | 0.00 | 0 | - | 835,136 | 0 | 0 | 0 |
| 3 | 1 bucket | bucket ack | 16 | partition | 5,777 | 7.9 | 16.2 | 2,836 | 2,825 | 15.0 | 0.13 | 0 | 6/9/8 | 512,764 | 0 | 0 | 0 |
| 3 | 1 bucket | second machine | 16 | partition | 17,029 | 2.7 | 5.2 | 2,242 | 2,229 | 15.1 | 0.00 | 0 | 8/6/8 | 1,291,423 | 0 | 0 | 0 |
| 3 | 1 bucket | bucket ack | 16 | bucket-partition | 5,864 | 7.9 | 12.9 | 3,253 | 3,244 | 15.1 | 0.13 | 0 | 9/8/14 | 846,559 | 0 | 0 | 0 |
| 3 | 1 bucket | second machine | 16 | bucket-partition | 17,030 | 2.7 | 5.2 | 2,959 | 2,952 | 15.0 | 0.00 | 0 | 10/8/9 | 2,196,253 | 0 | 0 | 0 |
| 3 | 1 bucket | second machine | 16 | kill-pair | 17,029 | 2.7 | 5.3 | 5,577 | 5,548 | 15.0 | 0.00 | 0 | - | 630,529 | 0 | 0 | 0 |
| 3 | 1 bucket | upgrading | 16 | kill | 1,490 | 31.1 | 67.3 | 2,424 | 2,377 | 87.5 | 0.89 | 0 | - | 79,978 | 0 | 0 | 0 |
| 5 | 1 bucket | 1.0.0 | 16 | kill | 229 | 226.4 | 891.9 | 4,502 | 3,914 | 62.4 | 4.70 | 0 | - | 10,107 | 0 | 0 | 0 |
| 5 | 1 bucket | bucket ack | 16 | kill | 4,078 | 10.7 | 177.6 | 3,011 | 2,965 | 23.8 | 0.13 | 0 | - | 167,000 | 0 | 0 | 0 |
| 5 | 1 bucket | second machine | 16 | kill | 11,917 | 2.9 | 85.9 | 2,575 | 2,393 | 24.0 | 0.01 | 0 | - | 496,833 | 0 | 0 | 0 |
| 5 | 1 bucket | 1.0.0 | 64 | kill | 145 | 290.5 | 778.9 | 13,192 | 3,831 | 176.0 | 12.62 | 0 | - | 11,709 | 0 | 0 | 0 |
| 5 | 1 bucket | bucket ack | 64 | kill | 7,023 | 8.7 | 65.7 | 2,867 | 2,739 | 62.0 | 0.11 | 0 | - | 281,546 | 0 | 0 | 0 |
| 5 | 1 bucket | second machine | 64 | kill | 19,050 | 3.0 | 23.2 | 2,720 | 2,592 | 61.7 | 0.01 | 0 | - | 775,109 | 0 | 0 | 0 |
| 5 | 1 bucket | bucket ack | 16 | pause | 4,975 | 10.0 | 105.6 | 3,409 | 3,408 | 23.7 | 0.13 | 0 | - | 265,427 | 0 | 0 | 0 |
| 5 | 1 bucket | second machine | 16 | pause | 17,156 | 2.8 | 66.0 | 3,378 | 2,325 | 23.8 | 0.01 | 0 | - | 832,745 | 0 | 0 | 0 |
| 5 | 1 bucket | bucket ack | 16 | partition | 5,835 | 9.9 | 111.2 | 3,340 | 2,445 | 23.4 | 0.13 | 0 | 2/4/2 | 452,103 | 0 | 0 | 0 |
| 5 | 1 bucket | second machine | 16 | partition | 11,958 | 2.8 | 104.0 | 3,037 | 2,540 | 23.1 | 0.01 | 0 | 5/1/6 | 1,167,164 | 0 | 0 | 0 |
| 5 | 1 bucket | bucket ack | 16 | bucket-partition | 3,574 | 10.0 | 203.1 | 3,478 | 3,376 | 23.4 | 0.13 | 0 | 4/4/16 | 677,690 | 0 | 0 | 0 |
| 5 | 1 bucket | second machine | 16 | bucket-partition | 12,417 | 2.9 | 77.5 | 3,106 | 3,101 | 23.5 | 0.01 | 0 | 5/2/7 | 1,744,108 | 0 | 0 | 0 |
| 5 | 1 bucket | second machine | 16 | kill-pair | 13,072 | 2.8 | 97.7 | 5,586 | 5,514 | 23.6 | 0.01 | 0 | - | 641,513 | 0 | 0 | 0 |
| 8 | 1 bucket | 1.0.0 | 16 | kill | 549 | 219.0 | 501.2 | 3,924 | 3,843 | 90.8 | 2.96 | 0 | - | 26,676 | 0 | 0 | 0 |
| 8 | 1 bucket | bucket ack | 16 | kill | 9,802 | 11.7 | 52.4 | 2,975 | 2,801 | 36.1 | 0.13 | 0 | - | 446,356 | 0 | 0 | 0 |
| 8 | 1 bucket | second machine | 16 | kill | 36,383 | 3.1 | 14.5 | 2,208 | 2,123 | 36.6 | 0.01 | 0 | - | 1,445,496 | 0 | 0 | 0 |
| 8 | 1 bucket | 1.0.0 | 64 | kill | 368 | 202.1 | 481.0 | 7,693 | 4,025 | 242.2 | 6.31 | 0 | - | 19,028 | 0 | 0 | 0 |
| 8 | 1 bucket | bucket ack | 64 | kill | 9,149 | 10.7 | 63.3 | 3,338 | 3,052 | 103.0 | 0.11 | 0 | - | 387,476 | 0 | 0 | 0 |
| 8 | 1 bucket | second machine | 64 | kill | 32,322 | 3.7 | 10.5 | 2,680 | 2,626 | 103.2 | 0.01 | 0 | - | 1,234,503 | 0 | 0 | 0 |
| 8 | 1 bucket | bucket ack | 16 | pause | 9,522 | 12.5 | 37.3 | 3,627 | 2,539 | 36.2 | 0.13 | 0 | - | 528,114 | 0 | 0 | 0 |
| 8 | 1 bucket | second machine | 16 | pause | 34,525 | 3.4 | 8.1 | 2,354 | 2,316 | 36.6 | 0.01 | 0 | - | 1,754,713 | 0 | 0 | 0 |
| 8 | 1 bucket | bucket ack | 16 | partition | 9,778 | 12.1 | 51.3 | 3,322 | 2,674 | 36.0 | 0.13 | 0 | 3/1/3 | 889,542 | 0 | 0 | 0 |
| 8 | 1 bucket | second machine | 16 | partition | 35,857 | 3.3 | 9.4 | 2,571 | 2,561 | 36.5 | 0.01 | 0 | 3/2/1 | 3,027,275 | 0 | 0 | 0 |
| 8 | 1 bucket | bucket ack | 16 | bucket-partition | 9,538 | 12.0 | 54.7 | 3,618 | 3,576 | 36.6 | 0.13 | 0 | 2/2/2 | 1,412,272 | 0 | 0 | 0 |
| 8 | 1 bucket | second machine | 16 | bucket-partition | 35,789 | 3.1 | 13.5 | 3,201 | 3,188 | 36.4 | 0.01 | 0 | 2/1/2 | 4,883,850 | 0 | 0 | 0 |
| 8 | 1 bucket | second machine | 16 | kill-pair | 38,759 | 3.1 | 6.8 | 5,635 | 5,424 | 36.3 | 0.01 | 0 | - | 1,813,948 | 0 | 0 | 0 |
| 3 | 3 buckets | 1.0.0 | 16 | kill | 193 | 235.9 | 462.9 | 8,699 | 8,000 | 26.2 | 2.38 | 0 | - | 11,215 | 0 | 0 | 0 |
| 3 | 3 buckets | bucket ack | 16 | kill | 2,782 | 16.7 | 42.1 | 7,323 | 7,309 | 12.2 | 0.13 | 0 | - | 155,858 | 0 | 0 | 0 |
| 3 | 3 buckets | second machine | 16 | kill | 26,835 | 1.7 | 3.2 | 6,755 | 6,726 | 12.2 | 0.00 | 0 | - | 1,185,360 | 0 | 0 | 0 |
| 3 | 3 buckets | 1.0.0 | 64 | kill | 133 | 302.5 | 662.1 | 16,993 | 9,186 | 76.2 | 4.13 | 0 | - | 11,624 | 0 | 0 | 0 |
| 3 | 3 buckets | bucket ack | 64 | kill | 2,106 | 21.9 | 62.1 | 8,576 | 8,328 | 31.4 | 0.12 | 0 | - | 131,533 | 0 | 0 | 0 |
| 3 | 3 buckets | second machine | 64 | kill | 24,000 | 1.9 | 4.3 | 8,095 | 7,845 | 31.4 | 0.00 | 0 | - | 945,138 | 0 | 0 | 0 |
| 3 | 3 buckets | bucket ack | 16 | pause | 1,919 | 24.1 | 56.3 | 9,798 | 9,746 | 12.2 | 0.14 | 0 | - | 155,232 | 0 | 0 | 0 |
| 3 | 3 buckets | second machine | 16 | pause | 26,246 | 1.8 | 3.7 | 7,598 | 7,543 | 12.2 | 0.00 | 0 | - | 1,387,837 | 0 | 0 | 0 |
| 3 | 3 buckets | bucket ack | 16 | partition | 2,310 | 20.1 | 48.4 | 7,415 | 7,380 | 12.2 | 0.13 | 0 | 7/7/9 | 306,491 | 0 | 0 | 0 |
| 3 | 3 buckets | second machine | 16 | partition | 26,623 | 1.7 | 3.2 | 7,397 | 7,363 | 12.2 | 0.00 | 0 | 3/3/7 | 2,256,422 | 0 | 0 | 0 |
| 3 | 3 buckets | bucket ack | 16 | bucket-partition | 2,025 | 23.1 | 49.6 | 8,605 | 8,588 | 12.2 | 0.13 | 0 | 8/10/5 | 407,946 | 0 | 0 | 0 |
| 3 | 3 buckets | second machine | 16 | bucket-partition | 23,934 | 1.9 | 3.7 | 6,962 | 6,948 | 12.2 | 0.00 | 0 | 9/10/9 | 3,497,148 | 0 | 0 | 0 |
| 3 | 3 buckets | second machine | 16 | kill-pair | 26,611 | 1.7 | 3.3 | 7,626 | 7,609 | 12.2 | 0.00 | 0 | - | 944,945 | 0 | 0 | 0 |
| 3 | 3 buckets | upgrading | 16 | kill | 429 | 108.7 | 203.3 | 7,416 | 7,340 | 33.7 | 1.16 | 0 | - | 37,817 | 0 | 0 | 0 |
| 5 | 3 buckets | 1.0.0 | 16 | kill | 78 | 728.9 | 994.9 | 12,861 | 11,045 | 30.8 | 5.48 | 0 | - | 5,821 | 0 | 0 | 0 |
| 5 | 3 buckets | bucket ack | 16 | kill | 1,858 | 38.8 | 133.8 | 9,607 | 8,840 | 21.0 | 0.15 | 0 | - | 110,995 | 0 | 0 | 0 |
| 5 | 3 buckets | second machine | 16 | kill | 27,998 | 2.4 | 9.0 | 6,797 | 6,417 | 21.0 | 0.00 | 0 | - | 1,255,183 | 0 | 0 | 0 |
| 5 | 3 buckets | 1.0.0 | 64 | kill | 26 | 800.9 | 998.5 | 63,261 | 26,536 | 72.8 | 22.23 | 9 | - | 2,528 | 0 | 0 | 0 |
| 5 | 3 buckets | bucket ack | 64 | kill | 1,225 | 45.5 | 368.1 | 12,049 | 10,628 | 59.4 | 0.32 | 0 | - | 116,915 | 0 | 0 | 0 |
| 5 | 3 buckets | second machine | 64 | kill | 25,229 | 2.8 | 9.5 | 8,654 | 8,486 | 59.4 | 0.00 | 0 | - | 940,182 | 0 | 0 | 0 |
| 5 | 3 buckets | bucket ack | 16 | pause | 1,639 | 45.1 | 148.9 | 9,104 | 9,089 | 21.0 | 0.17 | 0 | - | 131,665 | 0 | 0 | 0 |
| 5 | 3 buckets | second machine | 16 | pause | 24,128 | 2.7 | 10.2 | 7,818 | 7,803 | 21.0 | 0.01 | 0 | - | 1,377,276 | 0 | 0 | 0 |
| 5 | 3 buckets | bucket ack | 16 | partition | 1,623 | 46.4 | 166.2 | 11,182 | 9,291 | 21.0 | 0.17 | 0 | 0/3/7 | 247,310 | 0 | 0 | 0 |
| 5 | 3 buckets | second machine | 16 | partition | 24,178 | 2.7 | 10.8 | 7,375 | 7,256 | 21.0 | 0.00 | 0 | 5/7/5 | 2,281,124 | 0 | 0 | 0 |
| 5 | 3 buckets | bucket ack | 16 | bucket-partition | 1,646 | 45.5 | 183.1 | 12,544 | 10,246 | 21.0 | 0.19 | 0 | 5/3/5 | 364,245 | 0 | 0 | 0 |
| 5 | 3 buckets | second machine | 16 | bucket-partition | 24,663 | 2.7 | 10.4 | 7,240 | 7,216 | 21.0 | 0.00 | 0 | 2/4/2 | 3,892,011 | 0 | 0 | 0 |
| 5 | 3 buckets | second machine | 16 | kill-pair | 24,616 | 2.7 | 9.8 | 7,273 | 7,234 | 21.0 | 0.00 | 0 | - | 1,032,545 | 0 | 0 | 0 |
| 8 | 3 buckets | 1.0.0 | 16 | kill | 0 | 945.2 | 988.5 | 59,315 | 42,912 | 32.3 | 992.25 | 11 | - | 193 | 0 | 0 | 0 |
| 8 | 3 buckets | bucket ack | 16 | kill | 1,347 | 84.8 | 417.8 | 10,284 | 8,830 | 34.2 | 0.26 | 0 | - | 81,364 | 0 | 0 | 0 |
| 8 | 3 buckets | second machine | 16 | kill | 18,320 | 5.4 | 25.7 | 7,673 | 7,451 | 34.2 | 0.01 | 0 | - | 822,936 | 0 | 0 | 0 |
| 8 | 3 buckets | bucket ack | 64 | kill | 63 | 722.5 | 938.3 | 10,820 | 10,056 | 98.2 | 9.89 | 0 | - | 59,795 | 0 | 0 | 0 |
| 8 | 3 buckets | second machine | 64 | kill | 10,563 | 6.9 | 57.3 | 11,263 | 10,443 | 97.7 | 0.05 | 0 | - | 569,070 | 0 | 0 | 0 |
| 8 | 3 buckets | bucket ack | 16 | pause | 1,161 | 88.4 | 520.0 | 10,025 | 8,755 | 34.2 | 0.31 | 0 | - | 100,816 | 0 | 0 | 0 |
| 8 | 3 buckets | second machine | 16 | pause | 15,892 | 6.2 | 29.2 | 7,488 | 7,355 | 34.2 | 0.02 | 0 | - | 982,888 | 0 | 0 | 0 |
| 8 | 3 buckets | bucket ack | 16 | partition | 1,160 | 92.9 | 461.9 | 10,866 | 9,574 | 34.2 | 0.31 | 0 | 2/3/4 | 171,752 | 0 | 0 | 0 |
| 8 | 3 buckets | second machine | 16 | partition | 15,900 | 6.2 | 31.7 | 7,674 | 7,586 | 34.2 | 0.02 | 0 | 2/2/0 | 1,645,465 | 0 | 0 | 0 |
| 8 | 3 buckets | bucket ack | 16 | bucket-partition | 1,132 | 89.6 | 588.2 | 10,100 | 9,818 | 34.2 | 0.31 | 0 | 6/2/1 | 255,142 | 0 | 0 | 0 |
| 8 | 3 buckets | second machine | 16 | bucket-partition | 16,510 | 6.1 | 26.9 | 7,874 | 7,811 | 34.2 | 0.01 | 0 | 1/1/1 | 2,685,381 | 0 | 0 | 0 |
| 8 | 3 buckets | second machine | 16 | kill-pair | 15,802 | 5.9 | 30.9 | 10,334 | 10,231 | 34.2 | 0.02 | 0 | - | 687,872 | 0 | 0 | 0 |

## Dec 22: links and failover

Workflow: [`.github/workflows/multi-node.yml`](../.github/workflows/multi-node.yml)
(rig: `scripts/netns-cluster.sh`, harness: `sieveplate-validate mesh-scale`
and `failover`, tables: `scripts/multi-node-summary.py`). Run [51111356839](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51111356839), Dec 22 2026.

`liveness` is this change; `legacy` is the same build with link liveness and
redial turned off, i.e. how main behaved.

### Summary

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

### Known limits and open items (Dec 22)

- **8 nodes on the 3-bucket quorum overload this rig.** 128 cells each
  renewing their own lease through Paxos on 3 MinIO processes: 1-4 durable
  writes/s, takeover 26-41 s at p50, and in some trials 4-8 cells were not
  back inside the 60 s window (still 0 lost, 0 duplicated, 0 stale). Main's
  engine was the same or worse (14 cells not back). The cost was per-cell
  lease renewal. Resolved on Dec 24: a node renews one claim.
- **A node cut off from the bucket only often does not take part in the
  next adoption after it heals** (single S3 bucket: 0 of 16 cells in every
  trial at 3, 5 and 8 nodes; after a full network partition it does, e.g.
  16/0/16). Its peers take the cells over in the usual 2-4 s, so nothing is
  lost or slowed for clients. Resolved on Dec 24: with cells shared out by
  preference instead of by race, a healed node takes its share.
- **A request caught by a silent partition can stay stuck for up to the S3
  client's socket timeout** (10 s, `SIEVE_S3_IO_TIMEOUT_MS`) after the
  network heals; the rejoin check waits that long before testing.
- **The S3 client spoke plain `http://` only.** Resolved on Dec 25:
  [tls.md](tls.md).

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

# Multi-node results: 3 to 12 nodes

Two sets of measurements on the same kind of rig:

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

## Dec 24: one claim per node, batched saves

Workflow: [`.github/workflows/cluster-scale.yml`](../.github/workflows/cluster-scale.yml)
(`scripts/cluster-scale.sh`, table and gate: `scripts/cluster-scale-check.py`).
Run [51570103809](https://github.com/ssmurfgg04-gif/sieveplate/actions/runs/51570103809)
at commit dccf3f9. Two small changes came after it: writers of the same key in
one process take turns on a quorum, and renewals are spaced from start to
start, so a slow bucket does not delay them.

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
| 3 | 1 bucket | 468 | 4,854 | 17,957 | 96.5 / 8.5 / 2.6 | 2.5 / 2.5 / 2.3 | 59.9 / 15.0 / 15.0 |
| 5 | 1 bucket | 476 | 7,464 | 23,809 | 168.1 / 10.4 / 3.2 | 3.0 / 2.6 / 2.3 | 73.8 / 23.4 / 23.5 |
| 8 | 1 bucket | 527 | 10,241 | 37,990 | 225.7 / 11.4 / 3.2 | 3.5 / 2.6 / 2.2 | 89.2 / 36.2 / 36.1 |
| 3 | 3 buckets | 88 | 1,679 | 16,650 | 520.4 / 27.9 / 2.6 | 8.3 / 8.3 / 6.7 | 25.9 / 12.2 / 12.2 |
| 5 | 3 buckets | 159 | 2,739 | 37,110 | 486.1 / 28.7 / 1.9 | 9.3 / 8.5 / 6.9 | 33.9 / 21.0 / 21.0 |
| 8 | 3 buckets | 25 | 2,055 | 26,120 | 838.8 / 55.7 / 3.8 | 51.6 / 9.9 / 7.2 | 36.6 / 34.2 / 34.2 |

### 64 cells per node

| nodes | store | saves/s: 1.0.0 | one claim, batches | second machine | save p50 ms | all cells back s | idle store ops/s per node |
|---|---|---|---|---|---|---|---|
| 3 | 1 bucket | 380 | 5,676 | 18,198 | 105.4 / 8.5 / 2.5 | 3.4 / 2.8 / 2.5 | 168.7 / 34.8 / 34.2 |
| 5 | 1 bucket | 316 | 8,253 | 23,120 | 164.6 / 9.2 / 3.3 | 8.3 / 2.9 / 2.6 | 192.8 / 61.7 / 62.4 |
| 8 | 1 bucket | 337 | 10,713 | 34,066 | 197.4 / 11.1 / 3.5 | 13.1 / 3.0 / 2.6 | 240.3 / 103.2 / 104.3 |
| 3 | 3 buckets | 37 | 1,588 | 14,931 | 691.6 / 27.0 / 3.0 | 61.7 (2 never) / 10.0 / 9.6 | 58.8 / 31.4 / 31.4 |
| 5 | 3 buckets | 96 | 2,154 | 33,671 | 507.3 / 31.8 / 2.2 | 46.2 (4 never) / 10.2 / 8.3 | 81.9 / 59.3 / 59.2 |
| 8 | 3 buckets | 9 | 1,059 | 23,064 | 755.6 / 64.2 / 3.9 | 68.1 (13 never) / 11.5 / 9.0 | 23.4 / 99.9 / 99.5 |

### What it says

- **Nothing lost, nothing applied twice.** 204 trials of the new build,
  74 million acknowledged writes, through kills, freezes, partitions, bucket
  loss and both machines of a pair dying at once: 0 lost, 0 duplicated,
  0 stale answers, and every cell back every time.
- **Saves.** 10 to 19 times 1.0.0's rate on one bucket at 16 cells per node,
  and still growing at 8 nodes, where 1.0.0 stood still. On three buckets
  1.0.0 broke down with more nodes (25 writes/s at 8 nodes, 9 with 64 cells
  each); batches keep 1,000 to 2,700. Second machine first adds another
  factor of 3 to 22, most on the slow store, because a write no longer waits
  for it.
- **Takeover.** On one bucket close to the 2 s that claim and hold add up to,
  at every size; 1.0.0 was as fast at 3 nodes and fell behind with more cells
  (13.1 s at 8 nodes with 64 cells each). On three buckets every cell comes
  back, in 8 to 12 s; 1.0.0 left cells unowned past the 60 s limit at 64 cells
  per node.
- **Not better:** at 3 nodes with 16 cells takeover is no faster than 1.0.0
  (2.5 s against 2.5 s, 8.3 s against 8.3 s), because waiting out the claim
  and the hold is nearly all of it. At 8 nodes with 64 cells on three buckets
  the idle traffic is higher than 1.0.0's (100 against 23 store operations a
  second per node): 1.0.0 was too overloaded to renew its leases there, and
  these five seconds include the first read of every lease, which happens
  once.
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
- The S3 client speaks plain `http://` only: use a private network.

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
| 3 | 1 bucket | 1.0.0 | 16 | kill | 468 | 96.5 | 205.7 | 2,530 | 2,322 | 59.9 | 2.45 | 0 | - | 19,658 | 0 | 0 | 0 |
| 3 | 1 bucket | bucket ack | 16 | kill | 4,854 | 8.5 | 31.8 | 2,490 | 2,440 | 15.0 | 0.13 | 0 | - | 204,462 | 0 | 0 | 0 |
| 3 | 1 bucket | second machine | 16 | kill | 17,957 | 2.6 | 3.8 | 2,342 | 2,268 | 15.0 | 0.00 | 0 | - | 663,234 | 0 | 0 | 0 |
| 3 | 1 bucket | 1.0.0 | 64 | kill | 380 | 105.4 | 258.9 | 3,411 | 2,932 | 168.7 | 3.69 | 0 | - | 17,170 | 0 | 0 | 0 |
| 3 | 1 bucket | bucket ack | 64 | kill | 5,676 | 8.5 | 16.1 | 2,767 | 2,702 | 34.8 | 0.11 | 0 | - | 229,270 | 0 | 0 | 0 |
| 3 | 1 bucket | second machine | 64 | kill | 18,198 | 2.5 | 3.9 | 2,541 | 2,510 | 34.2 | 0.00 | 0 | - | 686,602 | 0 | 0 | 0 |
| 3 | 1 bucket | bucket ack | 16 | pause | 5,071 | 8.6 | 15.6 | 3,241 | 3,233 | 14.9 | 0.13 | 0 | - | 271,602 | 0 | 0 | 0 |
| 3 | 1 bucket | second machine | 16 | pause | 16,910 | 2.7 | 5.3 | 3,240 | 3,232 | 15.0 | 0.00 | 0 | - | 787,534 | 0 | 0 | 0 |
| 3 | 1 bucket | bucket ack | 16 | partition | 5,231 | 8.6 | 16.1 | 2,275 | 2,243 | 14.8 | 0.13 | 0 | 8/6/8 | 458,108 | 0 | 0 | 0 |
| 3 | 1 bucket | second machine | 16 | partition | 17,217 | 2.7 | 5.2 | 2,285 | 2,236 | 14.8 | 0.00 | 0 | 8/10/8 | 1,260,984 | 0 | 0 | 0 |
| 3 | 1 bucket | bucket ack | 16 | bucket-partition | 5,357 | 8.5 | 15.8 | 3,255 | 3,245 | 14.8 | 0.13 | 0 | 8/8/8 | 748,167 | 0 | 0 | 0 |
| 3 | 1 bucket | second machine | 16 | bucket-partition | 16,992 | 2.7 | 5.1 | 2,955 | 2,952 | 14.8 | 0.00 | 0 | 11/11/6 | 2,083,235 | 0 | 0 | 0 |
| 3 | 1 bucket | second machine | 16 | kill-pair | 17,463 | 2.6 | 5.0 | 5,538 | 5,506 | 15.6 | 0.00 | 0 | - | 633,354 | 0 | 0 | 0 |
| 3 | 1 bucket | upgrading | 16 | kill | 1,350 | 34.1 | 77.8 | 2,716 | 2,689 | 77.8 | 0.89 | 0 | - | 144,526 | 0 | 0 | 0 |
| 5 | 1 bucket | 1.0.0 | 16 | kill | 476 | 168.1 | 276.8 | 3,031 | 2,900 | 73.8 | 2.64 | 0 | - | 21,647 | 0 | 0 | 0 |
| 5 | 1 bucket | bucket ack | 16 | kill | 7,464 | 10.4 | 17.2 | 2,604 | 2,540 | 23.4 | 0.13 | 0 | - | 319,684 | 0 | 0 | 0 |
| 5 | 1 bucket | second machine | 16 | kill | 23,809 | 3.2 | 5.8 | 2,279 | 2,249 | 23.5 | 0.00 | 0 | - | 942,807 | 0 | 0 | 0 |
| 5 | 1 bucket | 1.0.0 | 64 | kill | 316 | 164.6 | 367.8 | 8,296 | 4,208 | 192.8 | 4.69 | 0 | - | 18,858 | 0 | 0 | 0 |
| 5 | 1 bucket | bucket ack | 64 | kill | 8,253 | 9.2 | 25.0 | 2,877 | 2,763 | 61.7 | 0.11 | 0 | - | 334,052 | 0 | 0 | 0 |
| 5 | 1 bucket | second machine | 64 | kill | 23,120 | 3.3 | 6.3 | 2,648 | 2,576 | 62.4 | 0.00 | 0 | - | 905,216 | 0 | 0 | 0 |
| 5 | 1 bucket | bucket ack | 16 | pause | 7,149 | 10.8 | 19.1 | 3,421 | 3,409 | 23.4 | 0.13 | 0 | - | 402,383 | 0 | 0 | 0 |
| 5 | 1 bucket | second machine | 16 | pause | 22,283 | 3.4 | 7.1 | 2,223 | 2,218 | 23.6 | 0.00 | 0 | - | 1,092,574 | 0 | 0 | 0 |
| 5 | 1 bucket | bucket ack | 16 | partition | 7,145 | 10.9 | 18.5 | 3,042 | 2,406 | 23.4 | 0.13 | 0 | 3/4/2 | 654,497 | 0 | 0 | 0 |
| 5 | 1 bucket | second machine | 16 | partition | 22,970 | 3.4 | 6.3 | 2,384 | 2,372 | 23.5 | 0.00 | 0 | 2/0/7 | 1,861,123 | 0 | 0 | 0 |
| 5 | 1 bucket | bucket ack | 16 | bucket-partition | 7,192 | 10.8 | 18.5 | 3,458 | 3,403 | 23.5 | 0.13 | 0 | 6/3/4 | 1,057,616 | 0 | 0 | 0 |
| 5 | 1 bucket | second machine | 16 | bucket-partition | 22,044 | 3.4 | 6.7 | 2,993 | 2,985 | 23.6 | 0.00 | 0 | 3/3/2 | 2,982,491 | 0 | 0 | 0 |
| 5 | 1 bucket | second machine | 16 | kill-pair | 22,382 | 3.4 | 7.1 | 5,566 | 5,443 | 23.6 | 0.00 | 0 | - | 1,041,056 | 0 | 0 | 0 |
| 8 | 1 bucket | 1.0.0 | 16 | kill | 527 | 225.7 | 456.7 | 3,530 | 3,454 | 89.2 | 3.16 | 0 | - | 25,819 | 0 | 0 | 0 |
| 8 | 1 bucket | bucket ack | 16 | kill | 10,241 | 11.4 | 45.3 | 2,576 | 2,475 | 36.2 | 0.13 | 0 | - | 437,226 | 0 | 0 | 0 |
| 8 | 1 bucket | second machine | 16 | kill | 37,990 | 3.2 | 6.8 | 2,226 | 2,165 | 36.1 | 0.01 | 0 | - | 1,518,986 | 0 | 0 | 0 |
| 8 | 1 bucket | 1.0.0 | 64 | kill | 337 | 197.4 | 469.8 | 13,054 | 4,845 | 240.3 | 6.87 | 0 | - | 23,937 | 0 | 0 | 0 |
| 8 | 1 bucket | bucket ack | 64 | kill | 10,713 | 11.1 | 42.1 | 2,987 | 2,811 | 103.2 | 0.11 | 0 | - | 448,405 | 0 | 0 | 0 |
| 8 | 1 bucket | second machine | 64 | kill | 34,066 | 3.5 | 8.7 | 2,578 | 2,506 | 104.3 | 0.01 | 0 | - | 1,317,316 | 0 | 0 | 0 |
| 8 | 1 bucket | bucket ack | 16 | pause | 9,872 | 11.8 | 44.0 | 3,630 | 2,435 | 36.0 | 0.13 | 0 | - | 549,597 | 0 | 0 | 0 |
| 8 | 1 bucket | second machine | 16 | pause | 37,753 | 3.2 | 7.6 | 2,356 | 2,354 | 36.8 | 0.01 | 0 | - | 1,902,954 | 0 | 0 | 0 |
| 8 | 1 bucket | bucket ack | 16 | partition | 9,915 | 12.0 | 38.9 | 2,646 | 2,602 | 36.0 | 0.13 | 0 | 1/4/1 | 906,451 | 0 | 0 | 0 |
| 8 | 1 bucket | second machine | 16 | partition | 37,653 | 3.2 | 7.1 | 2,584 | 2,577 | 36.1 | 0.01 | 0 | 1/0/4 | 3,011,864 | 0 | 0 | 0 |
| 8 | 1 bucket | bucket ack | 16 | bucket-partition | 9,654 | 12.2 | 38.6 | 3,640 | 3,611 | 36.3 | 0.13 | 0 | 3/2/3 | 1,458,426 | 0 | 0 | 0 |
| 8 | 1 bucket | second machine | 16 | bucket-partition | 36,693 | 3.2 | 7.2 | 3,166 | 3,160 | 37.7 | 0.01 | 0 | 2/0/1 | 5,136,743 | 0 | 0 | 0 |
| 8 | 1 bucket | second machine | 16 | kill-pair | 36,644 | 3.2 | 7.3 | 5,545 | 5,463 | 36.2 | 0.01 | 0 | - | 1,758,893 | 0 | 0 | 0 |
| 3 | 3 buckets | 1.0.0 | 16 | kill | 88 | 520.4 | 900.2 | 8,269 | 7,614 | 25.9 | 2.83 | 0 | - | 5,083 | 0 | 0 | 0 |
| 3 | 3 buckets | bucket ack | 16 | kill | 1,679 | 27.9 | 61.6 | 8,344 | 7,779 | 12.2 | 0.13 | 0 | - | 89,153 | 0 | 0 | 0 |
| 3 | 3 buckets | second machine | 16 | kill | 16,650 | 2.6 | 7.2 | 6,718 | 6,684 | 12.2 | 0.00 | 0 | - | 702,642 | 0 | 0 | 0 |
| 3 | 3 buckets | 1.0.0 | 64 | kill | 37 | 691.6 | 981.5 | 61,686 | 12,493 | 58.8 | 10.11 | 2 | - | 3,490 | 0 | 0 | 0 |
| 3 | 3 buckets | bucket ack | 64 | kill | 1,588 | 27.0 | 186.1 | 10,009 | 8,890 | 31.4 | 0.16 | 0 | - | 94,926 | 0 | 0 | 0 |
| 3 | 3 buckets | second machine | 64 | kill | 14,931 | 3.0 | 7.9 | 9,591 | 9,325 | 31.4 | 0.00 | 0 | - | 562,326 | 0 | 0 | 0 |
| 3 | 3 buckets | bucket ack | 16 | pause | 1,580 | 29.2 | 59.6 | 8,681 | 8,635 | 12.2 | 0.13 | 0 | - | 109,388 | 0 | 0 | 0 |
| 3 | 3 buckets | second machine | 16 | pause | 15,074 | 2.9 | 7.6 | 7,674 | 7,560 | 12.2 | 0.00 | 0 | - | 836,095 | 0 | 0 | 0 |
| 3 | 3 buckets | bucket ack | 16 | partition | 1,566 | 30.0 | 52.6 | 9,217 | 8,660 | 12.2 | 0.13 | 0 | 7/11/0 | 182,654 | 0 | 0 | 0 |
| 3 | 3 buckets | second machine | 16 | partition | 16,380 | 2.6 | 7.6 | 6,927 | 6,891 | 12.2 | 0.00 | 0 | 9/9/11 | 1,390,336 | 0 | 0 | 0 |
| 3 | 3 buckets | bucket ack | 16 | bucket-partition | 1,590 | 29.1 | 56.7 | 7,815 | 7,533 | 12.2 | 0.14 | 0 | 9/0/8 | 297,053 | 0 | 0 | 0 |
| 3 | 3 buckets | second machine | 16 | bucket-partition | 14,507 | 3.0 | 8.6 | 7,073 | 7,003 | 12.2 | 0.00 | 0 | 7/9/9 | 2,164,846 | 0 | 0 | 0 |
| 3 | 3 buckets | second machine | 16 | kill-pair | 14,863 | 2.9 | 8.1 | 8,572 | 8,539 | 12.2 | 0.00 | 0 | - | 507,447 | 0 | 0 | 0 |
| 3 | 3 buckets | upgrading | 16 | kill | 203 | 229.8 | 472.3 | 9,284 | 8,857 | 29.2 | 1.30 | 0 | - | 70,544 | 0 | 0 | 0 |
| 5 | 3 buckets | 1.0.0 | 16 | kill | 159 | 486.1 | 858.5 | 9,302 | 8,332 | 33.9 | 2.81 | 0 | - | 9,523 | 0 | 0 | 0 |
| 5 | 3 buckets | bucket ack | 16 | kill | 2,739 | 28.7 | 55.6 | 8,548 | 7,640 | 21.0 | 0.14 | 0 | - | 165,634 | 0 | 0 | 0 |
| 5 | 3 buckets | second machine | 16 | kill | 37,110 | 1.9 | 4.9 | 6,873 | 6,822 | 21.0 | 0.00 | 0 | - | 1,705,323 | 0 | 0 | 0 |
| 5 | 3 buckets | 1.0.0 | 64 | kill | 96 | 507.3 | 960.9 | 46,243 | 19,395 | 81.9 | 6.15 | 4 | - | 10,338 | 0 | 0 | 0 |
| 5 | 3 buckets | bucket ack | 64 | kill | 2,154 | 31.8 | 258.8 | 10,170 | 8,831 | 59.3 | 0.20 | 0 | - | 156,609 | 0 | 0 | 0 |
| 5 | 3 buckets | second machine | 64 | kill | 33,671 | 2.2 | 6.4 | 8,284 | 8,100 | 59.2 | 0.00 | 0 | - | 1,300,964 | 0 | 0 | 0 |
| 5 | 3 buckets | bucket ack | 16 | pause | 2,114 | 37.1 | 77.6 | 10,226 | 10,146 | 21.0 | 0.15 | 0 | - | 168,533 | 0 | 0 | 0 |
| 5 | 3 buckets | second machine | 16 | pause | 33,841 | 2.2 | 6.0 | 7,793 | 6,676 | 21.0 | 0.00 | 0 | - | 1,957,733 | 0 | 0 | 0 |
| 5 | 3 buckets | bucket ack | 16 | partition | 2,363 | 33.7 | 61.4 | 9,431 | 8,713 | 21.0 | 0.14 | 0 | 3/3/0 | 353,667 | 0 | 0 | 0 |
| 5 | 3 buckets | second machine | 16 | partition | 36,826 | 2.0 | 5.5 | 7,258 | 6,641 | 21.0 | 0.00 | 0 | 4/5/4 | 3,520,462 | 0 | 0 | 0 |
| 5 | 3 buckets | bucket ack | 16 | bucket-partition | 2,105 | 36.5 | 74.0 | 10,132 | 8,996 | 21.0 | 0.15 | 0 | 4/7/5 | 448,336 | 0 | 0 | 0 |
| 5 | 3 buckets | second machine | 16 | bucket-partition | 32,725 | 2.2 | 6.8 | 7,272 | 7,255 | 21.0 | 0.00 | 0 | 3/4/5 | 4,991,174 | 0 | 0 | 0 |
| 5 | 3 buckets | second machine | 16 | kill-pair | 33,752 | 2.2 | 5.6 | 7,630 | 7,604 | 21.0 | 0.00 | 0 | - | 1,426,879 | 0 | 0 | 0 |
| 8 | 3 buckets | 1.0.0 | 16 | kill | 25 | 838.8 | 999.3 | 51,611 | 24,466 | 36.6 | 21.99 | 0 | - | 5,154 | 0 | 0 | 0 |
| 8 | 3 buckets | bucket ack | 16 | kill | 2,055 | 55.7 | 222.5 | 9,914 | 9,010 | 34.2 | 0.21 | 0 | - | 123,426 | 0 | 0 | 0 |
| 8 | 3 buckets | second machine | 16 | kill | 26,120 | 3.8 | 21.1 | 7,232 | 7,033 | 34.2 | 0.01 | 0 | - | 1,196,146 | 0 | 0 | 0 |
| 8 | 3 buckets | 1.0.0 | 64 | kill | 9 | 755.6 | 1,000.6 | 68,079 | 53,638 | 23.4 | 76.20 | 13 | - | 1,086 | 0 | 0 | 0 |
| 8 | 3 buckets | bucket ack | 64 | kill | 1,059 | 64.2 | 716.4 | 11,538 | 9,669 | 99.9 | 0.73 | 0 | - | 121,149 | 0 | 0 | 0 |
| 8 | 3 buckets | second machine | 64 | kill | 23,064 | 3.9 | 28.2 | 8,953 | 8,855 | 99.5 | 0.02 | 0 | - | 985,800 | 0 | 0 | 0 |
| 8 | 3 buckets | bucket ack | 16 | pause | 1,938 | 58.3 | 244.7 | 11,054 | 9,727 | 34.0 | 0.24 | 0 | - | 164,558 | 0 | 0 | 0 |
| 8 | 3 buckets | second machine | 16 | pause | 27,654 | 3.5 | 24.2 | 7,046 | 7,020 | 34.0 | 0.01 | 0 | - | 1,615,688 | 0 | 0 | 0 |
| 8 | 3 buckets | bucket ack | 16 | partition | 1,946 | 58.8 | 206.4 | 11,041 | 10,222 | 34.0 | 0.22 | 0 | 2/1/1 | 274,200 | 0 | 0 | 0 |
| 8 | 3 buckets | second machine | 16 | partition | 28,222 | 3.5 | 16.4 | 7,926 | 7,311 | 34.2 | 0.01 | 0 | 2/1/5 | 2,918,559 | 0 | 0 | 0 |
| 8 | 3 buckets | bucket ack | 16 | bucket-partition | 1,836 | 60.6 | 288.8 | 9,664 | 8,489 | 34.1 | 0.24 | 0 | 2/1/1 | 390,374 | 0 | 0 | 0 |
| 8 | 3 buckets | second machine | 16 | bucket-partition | 23,729 | 3.8 | 21.3 | 7,600 | 7,557 | 34.2 | 0.01 | 0 | 6/3/3 | 4,131,497 | 0 | 0 | 0 |
| 8 | 3 buckets | second machine | 16 | kill-pair | 26,433 | 3.8 | 21.8 | 7,793 | 7,592 | 34.0 | 0.01 | 0 | - | 1,139,637 | 0 | 0 | 0 |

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

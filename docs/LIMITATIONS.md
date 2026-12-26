# Limitations

What sieveplate cannot do, does slowly, or has not proven, as of
25 December 2026 on `main`. Each point is open today. Findings that have been
fixed are in [limitations-history.md](limitations-history.md).

## Not proven

- **No production use yet.** One developer, no outside security audit, no
  formal verification.
- **Never run on separate machines.** Every multi-machine result comes from 3
  to 12 nodes on one GitHub runner, each with its own network address, with
  delays, losses and cuts added ([setup](multi-node-results.md)).
- **No real power cut.** Power loss is simulated in CI by dropping disk writes
  (`dm-flakey`, on ext4 and btrfs). A disk that claims to have saved and has
  not cannot be detected.
- **No run of several days.** Slow leaks and slow log growth have not been
  ruled out ([how to test it](platform-and-longevity.md)).
- **Shared test machines.** Benchmarks run on GitHub's shared runners. Compare
  numbers within one run, not between runs.

## Several machines

- **Cells are shared out by number, not by load.** A machine that joins gets as
  many as the others. A few busy ones on one machine stay there, and a single
  cell always runs on one machine.
- **Every machine needs the same app**: the modules, process templates or kit
  app its cells run ([cluster mode](cluster-mode.md#process-and-webassembly-cells)).
- **Kits are slower in a cluster**: a message takes about 3 ms instead of
  1 ([numbers](multi-node-results.md#language-kits-in-a-cluster)).
- **Failover takes at least the claim**, 3 seconds with the defaults. A machine
  that is frozen, not dead, is noticed only by this timeout, and one that
  freezes for longer than it loses its cells.
- **A cell that changes most of a large state at once** still saves all of it.
- **Quorum stores** have a fixed set of buckets, and do not survive a bucket
  that goes back to older data.
- **Second-machine saves** (off by default) can lose about the last 0.2
  seconds if both machines are lost for good
  ([details](durability-tiers-and-fencing.md#where-a-save-is-acknowledged)).

## Security

- **HTTPS is off until you give it certificates** ([tls.md](tls.md)). Without
  them the HTTP API and an `http://` storage address can be read on the
  network. Not tested against AWS S3 itself, only MinIO. Links between hosts
  (`[network]`) are always encrypted.
- **Rust cells share the host's process.** Permissions stop mistakes, not
  hostile code. For that there are `process` and `wasm` cells.
- **Process cells are weaker on old or restricted systems.** Below Linux 5.13
  they run without the file limits of Landlock. Where the system forbids
  unprivileged namespaces (Ubuntu 24.04 as installed) they share the host's.
  The sandbox report says which applies.
- **The event log is plain text to anyone who can read the folder**, and
  someone who can write there can rewrite it without being noticed. Encryption
  at rest exists as a library call (`sieveplate_store::AtRestKey`); `sieve`
  does not use it.

The full model: [SECURITY.md](../SECURITY.md).

## Durability

- **`fast` cells** can lose what they last confirmed, and messages they sent,
  if the process dies ([classes](durability-classes.md)).
- **Replies, and calls waiting for an answer**, live in memory only.
- **Creating or destroying one cell does not wait for the disk.** The record is
  saved with the next durable write on that host, so a power cut right after it
  can undo it. Batches within one vat do wait.
- **Repeats are recognised within limits.** A vat remembers the last 100,000
  message keys. A message sent again after more than that is applied again.
- **Process cells answer before their save is on disk**, unless the turn also
  sent a message. If the cell's process or the host dies in that moment, a
  change that was already answered is lost.
- **Whole-state saves.** `builtin:kv`, the kits, process and WebAssembly cells,
  and cells in a cluster write what changed. For Rust cells without
  `take_delta` on one machine the host writes only the 1 KiB pieces that
  changed, but it still asks the cell for its whole state after every durable
  message, and writes a list of all the pieces (about 7% of the state).

## Speed and size

- **Slower than frameworks that keep nothing.** Kameo, Ractor and Actix are
  faster on most of the six workloads compared
  ([tables](../comparisons/actors/RESULTS.md)). With its log on, Akka was up to
  38 times faster on the Savina suite
  ([tables](benchmarks-standard-2026-12-15.md), Dec 17).
- **Disk sync sets the pace of durable writes**, and with few senders 2 vats
  can be slower than 1, because one vat batches better
  ([measured](audit-2026-12-26.md#the-event-log-shared-by-many-vats)).
- **Waking many cells from disk at once takes time.** 10,000 wakes on one event
  loop took 1.0 seconds on a fast disk and 4.2 on a slow one. More than
  65,536 messages waiting for one loop are refused as `Overloaded`, as intended
  ([measured](audit-2026-12-26.md#waking-many-cells), Dec 26).
- **Not all memory is handed back.** After destroying 5 million cells a process
  kept 197 MB of a peak of 2,573 MB (Dec 26).
- **Replay cells recover slowly**: 4.1 seconds for 1,000 messages since the
  last checkpoint of a 1 MiB cell.

## Platforms and kits

- **No Windows.** On macOS there are no process cells, no `sieve exec`, and no
  file or eBPF event sources.
- **Process cells cannot pipe.** `ctx.pipe` in a `process` cell sends nothing;
  thread cells can.
- **The kits are not on PyPI or npm yet**.
  [More about their limits](kits.md#where-it-ends).
- **Newer data does not open in older versions.** Take a backup before you
  upgrade ([upgrades](upgrades.md)).

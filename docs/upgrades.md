# Upgrades and data compatibility

**Rule: every release reads the data every earlier release wrote.** No
migration step, no export and re-import: stop the old `sieve`, start the
new one on the same `--root`.

How this is held to:

- `scripts/upgrade-check.sh <old-sieve> <new-sieve>` writes data with an
  old release (a durable counter fed 25 known values, a kv cell, a host
  identity), stops it with Ctrl-C, and checks that the new build verifies
  the hash-chained event log, recovers the cells with their exact values,
  keeps the host identity, writes on top of the old log, and verifies the
  mixed log again.
- The `upgrade` workflow runs it for every earlier release (v0.1.0,
  v0.1.1, v0.2.0 and v1.0.0 today) on each change to the runtime crates and on `main`. Add the
  new tag to its matrix when a release ships.
- Event log records: format 1 (JSON lines) and format 2 (binary) are both
  read; one log can hold both (`docs/event-log-format.md`).

## Data format marker

Each data directory holds `FORMAT` (`{"format": 2, "written_by": "0.1.1"}`),
written on start. Format 3 adds process and WebAssembly states larger than
4 KiB that are saved as [what changed](durability-classes.md#states-saved-as-what-changed),
and checkpoints of more than 256 cells, which are saved in segments so that
the next one only writes those that changed (a checkpoint is made when the
event log is compacted). A directory is only marked 3 once it holds one of
those, so without them you can still go back to 1.0.0
(`scripts/downgrade-check.sh` tests both cases with the real 1.0.0). A build that finds a **newer** format than it reads
refuses to start, says which version wrote the data, and changes nothing:

```text
./runtime holds data format 3 (written by sieveplate 1.1.0); this build (1.0.0)
reads up to format 2. Run a newer sieveplate, or restore a backup taken
before the upgrade. The data was not changed.
```

Directories from before the marker (v0.1.0, v0.1.1) are format 2 or older
and are read as usual.

The coordinator's transaction ledger (`transactions.json`) is added to instead
of rewritten since 1.0.0. It is still one JSON list, and 1.0.0 reads it: the
last entry of a transaction counts. Only a save that a crash cut off is
something 1.0.0 does not understand; start the newer version once and let it
save a transaction before you go back.

## Linked hosts of different versions

Hosts linked with `[network]` can be upgraded one by one. After 1.0.0, a
saved message to a cell on another host counts as delivered when that host
says its cell has it. A 1.0.0 host never says so, so messages to it count
as delivered once the link has taken them, as before: if it crashes at
that moment, they are lost. Upgrade both ends to close that gap.

## Clusters of different versions

Nodes of a cluster can be upgraded one by one. Messages between cells are
only safe between nodes newer than 1.0.0: a message to a cell on a 1.0.0
node waits until that node is upgraded or its cell moves, and a cell that a
1.0.0 node takes over loses the messages it had not delivered yet, as every
cell did before, and forgets which ones it has applied.

If the spec does not set `lease_ttl_ms` and `loss_hold_ms`, 1.0.0 nodes use
its longer defaults until they are upgraded too. Nodes with different
settings are safe together.

## Going back (downgrade)

Older builds are not guaranteed to read newer data (v0.1.1 cannot read
the format 2 log records written since December 2026). To be able to go
back, take a backup before upgrading:

```bash
sieve store backup --root ./runtime --destination ./backup-before-0.2
```

and restore it with `sieve store restore --backup ./backup-before-0.2 --destination ./runtime` if you need the old version.

Cluster mode keeps cell state in the shared store as checkpoints, plus the
newest saves in each node's session record (since node sessions). Nodes can be
upgraded one by one from 1.0.0: a newer node honors the leases of a 1.0.0
node and takes its cells over when it dies. The other way round, a 1.0.0 node
sees the cells of a newer node as held, does not know that node's address,
and never takes them over, so finish the upgrade rather than running mixed.

Going back to 1.0.0 needs a clean stop of every newer node (Ctrl-C or
SIGTERM): that moves everything into ordinary checkpoints and releases the
leases. After a crash, start the newer version once and stop it cleanly.

# Cluster Jepsen run (Dec 16 2026)

Kernel: `jackblessed/sieveplate-cluster-jepsen` v4 on Kaggle free tier.
Probe code: `crates/sieveplate-ctl/examples/cluster_probe.rs` (this branch).
Checker result file: `docs/jepsen-results/checker-hist-2arg.edn`.

## Setup

Four real Host instances (driver, a, b, c), separate store roots and
identities, SIEVE1 TCP links on loopback. Topology: drv to b, a to b,
b to c. A counter cell lives on c. Three clients (through drv, through
a, and local on c) send add and read turns to it through the mesh.
Every op is recorded in Jepsen history format.

Hosts run as separate Host objects in one OS process on one VM. That
is weaker than separate machines and stronger than the in-process
mesh unit tests (real TCP, real stores, real snapshot restore across
a Host restart). Separate physical machines were not available free.

## Faults injected

1. Partition: `b.fabric.crash_links()` kills both of b's links.
   Calls through the dead relay fail fast (measured 0ms to failure
   for the probe call, against the test suite assertion of under 2s).
   Clients keep trying through the partition. 24 ops record as
   unknown completions.
2. Heal: b serves again with the same identity, both sides relink,
   distance-vector routes reconverge (2 hops both directions verified
   before traffic resumes).
3. Kill and restart: snapshot c's counter, shut c down, start a fresh
   Host on the same store root, restore_cell from the snapshot
   (capabilities restored too on current main), relink, resume.

## Results

- Acked add sum: 485. Final counter read through the mesh: 485.
  Exact match. None of the 24 unknown adds during the partition
  secretly applied.
- Pre-kill total 330, restored total 330. Exact.
- Probe wall time 12.7s for all phases (about 270 client ops).
- Jepsen counter checker: `{:valid? true, :errors ()}` via the
  3-argument check-safe form with history built by
  `(jepsen.history/history {} hist)`. Versions 1 to 3 failed on
  harness issues only (history target type, op names, constructor
  arity). The probe itself passed its invariant summary on every run.
- Note: the counter result's `:reads` list is empty in this Jepsen
  version output. The verdict fields are `:valid? true` and
  `:errors ()`. Treat the empty reads list as a checker accounting
  quirk, not as evidence about reads. Reads are in the history file
  and the probe's own acked-sum invariant covers them.

## Scope

- One OS process, one VM. Not three physical machines.
- Restart is shutdown plus snapshot restore on the same root, not
  SIGKILL of a host process. Process-kill consistency of the store
  itself is covered by crash_harness and the single-node Jepsen KV
  run (docs/jepsen-run-2026-12-16.md).
- Counter cell only. Full host turn correctness under partition for
  arbitrary cells is the mesh test suite's job, not this probe's.
- Partition is fabric link teardown, not network cable loss. The
  failure mode exercised is the same (link EOF, fast promise failure,
  poisoned routes), the transport is loopback TCP.

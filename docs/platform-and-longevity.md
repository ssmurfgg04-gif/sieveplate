# Platform support and longevity runs

Status: 2026-12-17

## Platform support (item 29)

Sieveplate is primarily developed and tested on Linux.

- **CI:** GitHub Actions runs on `ubuntu-latest` (`x86_64-linux`). This is the exercised platform.
- **Store/event log:** uses POSIX file APIs and `flock` for single-opener locking (via `libc`). This should work on other Unix-like systems, but non-Linux Unix targets are not regularly CI-tested.
- **Windows:** not a supported or tested target. File locking, process-cell supervision, and path handling would need a dedicated port and CI.
- **macOS:** not regularly CI-tested. POSIX flock exists, but process-cell and benchmark behavior are unverified.
- **WASM/cells:** the wasm target is separate from the host runtime; host durability features are for the native runtime.

If you need a non-Linux target, treat it as a port: run the store crash/recovery tests, the cluster/quorum tests, and the durability workflow on that platform before relying on it.

## Longevity / soak runbook (item 31)

This is a manual/operator run, not a default CI job.

Goal: catch slow leaks, log growth, compaction drift, and restart/recovery issues that short tests miss.

Suggested run:

1. Build release binaries:
   - `cargo build --release -p sieveplate-ctl -p sieveplate-engine --example million_cells`
2. Pick a bounded workload:
   - start small (for example 100k to 1M cells, or a realistic-cell workload) on a machine with known RAM/disk headroom.
   - record machine state first (`uname -a`, `free -h`, `df -h`, git rev, governor).
3. Run with a fixed store directory on disposable storage.
4. Watch every 5-10 minutes:
   - process RSS (`ps`/`top`)
   - store size (`du -sh`)
   - event log segment count / compaction behavior
   - error counters and application-level counters
   - whether wake/evict/create latencies drift over time
5. Periodically force a restart/recovery:
   - stop the process cleanly
   - restart from the same store
   - verify counts/checksums/cell state match expectations
6. For a durability soak, include fault points:
   - clean stop/start
   - SIGKILL/restart
   - disk-pressure cap (do not fill the whole machine disk)
7. Keep artifacts outside the git repo:
   - logs, JSON outputs, machine stamp, and summaries in a local artifacts folder.

What to record in the result:

- git commit
- command/workload
- machine/RAM/disk/governor
- duration
- peak RSS, peak store size
- compactions/GC events observed
- restart recovery checks (pass/fail)
- any drift, errors, or crashes

Pass criteria (minimum):

- no crash or deadlock
- no unbounded RSS growth beyond the workload model
- store growth is explained by retained state/logs and drops after expected compaction
- restart/recovery preserves expected state
- no data-loss signal in counters/checksums

Current gap:

- No multi-day unattended soak has been recorded as a release gate in this repo. Run this before claiming long-lived production durability.

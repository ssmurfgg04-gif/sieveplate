# Round 4: recovery, participant journal, dedup, remote replication

Branch `validation-and-fixes-2026-12-15`. All results below come from tests
that run in CI on GitHub runners.

## What changed

| Area | Change | Test |
|---|---|---|
| Cell recovery | Log carries `cell.spec` + snapshot pointers (`turn.ok.snap`, `cell.evict.snap`, ...). `Host::recover_cells()` rebuilds thread cells as sleeping stubs at their last committed snapshot; `checkpoint_cells()` bounds replay. `sieve run` recovers before creating declared cells and refuses to boot on a missing snapshot. | `ctl/tests/restart_recovery.rs` |
| 2PC participant | `tx.prepared` is journaled and flushed BEFORE the prepare ack; boot resolves each open prepare against the coordinator ledger (Committed -> retire, Aborted/undecided -> undo; unknown ledger -> stays armed, reported `tx_in_doubt`). | `ctl/tests/tx_participant_crash.rs` |
| Chunk dedup | `put_snapshot_deferred` / `get_snapshot`: states >= 4 KiB are stored as verified 1 KiB chunks + manifest; snapshot hash is the manifest hash. Wired into vat commit/evict/snapshot/export, host export/import/restore, tx undo. Every chunk still goes through `put_deferred` (re-verified on disk). | `store/chunkdedup.rs`, `restart_recovery.rs::large_state_*` |
| Replication | `replicate_cell_remote`: bundle shipped over the fabric (`__replica_put`), replica vat stores durably + journals `replica.receive`, acks with content hash; leader records only verified acks. | `ctl/tests/replication_remote.rs` |
| Store tooling | `store verify/query` read-only; `gc/backup/restore` take the log lock barrier; verified/atomic backups. | `store_cmd` tests, `store/backup.rs` |

## Round 5 additions (all four former limits closed)

- **Duplicate delivery**: outbox sends carry an idempotency key
  (`Envelope.dedup`, `host/vat/bootnonce/id`), recorded as `dk` in `turn.ok`.
  Receivers drop repeats; the seen-set is rebuilt from the log at boot.
  Limits: window of 100k keys; non-persisting cells keep it in memory only;
  the envelope gained a trailing field, so hosts must be upgraded together;
  call/reply and unkeyed envelopes are not deduplicated.
- **`store gc`** now computes reachability (log attrs, sidecars, chunk closure;
  `--keep-snapshots N`, `--dry-run`, refuses without a verified log unless
  `--force`). Test: gc never breaks recovery.
- **Process and wasm cells** are recovered from `cell.spec` / `cell.pstate`.
- **Remote coordinator in-doubt**: participants send `__tx_inquire`; unknown
  verdict means presumed abort; pending or unreachable keeps retrying.
  Assumes participant and coordinator share the vat name.

## Known limits (still open)

- Not done: sharded event log, distributed consensus, full security audit,
  standard benchmark suites.
- (Resolved) Log compaction safety is now enforced: `Host::compact_log` /
  `sieve store compact` checkpoint first, carry outbox watermarks and dedup
  keys forward, and clamp `keep_from_seq` to the latest checkpoint, the
  oldest unacked relay send and the oldest open `tx.prepared` (see
  `crates/sieveplate-engine/src/compaction.rs`). Raw `EventLog::compact`
  remains an unchecked primitive.

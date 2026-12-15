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

## Known limits (not fixed here)

- Duplicate delivery: the relay is at-least-once and receivers do not
  deduplicate. Envelope ids are process-local counters (reset on restart), so
  safe dedup needs a durable `(sender, vat, oseq)` key carried on the wire:
  a protocol change across fabric hosts. Handlers must stay idempotent.
- `store gc` retains everything (no reachability roots); chunk closure helper
  `snapshot_closure` exists for when it gets them.
- Process and wasm cells are not recovered by `recover_cells` (own state files).
- Remote 2PC participants whose coordinator is on another host stay armed
  (`tx_in_doubt`) until that coordinator decides; no inquiry protocol yet.
- Log compaction must keep `keep_from_seq` at or below the latest
  `cells.checkpoint`; the relay also scans `turn.ok` outbox records, so compact
  only after confirming the relay has no pending sends.

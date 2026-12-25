//! Restart recovery for in-vat (thread) cells.
//!
//! The event log is the index. Every thread cell logs a `cell.spec` record
//! when it is created/imported/restored (template, caps, policy, vat), and
//! every commit that moves its state logs the snapshot hash it pinned
//! (`turn.ok.snap`, `cell.evict.snap`, `cell.snapshot.hash`,
//! `cell.restore.hash`, `cell.migrate_in.hash`). Replaying those records
//! yields, for each live cell, its spec and its last committed snapshot;
//! [`Host::recover_cells`](crate::Host::recover_cells) re-registers each one
//! as a sleeping stub that wakes on its first message, with state exactly as
//! of the last durable commit.
//!
//! `cells.checkpoint` writes the replayed table into the content store so
//! replay can start there. A log compacted with `keep_from_seq` at or below
//! the latest checkpoint record loses no cell information.
//!
//! Scope: thread cells only. Process and wasm cells keep their own state
//! files and are not logged here.

use std::collections::BTreeMap;

use base64::Engine as _;
use serde::{Deserialize, Serialize};
use sieveplate_store::EventRecord;

pub const KIND_SPEC: &str = "cell.spec";
pub const KIND_CHECKPOINT: &str = "cells.checkpoint";

/// What is needed to rebuild a cell's wrapper (everything but its state).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoredSpec {
    pub vat: String,
    pub name: String,
    pub template: String,
    pub persist_on_turn: bool,
    pub sleep_after_ms: Option<u64>,
    /// base64(bincode(CapTable)).
    pub caps: String,
    /// `"process"` / `"wasm"` for out-of-vat cells; `None` = thread cell.
    #[serde(default)]
    pub isolation: Option<String>,
    /// JSON of the full `CellSpec` (out-of-vat cells only: their caps and
    /// sandbox policy are rebuilt from it).
    #[serde(default)]
    pub cellspec: Option<String>,
    /// Audit level of the cell's non-durable turns (default `full`).
    #[serde(default)]
    pub audit: sieveplate_core::AuditLevel,
    /// Supervisor restart budget (`CellSpec::max_restarts`). Older logs
    /// have no field (0); recovery then falls back to the policy default.
    #[serde(default)]
    pub max_restarts: u32,
}

/// Borrowed twin of [`StoredSpec`] for writing a thread cell's spec record
/// without copying its names into new strings first. Same fields in the
/// same order, so it serializes to exactly the same JSON
/// (`stored_spec_ref_serializes_identically`).
#[derive(Serialize)]
pub(crate) struct StoredSpecRef<'a> {
    pub vat: &'a str,
    pub name: &'a str,
    pub template: &'a str,
    pub persist_on_turn: bool,
    pub sleep_after_ms: Option<u64>,
    pub caps: &'a str,
    pub isolation: Option<&'a str>,
    pub cellspec: Option<&'a str>,
    pub audit: sieveplate_core::AuditLevel,
    pub max_restarts: u32,
}

impl StoredSpec {
    pub fn encode_caps(bytes: &[u8]) -> String {
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }
    pub fn decode_caps(&self) -> Result<Vec<u8>, String> {
        base64::engine::general_purpose::STANDARD
            .decode(&self.caps)
            .map_err(|e| e.to_string())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TableEntry {
    pub spec: StoredSpec,
    /// Last committed snapshot hash; `None` = never committed one.
    pub snap: Option<String>,
}

/// vat/cell → entry.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct CellTable {
    pub cells: BTreeMap<String, TableEntry>,
    /// Journaled 2PC participant state: "vat/cell/tx" → rollback hash, for
    /// transactions prepared here and not yet committed or aborted.
    #[serde(default)]
    pub prepared: BTreeMap<String, String>,
    /// Same keys: the host that coordinated the transaction (from the
    /// prepare envelope), for in-doubt inquiry. Empty = unknown.
    #[serde(default)]
    pub prepared_coord: BTreeMap<String, String>,
    /// Explicit snapshot hash (`cell.snapshot` / `cell.evict` /
    /// `cell.restore` / `cell.migrate_in`) → the encoded capability table
    /// of the cell it was taken from. Survives `cell.destroy`, so a cell
    /// restored from a snapshot hash gets its grants back.
    #[serde(default)]
    pub snap_caps: BTreeMap<String, String>,
}

pub fn key(vat: &str, cell: &str) -> String {
    format!("{vat}/{cell}")
}

fn attr<'a>(r: &'a EventRecord, k: &str) -> Option<&'a str> {
    r.attrs
        .iter()
        .find(|(n, _)| n == k)
        .map(|(_, v)| v.as_str())
}

impl CellTable {
    /// Apply records in order on top of this table.
    pub fn apply(&mut self, records: &[EventRecord]) {
        // Batched audit-only turn records expand to synthetic `turn.ok`
        // records; they carry no `snap`, so they never move a snapshot
        // pointer, exactly as their unbatched forms did not.
        let expanded = sieveplate_store::expand_turn_batches(records);
        for r in &expanded {
            if r.kind == "cell.create_batch" {
                // One record for a whole create_many batch: `specs` is a
                // JSON array of StoredSpec objects, one per cell, exactly
                // what per-cell `cell.spec` records carried. Insert each
                // (a re-create resets the snapshot, like KIND_SPEC). A
                // core-only batch without `specs` carries no caps/policy
                // and cannot rebuild a spec here, so it is ignored.
                if let Some(specs) = attr(r, "specs") {
                    if let Ok(list) = serde_json::from_str::<Vec<StoredSpec>>(specs) {
                        for spec in list {
                            let k = key(&spec.vat, &spec.name);
                            self.cells.insert(k, TableEntry { spec, snap: None });
                        }
                    }
                }
                continue;
            }
            if r.kind == "cell.destroy_batch" {
                if let (Some(vat), Some(packed)) = (attr(r, "vat"), attr(r, "cells")) {
                    for name in packed.split(';') {
                        if !name.is_empty() {
                            let name = sieveplate_store::unescape_turn_batch_value(name);
                            self.cells.remove(&key(vat, &name));
                        }
                    }
                }
                continue;
            }
            if r.kind == "cell.evict_batch" {
                if let (Some(vat), Some(packed)) = (attr(r, "vat"), attr(r, "cells")) {
                    for pair in packed.split(';') {
                        if let Some((cell, h)) = pair.split_once('=') {
                            let cell = sieveplate_store::unescape_turn_batch_value(cell);
                            let k = key(vat, &cell);
                            if let Some(e) = self.cells.get_mut(&k) {
                                e.snap = Some(h.to_string());
                                if !e.spec.caps.is_empty() {
                                    self.snap_caps.insert(h.to_string(), e.spec.caps.clone());
                                }
                            }
                        }
                    }
                }
                continue;
            }
            let (Some(vat), Some(cell)) = (attr(r, "vat"), attr(r, "cell")) else {
                continue;
            };
            let k = key(vat, cell);
            match r.kind.as_str() {
                KIND_SPEC => {
                    if let Some(spec) =
                        attr(r, "spec").and_then(|s| serde_json::from_str::<StoredSpec>(s).ok())
                    {
                        self.cells.insert(k, TableEntry { spec, snap: None });
                    }
                }
                "turn.ok" | "cell.evict" => {
                    if let (Some(e), Some(h)) = (self.cells.get_mut(&k), attr(r, "snap")) {
                        e.snap = Some(h.to_string());
                        if r.kind == "cell.evict" && !e.spec.caps.is_empty() {
                            self.snap_caps.insert(h.to_string(), e.spec.caps.clone());
                        }
                    }
                }
                "cell.snapshot" | "cell.restore" | "cell.migrate_in" | "cell.pstate" => {
                    let h = attr(r, "hash").or_else(|| attr(r, "snap"));
                    if let (Some(e), Some(h)) = (self.cells.get_mut(&k), h) {
                        // Asked for a snapshot, a process or WebAssembly cell
                        // has written its own `cell.pstate`; this record can
                        // come after those of later turns.
                        let late = r.kind == "cell.snapshot"
                            && e.spec.cellspec.is_some()
                            && e.snap.is_some();
                        if !h.is_empty() && !late {
                            e.snap = Some(h.to_string());
                            if r.kind != "cell.pstate" && !e.spec.caps.is_empty() {
                                self.snap_caps.insert(h.to_string(), e.spec.caps.clone());
                            }
                        }
                    }
                }
                "cell.destroy" => {
                    self.cells.remove(&k);
                }
                "tx.prepared" => {
                    if let (Some(tx), Some(rb)) = (attr(r, "tx"), attr(r, "rollback")) {
                        self.prepared.insert(format!("{k}/{tx}"), rb.to_string());
                        self.prepared_coord.insert(
                            format!("{k}/{tx}"),
                            attr(r, "coord").unwrap_or("").to_string(),
                        );
                    }
                }
                "tx.done" | "tx.abort" => {
                    if let Some(tx) = attr(r, "tx") {
                        self.prepared.remove(&format!("{k}/{tx}"));
                        self.prepared_coord.remove(&format!("{k}/{tx}"));
                    }
                }
                _ => {}
            }
        }
    }
}

/// Index of the newest checkpoint record, if any.
pub fn last_checkpoint(records: &[EventRecord]) -> Option<usize> {
    records.iter().rposition(|r| r.kind == KIND_CHECKPOINT)
}

/// Replay `records` (starting at the newest checkpoint, if any) into the
/// current cell table. Pure over the log + store; no host needed, so
/// offline tools (gc) share the exact logic recovery uses.
pub fn table_from_records(
    records: &[EventRecord],
    store: &sieveplate_store::ContentStore,
) -> Result<CellTable, sieveplate_core::CellError> {
    use sieveplate_core::CellError;
    let (mut table, tail) = match last_checkpoint(records) {
        Some(i) => {
            let h = records[i]
                .attrs
                .iter()
                .find(|(k, _)| k == "table")
                .map(|(_, v)| v.clone())
                .ok_or_else(|| CellError::Store("checkpoint without table".into()))?;
            let bytes = store
                .get(&h)?
                .ok_or_else(|| CellError::Store(format!("checkpoint table {h} missing")))?;
            let t: CellTable = serde_json::from_slice(&bytes)
                .map_err(|e| CellError::Store(format!("checkpoint table decode: {e}")))?;
            (t, &records[i + 1..])
        }
        None => (CellTable::default(), records),
    };
    table.apply(tail);
    Ok(table)
}

/// What [`Host::recover_cells`](crate::Host::recover_cells) did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Re-registered as sleeping stubs at their last committed snapshot.
    pub recovered: Vec<String>,
    /// Had no committed snapshot; recreated fresh from their template.
    pub fresh: Vec<String>,
    /// Snapshot object absent from the store: NOT recreated (state would be
    /// silently lost). An operator decision.
    pub missing_snapshot: Vec<String>,
    /// Anything else that stopped a cell coming back (unknown vat, bad
    /// template, undecodable caps, name already present).
    pub failed: Vec<(String, String)>,
    /// Prepared 2PC participants resolved at boot from the coordinator
    /// ledger: committed (journal retired) or aborted (undone to the
    /// rollback point).
    pub tx_committed: Vec<String>,
    pub tx_aborted: Vec<String>,
    /// Prepared here but the coordinator ledger has no record (remote
    /// coordinator): the rollback point stays armed for its decision.
    pub tx_in_doubt: Vec<String>,
    /// Prepared participants of a remote coordinator, resolved by asking it.
    pub tx_resolved_by_inquiry: Vec<String>,
}

impl RecoveryReport {
    pub fn is_clean(&self) -> bool {
        self.missing_snapshot.is_empty() && self.failed.is_empty()
    }
    /// Names (`vat/cell`) now present because of recovery.
    pub fn present(&self) -> impl Iterator<Item = &String> {
        self.recovered.iter().chain(self.fresh.iter())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(seq: u64, kind: &str, attrs: &[(&str, &str)]) -> EventRecord {
        EventRecord {
            seq,
            ts_ms: 0,
            kind: kind.into(),
            attrs: attrs
                .iter()
                .map(|(a, b)| (a.to_string(), b.to_string()))
                .collect(),
            prev: String::new(),
            hash: String::new(),
        }
    }

    fn spec(vat: &str, name: &str) -> String {
        serde_json::to_string(&StoredSpec {
            vat: vat.into(),
            name: name.into(),
            template: "builtin:kv".into(),
            persist_on_turn: true,
            sleep_after_ms: None,
            caps: String::new(),
            isolation: None,
            cellspec: None,
            audit: Default::default(),
            max_restarts: 0,
        })
        .unwrap()
    }

    #[test]
    fn replay_tracks_latest_snapshot_and_destroy() {
        let s = spec("core", "a");
        let recs = vec![
            rec(
                1,
                KIND_SPEC,
                &[("vat", "core"), ("cell", "a"), ("spec", &s)],
            ),
            rec(
                2,
                "turn.ok",
                &[("vat", "core"), ("cell", "a"), ("snap", "h1")],
            ),
            rec(
                3,
                "turn.ok",
                &[("vat", "core"), ("cell", "a"), ("snap", "h2")],
            ),
            // supervisor respawn record has no vat attr: must be ignored
            rec(4, "cell.restore", &[("cell", "a"), ("hash", "zz")]),
            rec(
                5,
                "cell.evict",
                &[("vat", "core"), ("cell", "a"), ("snap", "h3")],
            ),
        ];
        let mut t = CellTable::default();
        t.apply(&recs);
        assert_eq!(t.cells["core/a"].snap.as_deref(), Some("h3"));
        t.apply(&[rec(6, "cell.destroy", &[("vat", "core"), ("cell", "a")])]);
        assert!(t.cells.is_empty());
    }

    #[test]
    fn recreate_resets_snapshot_and_unknown_cells_are_ignored() {
        let s = spec("core", "a");
        let mut t = CellTable::default();
        t.apply(&[
            rec(
                1,
                "turn.ok",
                &[("vat", "core"), ("cell", "ghost"), ("snap", "x")],
            ),
            rec(
                2,
                KIND_SPEC,
                &[("vat", "core"), ("cell", "a"), ("spec", &s)],
            ),
            rec(
                3,
                "turn.ok",
                &[("vat", "core"), ("cell", "a"), ("snap", "h1")],
            ),
            rec(
                4,
                KIND_SPEC,
                &[("vat", "core"), ("cell", "a"), ("spec", &s)],
            ),
        ]);
        assert_eq!(t.cells.len(), 1);
        assert_eq!(t.cells["core/a"].snap, None);
    }

    #[test]
    fn create_and_destroy_batches_expand() {
        let a = spec("core", "a");
        let b = spec("core", "b");
        let specs = format!("[{a},{b}]");
        let mut t = CellTable::default();
        t.apply(&[rec(
            1,
            "cell.create_batch",
            &[
                ("vat", "core"),
                ("n", "2"),
                ("cells", "a=builtin:kv;b=builtin:kv"),
                ("specs", &specs),
            ],
        )]);
        assert_eq!(t.cells.len(), 2);
        assert!(t.cells.contains_key("core/a"));
        assert!(t.cells.contains_key("core/b"));
        // A later evict_batch pins a snapshot on b only.
        t.apply(&[rec(
            2,
            "cell.evict_batch",
            &[("vat", "core"), ("cells", "b=h9")],
        )]);
        assert_eq!(t.cells["core/b"].snap.as_deref(), Some("h9"));
        // destroy_batch removes exactly the packed names.
        t.apply(&[rec(
            3,
            "cell.destroy_batch",
            &[("vat", "core"), ("n", "1"), ("cells", "a")],
        )]);
        assert_eq!(t.cells.len(), 1);
        assert!(t.cells.contains_key("core/b"));
    }

    #[test]
    fn stored_spec_ref_serializes_identically() {
        let owned = StoredSpec {
            vat: "v1".into(),
            name: "c\"x".into(),
            template: "t:a".into(),
            persist_on_turn: true,
            sleep_after_ms: Some(30),
            caps: StoredSpec::encode_caps(&[1, 2, 3]),
            isolation: None,
            cellspec: None,
            audit: sieveplate_core::AuditLevel::Sampled(8),
            max_restarts: 0,
        };
        let borrowed = StoredSpecRef {
            vat: &owned.vat,
            name: &owned.name,
            template: &owned.template,
            persist_on_turn: owned.persist_on_turn,
            sleep_after_ms: owned.sleep_after_ms,
            caps: &owned.caps,
            isolation: None,
            cellspec: None,
            audit: owned.audit,
            max_restarts: owned.max_restarts,
        };
        assert_eq!(
            serde_json::to_string(&owned).unwrap(),
            serde_json::to_string(&borrowed).unwrap()
        );
    }
}

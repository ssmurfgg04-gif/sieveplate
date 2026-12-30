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
use sieveplate_store::{content_hash, ContentStore, EventRecord, Hash};

pub const KIND_SPEC: &str = "cell.spec";
pub const KIND_CHECKPOINT: &str = "cells.checkpoint";

/// Versioned envelope for a segmented checkpoint table. The old format was
/// the bare JSON of [`CellTable`]; recovery reads both.
const CHECKPOINT_FORMAT: &str = "sieveplate.checkpoint.segments.v1";
/// Fixed, stable bucket count. Keeping it independent of table size means a
/// cell keeps its segment as other cells are added or removed.
const CHECKPOINT_BUCKETS: u16 = 256;

#[derive(Debug, Serialize, Deserialize)]
struct CheckpointSegmentRef {
    kind: String,
    bucket: u16,
    hash: Hash,
}

#[derive(Debug, Serialize, Deserialize)]
struct CheckpointManifest {
    format: String,
    segments: Vec<CheckpointSegmentRef>,
}

/// Stable FNV-1a bucket for a table key.
fn checkpoint_bucket(key: &str) -> u16 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in key.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (h % u64::from(CHECKPOINT_BUCKETS)) as u16
}

fn encode_segments<T: Serialize>(
    store: &ContentStore,
    kind: &str,
    entries: &BTreeMap<String, T>,
    previous: &BTreeMap<(String, u16), Hash>,
    out: &mut Vec<CheckpointSegmentRef>,
) -> Result<bool, sieveplate_core::CellError> {
    use sieveplate_core::CellError;
    let mut buckets: BTreeMap<u16, BTreeMap<&str, &T>> = BTreeMap::new();
    for (key, value) in entries {
        buckets
            .entry(checkpoint_bucket(key))
            .or_default()
            .insert(key.as_str(), value);
    }
    let mut wrote_new = false;
    for (bucket, map) in buckets {
        let bytes = serde_json::to_vec(&map)
            .map_err(|e| CellError::Store(format!("checkpoint segment encode: {e}")))?;
        let hash = content_hash(&bytes);
        let prev = previous.get(&(kind.to_string(), bucket));
        let reuse = prev.is_some_and(|h| h == &hash) && store.has(&hash);
        if !reuse {
            let stored = store.put_deferred(&bytes)?;
            debug_assert_eq!(stored, hash);
            wrote_new = true;
        }
        out.push(CheckpointSegmentRef {
            kind: kind.to_string(),
            bucket,
            hash,
        });
    }
    Ok(wrote_new)
}

fn decode_segment<T: for<'de> Deserialize<'de>>(
    store: &ContentStore,
    seg: &CheckpointSegmentRef,
) -> Result<BTreeMap<String, T>, sieveplate_core::CellError> {
    use sieveplate_core::CellError;
    let bytes = store.get(&seg.hash)?.ok_or_else(|| {
        CellError::Store(format!(
            "checkpoint segment {} / {} ({}) missing",
            seg.kind, seg.bucket, seg.hash
        ))
    })?;
    serde_json::from_slice(&bytes).map_err(|e| {
        CellError::Store(format!(
            "checkpoint segment {} / {} decode: {e}",
            seg.kind, seg.bucket
        ))
    })
}

fn decode_checkpoint_table(
    bytes: &[u8],
    store: &ContentStore,
) -> Result<CellTable, sieveplate_core::CellError> {
    use sieveplate_core::CellError;
    if let Ok(manifest) = serde_json::from_slice::<CheckpointManifest>(bytes) {
        if manifest.format != CHECKPOINT_FORMAT {
            return Err(CellError::Store(format!(
                "unsupported checkpoint format {:?}",
                manifest.format
            )));
        }
        let mut table = CellTable::default();
        for seg in &manifest.segments {
            match seg.kind.as_str() {
                "cells" => table.cells.extend(decode_segment(store, seg)?),
                "prepared" => table.prepared.extend(decode_segment(store, seg)?),
                "prepared_coord" => table.prepared_coord.extend(decode_segment(store, seg)?),
                "snap_caps" => table.snap_caps.extend(decode_segment(store, seg)?),
                other => {
                    return Err(CellError::Store(format!(
                        "checkpoint segment has unknown kind {other:?}"
                    )));
                }
            }
        }
        return Ok(table);
    }
    serde_json::from_slice(bytes)
        .map_err(|e| CellError::Store(format!("checkpoint table decode: {e}")))
}

/// Store `table` for a checkpoint record and return the hash to log there.
/// Durable on return.
///
/// A small table is one object, as in every release so far. A larger one is
/// stored in segments, so that the next checkpoint only writes those that
/// changed. 1.0.0 cannot read that, so the data directory (the parent of an
/// `objects` store) is marked with its format first.
pub fn put_checkpoint_table(
    store: &ContentStore,
    table: &CellTable,
    previous: Option<&str>,
) -> Result<Hash, sieveplate_core::CellError> {
    use sieveplate_core::CellError;
    let entries = table.cells.len()
        + table.prepared.len()
        + table.prepared_coord.len()
        + table.snap_caps.len();
    if entries <= usize::from(CHECKPOINT_BUCKETS) {
        let bytes = serde_json::to_vec(table)
            .map_err(|e| CellError::Store(format!("table encode: {e}")))?;
        return Ok(store.put(&bytes)?);
    }
    let dir = store.root_dir();
    if dir.file_name().is_some_and(|n| n == "objects") {
        if let Some(root) = dir.parent() {
            crate::host::raise_data_format(root)?;
        }
    }
    put_segments(store, table, previous)
}

/// Write `table` as deterministic content-addressed segments (plus a small
/// manifest) and return the manifest hash. Segments whose bytes match the
/// previous checkpoint's manifest are reused without rewriting or resyncing
/// them; every new segment and the manifest are durable before this returns.
fn put_segments(
    store: &ContentStore,
    table: &CellTable,
    previous_manifest: Option<&str>,
) -> Result<Hash, sieveplate_core::CellError> {
    use sieveplate_core::CellError;
    let previous = match previous_manifest {
        Some(h) => match store.get(h)? {
            Some(bytes) => serde_json::from_slice::<CheckpointManifest>(&bytes)
                .ok()
                .filter(|m| m.format == CHECKPOINT_FORMAT),
            None => None,
        },
        None => None,
    };
    let mut previous_refs: BTreeMap<(String, u16), Hash> = BTreeMap::new();
    if let Some(m) = &previous {
        for seg in &m.segments {
            previous_refs.insert((seg.kind.clone(), seg.bucket), seg.hash.clone());
        }
    }
    let mut segments = Vec::new();
    let mut wrote_new = false;
    wrote_new |= encode_segments(store, "cells", &table.cells, &previous_refs, &mut segments)?;
    wrote_new |= encode_segments(
        store,
        "prepared",
        &table.prepared,
        &previous_refs,
        &mut segments,
    )?;
    wrote_new |= encode_segments(
        store,
        "prepared_coord",
        &table.prepared_coord,
        &previous_refs,
        &mut segments,
    )?;
    wrote_new |= encode_segments(
        store,
        "snap_caps",
        &table.snap_caps,
        &previous_refs,
        &mut segments,
    )?;
    if wrote_new {
        // Segments are referenced by the manifest: make them durable
        // before publishing the manifest hash.
        store.flush()?;
    }
    let manifest = CheckpointManifest {
        format: CHECKPOINT_FORMAT.to_string(),
        segments,
    };
    let bytes = serde_json::to_vec(&manifest)
        .map_err(|e| CellError::Store(format!("checkpoint manifest encode: {e}")))?;
    let hash = content_hash(&bytes);
    if previous_manifest == Some(hash.as_str()) && store.has(&hash) {
        return Ok(hash);
    }
    let stored = store.put(&bytes)?;
    debug_assert_eq!(stored, hash);
    Ok(hash)
}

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
        for r in records {
            // Audit-only turns, which name no snapshot.
            if r.kind == sieveplate_store::TURN_BATCH_KIND {
                continue;
            }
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

/// The manifest/table hash carried by a checkpoint record.
pub fn checkpoint_table_hash(record: &EventRecord) -> Option<&str> {
    record
        .attrs
        .iter()
        .find(|(k, _)| k == "table")
        .map(|(_, v)| v.as_str())
}

/// The table hash of the newest checkpoint record in `records`, if any.
pub fn last_checkpoint_hash(records: &[EventRecord]) -> Option<&str> {
    last_checkpoint(records).and_then(|i| checkpoint_table_hash(&records[i]))
}

/// Replay `records` (starting at the newest checkpoint, if any) into the
/// current cell table. Pure over the log + store; no host needed, so
/// offline tools (gc) share the exact logic recovery uses.
pub fn table_from_records(
    records: &[EventRecord],
    store: &ContentStore,
) -> Result<CellTable, sieveplate_core::CellError> {
    use sieveplate_core::CellError;
    let (mut table, tail) = match last_checkpoint(records) {
        Some(i) => {
            let h = checkpoint_table_hash(&records[i])
                .ok_or_else(|| CellError::Store("checkpoint without table".into()))?;
            let bytes = store
                .get(h)?
                .ok_or_else(|| CellError::Store(format!("checkpoint table {h} missing")))?;
            let t = decode_checkpoint_table(&bytes, store)?;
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

    fn temp_store(tag: &str) -> (std::path::PathBuf, ContentStore) {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "sp-checkpoint-{tag}-{}-{nanos}",
            std::process::id()
        ));
        let store = ContentStore::open(&dir).unwrap();
        (dir, store)
    }

    fn entry(vat: &str, name: &str, snap: Option<&str>) -> TableEntry {
        TableEntry {
            spec: StoredSpec {
                vat: vat.into(),
                name: name.into(),
                template: "builtin:kv".into(),
                persist_on_turn: true,
                sleep_after_ms: None,
                caps: "Y2Fwcw==".into(),
                isolation: None,
                cellspec: None,
                audit: Default::default(),
                max_restarts: 0,
            },
            snap: snap.map(str::to_string),
        }
    }

    #[test]
    fn segmented_checkpoint_round_trips_all_maps_and_reads_old_format() {
        let (dir, store) = temp_store("roundtrip");
        let mut table = CellTable::default();
        table
            .cells
            .insert("core/a".into(), entry("core", "a", Some("snap1")));
        table
            .cells
            .insert("core/b".into(), entry("core", "b", None));
        table
            .prepared
            .insert("core/a/tx1".into(), "rollback1".into());
        table
            .prepared_coord
            .insert("core/a/tx1".into(), "coord1".into());
        table.snap_caps.insert("snap1".into(), "Y2Fwcw==".into());

        let h = put_segments(&store, &table, None).unwrap();
        let ck = rec(1, KIND_CHECKPOINT, &[("table", &h)]);
        let got = table_from_records(std::slice::from_ref(&ck), &store).unwrap();
        assert_eq!(got, table);

        // A post-checkpoint record still replays on top of the segmented table.
        let s = spec("core", "c");
        let tail = rec(
            2,
            KIND_SPEC,
            &[("vat", "core"), ("cell", "c"), ("spec", &s)],
        );
        let got = table_from_records(&[ck, tail], &store).unwrap();
        assert!(got.cells.contains_key("core/c"));
        assert_eq!(got.cells["core/a"], table.cells["core/a"]);

        // Old whole-table JSON checkpoints remain readable.
        let old_bytes = serde_json::to_vec(&table).unwrap();
        let old_h = store.put(&old_bytes).unwrap();
        let old_ck = rec(3, KIND_CHECKPOINT, &[("table", &old_h)]);
        assert_eq!(table_from_records(&[old_ck], &store).unwrap(), table);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn unchanged_table_reuses_every_segment_and_manifest() {
        let (dir, store) = temp_store("unchanged");
        let mut table = CellTable::default();
        for i in 0..400 {
            let name = format!("cell-{i}");
            table
                .cells
                .insert(format!("core/{name}"), entry("core", &name, None));
        }
        let first = put_checkpoint_table(&store, &table, None).unwrap();
        let before = store.stats().unwrap();

        let second = put_checkpoint_table(&store, &table, Some(&first)).unwrap();
        let after = store.stats().unwrap();
        assert_eq!(second, first);
        assert_eq!(after.puts_new, before.puts_new);
        assert_eq!(after.puts_existing_verified, before.puts_existing_verified);
        assert_eq!(after.puts_existing_repaired, before.puts_existing_repaired);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn one_changed_cell_rewrites_only_its_segment_and_manifest() {
        let (dir, store) = temp_store("scaling");
        let mut table = CellTable::default();
        for i in 0..2000 {
            let name = format!("cell-{i}");
            table
                .cells
                .insert(format!("core/{name}"), entry("core", &name, None));
        }
        let first = put_checkpoint_table(&store, &table, None).unwrap();
        let before = store.stats().unwrap();

        table.cells.get_mut("core/cell-1234").unwrap().snap = Some("snap-new".into());
        let second = put_checkpoint_table(&store, &table, Some(&first)).unwrap();
        let after = store.stats().unwrap();
        assert_ne!(second, first);
        // Only the bucket holding the changed cell plus the manifest are new;
        // all other segment objects are reused unchanged.
        let new_objects = after.puts_new - before.puts_new;
        assert!(
            new_objects <= 2,
            "expected at most 2 new objects (segment + manifest), got {new_objects}"
        );
        let ck = rec(1, KIND_CHECKPOINT, &[("table", &second)]);
        let got = table_from_records(&[ck], &store).unwrap();
        assert_eq!(got, table);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn checkpoint_encoding_is_deterministic() {
        let (dir, store) = temp_store("deterministic");
        let mut table = CellTable::default();
        for i in (0..50).rev() {
            let name = format!("c{i}");
            table
                .cells
                .insert(format!("v/{name}"), entry("v", &name, Some("s")));
            table.prepared.insert(format!("v/{name}/t"), "r".into());
            table
                .prepared_coord
                .insert(format!("v/{name}/t"), "g".into());
            table.snap_caps.insert(format!("s{i}"), "c".into());
        }
        let a = put_segments(&store, &table, None).unwrap();
        let b = put_segments(&store, &table, None).unwrap();
        assert_eq!(a, b);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn old_bare_table_checkpoint_is_readable() {
        let (dir, store) = temp_store("compat-old");
        let mut table = CellTable::default();
        for i in 0..40 {
            let name = format!("c{i}");
            table.cells.insert(
                format!("v/{name}"),
                entry("v", &name, Some(&format!("s{i}"))),
            );
        }
        // Legacy format: bare CellTable JSON stored as one object.
        let bytes = serde_json::to_vec(&table).unwrap();
        let old_hash = store.put(&bytes).unwrap();
        let recs = vec![rec(1, KIND_CHECKPOINT, &[("table", &old_hash)])];
        let got = table_from_records(&recs, &store).unwrap();
        assert_eq!(got, table);

        // Writing a new segmented checkpoint over an old one must not fail
        // and must round-trip exactly.
        let new_hash = put_segments(&store, &table, Some(&old_hash)).unwrap();
        let recs2 = vec![rec(2, KIND_CHECKPOINT, &[("table", &new_hash)])];
        let got2 = table_from_records(&recs2, &store).unwrap();
        assert_eq!(got2, table);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn segmented_checkpoint_segments_are_gc_reachable() {
        let (dir, store) = temp_store("gc-reach");
        let mut table = CellTable::default();
        for i in 0..40 {
            let name = format!("c{i}");
            table.cells.insert(
                format!("v/{name}"),
                entry("v", &name, Some(&format!("s{i}"))),
            );
        }
        let manifest = put_segments(&store, &table, None).unwrap();
        let recs = vec![rec(1, KIND_CHECKPOINT, &[("table", &manifest)])];
        let rs = sieveplate_store::gcroots::compute_roots(
            std::path::Path::new(&dir),
            &store,
            &recs,
            None,
            &[],
        )
        .unwrap();
        assert!(rs.reachable.contains(&manifest));
        assert!(rs.reachable.len() >= 2);
        let (removed, _) = store.gc(&rs.reachable).unwrap();
        assert_eq!(removed, 0);
        let got = table_from_records(&recs, &store).unwrap();
        assert_eq!(got, table);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 1.0.0 reads a checkpoint as one bare table and format 2: what it
    /// cannot read, it must be told about in FORMAT.
    #[test]
    fn a_segmented_checkpoint_marks_the_directory_first() {
        let (root, _) = temp_store("marks");
        let store = ContentStore::open(root.join("objects")).unwrap();
        let format = || {
            let b = std::fs::read(root.join("FORMAT")).ok()?;
            let f: crate::DataFormat = serde_json::from_slice(&b).unwrap();
            Some(f.format)
        };
        let mut table = CellTable::default();
        for i in 0..256 {
            let name = format!("c{i}");
            table
                .cells
                .insert(format!("v/{name}"), entry("v", &name, None));
        }
        crate::check_data_format(&root).unwrap();
        let small = put_checkpoint_table(&store, &table, None).unwrap();
        let bytes = store.get(&small).unwrap().unwrap();
        assert_eq!(serde_json::from_slice::<CellTable>(&bytes).unwrap(), table);
        assert_eq!(format(), Some(2), "an older build can read all of it");

        table
            .cells
            .insert("v/more".into(), entry("v", "more", None));
        let large = put_checkpoint_table(&store, &table, Some(&small)).unwrap();
        let bytes = store.get(&large).unwrap().unwrap();
        assert!(serde_json::from_slice::<CellTable>(&bytes).is_err());
        assert_eq!(format(), Some(3));
        let ck = rec(1, KIND_CHECKPOINT, &[("table", &large)]);
        assert_eq!(table_from_records(&[ck], &store).unwrap(), table);

        // A directory of a newer build is left alone.
        let newer = br#"{"format":99,"written_by":"9.9.9"}"#;
        std::fs::write(root.join("FORMAT"), newer).unwrap();
        assert!(put_checkpoint_table(&store, &table, None).is_err());
        assert_eq!(std::fs::read(root.join("FORMAT")).unwrap(), newer);
        let _ = std::fs::remove_dir_all(&root);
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

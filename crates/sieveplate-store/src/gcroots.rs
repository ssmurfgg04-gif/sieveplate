//! Reachability for garbage collection.
//!
//! `ContentStore::gc` deletes whatever is not in the set it is given, so the
//! set must be a SUPERSET of everything that can still be needed. This module
//! computes one conservatively, from three kinds of evidence:
//!
//! 1. **Event log**: every 64-hex string in any record attribute is a root.
//!    Exception (opt-in, `keep_snapshots = Some(n)`): `snap` attributes of
//!    `turn.ok` / `cell.evict` records only root the newest `n` per
//!    (vat, cell). The cell table replayed from the log (the CURRENT snapshot
//!    of every live cell, open 2PC rollback points, checkpoint objects) is
//!    always rooted regardless.
//! 2. **Sidecar files** under the root (replication ledger, manifests, ...),
//!    excluding event-log segments and the object tree: every 64-hex string
//!    is a root.
//! 3. **Closure**: objects reached are scanned for further 64-hex strings, to
//!    a fixpoint. This covers chunk manifests, checkpoint tables, replica
//!    bundles and outbox envelopes without this module knowing their formats;
//!    a false positive only keeps an object longer, never deletes one.
//!
//! What is NOT protected: an object referenced only by something outside
//! these three (e.g. a hash a user wrote down). Run `--dry-run` first.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::path::Path;

use crate::{ContentStore, EventLog, EventRecord, Hash, StoreError};

/// Largest object scanned for embedded hashes during closure. Larger
/// objects are not scanned (they are cell state blobs, not indexes).
const MAX_SCAN_BYTES: usize = 32 << 20;

#[derive(Debug, Default, Clone)]
pub struct RootSet {
    pub reachable: HashSet<Hash>,
    pub from_log: usize,
    pub from_sidecars: usize,
    pub from_closure: usize,
    /// Snapshot revisions released by `keep_snapshots` (log mentions that no
    /// longer root anything).
    pub snapshots_released: usize,
    pub unreadable_roots: Vec<Hash>,
}

/// Every maximal run of exactly 64 lowercase hex characters in `bytes`.
pub fn scan_hashes(bytes: &[u8], out: &mut Vec<Hash>) {
    let is_hex = |b: u8| b.is_ascii_digit() || (b'a'..=b'f').contains(&b);
    let mut i = 0;
    while i < bytes.len() {
        if is_hex(bytes[i]) {
            let start = i;
            while i < bytes.len() && is_hex(bytes[i]) {
                i += 1;
            }
            if i - start == 64 {
                out.push(String::from_utf8_lossy(&bytes[start..i]).into_owned());
            }
        } else {
            i += 1;
        }
    }
}

fn attr<'a>(r: &'a EventRecord, k: &str) -> Option<&'a str> {
    r.attrs
        .iter()
        .find(|(n, _)| n == k)
        .map(|(_, v)| v.as_str())
}

/// Compute the reachable set for the store under `root`. Needs the log's
/// records (already verified by the caller) and read access to the store.
pub fn compute_roots(
    root: &Path,
    store: &ContentStore,
    records: &[EventRecord],
    keep_snapshots: Option<usize>,
    current_table_hashes: &[Hash],
) -> Result<RootSet, StoreError> {
    let mut rs = RootSet::default();
    let mut frontier: VecDeque<Hash> = VecDeque::new();
    let add = |h: Hash, rs: &mut RootSet, kind: u8, frontier: &mut VecDeque<Hash>| {
        if rs.reachable.insert(h.clone()) {
            match kind {
                0 => rs.from_log += 1,
                1 => rs.from_sidecars += 1,
                _ => rs.from_closure += 1,
            }
            frontier.push_back(h);
        }
    };

    // Which (vat, cell) snapshot pointers are kept under keep_snapshots:
    // index of the record within each cell's snap history, counted from end.
    let mut snap_positions: BTreeMap<(String, String), Vec<usize>> = BTreeMap::new();
    if keep_snapshots.is_some() {
        for (i, r) in records.iter().enumerate() {
            if r.kind == "cell.evict_batch" {
                if let (Some(v), Some(packed)) = (attr(r, "vat"), attr(r, "cells")) {
                    for pair in packed.split(';') {
                        if let Some((c, _h)) = pair.split_once('=') {
                            snap_positions
                                .entry((v.to_string(), c.to_string()))
                                .or_default()
                                .push(i);
                        }
                    }
                }
            } else if (r.kind == "turn.ok" || r.kind == "cell.evict") && attr(r, "snap").is_some() {
                if let (Some(v), Some(c)) = (attr(r, "vat"), attr(r, "cell")) {
                    snap_positions
                        .entry((v.to_string(), c.to_string()))
                        .or_default()
                        .push(i);
                }
            }
        }
    }
    let mut released: HashSet<usize> = HashSet::new();
    if let Some(n) = keep_snapshots {
        for idxs in snap_positions.values() {
            if idxs.len() > n {
                released.extend(idxs[..idxs.len() - n].iter().copied());
            }
        }
    }

    let mut buf = Vec::new();
    for (i, r) in records.iter().enumerate() {
        for (k, v) in &r.attrs {
            buf.clear();
            scan_hashes(v.as_bytes(), &mut buf);
            if buf.is_empty() {
                continue;
            }
            // A released revision's delta-chain attrs (`base`, `delta`) are
            // released with it: a KEPT chain head still roots its whole
            // chain through the closure walk (heads embed `base`/`prev`).
            if released.contains(&i) && (k == "snap" || k == "base" || k == "delta") {
                rs.snapshots_released += buf.len();
                continue;
            }
            for h in buf.drain(..) {
                add(h, &mut rs, 0, &mut frontier);
            }
        }
    }
    for h in current_table_hashes {
        add(h.clone(), &mut rs, 0, &mut frontier);
    }

    // Sidecar files (not the object tree, not event-log segments).
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(rd) = std::fs::read_dir(&dir) else {
            continue;
        };
        for e in rd.flatten() {
            let p = e.path();
            let name = e.file_name().to_string_lossy().into_owned();
            let Ok(ft) = e.file_type() else { continue };
            if ft.is_dir() {
                if dir == root && name == "objects" {
                    continue;
                }
                stack.push(p);
            } else if ft.is_file() {
                if name.starts_with("events.jsonl") {
                    continue;
                }
                let Ok(md) = e.metadata() else { continue };
                if md.len() as usize > MAX_SCAN_BYTES {
                    continue;
                }
                if let Ok(b) = std::fs::read(&p) {
                    buf.clear();
                    scan_hashes(&b, &mut buf);
                    for h in buf.drain(..) {
                        add(h, &mut rs, 1, &mut frontier);
                    }
                }
            }
        }
    }

    // Closure over embedded hashes.
    while let Some(h) = frontier.pop_front() {
        match store.get(&h) {
            Ok(Some(bytes)) => {
                if bytes.len() <= MAX_SCAN_BYTES {
                    buf.clear();
                    scan_hashes(&bytes, &mut buf);
                    for c in buf.drain(..) {
                        add(c, &mut rs, 2, &mut frontier);
                    }
                }
            }
            Ok(None) => {} // referenced but absent: nothing to protect
            Err(_) => rs.unreadable_roots.push(h),
        }
    }
    Ok(rs)
}

/// Convenience: records from the log under `root` (read-only).
pub fn read_log(root: &Path) -> Result<Vec<EventRecord>, StoreError> {
    let p = root.join("events.jsonl");
    if p.exists() {
        EventLog::read_records(p)
    } else {
        Ok(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_record_hashes_are_gc_roots() {
        // create/destroy batches carry no `snap` pointers (unlike
        // evict_batch), so keep_snapshots counting never sees them; but
        // a hash embedded in a batch attribute (a `cas:<hash>` template,
        // a spec) is still a root via the generic attr scan.
        let dir = std::env::temp_dir().join(format!("sp-gcroots-batch-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = ContentStore::open(&dir).unwrap();
        let h = "c".repeat(64);
        let rec = |kind: &str, attrs: &[(&str, String)]| EventRecord {
            seq: 0,
            ts_ms: 0,
            kind: kind.into(),
            attrs: attrs
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
            prev: String::new(),
            hash: String::new(),
        };
        let records = vec![
            rec(
                "cell.create_batch",
                &[
                    ("vat", "core".to_string()),
                    ("cells", format!("wasmcell=cas:{h}")),
                ],
            ),
            rec(
                "cell.destroy_batch",
                &[
                    ("vat", "core".to_string()),
                    ("cells", "wasmcell".to_string()),
                ],
            ),
        ];
        let rs = compute_roots(&dir, &store, &records, Some(2), &[]).unwrap();
        assert!(rs.reachable.contains(&h), "batch hash must be a root");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn scan_finds_only_exact_64_hex_runs() {
        let h = "a".repeat(64);
        let long = "b".repeat(65);
        let s = format!("x{h}y {long} {h}");
        let mut out = Vec::new();
        scan_hashes(s.as_bytes(), &mut out);
        assert_eq!(out, vec![h.clone(), h]);
    }
}

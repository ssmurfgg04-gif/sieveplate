//! Safe event-log compaction.
//!
//! [`EventLog::compact`] deletes whole segments below `keep_from_seq` and
//! trusts its caller completely. Several readers depend on old records:
//!
//! - cell recovery replays from the newest `cells.checkpoint`;
//! - the outbox relay re-queues committed outboxes that have no
//!   `outbox.del` mark for every envelope (unacked sends);
//! - 2PC participants journal `tx.prepared` until `tx.done`/`tx.abort`;
//! - the outbox `oseq` watermark and the receiver dedup keys (`dk`) are
//!   derived from `turn.ok` records.
//!
//! [`compact_safely`] enforces all of this instead of documenting it: it
//! first writes a fresh checkpoint plus `outbox.watermark` and `dedup.seed`
//! records (so watermarks and dedup memory survive the deleted history),
//! then clamps the requested boundary with [`plan`] to
//! `min(requested, latest checkpoint seq, oldest unacked relay send,
//! oldest open tx.prepared, oldest replay-cell checkpoint)` and reports
//! which bound applied. A deterministic-replay wasm cell needs its newest
//! `cell.rckpt` and every `cell.rinput` after it; one with inputs but no
//! checkpoint yet needs all of its inputs. Timers are
//! not log-backed (the durable `TimerQueue` lives in `timers.json`), so
//! they never clamp.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use sieveplate_core::CellError;
use sieveplate_store::{ContentStore, EventLog, EventRecord};

pub const KIND_OUTBOX_WATERMARK: &str = "outbox.watermark";
pub const KIND_DEDUP_SEED: &str = "dedup.seed";

/// Stands in for the vat name in the dedup memory of process and wasm
/// cells, which the host's relay keeps for all of them together.
pub(crate) const OUT_OF_VAT: &str = "*";

/// Whose dedup memory a record adds a key (`dk`) to: every kind of record
/// that commits a turn and may name the message that caused it.
fn dedup_owner(r: &EventRecord) -> Option<&str> {
    match r.kind.as_str() {
        "turn.ok" => attr(r, "vat"),
        "cell.pstate" => Some(OUT_OF_VAT),
        k if k == REC_INPUT => Some(OUT_OF_VAT),
        _ => None,
    }
}

/// Where the messages of an outbox are.
pub(crate) enum Sends<'a> {
    /// In this object of the content store.
    Stored(&'a str),
    /// In the record itself (base64), if they are few and small.
    Here(&'a str),
}

/// Whose outbox a record commits messages to, with the messages and the
/// sequence number: a vat's, or the one that process and wasm cells share.
pub(crate) fn outbox_of(r: &EventRecord) -> Option<(&str, Sends<'_>, u64)> {
    let owner = match r.kind.as_str() {
        "turn.ok" => attr(r, "vat")?,
        "cell.pstate" => OUT_OF_VAT,
        k if k == REC_INPUT => OUT_OF_VAT,
        _ => return None,
    };
    let sends = attr(r, "outbox")
        .map(Sends::Stored)
        .or_else(|| attr(r, "sends").map(Sends::Here))?;
    Some((owner, sends, attr(r, "oseq")?.parse().ok()?))
}

/// Receiver dedup memory carried per vat (matches the boot seed cap).
pub const DEDUP_KEEP: usize = 100_000;

fn attr<'a>(r: &'a EventRecord, k: &str) -> Option<&'a str> {
    r.attrs
        .iter()
        .find(|(n, _)| n == k)
        .map(|(_, v)| v.as_str())
}

/// The boundary a compaction may use, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionPlan {
    pub requested: u64,
    /// Effective boundary: `min(requested, every limit)`.
    pub keep_from_seq: u64,
    /// Seq of the newest `cells.checkpoint`, if any.
    pub checkpoint_seq: Option<u64>,
    /// Every limit below the request, ascending: `(seq, reason)`. Empty =
    /// the request was honoured as is. The first entry is the binding one.
    pub clamps: Vec<(u64, String)>,
}

impl CompactionPlan {
    pub fn clamped(&self) -> bool {
        self.keep_from_seq < self.requested
    }
    /// Human-readable reason for the effective boundary.
    pub fn reason(&self) -> String {
        match self.clamps.first() {
            Some((_, r)) => format!("clamped to {}: {r}", self.keep_from_seq),
            None => format!("requested {} honoured", self.requested),
        }
    }
}

/// Outboxes (vat, oseq) with at least one envelope not yet marked
/// delivered, mapped to the seq of their `turn.ok` record.
pub fn unacked_outboxes(records: &[EventRecord]) -> BTreeMap<(String, u64), u64> {
    let mut outbox: BTreeMap<(String, u64), (u64, u32)> = BTreeMap::new();
    let mut marks: HashMap<(String, u64), BTreeSet<u32>> = HashMap::new();
    // Audit-only `turn_batch` records expand to synthetic `turn.ok` records
    // with no outbox attrs, so they contribute nothing here (as unbatched
    // audit records never did).
    let expanded = sieveplate_store::expand_turn_batches(records);
    for r in &expanded {
        match r.kind.as_str() {
            "outbox.del" => {
                if let (Some(vat), Some(oseq), Some(idx)) = (
                    attr(r, "vat"),
                    attr(r, "oseq").and_then(|v| v.parse::<u64>().ok()),
                    attr(r, "idx").and_then(|v| v.parse::<u32>().ok()),
                ) {
                    marks
                        .entry((vat.to_string(), oseq))
                        .or_default()
                        .insert(idx);
                }
            }
            _ => {
                if let Some((owner, _, oseq)) = outbox_of(r) {
                    // Missing/garbled `n` counts as "unknown" = never acked.
                    let n = attr(r, "n")
                        .and_then(|v| v.parse::<u32>().ok())
                        .unwrap_or(u32::MAX);
                    outbox.insert((owner.to_string(), oseq), (r.seq, n));
                }
            }
        }
    }
    outbox
        .into_iter()
        .filter(|(k, (_, n))| {
            let got = marks.get(k).map(|s| s.len() as u64).unwrap_or(0);
            got < *n as u64
        })
        .map(|(k, (seq, _))| (k, seq))
        .collect()
}

/// Compute the safe boundary for `requested` over `records`.
/// `extra_pending` are (vat, oseq) sends a live relay still holds in memory
/// (normally already visible as unacked in the log; unioned to be safe).
pub fn plan(
    records: &[EventRecord],
    requested: u64,
    extra_pending: &[(String, u64)],
) -> CompactionPlan {
    let mut limits: Vec<(u64, String)> = Vec::new();
    let first_seq = records.first().map(|r| r.seq).unwrap_or(0);

    let checkpoint_seq = records
        .iter()
        .rev()
        .find(|r| r.kind == crate::recovery::KIND_CHECKPOINT)
        .map(|r| r.seq);
    match checkpoint_seq {
        Some(s) => limits.push((s, format!("latest cells.checkpoint is seq {s}"))),
        None => limits.push((
            first_seq,
            "no cells.checkpoint record: nothing may be compacted".into(),
        )),
    }

    let unacked = unacked_outboxes(records);
    let mut oldest_send: Option<(u64, String, u64)> = None;
    for ((vat, oseq), seq) in &unacked {
        if oldest_send.as_ref().is_none_or(|(s, _, _)| seq < s) {
            oldest_send = Some((*seq, vat.clone(), *oseq));
        }
    }
    let expanded = sieveplate_store::expand_turn_batches(records);
    for (vat, oseq) in extra_pending {
        // in-memory pending whose turn.ok we cannot see: keep everything
        let seq = expanded
            .iter()
            .find(|r| outbox_of(r).is_some_and(|(v, _, s)| v == vat && s == *oseq))
            .map(|r| r.seq)
            .unwrap_or(first_seq);
        if oldest_send.as_ref().is_none_or(|(s, _, _)| seq < *s) {
            oldest_send = Some((seq, vat.clone(), *oseq));
        }
    }
    if let Some((seq, vat, oseq)) = oldest_send {
        limits.push((
            seq,
            format!("unacked relay send {vat} oseq {oseq} (turn.ok seq {seq})"),
        ));
    }

    let mut open_tx: BTreeMap<String, u64> = BTreeMap::new();
    for r in records {
        let (Some(vat), Some(cell), Some(tx)) = (attr(r, "vat"), attr(r, "cell"), attr(r, "tx"))
        else {
            continue;
        };
        let k = format!("{vat}/{cell}/{tx}");
        match r.kind.as_str() {
            "tx.prepared" => {
                open_tx.entry(k).or_insert(r.seq);
            }
            "tx.done" | "tx.abort" => {
                open_tx.remove(&k);
            }
            _ => {}
        }
    }
    if let Some((k, seq)) = open_tx.iter().min_by_key(|(_, s)| **s) {
        limits.push((
            *seq,
            format!("open tx.prepared {k} (seq {seq}) without tx.done/tx.abort"),
        ));
    }

    // Deterministic-replay wasm cells recover from their newest
    // `cell.rckpt` plus every `cell.rinput` after it. Keep each such cell's
    // newest checkpoint record (or, with none yet, its first input).
    let mut replay: BTreeMap<String, (Option<u64>, Option<u64>)> = BTreeMap::new();
    for r in records {
        let is_ckpt = r.kind == REC_CHECKPOINT;
        if !is_ckpt && r.kind != REC_INPUT {
            continue;
        }
        let (Some(vat), Some(cell)) = (attr(r, "vat"), attr(r, "cell")) else {
            continue;
        };
        let slot = replay
            .entry(format!("{vat}/{cell}"))
            .or_insert((None, None));
        if is_ckpt {
            slot.0 = Some(r.seq);
        } else if slot.1.is_none() {
            slot.1 = Some(r.seq);
        }
    }
    let oldest_replay = replay
        .iter()
        .filter_map(|(k, (ckpt, first_input))| match ckpt {
            Some(c) => Some((*c, format!("replay cell {k}: newest cell.rckpt is seq {c}"))),
            None => first_input.map(|i| {
                (
                    i,
                    format!("replay cell {k}: no cell.rckpt, first cell.rinput is seq {i}"),
                )
            }),
        })
        .min_by_key(|(s, _)| *s);
    if let Some(l) = oldest_replay {
        limits.push(l);
    }

    let keep = limits
        .iter()
        .map(|(s, _)| *s)
        .chain(std::iter::once(requested))
        .min()
        .unwrap_or(requested);
    let mut clamps: Vec<(u64, String)> =
        limits.into_iter().filter(|(s, _)| *s < requested).collect();
    clamps.sort_by_key(|(s, _)| *s);
    CompactionPlan {
        requested,
        keep_from_seq: keep,
        checkpoint_seq,
        clamps,
    }
}

/// Receiver dedup keys for `vat` (or [`OUT_OF_VAT`]) as of `records`: the newest `dedup.seed`
/// object (if any) followed by every later `turn.ok` `dk`, capped at
/// [`DEDUP_KEEP`]. Shared by boot seeding and compaction.
pub fn dedup_keys(records: &[EventRecord], store: &ContentStore, vat: &str) -> Vec<String> {
    let seed_idx = records
        .iter()
        .rposition(|r| r.kind == KIND_DEDUP_SEED && attr(r, "vat") == Some(vat));
    let mut keys: Vec<String> = Vec::new();
    let tail = match seed_idx {
        Some(i) => {
            if let Some(h) = attr(&records[i], "keys") {
                match store.get(h) {
                    Ok(Some(b)) => {
                        keys = serde_json::from_slice(&b).unwrap_or_default();
                    }
                    other => tracing::warn!(vat, keys = h, ?other, "dedup.seed object unreadable"),
                }
            }
            &records[i + 1..]
        }
        None => records,
    };
    keys.extend(
        tail.iter()
            .filter(|r| dedup_owner(r) == Some(vat))
            .filter_map(|r| attr(r, "dk").map(str::to_string)),
    );
    if keys.len() > DEDUP_KEEP {
        keys.drain(..keys.len() - DEDUP_KEEP);
    }
    keys
}

/// Highest durable outbox `oseq` per vat (from the records that commit an
/// outbox and carried `outbox.watermark` records).
pub fn outbox_watermarks(records: &[EventRecord]) -> BTreeMap<String, u64> {
    let mut out: BTreeMap<String, u64> = BTreeMap::new();
    for r in records {
        let mark = match r.kind.as_str() {
            KIND_OUTBOX_WATERMARK => (|| Some((attr(r, "vat")?, attr(r, "oseq")?.parse().ok()?)))(),
            _ => outbox_of(r).map(|(owner, _, oseq)| (owner, oseq)),
        };
        if let Some((vat, oseq)) = mark {
            let oseq: u64 = oseq;
            let slot = out.entry(vat.to_string()).or_insert(0);
            *slot = (*slot).max(oseq);
        }
    }
    out
}

/// What [`compact_safely`] did.
#[cfg(feature = "wasm")]
use crate::wasm_replay::{REC_CHECKPOINT, REC_INPUT};
#[cfg(not(feature = "wasm"))]
const REC_INPUT: &str = "cell.rinput";
#[cfg(not(feature = "wasm"))]
const REC_CHECKPOINT: &str = "cell.rckpt";

#[derive(Debug, Clone)]
pub struct CompactionReport {
    pub plan: CompactionPlan,
    pub checkpoint_table: String,
    pub segments_deleted: u64,
    pub records_before: usize,
    pub records_after: usize,
}

/// Checkpoint, carry watermarks + dedup memory forward, clamp, compact.
/// Works for a live host (pass its relay's in-memory pending sends) and
/// offline (`sieve store compact`, which holds the log open exclusively).
pub fn compact_safely(
    log: &EventLog,
    store: &ContentStore,
    requested: u64,
    extra_pending: &[(String, u64)],
) -> Result<CompactionReport, CellError> {
    let records = log.records()?;
    let records_before = records.len();

    // 1. fresh checkpoint of the cell table (durable before its record).
    let table = crate::recovery::table_from_records(&records, store)?;
    let bytes =
        serde_json::to_vec(&table).map_err(|e| CellError::Store(format!("table encode: {e}")))?;
    let table_hash = store.put(&bytes)?;
    log.append(
        crate::recovery::KIND_CHECKPOINT,
        vec![("table".into(), table_hash.clone())],
    )?;

    // 2. carry state derived from history the compaction may delete.
    for (vat, oseq) in outbox_watermarks(&records) {
        log.append(
            KIND_OUTBOX_WATERMARK,
            vec![("vat".into(), vat), ("oseq".into(), oseq.to_string())],
        )?;
    }
    let mut vats: BTreeSet<String> = BTreeSet::new();
    for r in &records {
        let owner = match r.kind.as_str() {
            KIND_DEDUP_SEED => attr(r, "vat"),
            _ => dedup_owner(r).filter(|_| attr(r, "dk").is_some()),
        };
        if let Some(v) = owner {
            vats.insert(v.to_string());
        }
    }
    for vat in vats {
        let keys = dedup_keys(&records, store, &vat);
        let json = serde_json::to_vec(&keys)
            .map_err(|e| CellError::Store(format!("dedup encode: {e}")))?;
        let h = store.put(&json)?;
        log.append(
            KIND_DEDUP_SEED,
            vec![("vat".into(), vat), ("keys".into(), h)],
        )?;
    }
    log.flush()?;

    // 3. clamp against the log as it now stands, then compact.
    let records = log.records()?;
    let plan = plan(&records, requested, extra_pending);
    let segments_deleted = log.compact(plan.keep_from_seq)?;
    let records_after = log.records()?.len();
    Ok(CompactionReport {
        plan,
        checkpoint_table: table_hash,
        segments_deleted,
        records_before,
        records_after,
    })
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

    #[test]
    fn plan_clamps_to_checkpoint_relay_and_tx() {
        let recs = vec![
            rec(
                1,
                "turn.ok",
                &[("vat", "core"), ("outbox", "h"), ("oseq", "1"), ("n", "2")],
            ),
            rec(
                2,
                "outbox.del",
                &[("vat", "core"), ("oseq", "1"), ("idx", "0")],
            ),
            rec(
                3,
                "turn.ok",
                &[("vat", "core"), ("outbox", "h"), ("oseq", "2"), ("n", "1")],
            ),
            rec(
                4,
                "outbox.del",
                &[("vat", "core"), ("oseq", "2"), ("idx", "0")],
            ),
            rec(
                5,
                "tx.prepared",
                &[
                    ("vat", "core"),
                    ("cell", "a"),
                    ("tx", "t1"),
                    ("rollback", "r"),
                ],
            ),
            rec(6, "cells.checkpoint", &[("table", "x")]),
            rec(7, "turn.ok", &[]),
        ];
        // oseq 1 has one of two envelopes acked: pending at seq 1
        let p = plan(&recs, 100, &[]);
        assert_eq!(p.keep_from_seq, 1);
        assert!(p.clamps[0].1.contains("unacked relay send"), "{p:?}");
        // ack the second envelope: tx at seq 5 binds
        let mut r2 = recs.clone();
        r2.push(rec(
            8,
            "outbox.del",
            &[("vat", "core"), ("oseq", "1"), ("idx", "1")],
        ));
        let p = plan(&r2, 100, &[]);
        assert_eq!(p.keep_from_seq, 5);
        assert!(p.clamps[0].1.contains("tx.prepared"));
        // close the tx: the checkpoint binds
        r2.push(rec(
            9,
            "tx.done",
            &[("vat", "core"), ("cell", "a"), ("tx", "t1")],
        ));
        let p = plan(&r2, 100, &[]);
        assert_eq!(p.keep_from_seq, 6);
        assert!(p.clamps[0].1.contains("checkpoint"));
        // a request below every limit is honoured
        let p = plan(&r2, 3, &[]);
        assert_eq!(p.keep_from_seq, 3);
        assert!(!p.clamped());
        // no checkpoint at all: nothing compactable
        let p = plan(&recs[..5], 100, &[]);
        assert_eq!(p.keep_from_seq, 1);
    }

    #[test]
    fn plan_clamps_to_replay_checkpoints() {
        let inp = |seq, cell: &'static str| rec(seq, REC_INPUT, &[("vat", "core"), ("cell", cell)]);
        let ck =
            |seq, cell: &'static str| rec(seq, REC_CHECKPOINT, &[("vat", "core"), ("cell", cell)]);
        let mut recs = vec![
            inp(1, "a"),
            ck(2, "a"),
            inp(3, "a"),
            ck(4, "a"),
            inp(5, "a"),
            rec(6, "cells.checkpoint", &[("table", "x")]),
        ];
        // newest checkpoint of cell a binds (not the older one at 2)
        let p = plan(&recs, 100, &[]);
        assert_eq!(p.keep_from_seq, 4, "{p:?}");
        assert!(p.clamps[0].1.contains("cell.rckpt"), "{p:?}");
        // a cell with inputs but no checkpoint keeps all of its inputs
        recs.push(inp(7, "b"));
        recs.push(inp(8, "b"));
        recs.push(rec(9, "cells.checkpoint", &[("table", "y")]));
        let p = plan(&recs, 100, &[]);
        assert_eq!(p.keep_from_seq, 4, "{p:?}");
        recs.insert(0, inp(0, "b"));
        let p = plan(&recs, 100, &[]);
        assert_eq!(p.keep_from_seq, 0, "{p:?}");
        assert!(p.clamps[0].1.contains("no cell.rckpt"), "{p:?}");
        // other cells' records never clamp
        let p = plan(
            &[rec(1, "turn.ok", &[]), rec(2, "cells.checkpoint", &[])],
            100,
            &[],
        );
        assert_eq!(p.keep_from_seq, 2);
    }
}

//! The save log of a node session: how many cells' saves become durable with
//! one or two bucket writes.
//!
//! A [`Save`] is the whole state of one cell. Saves are committed by the
//! conditional write that also renews the node's session
//! ([`crate::session`]), so a save commits exactly if the node still owned
//! its cells at that moment:
//!
//! * a small batch travels **inside** the session record (one bucket write);
//! * a larger one is written first as an immutable **pack**
//!   (`pack/<node>/<sid>/<n>`) that the record then names (two writes).
//!
//! Every record is complete on its own: record plus named packs hold the
//! newest committed state of every cell that is not yet in its ordinary
//! checkpoint (`ckpt/<id>`). A cell that has gone quiet is **folded** into
//! that checkpoint in the background and drops out of the log. When a node
//! dies, whoever ends its session folds what is left, and from there on
//! takeover works from ordinary checkpoints only.
//!
//! This module is the bookkeeping, without any I/O.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use sha2::{Digest, Sha256};

use crate::fencing::FenceError;

/// The whole state of one cell, as saved by one incarnation of its owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Save {
    pub id: String,
    pub incarnation: u64,
    /// Order of saves within one session (later is newer).
    pub version: u64,
    pub bytes: Arc<[u8]>,
}

const PACK_MAGIC: &[u8; 4] = b"SVP1";

/// Encode saves: magic, count, entries, SHA-256 of all of it.
pub fn encode_saves<'a>(saves: impl ExactSizeIterator<Item = &'a Save>) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(PACK_MAGIC);
    out.extend_from_slice(&(saves.len() as u32).to_le_bytes());
    for s in saves {
        out.extend_from_slice(&(s.id.len() as u32).to_le_bytes());
        out.extend_from_slice(s.id.as_bytes());
        out.extend_from_slice(&s.incarnation.to_le_bytes());
        out.extend_from_slice(&s.version.to_le_bytes());
        out.extend_from_slice(&(s.bytes.len() as u64).to_le_bytes());
        out.extend_from_slice(&s.bytes);
    }
    let sum = Sha256::digest(&out);
    out.extend_from_slice(&sum);
    out
}

/// Inverse of [`encode_saves`]; any damage is an error, never a partial list.
pub fn decode_saves(b: &[u8]) -> Result<Vec<Save>, FenceError> {
    let bad = |m: &str| FenceError::Codec(format!("save pack: {m}"));
    if b.len() < 8 + 32 || &b[..4] != PACK_MAGIC {
        return Err(bad("not a pack"));
    }
    let (body, sum) = b.split_at(b.len() - 32);
    if Sha256::digest(body).as_slice() != sum {
        return Err(bad("checksum mismatch"));
    }
    let mut p = &body[4..];
    fn take<'a>(p: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
        if p.len() < n {
            return None;
        }
        let (a, rest) = p.split_at(n);
        *p = rest;
        Some(a)
    }
    let mut read = || -> Option<Vec<Save>> {
        let u32_ = |b: &[u8]| u32::from_le_bytes(b.try_into().unwrap()) as usize;
        let u64_ = |b: &[u8]| u64::from_le_bytes(b.try_into().unwrap());
        let n = u32_(take(&mut p, 4)?);
        let mut out = Vec::with_capacity(n.min(65_536));
        for _ in 0..n {
            let l = u32_(take(&mut p, 4)?);
            let id = String::from_utf8(take(&mut p, l)?.to_vec()).ok()?;
            let incarnation = u64_(take(&mut p, 8)?);
            let version = u64_(take(&mut p, 8)?);
            let l = usize::try_from(u64_(take(&mut p, 8)?)).ok()?;
            out.push(Save {
                id,
                incarnation,
                version,
                bytes: Arc::from(take(&mut p, l)?),
            });
        }
        p.is_empty().then_some(out)
    };
    read().ok_or_else(|| bad("truncated"))
}

/// Keep the newest save of every cell.
pub fn newest(saves: impl IntoIterator<Item = Save>) -> HashMap<String, Save> {
    let mut m: HashMap<String, Save> = HashMap::new();
    for s in saves {
        match m.get(&s.id) {
            Some(have) if have.version >= s.version => {}
            _ => {
                m.insert(s.id.clone(), s);
            }
        }
    }
    m
}

/// A batch up to this size travels inside the session record.
pub const INLINE_MAX: usize = 64 * 1024;
/// With this many packs the older half is given up: what is still current in
/// it moves into the next pack.
const MAX_PACKS: usize = 16;
/// A cell not saved for this many commits is folded into its checkpoint.
const COLD_AFTER: u64 = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Loc {
    /// Held by the replica only; goes out with the next commit.
    Replica,
    /// In the session record itself.
    Inline,
    Pack(u64),
}

#[derive(Debug, Clone)]
struct Entry {
    save: Save,
    loc: Loc,
    /// Commit number of its last change.
    touched: u64,
    /// Its ordinary checkpoint holds this version too.
    folded: bool,
}

/// What one commit writes.
#[derive(Debug, Clone, Default)]
pub(crate) struct Plan {
    /// Saves for the session record.
    pub inline: Vec<Save>,
    /// `(number, saves)` of a new pack to write first.
    pub pack: Option<(u64, Vec<Save>)>,
    /// Packs the new record names.
    pub packs: Vec<u64>,
    /// Packs it no longer names: to be deleted afterwards.
    pub dropped: Vec<u64>,
    /// Folded entries that leave the log with this commit.
    forget: Vec<(String, u64)>,
    commit: u64,
}

/// Owner-side view of what the log holds.
#[derive(Debug, Default)]
pub(crate) struct SaveLog {
    cells: HashMap<String, Entry>,
    packs: BTreeSet<u64>,
    next_pack: u64,
    next_version: u64,
    commits: u64,
}

impl SaveLog {
    pub fn next_version(&mut self) -> u64 {
        self.next_version += 1;
        self.next_version
    }

    /// The version numbered last.
    pub fn last_version(&self) -> u64 {
        self.next_version
    }

    /// Is there anything the bucket does not have yet?
    pub fn has_unsent(&self) -> bool {
        self.cells.values().any(|e| e.loc == Loc::Replica)
    }

    /// Newest version of any save the bucket has, such that it has every
    /// save up to it (the replica may drop those).
    pub fn sent_through(&self) -> u64 {
        self.cells
            .values()
            .filter(|e| e.loc == Loc::Replica)
            .map(|e| e.save.version - 1)
            .min()
            .unwrap_or(self.next_version)
    }

    /// The replica has these saves on disk: they count as saved, and the
    /// next commit takes them along.
    pub fn replicated(&mut self, saves: Vec<Save>) {
        for save in saves {
            self.cells.insert(
                save.id.clone(),
                Entry {
                    touched: self.commits,
                    save,
                    loc: Loc::Replica,
                    folded: false,
                },
            );
        }
    }

    /// Lay out the next record so that it holds `batch` and everything else
    /// not yet in an ordinary checkpoint. Changes nothing: the same log
    /// planned again after a failed write gives an equivalent record.
    pub fn plan(&mut self, batch: &[Save]) -> Plan {
        let in_batch: std::collections::HashSet<&str> =
            batch.iter().map(|s| s.id.as_str()).collect();
        let current = || {
            self.cells
                .values()
                .filter(|e| !e.folded && !in_batch.contains(e.save.id.as_str()))
        };
        // Give up a run of the oldest packs: those nothing current is in,
        // and the older half when there are too many.
        let needed = current().filter_map(|e| match e.loc {
            Loc::Pack(n) => Some(n),
            _ => None,
        });
        let mut keep_from = needed.min().unwrap_or(u64::MAX);
        if self.packs.len() >= MAX_PACKS {
            let half = *self.packs.iter().nth(MAX_PACKS / 2).expect("16 packs");
            keep_from = keep_from.max(half);
        }
        let moving: Vec<Save> = batch
            .iter()
            .cloned()
            .chain(
                current()
                    .filter(|e| match e.loc {
                        Loc::Pack(n) => n < keep_from,
                        _ => true,
                    })
                    .map(|e| e.save.clone()),
            )
            .collect();
        let mut packs: Vec<u64> = self.packs.range(keep_from..).copied().collect();
        let dropped: Vec<u64> = self.packs.range(..keep_from).copied().collect();
        let size: usize = moving.iter().map(|s| s.bytes.len() + s.id.len() + 28).sum();
        let (inline, pack) = if size <= INLINE_MAX {
            (moving, None)
        } else {
            // A number is used once, even if the write behind it fails.
            let n = self.next_pack;
            self.next_pack += 1;
            packs.push(n);
            (Vec::new(), Some((n, moving)))
        };
        Plan {
            inline,
            pack,
            packs,
            dropped,
            forget: self
                .cells
                .values()
                .filter(|e| e.folded)
                .map(|e| (e.save.id.clone(), e.save.version))
                .collect(),
            commit: self.commits + 1,
        }
    }

    /// The record of `plan` (built for `batch`) was written.
    pub fn landed(&mut self, plan: &Plan, batch: &[Save]) {
        self.commits = plan.commit;
        for (id, version) in &plan.forget {
            if self
                .cells
                .get(id)
                .is_some_and(|e| e.folded && e.save.version == *version)
            {
                self.cells.remove(id);
            }
        }
        let fresh: std::collections::HashSet<u64> = batch.iter().map(|s| s.version).collect();
        let (loc, moved) = match &plan.pack {
            Some((n, v)) => (Loc::Pack(*n), v),
            None => (Loc::Inline, &plan.inline),
        };
        for s in moved {
            let new = fresh.contains(&s.version);
            match self.cells.get_mut(&s.id) {
                // A newer save reached the replica meanwhile.
                Some(e) if e.save.version > s.version => {}
                Some(e) if e.save.version == s.version => {
                    if e.loc == Loc::Replica {
                        e.touched = plan.commit;
                    }
                    e.loc = loc;
                }
                _ if new => {
                    self.cells.insert(
                        s.id.clone(),
                        Entry {
                            save: s.clone(),
                            loc,
                            touched: plan.commit,
                            folded: false,
                        },
                    );
                }
                // Folded and forgotten meanwhile.
                _ => {}
            }
        }
        self.packs = plan.packs.iter().copied().collect();
    }

    /// Committed saves to write to their ordinary checkpoints: those of
    /// cells that went quiet, or all of them (`everything`).
    pub fn to_fold(&self, everything: bool, max: usize) -> Vec<Save> {
        let mut v: Vec<&Entry> = self
            .cells
            .values()
            .filter(|e| {
                !e.folded
                    && e.loc != Loc::Replica
                    && (everything || self.commits.saturating_sub(e.touched) >= COLD_AFTER)
            })
            .collect();
        v.sort_by_key(|e| e.touched);
        v.into_iter().take(max).map(|e| e.save.clone()).collect()
    }

    /// The ordinary checkpoint of `id` holds `version` (or the cell has a
    /// newer owner): it may leave the log.
    pub fn folded(&mut self, id: &str, version: u64) {
        if let Some(e) = self.cells.get_mut(id) {
            if e.save.version == version && e.loc != Loc::Replica {
                e.folded = true;
            }
        }
    }

    /// Newest acknowledged save of one cell under `incarnation`, if it is
    /// not in its ordinary checkpoint yet.
    pub fn unfolded(&self, id: &str, incarnation: u64) -> Option<Save> {
        self.cells
            .get(id)
            .filter(|e| !e.folded && e.save.incarnation == incarnation)
            .map(|e| e.save.clone())
    }

    /// The ordinary checkpoint of `id` was just brought up to `version`.
    pub fn settled(&mut self, id: &str, version: u64) {
        if let Some(e) = self.cells.get_mut(id) {
            if e.save.version == version {
                if e.loc == Loc::Replica {
                    self.cells.remove(id);
                } else {
                    e.folded = true;
                }
            }
        }
    }

    /// The cell was given up; its ordinary checkpoint is current.
    pub fn drop_cell(&mut self, id: &str) {
        if let Some(e) = self.cells.get_mut(id) {
            if e.loc == Loc::Replica {
                self.cells.remove(id);
            } else {
                e.folded = true;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn save(log: &mut SaveLog, id: &str, len: usize) -> Save {
        let version = log.next_version();
        let mut b = vec![version as u8; len.max(8)];
        b[..8].copy_from_slice(&version.to_le_bytes());
        Save {
            id: id.into(),
            incarnation: 1,
            version,
            bytes: b.into(),
        }
    }

    #[test]
    fn packs_round_trip_and_damage_is_noticed() {
        let mut l = SaveLog::default();
        let v = vec![save(&mut l, "a/x", 10), save(&mut l, "a/y", 5000)];
        let mut b = encode_saves(v.iter());
        assert_eq!(decode_saves(&b).unwrap(), v);
        assert!(decode_saves(&encode_saves([].iter())).unwrap().is_empty());
        for cut in [0, 3, 39, b.len() - 1] {
            assert!(decode_saves(&b[..cut]).is_err());
        }
        b[100] ^= 1;
        assert!(decode_saves(&b).is_err());
    }

    /// Random saves, replica acks, failed and landed commits and folds: after
    /// every landed commit, record + packs + checkpoints + replica give back
    /// exactly the newest acknowledged save of every cell.
    #[test]
    fn a_reader_always_recovers_the_newest_acknowledged_save() {
        for seed in 1..=60u64 {
            let mut rng = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            let mut roll = |n: u64| {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                rng % n
            };
            let big = seed % 3 == 0;
            let mut log = SaveLog::default();
            let mut acked: HashMap<String, u64> = HashMap::new();
            let mut blobs: HashMap<u64, Vec<Save>> = HashMap::new();
            let mut record = Plan::default();
            let mut ckpt: HashMap<String, u64> = HashMap::new();
            let mut replica: HashMap<String, Save> = HashMap::new();
            for _ in 0..400 {
                let mut ids: BTreeSet<u64> = BTreeSet::new();
                for _ in 0..roll(5) {
                    ids.insert(if roll(4) == 0 { roll(40) } else { roll(4) });
                }
                let len = if big {
                    3000 + roll(30_000) as usize
                } else {
                    64
                };
                let batch: Vec<Save> = ids
                    .iter()
                    .map(|i| save(&mut log, &format!("c{i}"), len))
                    .collect();
                if roll(3) == 0 {
                    for s in &batch {
                        replica.insert(s.id.clone(), s.clone());
                        acked.insert(s.id.clone(), s.version);
                    }
                    log.replicated(batch);
                } else {
                    let plan = log.plan(&batch);
                    if let Some((n, v)) = &plan.pack {
                        assert!(blobs.insert(*n, v.clone()).is_none(), "pack reused");
                    }
                    if roll(5) == 0 {
                        continue; // the write failed; nothing acknowledged
                    }
                    log.landed(&plan, &batch);
                    for s in &batch {
                        acked.insert(s.id.clone(), s.version);
                    }
                    for n in &plan.dropped {
                        blobs.remove(n);
                    }
                    record = plan;
                    assert!(record.packs.len() <= MAX_PACKS + 1);
                }
                if roll(2) == 0 {
                    for s in log.to_fold(roll(20) == 0, 3) {
                        // A checkpoint write replaces what is there.
                        ckpt.insert(s.id.clone(), s.version);
                        if roll(4) != 0 {
                            log.folded(&s.id, s.version);
                        }
                    }
                }
                let logged = newest(
                    record
                        .packs
                        .iter()
                        .flat_map(|n| blobs[n].clone())
                        .chain(record.inline.iter().cloned())
                        .chain(replica.values().cloned()),
                );
                // Draining overwrites the checkpoint with the logged save.
                for (id, v) in &acked {
                    let got = logged.get(id).map(|s| s.version).or(ckpt.get(id).copied());
                    assert!(
                        got >= Some(*v),
                        "seed {seed}: {id} acked {v}, recovered {got:?}"
                    );
                }
                // What the bucket has, the replica may drop.
                if roll(3) == 0 {
                    let through = log.sent_through();
                    replica.retain(|_, s| s.version > through);
                }
            }
        }
    }
}

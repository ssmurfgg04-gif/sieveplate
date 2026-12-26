//! The save log of a node session: how many cells' saves become durable with
//! one or two bucket writes.
//!
//! A [`Save`] is the state of one cell after some turn. Saves are committed
//! by the conditional write that also renews the node's session
//! ([`crate::session`]), so a save commits exactly if the node still owned
//! its cells at that moment.
//!
//! What is written of a save is a [`Part`]: the whole state, or, for a
//! larger state of which little changed, only the difference to the cell's
//! save before ([`crate::bytepatch`]). A cell's parts form a chain that
//! starts from a whole state in the log or from the save that its ordinary
//! checkpoint (`ckpt/<id>`) holds.
//!
//! * a small batch travels **inside** the session record (one bucket write);
//! * a larger one is written first as an immutable **pack**
//!   (`pack/<node>/<sid>/<n>`) that the record then names (two writes).
//!
//! Every record is complete on its own: record, named packs and ordinary
//! checkpoints together give the newest committed state of every cell. A
//! cell that has gone quiet, or whose chain has grown long, is **folded**
//! into its checkpoint in the background and its parts drop out of the log.
//! When a node dies, whoever ends its session folds what is left, and from
//! there on takeover works from ordinary checkpoints only.
//!
//! This module is the bookkeeping, without any I/O.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

use crate::bytepatch;
use crate::fencing::FenceError;

/// The state of one cell, as saved by one incarnation of its owner.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Save {
    pub id: String,
    pub incarnation: u64,
    /// Order of saves within one session (later is newer), from 1.
    pub version: u64,
    /// The whole state.
    pub bytes: Arc<[u8]>,
    /// How it follows from the cell's save before, if that takes less to
    /// write down than the whole.
    pub follows: Option<Follows>,
}

/// See [`Save::follows`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Follows {
    /// Version of the save before.
    pub from: u64,
    pub patch: Arc<[u8]>,
}

impl Save {
    pub fn whole(id: &str, incarnation: u64, version: u64, bytes: impl Into<Arc<[u8]>>) -> Self {
        Self {
            id: id.to_string(),
            incarnation,
            version,
            bytes: bytes.into(),
            follows: None,
        }
    }

    /// What is written of it.
    pub fn part(&self) -> Part {
        let (from, body) = match &self.follows {
            Some(f) => (Some(f.from), f.patch.clone()),
            None => (None, self.bytes.clone()),
        };
        Part {
            id: self.id.clone(),
            incarnation: self.incarnation,
            version: self.version,
            from,
            body,
        }
    }
}

/// A save as it is stored: whole, or as a patch on an earlier one.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Part {
    pub id: String,
    pub incarnation: u64,
    pub version: u64,
    /// The save that `body` is a patch on; `None`: it is the whole state.
    pub from: Option<u64>,
    pub body: Arc<[u8]>,
}

/// What a part takes besides its body and the cell's name.
const PART_OVERHEAD: usize = 36;

impl Part {
    fn size(&self) -> usize {
        self.body.len() + self.id.len() + PART_OVERHEAD
    }
}

const PACK_MAGIC: &[u8; 4] = b"SVP2";
/// Written by builds that knew whole states only.
const PACK_MAGIC_1: &[u8; 4] = b"SVP1";

/// Encode parts: magic, count, entries, SHA-256 of all of it.
pub fn encode_parts<'a>(parts: impl ExactSizeIterator<Item = &'a Part>) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(PACK_MAGIC);
    out.extend_from_slice(&(parts.len() as u32).to_le_bytes());
    for s in parts {
        out.extend_from_slice(&(s.id.len() as u32).to_le_bytes());
        out.extend_from_slice(s.id.as_bytes());
        out.extend_from_slice(&s.incarnation.to_le_bytes());
        out.extend_from_slice(&s.version.to_le_bytes());
        out.extend_from_slice(&s.from.unwrap_or(0).to_le_bytes());
        out.extend_from_slice(&(s.body.len() as u64).to_le_bytes());
        out.extend_from_slice(&s.body);
    }
    let sum = Sha256::digest(&out);
    out.extend_from_slice(&sum);
    out
}

/// Inverse of [`encode_parts`]; any damage is an error, never a partial list.
pub fn decode_parts(b: &[u8]) -> Result<Vec<Part>, FenceError> {
    let bad = |m: &str| FenceError::Codec(format!("save pack: {m}"));
    let patches = match b.get(..4) {
        Some(m) if m == PACK_MAGIC => true,
        Some(m) if m == PACK_MAGIC_1 => false,
        _ => return Err(bad("not a pack")),
    };
    if b.len() < 8 + 32 {
        return Err(bad("not a pack"));
    }
    let (body, sum) = b.split_at(b.len() - 32);
    if Sha256::digest(body).as_slice() != sum {
        return Err(bad("checksum mismatch"));
    }
    let mut p = &body[4..];
    fn take<'a>(p: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
        let (a, rest) = p.split_at_checked(n)?;
        *p = rest;
        Some(a)
    }
    let mut read = || -> Option<Vec<Part>> {
        let u32_ = |b: &[u8]| u32::from_le_bytes(b.try_into().unwrap()) as usize;
        let u64_ = |b: &[u8]| u64::from_le_bytes(b.try_into().unwrap());
        let n = u32_(take(&mut p, 4)?);
        let mut out = Vec::with_capacity(n.min(65_536));
        for _ in 0..n {
            let l = u32_(take(&mut p, 4)?);
            let id = String::from_utf8(take(&mut p, l)?.to_vec()).ok()?;
            let incarnation = u64_(take(&mut p, 8)?);
            let version = u64_(take(&mut p, 8)?);
            let from = if patches { u64_(take(&mut p, 8)?) } else { 0 };
            let l = usize::try_from(u64_(take(&mut p, 8)?)).ok()?;
            out.push(Part {
                id,
                incarnation,
                version,
                from: (from > 0).then_some(from),
                body: Arc::from(take(&mut p, l)?),
            });
        }
        p.is_empty().then_some(out)
    };
    read().ok_or_else(|| bad("truncated"))
}

/// Everything stored about one cell's newest save, collected from wherever
/// parts of it are.
#[derive(Debug, Clone)]
pub struct History {
    pub id: String,
    pub incarnation: u64,
    /// The newest save.
    pub version: u64,
    parts: HashMap<u64, Part>,
}

/// How to get to a cell's newest save.
#[derive(Debug)]
pub(crate) struct Steps {
    /// From this whole state; `None`: from the save asked about.
    pub whole: Option<Arc<[u8]>>,
    /// By these patches, in this order.
    pub patches: Vec<Arc<[u8]>>,
}

impl History {
    /// The newest save of every cell in `parts`. Of a cell that changed
    /// hands within the session only the last incarnation counts.
    pub fn collect(parts: impl IntoIterator<Item = Part>) -> Vec<History> {
        let mut m: HashMap<String, History> = HashMap::new();
        for p in parts {
            let h = m.entry(p.id.clone()).or_insert_with(|| History {
                id: p.id.clone(),
                incarnation: p.incarnation,
                version: p.version,
                parts: HashMap::new(),
            });
            if p.version > h.version {
                (h.version, h.incarnation) = (p.version, p.incarnation);
            }
            h.parts.insert(p.version, p);
        }
        m.into_values().collect()
    }

    /// The way to the newest save from save `have` of the same incarnation
    /// (which the ordinary checkpoint holds), or else from a whole state.
    /// `None`: a part is missing.
    pub(crate) fn steps(&self, have: Option<u64>) -> Option<Steps> {
        let mut patches = Vec::new();
        let mut at = self.version;
        let whole = loop {
            if Some(at) == have {
                break None;
            }
            let p = self
                .parts
                .get(&at)
                .filter(|p| p.incarnation == self.incarnation)?;
            match p.from {
                None => break Some(p.body.clone()),
                // (Always backwards, so this ends.)
                Some(from) if from < at => {
                    patches.push(p.body.clone());
                    at = from;
                }
                Some(_) => return None,
            }
        };
        patches.reverse();
        Some(Steps { whole, patches })
    }
}

/// Apply patches in order.
pub(crate) fn follow(
    whole: &[u8],
    patches: impl IntoIterator<Item = impl AsRef<[u8]>>,
) -> Result<Vec<u8>, FenceError> {
    let mut b = whole.to_vec();
    for p in patches {
        b = bytepatch::apply(&b, p.as_ref()).map_err(|e| FenceError::Codec(e.to_string()))?;
    }
    Ok(b)
}

/// A batch up to this size travels inside the session record.
pub const INLINE_MAX: usize = 64 * 1024;
/// With this many packs the older half is given up: what is still current in
/// it moves into the next pack.
const MAX_PACKS: usize = 16;
/// A cell not saved for this long is folded into its checkpoint. Long enough
/// that a cell saved every second or so stays in the log (a fold costs two
/// or three bucket operations of its own), short enough that a takeover
/// finds few cells to fold.
pub(crate) const COLD_AFTER: Duration = Duration::from_secs(3);
/// A smaller state is always saved whole. (It stays in the session record
/// until its cell is quiet, so patches would only come on top of it.)
const PATCH_FROM: usize = HOT_FOLD.0;
/// A larger state that is saved all the time is folded once its patches add
/// up to an eighth of it (but no less than this, and no more than that).
const HOT_FOLD: (usize, usize) = (16 * 1024, 256 * 1024);
/// Or once there are this many of them.
const HOT_PARTS: usize = 1000;
/// The states of cells that have left the log are kept to compare their next
/// save with, up to this many bytes in all.
const RESTING_BYTES: usize = 64 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Loc {
    /// Held by the replica only; goes out with the next commit.
    Replica,
    /// In the session record itself.
    Inline,
    Pack(u64),
}

#[derive(Debug, Clone)]
struct Logged {
    part: Part,
    loc: Loc,
}

#[derive(Debug, Clone)]
struct Entry {
    /// The cell's last save.
    save: Save,
    /// The chain that leads to it, oldest first. Its first part is a whole
    /// state or follows the save that the ordinary checkpoint holds; empty:
    /// the checkpoint holds the last save itself.
    chain: Vec<Logged>,
    /// Bytes of the patches in it.
    patched: usize,
    /// When it was last saved.
    touched: Instant,
}

impl Entry {
    /// Saved all the time, and it is time to fold it nevertheless.
    fn hot(&self) -> bool {
        let len = self.save.bytes.len();
        len >= HOT_FOLD.0
            && self.patched > 0
            && (self.chain[0].part.from.is_none()
                || self.chain.len() > HOT_PARTS
                || self.patched >= (len / 8).clamp(HOT_FOLD.0, HOT_FOLD.1))
    }
}

/// Bytes of a part if it is a patch.
fn patch_size(p: &Part) -> usize {
    p.from.map_or(0, |_| p.size())
}

/// A save to be written to its cell's ordinary checkpoint.
#[derive(Debug, Clone)]
pub(crate) struct Fold {
    pub save: Save,
    /// The parts that lead to it.
    pub history: History,
}

/// What one commit writes.
#[derive(Debug, Clone, Default)]
pub(crate) struct Plan {
    /// Parts for the session record.
    pub inline: Vec<Part>,
    /// `(number, parts)` of a new pack to write first.
    pub pack: Option<(u64, Vec<Part>)>,
    /// Packs the new record names.
    pub packs: Vec<u64>,
    /// Packs it no longer names: to be deleted afterwards.
    pub dropped: Vec<u64>,
}

/// Owner-side view of what the log holds.
#[derive(Debug, Default)]
pub(crate) struct SaveLog {
    cells: HashMap<String, Entry>,
    packs: BTreeSet<u64>,
    next_pack: u64,
    next_version: u64,
    /// Cells whose states had little in common, saved whole without looking
    /// for this many times more, and how often that has happened in a row.
    unlike: HashMap<String, (u32, u32)>,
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

    /// The save to compare the next state of a cell with (`len` bytes of
    /// it): its version and state. `None`: the next one is saved whole.
    pub fn compare_with(
        &mut self,
        id: &str,
        incarnation: u64,
        len: usize,
    ) -> Option<(u64, Arc<[u8]>)> {
        if len < PATCH_FROM {
            return None;
        }
        if let Some((skip, _)) = self.unlike.get_mut(id).filter(|(skip, _)| *skip > 0) {
            *skip -= 1;
            return None;
        }
        let e = self.cells.get(id)?;
        // (Folding has not kept up: a whole state is a fresh start.)
        (e.save.incarnation == incarnation && e.patched <= len)
            .then(|| (e.save.version, e.save.bytes.clone()))
    }

    /// Whether a comparison was of use.
    pub fn compared(&mut self, id: &str, alike: bool) {
        if alike {
            self.unlike.remove(id);
        } else {
            let (skip, times) = self.unlike.entry(id.to_string()).or_default();
            *times = (*times + 1).min(8);
            *skip = 1 << *times;
        }
    }

    /// Is there anything the bucket does not have yet?
    pub fn has_unsent(&self) -> bool {
        self.cells
            .values()
            .flat_map(|e| &e.chain)
            .any(|l| l.loc == Loc::Replica)
    }

    /// Newest version of any save the bucket has, such that it has every
    /// save up to it (the replica may drop those).
    pub fn sent_through(&self) -> u64 {
        self.cells
            .values()
            .flat_map(|e| &e.chain)
            .filter(|l| l.loc == Loc::Replica)
            .map(|l| l.part.version - 1)
            .min()
            .unwrap_or(self.next_version)
    }

    /// A save is stored at `loc`.
    fn add(&mut self, save: Save, loc: Loc) {
        let part = save.part();
        let follows = save.follows.is_some();
        // (Its patch is in the part.)
        let save = Save {
            follows: None,
            ..save
        };
        let (new, touched) = (Logged { part, loc }, Instant::now());
        match self.cells.get_mut(&save.id) {
            // A newer save reached the replica meanwhile.
            Some(e) if e.save.version >= save.version => {}
            Some(e) => {
                if !follows {
                    e.chain.clear();
                    e.patched = 0;
                }
                e.patched += patch_size(&new.part);
                e.chain.push(new);
                (e.save, e.touched) = (save, touched);
            }
            None => {
                let e = Entry {
                    patched: patch_size(&new.part),
                    chain: vec![new],
                    touched,
                    save,
                };
                self.cells.insert(e.save.id.clone(), e);
            }
        }
    }

    /// The replica has these saves on disk: they count as saved, and the
    /// next commit takes them along.
    pub fn replicated(&mut self, saves: Vec<Save>) {
        for save in saves {
            self.add(save, Loc::Replica);
        }
    }

    /// Lay out the next record so that it holds `batch` and everything else
    /// not yet in an ordinary checkpoint. Changes nothing: the same log
    /// planned again after a failed write gives an equivalent record.
    pub fn plan(&mut self, batch: &[Save]) -> Plan {
        // Cells whose chain this batch starts afresh.
        let afresh: HashSet<&str> = batch
            .iter()
            .filter(|s| s.follows.is_none())
            .map(|s| s.id.as_str())
            .collect();
        let current = self
            .cells
            .values()
            .filter(|e| !afresh.contains(e.save.id.as_str()))
            .flat_map(|e| &e.chain);
        // With too many packs, what is current in the older half moves on.
        let keep_from = match self.packs.len() {
            n if n >= MAX_PACKS => *self.packs.iter().nth(MAX_PACKS / 2).expect("16 packs"),
            _ => 0,
        };
        let mut moving: Vec<Part> = batch.iter().map(Save::part).collect();
        let mut packs = BTreeSet::new();
        for l in current {
            match l.loc {
                Loc::Pack(n) if n >= keep_from => {
                    packs.insert(n);
                }
                _ => moving.push(l.part.clone()),
            }
        }
        let dropped: Vec<u64> = self.packs.difference(&packs).copied().collect();
        let size: usize = moving.iter().map(Part::size).sum();
        let (inline, pack) = if size <= INLINE_MAX {
            (moving, None)
        } else {
            // A number is used once, even if the write behind it fails.
            let n = self.next_pack;
            self.next_pack += 1;
            packs.insert(n);
            (Vec::new(), Some((n, moving)))
        };
        Plan {
            inline,
            pack,
            packs: packs.into_iter().collect(),
            dropped,
        }
    }

    /// The record of `plan` (built for `batch`) was written.
    pub fn landed(&mut self, plan: &Plan, batch: &[Save]) {
        let (loc, moved) = match &plan.pack {
            Some((n, v)) => (Loc::Pack(*n), v),
            None => (Loc::Inline, &plan.inline),
        };
        for p in moved {
            // (Those of the batch are not there yet, others may have been
            // folded meanwhile.)
            let Some(e) = self.cells.get_mut(&p.id) else {
                continue;
            };
            if let Ok(at) = e.chain.binary_search_by_key(&p.version, |l| l.part.version) {
                e.chain[at].loc = loc;
            }
        }
        for s in batch {
            self.add(s.clone(), loc);
        }
        self.packs = plan.packs.iter().copied().collect();
    }

    /// Committed saves to be written to ordinary checkpoints: of cells not
    /// saved again for `quiet_for`, and of large ones saved so often that
    /// their patches pile up. Those that have waited longest first.
    pub fn due_folds(&mut self, quiet_for: Duration, max: usize) -> Vec<Fold> {
        self.limit_resting();
        let due = |e: &&Entry| !e.chain.is_empty() && (e.hot() || e.touched.elapsed() >= quiet_for);
        let mut v: Vec<&Entry> = self.cells.values().filter(due).collect();
        v.sort_by_key(|e| e.touched);
        v.into_iter().take(max).map(Self::fold_of).collect()
    }

    fn fold_of(e: &Entry) -> Fold {
        let parts = e.chain.iter().map(|l| l.part.clone());
        Fold {
            save: e.save.clone(),
            history: History {
                id: e.save.id.clone(),
                incarnation: e.save.incarnation,
                version: e.save.version,
                parts: parts.map(|p| (p.version, p)).collect(),
            },
        }
    }

    /// Newest acknowledged save of one cell under `incarnation`, if it is
    /// not in its ordinary checkpoint yet.
    pub fn unfolded(&self, id: &str, incarnation: u64) -> Option<Fold> {
        self.cells
            .get(id)
            .filter(|e| !e.chain.is_empty() && e.save.incarnation == incarnation)
            .map(Self::fold_of)
    }

    /// The ordinary checkpoint of `id` holds save `version` now: what leads
    /// up to it may leave the log. (The bucket's record names it until the
    /// next commit. Readers go by the versions.)
    pub fn folded(&mut self, id: &str, version: u64) {
        let Some(e) = self.cells.get_mut(id) else {
            return;
        };
        e.chain.retain(|l| l.part.version > version);
        e.patched = e.chain.iter().map(|l| patch_size(&l.part)).sum();
        if e.chain.is_empty() && e.save.bytes.len() < PATCH_FROM {
            self.cells.remove(id);
        }
    }

    /// Forget the states of cells that left the log longest ago, if there
    /// are too many.
    fn limit_resting(&mut self) {
        let resting = |e: &&Entry| e.chain.is_empty();
        let mut bytes: usize = self
            .cells
            .values()
            .filter(resting)
            .map(|e| e.save.bytes.len())
            .sum();
        if bytes <= RESTING_BYTES {
            return;
        }
        let mut old: Vec<(Instant, String, usize)> = self
            .cells
            .values()
            .filter(resting)
            .map(|e| (e.touched, e.save.id.clone(), e.save.bytes.len()))
            .collect();
        old.sort();
        for (_, id, len) in old {
            self.cells.remove(&id);
            bytes -= len;
            if bytes <= RESTING_BYTES / 2 {
                break;
            }
        }
    }

    /// The cell was given up; its ordinary checkpoint is current.
    pub fn drop_cell(&mut self, id: &str) {
        self.cells.remove(id);
        self.unlike.remove(id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// States of one cell: mostly the last one with a small change.
    fn next_state(
        old: Option<&Arc<[u8]>>,
        len: usize,
        roll: &mut impl FnMut(u64) -> u64,
    ) -> Vec<u8> {
        let mut b = match old {
            Some(o) if roll(10) != 0 => o.to_vec(),
            _ => (0..len).map(|_| roll(256) as u8).collect(),
        };
        if b.len() > 40 {
            let at = roll(b.len() as u64 - 30) as usize;
            b[at..at + 20].fill(roll(256) as u8);
        }
        b.extend((0..8).map(|_| roll(256) as u8));
        b
    }

    /// Number a state as a session does.
    fn save(log: &mut SaveLog, id: &str, bytes: Vec<u8>) -> Save {
        let follows = log
            .compare_with(id, 1, bytes.len())
            .and_then(|(from, old)| {
                let patch = bytepatch::diff(&old, &bytes, bytes.len() / 2);
                log.compared(id, patch.is_some());
                Some(Follows {
                    from,
                    patch: patch?.into(),
                })
            });
        Save {
            follows,
            ..Save::whole(id, 1, log.next_version(), bytes)
        }
    }

    #[test]
    fn packs_round_trip_and_damage_is_noticed() {
        let mut p = Save::whole("a/y", 1, 3, vec![2; 5000]).part();
        p.from = Some(1);
        let v = vec![Save::whole("a/x", 1, 1, vec![1; 10]).part(), p];
        let mut b = encode_parts(v.iter());
        assert_eq!(decode_parts(&b).unwrap(), v);
        assert!(decode_parts(&encode_parts([].iter())).unwrap().is_empty());
        for cut in [0, 3, 39, b.len() - 1] {
            assert!(decode_parts(&b[..cut]).is_err());
        }
        b[100] ^= 1;
        assert!(decode_parts(&b).is_err());
    }

    /// Random saves, replica acks, failed and landed commits and folds: after
    /// every landed commit, record + packs + checkpoints + replica give back
    /// exactly the newest acknowledged state of every cell.
    #[test]
    fn a_reader_always_recovers_the_newest_acknowledged_save() {
        let mut patched = 0;
        for seed in 1..=60u64 {
            let mut rng = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            let mut roll = |n: u64| {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                rng % n
            };
            let len = [64, 3_000, 30_000][seed as usize % 3];
            let mut log = SaveLog::default();
            let mut acked: HashMap<String, (u64, Arc<[u8]>)> = HashMap::new();
            let mut blobs: HashMap<u64, Vec<Part>> = HashMap::new();
            let mut record = Plan::default();
            let mut ckpt: HashMap<String, (u64, Arc<[u8]>)> = HashMap::new();
            let mut replica: Vec<Part> = Vec::new();
            for _ in 0..400 {
                let mut ids: BTreeSet<u64> = BTreeSet::new();
                for _ in 0..roll(5) {
                    ids.insert(if roll(4) == 0 { roll(40) } else { roll(4) });
                }
                let mut batch: Vec<Save> = Vec::new();
                for i in ids {
                    let id = format!("c{i}");
                    let state = next_state(acked.get(&id).map(|a| &a.1), len, &mut roll);
                    batch.push(save(&mut log, &id, state));
                }
                patched += batch.iter().filter(|s| s.follows.is_some()).count();
                if roll(3) == 0 {
                    for s in &batch {
                        replica.push(s.part());
                        acked.insert(s.id.clone(), (s.version, s.bytes.clone()));
                    }
                    log.replicated(batch);
                } else {
                    let plan = log.plan(&batch);
                    if let Some((n, v)) = &plan.pack {
                        assert!(blobs.insert(*n, v.clone()).is_none(), "pack reused");
                    }
                    if roll(5) == 0 {
                        // The write got no answer, and is made again.
                        let again = log.plan(&batch);
                        assert_eq!(again.inline.len(), plan.inline.len());
                        if let Some((n, _)) = &plan.pack {
                            blobs.remove(n);
                        }
                        if let Some((n, v)) = &again.pack {
                            blobs.insert(*n, v.clone());
                        }
                        log.landed(&again, &batch);
                        record = again;
                    } else {
                        log.landed(&plan, &batch);
                        record = plan;
                    }
                    for s in &batch {
                        acked.insert(s.id.clone(), (s.version, s.bytes.clone()));
                    }
                    for n in &record.dropped {
                        blobs.remove(n);
                    }
                    assert!(record.packs.len() <= MAX_PACKS + 1);
                }
                if roll(2) == 0 {
                    let quiet = Duration::from_secs(if roll(2) == 0 { 0 } else { 100 });
                    for f in log.due_folds(quiet, 3) {
                        // A checkpoint write replaces what is there.
                        let have = ckpt.get(&f.save.id).map(|c| c.0);
                        assert!(f.history.steps(have).is_some(), "seed {seed}");
                        ckpt.insert(f.save.id.clone(), (f.save.version, f.save.bytes.clone()));
                        if roll(4) != 0 {
                            log.folded(&f.save.id, f.save.version);
                        }
                    }
                }
                // What the bucket has, the replica may drop.
                if roll(3) == 0 {
                    let through = log.sent_through();
                    replica.retain(|p| p.version > through);
                }
                let logged = History::collect(
                    record
                        .packs
                        .iter()
                        .flat_map(|n| blobs[n].clone())
                        .chain(record.inline.iter().cloned())
                        .chain(replica.iter().cloned()),
                );
                let mut logged: HashMap<String, History> =
                    logged.into_iter().map(|h| (h.id.clone(), h)).collect();
                // The higher version wins, checkpoint or log (`hand_over`):
                // the log may still name an older save of a folded cell.
                for (id, (v, bytes)) in &acked {
                    let have = ckpt.get(id);
                    let got = match logged.remove(id) {
                        Some(h) if have.is_none_or(|c| c.0 < h.version) => {
                            assert_eq!(h.version, *v, "seed {seed}: {id}");
                            let s = h.steps(have.map(|c| c.0)).expect("a broken chain");
                            let from = s.whole.unwrap_or_else(|| have.unwrap().1.clone());
                            follow(&from, &s.patches).unwrap()
                        }
                        _ => have.expect("lost").1.to_vec(),
                    };
                    assert!(got[..] == bytes[..], "seed {seed}: {id} at {v}");
                }
            }
        }
        assert!(patched > 5_000, "{patched} patches");
    }
}
